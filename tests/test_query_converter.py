# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the query (DML) converter and FOR UPDATE anti-pattern checks.

Covers MySQL -> Aurora DSQL (PostgreSQL 16) transpilation
(``ON DUPLICATE KEY UPDATE`` -> ``ON CONFLICT``, ``LIMIT`` syntax, function
mapping), the ``SELECT ... FOR UPDATE`` lock anti-pattern detection, and the
manual-review flagging that keeps the original SQL when a statement cannot be
converted (Property 6 / Requirements 4.1, 4.2, 4.3, 4.4).
"""

from __future__ import annotations

import pytest
import sqlglot

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import (
    CODE_FOR_UPDATE_MULTI_TABLE,
    CODE_FOR_UPDATE_NO_EQUALITY,
    CODE_FOR_UPDATE_VERIFY_PK,
    CODE_JSON_UNQUOTE_UNSUPPORTED,
    CODE_ON_DUPLICATE_KEY_UPDATE,
    CODE_PARSE_ERROR,
    QueryConversionResult,
    QueryConverter,
    StatementKind,
    classify_statement,
)


def _convert(sql: str) -> QueryConversionResult:
    """Convert a single statement with a fresh converter."""
    return QueryConverter().convert(sql)


def _codes(result: QueryConversionResult) -> set[str]:
    """Return the set of warning codes attached to a result."""
    return {warning.code for warning in result.warnings}


# ---------------------------------------------------------------------------
# Transpilation (Requirement 4.1)
# ---------------------------------------------------------------------------


def test_clean_select_passes_through_as_auto() -> None:
    """A plain SELECT converts cleanly with no warnings (AUTO)."""
    result = _convert("SELECT id FROM t WHERE name = 'x'")
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.converted_sql is not None
    assert "SELECT" in result.converted_sql.upper()


def test_original_and_converted_pair_are_both_returned() -> None:
    """Both the original and converted SQL are returned for comparison (4.4)."""
    sql = "SELECT id FROM t WHERE id = 1"
    result = _convert(sql)
    assert result.original_sql == sql
    assert result.converted_sql is not None
    assert result.converted_sql != ""


def test_limit_offset_syntax_is_converted() -> None:
    """MySQL ``LIMIT offset, count`` becomes ``LIMIT count OFFSET offset``."""
    result = _convert("SELECT * FROM t LIMIT 10, 5")
    assert result.converted_sql is not None
    converted = result.converted_sql.upper()
    assert "LIMIT 5" in converted
    assert "OFFSET 10" in converted


def test_mysql_only_function_is_mapped_to_pg_equivalent() -> None:
    """A MySQL-only function (IFNULL) maps to its PG equivalent (COALESCE)."""
    result = _convert("SELECT IFNULL(a, 0) FROM t")
    assert result.converted_sql is not None
    assert "COALESCE" in result.converted_sql.upper()
    assert "IFNULL" not in result.converted_sql.upper()


def test_on_duplicate_key_update_converted_to_on_conflict() -> None:
    """ON DUPLICATE KEY UPDATE becomes ON CONFLICT and is flagged for review."""
    result = _convert(
        "INSERT INTO t (id, n) VALUES (1, 'a') ON DUPLICATE KEY UPDATE n = VALUES(n)"
    )
    assert result.converted_sql is not None
    converted = result.converted_sql.upper()
    assert "ON CONFLICT" in converted
    assert "DO UPDATE" in converted
    assert "EXCLUDED" in converted
    assert "ON DUPLICATE KEY" not in converted
    # Conflict target columns cannot be inferred, so this needs manual review.
    assert CODE_ON_DUPLICATE_KEY_UPDATE in _codes(result)
    assert result.classification is Classification.MANUAL


# ---------------------------------------------------------------------------
# JSON_UNQUOTE(JSON_EXTRACT(...)) -> PostgreSQL/DSQL scalar text extraction
# ---------------------------------------------------------------------------


def test_json_unquote_extract_rewritten_to_scalar_text() -> None:
    """JSON_UNQUOTE(JSON_EXTRACT(col,'$.k')) -> JSON_EXTRACT_PATH_TEXT (runs on DSQL)."""
    result = _convert(
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(`metadata`, '$.coupon')) AS c FROM `orders`"
    )
    assert result.converted_sql is not None
    converted = result.converted_sql.upper()
    # No bare JSON_UNQUOTE (which DSQL has no function for) survives...
    assert "JSON_UNQUOTE" not in converted
    # ...and the scalar/text extraction form is emitted instead.
    assert "JSON_EXTRACT_PATH_TEXT" in converted
    # Clean, automatic conversion -- no warnings.
    assert result.warnings == []
    assert result.classification is Classification.AUTO


def test_json_unquote_extract_nested_path() -> None:
    result = _convert("SELECT JSON_UNQUOTE(JSON_EXTRACT(c, '$.a.b')) FROM t")
    assert result.converted_sql is not None
    assert "JSON_EXTRACT_PATH_TEXT" in result.converted_sql.upper()
    assert "'a'" in result.converted_sql and "'b'" in result.converted_sql


def test_standalone_json_unquote_is_flagged_not_silently_emitted() -> None:
    """JSON_UNQUOTE without JSON_EXTRACT has no PG equivalent: left + flagged MANUAL."""
    result = _convert("SELECT JSON_UNQUOTE(c) FROM t")
    assert CODE_JSON_UNQUOTE_UNSUPPORTED in _codes(result)
    assert result.classification is Classification.MANUAL


# ---------------------------------------------------------------------------
# HAVING that references a SELECT-list alias (MySQL) -> inlined for PostgreSQL
# ---------------------------------------------------------------------------


def test_having_alias_is_inlined_for_postgres() -> None:
    """MySQL HAVING may reference an output alias; PG cannot -> inline the expr."""
    result = _convert(
        "SELECT customer_id, SUM(amount) AS total FROM orders "
        "GROUP BY customer_id HAVING total > 1000"
    )
    assert result.converted_sql is not None
    converted = result.converted_sql
    # The bare alias must NOT survive in HAVING (PG would reject it)...
    assert "HAVING\n  total" not in converted
    assert "HAVING total" not in converted
    # ...the underlying aggregate expression is written out instead.
    assert "SUM(" in converted.upper()
    assert "> 1000" in converted


def test_having_inlines_only_aliases_not_qualified_columns() -> None:
    """A qualified column in HAVING (real column) is left as-is; aliases inline."""
    result = _convert(
        "SELECT c.id, SUM(c.amount) AS net FROM c "
        "GROUP BY c.id HAVING net > 10 AND COUNT(c.x) > 2"
    )
    assert result.converted_sql is not None
    converted = result.converted_sql
    # alias 'net' inlined to its SUM expression; the COUNT(c.x) predicate stays.
    assert "net >" not in converted
    assert "SUM(c.amount) > 10" in converted
    assert "COUNT(c.x) > 2" in converted


def test_order_by_alias_is_preserved() -> None:
    """ORDER BY may use an output alias on both engines -- it must NOT be inlined."""
    result = _convert(
        "SELECT customer_id, SUM(amount) AS total FROM orders "
        "GROUP BY customer_id ORDER BY total DESC"
    )
    assert result.converted_sql is not None
    assert "ORDER BY" in result.converted_sql.upper()
    assert "total" in result.converted_sql  # alias kept in ORDER BY


# ---------------------------------------------------------------------------
# FOR UPDATE lock anti-pattern detection (Requirement 4.2)
# ---------------------------------------------------------------------------


def test_for_update_single_table_equality_emits_verify_warning() -> None:
    """Single table + equality cannot be proven a violation: verify warning."""
    result = _convert("SELECT * FROM t WHERE id = 1 FOR UPDATE")
    assert result.converted_sql is not None
    assert "FOR UPDATE" in result.converted_sql.upper()
    assert CODE_FOR_UPDATE_VERIFY_PK in _codes(result)
    assert result.classification is Classification.MANUAL


def test_for_update_multi_table_join_is_flagged_as_violation() -> None:
    """A FOR UPDATE across a join violates the single-table constraint."""
    result = _convert(
        "SELECT * FROM a JOIN b ON a.id = b.id WHERE a.id = 1 FOR UPDATE"
    )
    assert CODE_FOR_UPDATE_MULTI_TABLE in _codes(result)
    assert result.classification is Classification.MANUAL
    message = result.warnings[0].message.lower()
    assert "single table" in message


def test_for_update_comma_join_is_flagged_as_violation() -> None:
    """A comma-join FOR UPDATE is also a multi-table violation."""
    result = _convert("SELECT * FROM t, u WHERE t.id = 1 FOR UPDATE")
    assert CODE_FOR_UPDATE_MULTI_TABLE in _codes(result)


def test_for_update_range_predicate_is_flagged_as_violation() -> None:
    """A FOR UPDATE with only a range predicate is a multi-row lock violation."""
    result = _convert("SELECT * FROM t WHERE created > 5 FOR UPDATE")
    assert CODE_FOR_UPDATE_NO_EQUALITY in _codes(result)
    assert result.classification is Classification.MANUAL


def test_for_update_without_where_is_flagged_as_violation() -> None:
    """A FOR UPDATE with no WHERE locks every row: a violation."""
    result = _convert("SELECT * FROM t FOR UPDATE")
    assert CODE_FOR_UPDATE_NO_EQUALITY in _codes(result)


def test_for_update_or_predicate_is_flagged_as_violation() -> None:
    """A top-level OR can match multiple rows: not a simple equality lock."""
    result = _convert("SELECT * FROM t WHERE id = 1 OR id = 2 FOR UPDATE")
    assert CODE_FOR_UPDATE_NO_EQUALITY in _codes(result)


def test_select_without_for_update_has_no_lock_warning() -> None:
    """A SELECT without FOR UPDATE produces no lock warning."""
    result = _convert("SELECT * FROM t WHERE created > 5")
    assert result.classification is Classification.AUTO
    assert result.warnings == []


# ---------------------------------------------------------------------------
# Unsupported / unparseable SQL -> manual review (Requirement 4.3 / Property 6)
# ---------------------------------------------------------------------------


def test_unparseable_sql_is_flagged_manual_review_and_keeps_original() -> None:
    """Unparseable SQL is flagged for manual review with the original kept."""
    sql = "SELECT FROM WHERE (("
    result = _convert(sql)
    assert result.classification is Classification.MANUAL
    assert result.converted_sql is None
    assert result.original_sql == sql
    assert CODE_PARSE_ERROR in _codes(result)


def test_manual_review_never_silently_drops_input() -> None:
    """Property 6: a non-convertible statement is never silently dropped."""
    sql = "INSERT INTO"
    result = _convert(sql)
    assert result.converted_sql is None
    assert result.original_sql == sql
    assert result.warnings  # at least one warning explains why
    assert all(
        w.classification in {Classification.MANUAL, Classification.UNSUPPORTED}
        for w in result.warnings
    )


# ---------------------------------------------------------------------------
# Statement classification (drives what is safe to test-run)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM t WHERE id = 1", StatementKind.SELECT),
        ("WITH x AS (SELECT 1) SELECT * FROM x", StatementKind.SELECT),
        ("SELECT a FROM t UNION SELECT b FROM u", StatementKind.SELECT),
        ("INSERT INTO t (a) VALUES (1)", StatementKind.DML),
        ("INSERT INTO t SELECT * FROM u", StatementKind.DML),
        ("UPDATE t SET a = 1 WHERE id = 2", StatementKind.DML),
        ("DELETE FROM t WHERE id = 2", StatementKind.DML),
        ("REPLACE INTO t (a) VALUES (1)", StatementKind.DML),
        ("CREATE TABLE t (id INT PRIMARY KEY)", StatementKind.DDL),
        ("ALTER TABLE t ADD COLUMN c INT", StatementKind.DDL),
        ("DROP TABLE t", StatementKind.DDL),
        ("TRUNCATE TABLE t", StatementKind.DDL),
        ("SET autocommit = 1", StatementKind.OTHER),
    ],
)
def test_classify_statement(sql: str, expected: StatementKind) -> None:
    assert classify_statement(sqlglot.parse_one(sql, read="mysql")) is expected


def test_an_unparseable_statement_is_classified_other() -> None:
    assert _convert("nonsense ((").statement_kind is StatementKind.OTHER


def test_pretty_renders_multi_line_without_changing_default() -> None:
    sql = "SELECT a, b, c FROM t WHERE a = 1 AND b = 2 ORDER BY c"
    # Default stays single-line (back-compat for existing callers/tests).
    assert "\n" not in (_convert(sql).converted_sql or "")
    # pretty=True formats the converted SQL multi-line for readability.
    pretty = QueryConverter().convert(sql, pretty=True)
    assert pretty.converted_sql is not None
    assert "\n" in pretty.converted_sql
    assert "SELECT" in pretty.converted_sql.upper()


def test_conversion_result_carries_statement_kind() -> None:
    # The converter populates statement_kind so the playground can branch on it.
    assert _convert("SELECT 1").statement_kind is StatementKind.SELECT
    assert _convert("UPDATE t SET a = 1").statement_kind is StatementKind.DML
    assert (
        _convert("CREATE TABLE t (id INT PRIMARY KEY)").statement_kind
        is StatementKind.DDL
    )


def test_pg_source_reads_the_postgres_dialect_not_mysql() -> None:
    # Read as MySQL, `||` is OR and a double-quoted identifier is a string literal, so a
    # valid PostgreSQL SELECT converted to a DIFFERENT query -- and was still labelled
    # AUTO ("no review needed"), which the Test button would then run on the real target.
    from dsql_migrator.core.models import SourceType

    sql = 'SELECT "user_name" || \'@\' || domain AS email FROM public."Users"'
    mysql_result = QueryConverter().convert(sql)
    assert mysql_result.converted_sql is not None
    assert " OR " in mysql_result.converted_sql  # the silent corruption
    pg_result = QueryConverter(source_type=SourceType.POSTGRES).convert(sql)
    assert pg_result.converted_sql is not None
    assert "||" in pg_result.converted_sql
    assert " OR " not in pg_result.converted_sql


def test_pg_only_syntax_becomes_testable_instead_of_other() -> None:
    # statement_kind gates the read-only target probe (is_testable), so a PG statement
    # that would not parse as MySQL was not merely mislabelled -- it could not be tested.
    from dsql_migrator.core.models import SourceType

    sql = "SELECT id FROM t WHERE tags @> '[1]'::jsonb"
    assert QueryConverter().convert(sql).statement_kind is StatementKind.OTHER
    pg = QueryConverter(source_type=SourceType.POSTGRES).convert(sql)
    assert pg.statement_kind is StatementKind.SELECT
    assert pg.converted_sql is not None
    assert classify_statement(sqlglot.parse_one(sql, read="postgres")) is StatementKind.SELECT


def test_parse_error_names_the_source_engine() -> None:
    from dsql_migrator.core.models import SourceType

    broken = "SELECT FROM WHERE ((("
    assert "as MySQL" in " ".join(
        w.message for w in QueryConverter().convert(broken).warnings
    )
    assert "as PostgreSQL" in " ".join(
        w.message
        for w in QueryConverter(source_type=SourceType.POSTGRES).convert(broken).warnings
    )


def test_mysql_only_rewrites_do_not_run_for_a_pg_source() -> None:
    # ON DUPLICATE KEY UPDATE / JSON_UNQUOTE do not exist in PostgreSQL, so running their
    # rewrites there could only misfire. A PG upsert is already ON CONFLICT and passes
    # through with no rewrite note.
    from dsql_migrator.core.models import SourceType

    sql = "INSERT INTO t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = 2"
    result = QueryConverter(source_type=SourceType.POSTGRES).convert(sql)
    assert result.converted_sql is not None
    assert not any(w.code == CODE_ON_DUPLICATE_KEY_UPDATE for w in result.warnings)


# ---------------------------------------------------------------------------
# Savepoints: SAVEPOINT / RELEASE [SAVEPOINT] / ROLLBACK TO [SAVEPOINT] pass through
# ---------------------------------------------------------------------------


def _convert_as(source: str, sql: str) -> QueryConversionResult:
    from dsql_migrator.core.models import SourceType

    source_type = SourceType.POSTGRES if source == "postgres" else SourceType.MYSQL
    return QueryConverter(source_type=source_type).convert(sql)


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize("sql", ["SAVEPOINT sp1", "savepoint sp1", "SAVEPOINT sp1;"])
def test_savepoint_passes_through(source: str, sql: str) -> None:
    # sqlglot read it as a column aliased sp1 -- SAVEPOINT AS sp1, refused by Aurora DSQL --
    # and graded it AUTO (on MySQL also with a bogus mixed-case-name note).
    result = _convert_as(source, sql)
    assert result.converted_sql == "SAVEPOINT sp1"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.statement_kind is StatementKind.OTHER


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize("sql", ["RELEASE SAVEPOINT sp1", "RELEASE sp1", "release savepoint sp1"])
def test_release_savepoint_passes_through(source: str, sql: str) -> None:
    # RELEASE SAVEPOINT sp1 did not parse at all, and RELEASE sp1 became RELEASE AS sp1.
    result = _convert_as(source, sql)
    assert result.converted_sql == "RELEASE SAVEPOINT sp1"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.statement_kind is StatementKind.OTHER


def test_mysql_savepoint_name_is_folded_to_lower_case() -> None:
    # MySQL compares savepoint names regardless of case, so `Sp1` and a later sp1 are one
    # savepoint there; written "Sp1" and sp1 they would be two on Aurora DSQL.
    assert _convert_as("mysql", "SAVEPOINT `Sp1`").converted_sql == 'SAVEPOINT "sp1"'
    assert _convert_as("mysql", "SAVEPOINT `Sp 1`").converted_sql == 'SAVEPOINT "sp 1"'
    assert _convert_as("mysql", "SAVEPOINT Sp1").converted_sql == "SAVEPOINT sp1"
    assert _convert_as("mysql", "RELEASE SAVEPOINT `Sp1`").converted_sql == 'RELEASE SAVEPOINT "sp1"'
    # ROLLBACK TO names the same savepoint, so it is folded the same way.
    assert _convert_as("mysql", "ROLLBACK TO SAVEPOINT `Sp1`").converted_sql == 'ROLLBACK TO "sp1"'
    result = _convert_as("mysql", "START TRANSACTION; SAVEPOINT `Sp1`; RELEASE SAVEPOINT sp1; COMMIT")
    assert result.converted_sql == 'BEGIN; SAVEPOINT "sp1"; RELEASE SAVEPOINT sp1; COMMIT'
    assert result.classification is Classification.AUTO


def test_pg_savepoint_name_keeps_its_case() -> None:
    # PostgreSQL's own rule: a quoted name keeps its case, an unquoted one PostgreSQL folds.
    assert _convert_as("postgres", 'SAVEPOINT "Sp1"').converted_sql == 'SAVEPOINT "Sp1"'
    assert _convert_as("postgres", 'RELEASE "Sp1"').converted_sql == 'RELEASE SAVEPOINT "Sp1"'
    assert _convert_as("postgres", 'ROLLBACK TO "Sp1"').converted_sql == 'ROLLBACK TO "Sp1"'
    assert _convert_as("postgres", "SAVEPOINT Sp1").converted_sql == "SAVEPOINT Sp1"


@pytest.mark.parametrize("source", ["mysql", "postgres"])
def test_transaction_block_with_savepoints(source: str) -> None:
    sql = "BEGIN; SAVEPOINT a; UPDATE t SET x = 1; RELEASE a; ROLLBACK TO SAVEPOINT a; COMMIT"
    result = _convert_as(source, sql)
    assert result.converted_sql == (
        "BEGIN; SAVEPOINT a; UPDATE t SET x = 1; RELEASE SAVEPOINT a; ROLLBACK TO a; COMMIT"
    )
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize(
    "sql", ["ROLLBACK TO SAVEPOINT sp1", "ROLLBACK TO sp1", "ROLLBACK WORK TO SAVEPOINT sp1"]
)
def test_rollback_to_savepoint_still_converts(source: str, sql: str) -> None:
    result = _convert_as(source, sql)
    assert result.converted_sql == "ROLLBACK TO sp1"
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize("source", ["mysql", "postgres"])
def test_release_and_savepoint_stay_identifiers(source: str) -> None:
    # Only a whole SAVEPOINT / RELEASE statement is read as one: columns of those names,
    # and a statement that only starts with the word, are read as before.
    sql = "SELECT release, savepoint FROM t WHERE release = 1"
    result = _convert_as(source, sql)
    assert result.converted_sql == sql
    assert result.statement_kind is StatementKind.SELECT
    assert _convert_as(source, "SAVEPOINT a b").classification is Classification.MANUAL


@pytest.mark.parametrize("source", ["mysql", "postgres"])
def test_savepoint_keeps_its_comments(source: str) -> None:
    result = _convert_as(source, "/* step 2 */ SAVEPOINT sp1 -- before the batch")
    assert result.converted_sql == "/* step 2 */ /* before the batch */ SAVEPOINT sp1"


def test_mysql_savepoint_name_postgresql_reserves_is_quoted() -> None:
    # MySQL takes end / user / do / only / offset as unquoted savepoint names; PostgreSQL
    # reserves them (its grammar wants a ColId there), so written unquoted Aurora DSQL
    # refused each statement (42601). Quoted in lower case, it is the same savepoint.
    source = "mysql"
    for word in ("end", "user", "do", "only", "offset"):
        assert _convert_as(source, f"SAVEPOINT {word}").converted_sql == f'SAVEPOINT "{word}"'
    assert _convert_as(source, "RELEASE SAVEPOINT end").converted_sql == 'RELEASE SAVEPOINT "end"'
    assert _convert_as(source, "RELEASE user").converted_sql == 'RELEASE SAVEPOINT "user"'
    assert _convert_as(source, "ROLLBACK TO SAVEPOINT offset").converted_sql == 'ROLLBACK TO "offset"'
    result = _convert_as(source, "BEGIN; SAVEPOINT END; ROLLBACK TO end; RELEASE end; COMMIT")
    assert result.converted_sql == (
        'BEGIN; SAVEPOINT "end"; ROLLBACK TO "end"; RELEASE SAVEPOINT "end"; COMMIT'
    )
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    # A name PostgreSQL does not reserve stays as written.
    assert _convert_as(source, "SAVEPOINT name").converted_sql == "SAVEPOINT name"
    assert _convert_as(source, "ROLLBACK TO name").converted_sql == "ROLLBACK TO name"


# ---------------------------------------------------------------------------
# The query dialects read as their base dialects do, savepoints aside
# ---------------------------------------------------------------------------


def test_pg_query_reads_an_e_string_with_an_escaped_quote() -> None:
    # A query dialect that declared no tokenizer got a new subclass of PostgreSQL's, whose
    # byte-string escapes sqlglot reset to the plain-string ones: E'it\'s' failed to
    # tokenize (MANUAL, PARSE_ERROR) though PostgreSQL runs it.
    result = _convert_as("postgres", r"SELECT * FROM t WHERE a = E'it\'s'")
    assert result.converted_sql == "SELECT * FROM t WHERE a = e'it''s'"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    result = _convert_as("postgres", r"UPDATE t SET note = E'it\'s' WHERE id = 1")
    assert result.converted_sql == "UPDATE t SET note = e'it''s' WHERE id = 1"
    assert result.classification is Classification.AUTO


def test_query_dialects_tokenize_as_their_base_dialects() -> None:
    from sqlglot.dialects.postgres import Postgres

    from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
    from dsql_migrator.core.query_converter import _MySqlQueryDialect, _PostgresQueryDialect

    def settings(klass: type) -> dict:
        return {name: getattr(klass, name) for name in dir(klass) if name.isupper()}

    for dialect, base in ((_PostgresQueryDialect, Postgres), (_MySqlQueryDialect, MYSQL_EXPRESSION_DIALECT)):
        assert dialect.tokenizer_class is base.tokenizer_class
        assert settings(dialect) == settings(base)
