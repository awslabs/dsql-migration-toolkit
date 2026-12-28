# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the query (DML) converter and its row-lock notes.

Covers MySQL -> Aurora DSQL (PostgreSQL 16) transpilation
(``ON DUPLICATE KEY UPDATE`` -> ``ON CONFLICT``, ``LIMIT`` syntax, function
mapping), the row-lock notes (``FOR UPDATE`` under optimistic concurrency, ``FOR SHARE``
written ``FOR UPDATE``, locks PostgreSQL refuses as written), and the
manual-review flagging that keeps the original SQL when a statement cannot be
converted (Property 6 / Requirements 4.1, 4.2, 4.3, 4.4).
"""

from __future__ import annotations

import pytest
import sqlglot

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import (
    CODE_JSON_UNQUOTE_UNSUPPORTED,
    CODE_MIXED_CASE_NAME,
    CODE_ON_DUPLICATE_KEY_UPDATE,
    CODE_PARSE_ERROR,
    CODE_ROW_LOCK_OCC,
    CODE_ROW_LOCK_REFUSED,
    CODE_ROW_LOCK_REWRITTEN,
    CODE_SKIP_LOCKED,
    QueryConversionResult,
    QueryConverter,
    StatementKind,
    classify_statement,
)
from tests._rendered_query import rendered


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
# Row locks under Aurora DSQL's optimistic concurrency (Requirement 4.2)
# ---------------------------------------------------------------------------


def _lock_warnings(result: QueryConversionResult) -> list:
    lock_codes = {
        CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REWRITTEN, CODE_SKIP_LOCKED, CODE_ROW_LOCK_REFUSED
    }
    return [warning for warning in result.warnings if warning.code in lock_codes]


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t WHERE id = 1 FOR UPDATE",
        "SELECT * FROM a JOIN b ON a.id = b.id WHERE a.id = 1 FOR UPDATE",
        "SELECT * FROM t, u WHERE t.id = 1 FOR UPDATE",
        "SELECT * FROM t WHERE created > 5 FOR UPDATE",
        "SELECT * FROM t FOR UPDATE",
        "SELECT * FROM t WHERE id = 1 OR id = 2 FOR UPDATE",
    ],
)
def test_for_update_gets_the_occ_note_on_any_shape(source: str, sql: str) -> None:
    """Aurora DSQL runs FOR UPDATE with any WHERE clause and across joins (live-probed); the
    note was the stale "a single table with a full primary-key equality predicate" rule."""
    result = _convert_as(source, sql)
    assert "FOR UPDATE" in result.converted_sql
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC
    assert warning.classification is Classification.MANUAL
    assert result.classification is Classification.MANUAL
    assert "40001" in warning.message and "retry the whole transaction" in warning.message
    assert "primary-key" not in warning.message and "single table" not in warning.message
    assert "transaction limits still apply" in warning.message
    # MySQL's gap locks are what changes; PostgreSQL has none.
    assert ("gap locks" in warning.message) is (source == "mysql")


def test_lock_on_a_parenthesized_query_is_judged() -> None:
    """sqlglot hangs such a lock on the Subquery, which the Select-ancestor walk skipped."""
    result = _convert_as("mysql", "(SELECT id FROM t) FOR SHARE")
    assert result.converted_sql == "(SELECT id FROM t) FOR UPDATE"
    assert [w.code for w in _lock_warnings(result)] == [CODE_ROW_LOCK_REWRITTEN]
    assert result.classification is Classification.MANUAL
    result = _convert_as("postgres", "(SELECT id FROM t UNION SELECT id FROM u) FOR SHARE")
    assert result.converted_sql == "(SELECT id FROM t UNION SELECT id FROM u) FOR UPDATE"
    assert [w.code for w in _lock_warnings(result)] == [CODE_ROW_LOCK_REWRITTEN]


def test_lock_in_share_mode_becomes_for_update() -> None:
    """Aurora DSQL refuses FOR SHARE (0A000, live-probed); it was AUTO, written FOR SHARE."""
    result = _convert_as("mysql", "SELECT id FROM t WHERE id = 1 LOCK IN SHARE MODE")
    assert result.converted_sql == "SELECT id FROM t WHERE id = 1 FOR UPDATE"
    assert "SHARE" not in result.converted_sql
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_REWRITTEN
    assert warning.classification is Classification.MANUAL
    assert result.classification is Classification.MANUAL
    message = warning.message
    assert "commits only if none of the selected rows changed" in message
    assert "foreign key" in message and "gap locks" in message
    assert "do not change before COMMIT" not in message


@pytest.mark.parametrize("source", ["mysql", "postgres"])
def test_for_share_becomes_for_update(source: str) -> None:
    result = _convert_as(source, "SELECT id FROM t WHERE id = 1 FOR SHARE")
    assert result.converted_sql == "SELECT id FROM t WHERE id = 1 FOR UPDATE"
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_REWRITTEN
    assert "does not support FOR SHARE" in warning.message
    assert "transaction limits still apply" in warning.message


def test_for_no_key_update_becomes_for_update() -> None:
    result = _convert_as("postgres", "SELECT id FROM t WHERE id = 1 FOR NO KEY UPDATE")
    assert result.converted_sql == "SELECT id FROM t WHERE id = 1 FOR UPDATE"
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_REWRITTEN
    assert warning.classification is Classification.MANUAL
    assert "does not support FOR NO KEY UPDATE" in warning.message
    assert "referencing row" in warning.message
    assert "transaction limits still apply" in warning.message
    assert "gap locks" not in warning.message


def test_for_key_share_gets_the_key_share_note() -> None:
    """Aurora DSQL runs FOR KEY SHARE (live-probed); it was AUTO with no note."""
    result = _convert_as("postgres", "SELECT id FROM t WHERE id = 1 FOR KEY SHARE")
    assert result.converted_sql == "SELECT id FROM t WHERE id = 1 FOR KEY SHARE"
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC
    assert result.classification is Classification.MANUAL
    assert "key columns (those of its primary key" in warning.message
    assert "transaction limits still apply" in warning.message


@pytest.mark.parametrize(
    "source, sql, converted",
    [
        ("mysql", "SELECT id FROM q WHERE status = 'open' LIMIT 1 FOR UPDATE SKIP LOCKED",
         "SELECT id FROM q WHERE status = 'open' LIMIT 1 FOR UPDATE SKIP LOCKED"),
        ("postgres", "SELECT id FROM q WHERE status = 'open' FOR SHARE SKIP LOCKED",
         "SELECT id FROM q WHERE status = 'open' FOR UPDATE SKIP LOCKED"),
    ],
)
def test_skip_locked_gets_the_queue_note(source: str, sql: str, converted: str) -> None:
    """Aurora DSQL accepts SKIP LOCKED but locks nothing, so it skips nothing (live-probed:
    a second session's SKIP LOCKED returned the row the first had selected FOR UPDATE), and
    the clause is kept."""
    result = _convert_as(source, sql)
    assert result.converted_sql == converted
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_SKIP_LOCKED
    assert warning.classification is Classification.MANUAL
    assert "accepts SKIP LOCKED" in warning.message
    assert "no locked row for it to skip" in warning.message
    assert "Redesign the queue" in warning.message
    if source == "postgres":
        assert "does not support FOR SHARE" in warning.message


@pytest.mark.parametrize(
    "source, sql, converted, strength",
    [
        ("mysql", "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT",
         "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT", "runs SELECT ... FOR UPDATE"),
        ("postgres", "SELECT id FROM t WHERE id = 1 FOR NO KEY UPDATE NOWAIT",
         "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT", "does not support FOR NO KEY UPDATE"),
    ],
)
def test_nowait_sentence(source: str, sql: str, converted: str, strength: str) -> None:
    """Aurora DSQL accepts NOWAIT, which never fails there (live-probed: it returned a row
    another transaction had selected FOR UPDATE, with no error); it is kept and noted."""
    result = _convert_as(source, sql)
    assert result.converted_sql == converted
    (warning,) = _lock_warnings(result)
    assert strength in warning.message
    assert "accepts NOWAIT, but it changes nothing" in warning.message


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a.id FROM t a JOIN u b ON b.k = a.id WHERE b.id = 1 FOR UPDATE OF a",
        "SELECT id FROM t WHERE id = 1 FOR UPDATE OF t",
    ],
)
def test_for_update_of_list_is_kept(source: str, sql: str) -> None:
    """Aurora DSQL accepts an OF list (live-probed): kept, with the plain FOR UPDATE note."""
    result = _convert_as(source, sql)
    assert result.converted_sql.endswith(sql[sql.index("FOR UPDATE OF"):])
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC
    assert "OF list" not in warning.message


@pytest.mark.parametrize(
    "sql, says",
    [
        ("SELECT COUNT(*) FROM t WHERE status = 'open' FOR UPDATE", "with an aggregate"),
        ("SELECT status, COUNT(*) FROM t GROUP BY status FOR UPDATE", "with an aggregate"),
        ("SELECT DISTINCT status FROM t FOR UPDATE", "with an aggregate"),
        ("SELECT status FROM t GROUP BY status HAVING status > 'a' FOR UPDATE", "with an aggregate"),
        ("SELECT id FROM t ORDER BY COUNT(*) FOR UPDATE", "with an aggregate"),
        ("SELECT JSON_ARRAYAGG(x) FROM t FOR UPDATE", "with an aggregate"),
        ("SELECT id, RANK() OVER (ORDER BY id) FROM t FOR UPDATE", "with an aggregate"),
        ("SELECT id FROM t UNION SELECT id FROM u FOR UPDATE", "in a UNION, INTERSECT or EXCEPT"),
        ("(SELECT id FROM t FOR UPDATE) UNION (SELECT id FROM u)", "in a UNION, INTERSECT or EXCEPT"),
        ("SELECT a.id FROM t a JOIN (SELECT k, COUNT(*) AS c FROM u GROUP BY k) s ON s.k = a.id "
         "FOR UPDATE", "a UNION or an outer join (s)"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id FOR UPDATE",
         "nullable side of an outer join (b)"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id FOR UPDATE OF b",
         "nullable side of an outer join (b)"),
        ("SELECT a.id FROM t a RIGHT JOIN u b ON b.k = a.id FOR UPDATE",
         "nullable side of an outer join (a)"),
        # A parenthesized join's own outer join (c is on its nullable side).
        ("SELECT a.id FROM t a JOIN (u b LEFT JOIN v c ON c.k = b.id) ON b.id = a.id FOR UPDATE",
         "nullable side of an outer join (c)"),
        # A lock without an OF list is pushed down into s, and reaches c.
        ("SELECT a.id FROM t a JOIN (SELECT b.id FROM u b LEFT JOIN v c ON c.k = b.id) s "
         "ON s.id = a.id FOR UPDATE", "a UNION or an outer join (s)"),
        # A LATERAL derived table is locked as any other.
        ("SELECT * FROM t JOIN LATERAL (SELECT k, COUNT(*) FROM u WHERE u.k = t.id GROUP BY k) s "
         "ON TRUE FOR UPDATE", "a UNION or an outer join (s)"),
        # A WHERE that does not need b's row (IS NULL, COALESCE, an OR with another table's
        # test) leaves the join outer.
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x IS NULL FOR UPDATE",
         "nullable side of an outer join (b)"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE COALESCE(b.x, 0) = 1 FOR UPDATE",
         "nullable side of an outer join (b)"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x = 1 OR a.x = 1 FOR UPDATE",
         "nullable side of an outer join (b)"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x <=> 1 FOR UPDATE",
         "nullable side of an outer join (b)"),
        # The WHERE needs b's row, not c's.
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id LEFT JOIN v c ON c.k = b.id "
         "WHERE b.x = 1 FOR UPDATE", "nullable side of an outer join (c)"),
    ],
)
def test_mysql_lock_refused_as_written(sql: str, says: str) -> None:
    """MySQL takes each of these; PostgreSQL's locking rules, and so Aurora DSQL, refuse them
    (0A000, live-probed). The note said the query runs."""
    result = _convert_as("mysql", sql)
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_REFUSED
    assert warning.classification is Classification.MANUAL
    assert "refused as written" in warning.message
    assert says in warning.message
    # Not the "runs with any WHERE clause and across joins" of a lock that runs.
    assert "across joins" not in warning.message
    assert "40001" in warning.message


def test_mysql_lock_refusal_names_the_rewrite() -> None:
    derived = _convert_as(
        "mysql",
        "SELECT a.id FROM t a JOIN (SELECT k, COUNT(*) AS c FROM u GROUP BY k) s ON s.k = a.id "
        "FOR UPDATE",
    )
    assert "write FOR UPDATE OF and name the tables whose rows the transaction relies on (a)" in (
        _lock_warnings(derived)[0].message
    )
    outer = _convert_as("mysql", "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id FOR UPDATE")
    assert "write FOR UPDATE OF a, and if the transaction relies on the joined rows of b" in (
        _lock_warnings(outer)[0].message
    )
    # The SQL is left as written.
    assert outer.converted_sql == (
        "SELECT a.id FROM t AS a LEFT JOIN u AS b ON b.k = a.id FOR UPDATE"
    )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, (SELECT MAX(x) FROM u) AS m FROM t WHERE id = 1 FOR UPDATE",
        "SELECT a.id FROM t a JOIN (SELECT k, COUNT(*) AS c FROM u GROUP BY k) s ON s.k = a.id "
        "FOR UPDATE OF a",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id FOR UPDATE OF a",
        "SELECT id FROM t WHERE status = 'open' LIMIT 10 FOR UPDATE",
        "SELECT * FROM (SELECT id FROM t WHERE id = 1 FOR UPDATE) s",
        "SELECT COUNT(*) FROM (SELECT id FROM t WHERE status = 'open' FOR UPDATE) s",
        "SELECT a.id FROM t a JOIN (u b LEFT JOIN v c ON c.k = b.id) ON b.id = a.id "
        "FOR UPDATE OF a, b",
        "SELECT * FROM t JOIN LATERAL (SELECT k, COUNT(*) FROM u WHERE u.k = t.id GROUP BY k) s "
        "ON TRUE FOR UPDATE OF t",
        "SELECT * FROM t JOIN LATERAL (SELECT k FROM u WHERE u.k = t.id) s ON TRUE FOR UPDATE",
        # An outer join PostgreSQL plans as an inner one: a condition above it needs the
        # nullable side's row (reduce_outer_joins runs before the lock is checked).
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x = 1 FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x IS NOT NULL FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x IN (1, 2) AND a.x > 0 "
        "FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE b.x = 1 OR b.k = 2 FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE NOT (b.x = 1) FOR UPDATE",
        "SELECT a.id FROM t a RIGHT JOIN u b ON b.k = a.id WHERE a.x > 1 FOR UPDATE",
        "SELECT a.id FROM t a FULL JOIN u b ON b.k = a.id WHERE a.x > 1 AND b.x > 1 FOR UPDATE",
        # c's row is needed, so is b's (c's inner join needs it in its ON).
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id LEFT JOIN v c ON c.k = b.id "
        "WHERE c.x = 1 FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id JOIN v c ON c.k = b.id FOR UPDATE",
        "SELECT a.id FROM t a JOIN (SELECT b.id FROM u b LEFT JOIN v c ON c.k = b.id "
        "WHERE c.x = 1) s ON s.id = a.id FOR UPDATE",
    ],
)
def test_mysql_lock_not_refused(sql: str) -> None:
    """What PostgreSQL accepts (live-probed, and the outer-join, parenthesized-join and LATERAL
    shapes checked on PostgreSQL 16, whose locking rules Aurora DSQL follows): an aggregate in
    a nested query, an OF list that leaves out the derived table or the nullable side, a
    LIMIT, a lock inside a subquery, an outer join a condition above it makes inner."""
    (warning,) = _lock_warnings(_convert_as("mysql", sql))
    assert warning.code == CODE_ROW_LOCK_OCC


def _suggested_of(message: str) -> str:
    """The OF list a ROW_LOCK_REFUSED note tells the user to write."""
    import re

    found = re.search(r"relies on \(([^)]*)\)", message) or re.search(
        r"write FOR UPDATE OF (.+?), and if", message
    )
    assert found, message
    return found.group(1)


@pytest.mark.parametrize("of", ["", " OF a, b", " OF a, s"])
def test_mysql_lock_refusal_suggests_an_of_list_that_runs(of: str) -> None:
    """A derived table that aggregates (s) and an outer join (b) in one query: each refusal
    suggested an OF list the other refuses (OF a, b, then OF a, s), sending the user back and
    forth. The OF list it suggests now runs (on PostgreSQL 16 too)."""
    base = (
        "SELECT a.id FROM t a JOIN (SELECT k, COUNT(*) AS c FROM u GROUP BY k) s ON s.k = a.id "
        "LEFT JOIN v b ON b.id = a.id FOR UPDATE"
    )
    (warning,) = _lock_warnings(_convert_as("mysql", base + of))
    assert warning.code == CODE_ROW_LOCK_REFUSED
    suggested = _suggested_of(warning.message)
    assert suggested == "a", warning.message
    (after,) = _lock_warnings(_convert_as("mysql", f"{base} OF {suggested}"))
    assert after.code == CODE_ROW_LOCK_OCC, after.message
    if not of:
        # b is left out of the OF list for being on the nullable side, and the note says so.
        assert "joined rows of b, which are on the nullable side of an outer join" in (
            warning.message
        )


# v0.1.593 final review: shapes the refusal check missed or got wrong. Each FAILS WITHOUT
# THE FIX (the note said the query runs, or named an OF list PostgreSQL refuses).


@pytest.mark.parametrize(
    "sql, says, of",
    [
        # A join group inside another pair of parentheses, or alone in double ones.
        ("SELECT a.id FROM ((t a JOIN u b ON b.x = a.id) LEFT JOIN v c ON c.y = b.id) "
         "FOR UPDATE", "nullable side of an outer join (c)", "a, b"),
        ("SELECT a.id FROM ((t a LEFT JOIN v c ON c.y = a.id)) FOR UPDATE",
         "nullable side of an outer join (c)", "a"),
        ("SELECT a.id FROM w JOIN ((t a JOIN u b ON b.x = a.id) LEFT JOIN v c ON c.y = b.id) "
         "ON w.k = a.id FOR UPDATE", "nullable side of an outer join (c)", "w, a, b"),
        # A derived table inside a join group: the lock is pushed down into it too.
        ("SELECT a.id FROM (t a JOIN (SELECT k, COUNT(*) n FROM u GROUP BY k) s ON s.k = a.id) "
         "FOR UPDATE", "a UNION or an outer join (s)", "a"),
        ("SELECT a.id FROM w JOIN (t a JOIN (SELECT k, COUNT(*) n FROM u GROUP BY k) s "
         "ON s.k = a.id) ON w.k = a.id FOR UPDATE", "a UNION or an outer join (s)", "w, a"),
        ("SELECT a.id FROM t a JOIN (u b JOIN (SELECT k, COUNT(*) n FROM v GROUP BY k) s "
         "ON s.k = b.id) ON b.y = a.id FOR UPDATE", "a UNION or an outer join (s)", "a, b"),
        # NOT of an AND is an OR of NOTs (PostgreSQL pushes the NOT down before it judges
        # the join), which does not need b's row.
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (b.y = 1 AND a.z = 2) "
         "FOR UPDATE", "nullable side of an outer join (b)", "a"),
        ("SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (a.y BETWEEN b.lo AND 2) "
         "FOR UPDATE", "nullable side of an outer join (b)", "a"),
    ],
)
def test_mysql_lock_refused_in_a_nested_shape(sql: str, says: str, of: str) -> None:
    (warning,) = _lock_warnings(_convert_as("mysql", sql))
    assert warning.code == CODE_ROW_LOCK_REFUSED, warning.message
    assert warning.classification is Classification.MANUAL
    assert says in warning.message, warning.message
    assert _suggested_of(warning.message) == of, warning.message


@pytest.mark.parametrize(
    "sql",
    [
        # NOT of an OR is an AND of NOTs, which needs b's row; so do NOT (b.y IS NULL),
        # a double NOT, and a NOT BETWEEN on b's column.
        "SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (b.y = 1 OR a.z = 2) "
        "FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (b.y IS NULL) FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (NOT (b.y = 1)) FOR UPDATE",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.x = a.id WHERE NOT (b.y BETWEEN 1 AND 2) "
        "FOR UPDATE",
        # A CTE is not locked by a lock without an OF list, so one on the nullable side
        # takes no lock there.
        "WITH c AS (SELECT id FROM t) SELECT w.id FROM w LEFT JOIN c ON c.id = w.id FOR UPDATE",
    ],
)
def test_mysql_lock_not_refused_in_a_nested_shape(sql: str) -> None:
    (warning,) = _lock_warnings(_convert_as("mysql", sql))
    assert warning.code == CODE_ROW_LOCK_OCC, warning.message


@pytest.mark.parametrize(
    "sql",
    [
        "WITH c AS (SELECT id FROM t) SELECT c.id FROM c LEFT JOIN u ON u.x = c.id FOR UPDATE",
        "WITH c AS (SELECT id FROM t) SELECT c.id FROM c JOIN (SELECT k, COUNT(*) n FROM u "
        "GROUP BY k) s ON s.k = c.id FOR UPDATE",
    ],
)
def test_mysql_lock_refusal_never_names_a_cte_in_the_of_list(sql: str) -> None:
    """PostgreSQL refuses an OF list that names a WITH query, so a query whose only other
    table is one is told to select its rows in a separate query."""
    (warning,) = _lock_warnings(_convert_as("mysql", sql))
    assert warning.code == CODE_ROW_LOCK_REFUSED
    assert "OF c" not in warning.message, warning.message
    assert "select the rows the transaction relies on FOR UPDATE in a separate query" in (
        warning.message
    ), warning.message


def test_mysql_lock_refusal_names_the_base_table_beside_a_cte() -> None:
    (warning,) = _lock_warnings(_convert_as(
        "mysql",
        "WITH c AS (SELECT id FROM t) SELECT w.id FROM w JOIN c ON c.id = w.id "
        "LEFT JOIN u ON u.x = w.id FOR UPDATE",
    ))
    assert warning.code == CODE_ROW_LOCK_REFUSED
    assert _suggested_of(warning.message) == "w", warning.message


# v0.1.594: a WHERE (or an inner join's ON) that needs the nullable side's row through
# arithmetic or a strict function makes the outer join inner, as it does on PostgreSQL and
# Aurora DSQL (live probe 2026-12-19, find_nonnullable_rels). It was noted ROW_LOCK_REFUSED
# (v0.1.593's known issue). The fragment pins what the converted tree is rendered as -- the
# strictness is judged on that tree, so a rendering change must be checked against it.

_OUTER_LOCK = "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE {} FOR UPDATE"


@pytest.mark.parametrize(
    "where, fragment",
    [
        ("b.x + 1 = 2", "b.x + 1 = 2"),
        ("b.x - 1 = 0", "b.x - 1 = 0"),
        ("b.x * 2 > 1", "b.x * 2 > 1"),
        ("-b.x < 0", "-b.x < 0"),
        ("ABS(b.x) = 1", "ABS(b.x)"),
        ("LOWER(b.s) = 'a'", "LOWER(b.s)"),
        ("UPPER(b.s) = 'A'", "UPPER(b.s)"),
        ("LENGTH(b.s) > 0", "OCTET_LENGTH(b.s || '')"),
        ("CHAR_LENGTH(b.s) > 0", "LENGTH(b.s || '')"),
        ("SUBSTR(b.s, 1, 1) = 'A'", "SUBSTRING(b.s || '' FROM 1 FOR 1)"),
        ("YEAR(b.d) = 2026", "EXTRACT(YEAR FROM CAST(b.d AS DATE))"),
        ("DATE(b.d) = '2026-01-01'", "CAST(b.d AS DATE)"),
        ("ROUND(b.x, 1) = 1", "ROUND(CAST(b.x AS DECIMAL), 1)"),
        ("MOD(b.x, 2) = 1", "b.x % 2"),
        ("b.x / 2 = 1", "CAST(b.x AS DOUBLE PRECISION) / NULLIF(2, 0)"),
        ("CONCAT(b.s, 'x') = 'Ax'", "b.s || 'x' = 'Ax'"),
        ("(b.x = 1) IS TRUE", "(b.x = 1) IS TRUE"),
        ("b.flag IS FALSE", "b.flag IS FALSE"),
        ("b.x + 1 IN (2, 3)", "b.x + 1 IN (2, 3)"),
        ("b.x + 1 = 2 OR b.x = 5", "b.x + 1 = 2 OR b.x = 5"),
        ("a.x + b.x = 3", "a.x + b.x = 3"),
        ("NOT (b.x + 1 = 2)", "NOT (b.x + 1 = 2)"),
        ("b.x + 1 IS NOT NULL", "b.x + 1 IS NULL"),
        # ANY (SELECT ...) is IN (SELECT ...) (live: both ran).
        ("b.x = ANY (SELECT x FROM v)", "b.x = ANY (SELECT x FROM v)"),
        ("b.x + 1 IN (SELECT x FROM v)", "b.x + 1 IN (SELECT x FROM v)"),
        # Controls, noted ROW_LOCK_OCC before too.
        ("b.x = 1", "b.x = 1"),
        ("b.x IN (1, 2)", "b.x IN (1, 2)"),
        # NOT b.x BETWEEN NULL AND 2 is b.x < NULL OR b.x > 2: PostgreSQL treats the NULL arm
        # of a WHERE's OR as FALSE and drops it, leaving b.x > 2 (live, 2026-12-20: ran).
        ("b.x NOT BETWEEN NULL AND 2", "NOT b.x BETWEEN NULL AND 2"),
        ("b.x IN (a.y, NULL)", "b.x IN (a.y, NULL)"),
        ("b.x IN (NULL) OR b.x = 2", "b.x IN (NULL) OR b.x = 2"),
        ("(b.x = 1 AND NULL) OR b.y = 2", "(b.x = 1 AND NULL) OR b.y = 2"),
        ("b.x = 1 OR NULL", "b.x = 1 OR NULL"),
        ("b.x = NULLIF(b.y, NULL)", "b.x = NULLIF(b.y, NULL)"),
        # Final review follow-up. MySQL's DIV, and its / over two literals, are written with
        # PostgreSQL's strict div(); a NULLIF(divisor, 0) divisor counts for no table, but
        # the dividend does. The two DIV rows were noted ROW_LOCK_REFUSED.
        ("b.x DIV 2 = 1", "DIV(b.x, 2) = 1"),
        ("b.x DIV a.y = 1", "DIV(b.x, NULLIF(a.y, 0)) = 1"),
        ("b.x = 10 / 4", "b.x = DIV(CAST(10 AS DECIMAL) * 1000000000, NULLIF(4, 0))"),
        # An IN list with more than one item that holds no column is x = ANY (ARRAY[...]),
        # strict on x even when an item is NULL; NOT IN with a column item is an AND of
        # x <> item, which the non-NULL arm keeps strict at the top level.
        ("b.x IN (NULL, NULL)", "b.x IN (NULL, NULL)"),
        ("b.x IN (1, NULL)", "b.x IN (1, NULL)"),
        ("NOT b.x IN (NULL, NULL)", "NOT b.x IN (NULL, NULL)"),
        ("b.x IN (1)", "b.x IN (1)"),
    ],
)
def test_mysql_lock_not_refused_through_a_strict_expression(where: str, fragment: str) -> None:
    result = _convert_as("mysql", _OUTER_LOCK.format(where))
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC, warning.message
    assert fragment in result.converted_sql, result.converted_sql


def test_mysql_lock_not_refused_when_an_inner_join_on_needs_the_row_through_arithmetic() -> None:
    result = _convert_as(
        "mysql",
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id JOIN v c ON c.k = b.x + 1 FOR UPDATE",
    )
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC, warning.message


@pytest.mark.parametrize(
    "sql",
    [
        *(_OUTER_LOCK.format(where) for where in (
            # Not strict: each can be non-NULL, or true, over a NULL (live: 0A000).
            "COALESCE(b.x, 0) = 1",
            "IFNULL(b.x, 0) = 1",
            "NULLIF(b.x, 0) = 1",
            "CASE WHEN b.x = 1 THEN TRUE ELSE FALSE END",
            "IF(b.x = 1, 1, 0) = 1",
            "b.x <=> 1",
            "NOT (b.x <=> 0)",
            "GREATEST(b.x, 0) = 1",
            "LEAST(b.x, 0) = 1",
            "CONCAT_WS(',', b.s) = 'a'",
            "b.x + 1 IS NULL",
            "b.x IS NOT TRUE",
            "b.flag IS NOT FALSE",
            "NOT ((b.x = 1) IS TRUE)",
            "b.x + 1 = 2 OR a.x = 2",
            # ALL (SELECT ...) is true for a NULL when the subquery returns no row (live:
            # 0A000), in a value too; NOT ... = ANY (SELECT ...) is NOT ... IN (SELECT ...).
            "b.x = ALL (SELECT x FROM v)",
            "b.x <> ALL (SELECT x FROM v)",
            "(b.x = ALL (SELECT x FROM v)) IS TRUE",
            "NOT (b.x = ANY (SELECT x FROM v))",
            # MySQL's NULL-on-zero division and modulo: the divisor is written
            # NULLIF(b.x, 0), which PostgreSQL does not count (live: NULLIF is 0A000).
            "2 / b.x = 1",
            "2 % b.x = 1",
            # PostgreSQL folds a strict value over a NULL constant to NULL before it looks
            # at the joins, so it needs no row of b (a division or modulo by 0 is written
            # NULLIF(0, 0), which folds to NULL). Each was noted ROW_LOCK_OCC.
            "b.x = NULL",
            "NOT (b.x = NULL)",
            "b.x + NULL = 1",
            "b.x + CAST(NULL AS SIGNED) = 1",
            "CONCAT(b.s, NULL) = 'A'",
            "b.x / 0 = 1",
            "MOD(b.x, 0) = 1",
            "b.x % 0 = 1",
            # PostgreSQL treats a NULL in a WHERE's AND / OR tree as FALSE (canonicalize_qual):
            # an AND with a NULL arm is FALSE, a constant that needs no row (live,
            # 2026-12-20: 0A000). b.x BETWEEN NULL AND 2 is b.x >= NULL AND b.x <= 2;
            # NOT IN (a.y, NULL) is b.x <> a.y AND b.x <> NULL; NULLIF(NULL, y) is NULL.
            "b.x BETWEEN NULL AND 2",
            "b.x BETWEEN NULL AND NULL",
            "b.x NOT IN (a.y, NULL)",
            "b.x = NULLIF(NULL, a.y)",
            "b.x = 1 AND FALSE",
            "b.x = 1 AND (b.y = NULL AND a.y = 2)",
            # Final review follow-up, the same fold: MySQL's division by 0 over two literals
            # is written DIV(x, NULLIF(0, 0)), its DIV and modulo by NULL NULLIF(NULL, 0),
            # and an IN list with one item that holds no column is a comparison with it
            # (x IN (NULL) is x = NULL; PostgreSQL's transformAExprIn). Each was noted
            # ROW_LOCK_OCC.
            "b.x = 10 / 0",
            "b.x = 0 / 0",
            "b.x + 10 / 0 = 1",
            "b.x = 10 DIV 0",
            "b.x = 10 DIV NULL",
            "b.x = 1 % NULL",
            "b.x = NULLIF(NULL, 0)",
            "b.x IN (NULL)",
            "b.x NOT IN (NULL)",
            "NOT (b.x IN (NULL))",
            "b.x IN (NULL) AND a.y = 1",
            "b.x IN (10 / 0)",
            # Control: the divisor is written NULLIF(b.x, 0), which counts for no table.
            "a.y DIV b.x = 1",
            # (b.x = 1) IS NOT TRUE, written NOT (b.x = 1) IS TRUE: true for the NULL row.
            "b.x = 1 IS NOT TRUE",
            # (TRIM, REGEXP, DATE_ADD and a correlated EXISTS make the join inner since
            # v0.1.597: tests/test_v597_row_lock_exists_and_regexp_like.py.)
        )),
        # The outer join's own ON never makes it inner (live: 0A000).
        "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id AND b.x + 1 = 2 FOR UPDATE",
    ],
)
def test_mysql_lock_still_refused_through_a_non_strict_expression(sql: str) -> None:
    (warning,) = _lock_warnings(_convert_as("mysql", sql))
    assert warning.code == CODE_ROW_LOCK_REFUSED, warning.message
    assert "nullable side of an outer join (b)" in warning.message, warning.message


# MySQL and PostgreSQL read x = y IS NULL as (x = y) IS NULL, and so does the converter's
# parser (v0.1.595; sqlglot reads x = (y IS NULL)): a NullTest or BooleanTest over the
# comparison, which leaves the join outer unless it is IS TRUE, IS FALSE or IS NOT NULL. The
# fragment pins the parentheses that reading is written with.
# FAILS WITHOUT THE FIX: before v0.1.594 each REFUSED row was noted ROW_LOCK_OCC; before
# v0.1.595 no fragment had the parentheses, and b.x = 1 IS NOT NULL was ROW_LOCK_REFUSED.


@pytest.mark.parametrize(
    "where, fragment, code",
    [
        ("b.x + 1 = 2 IS NULL", "WHERE (b.x + 1 = 2) IS NULL FOR", CODE_ROW_LOCK_REFUSED),
        ("b.x = 1 IS NULL", "WHERE (b.x = 1) IS NULL FOR", CODE_ROW_LOCK_REFUSED),
        ("LOWER(b.s) = 'a' IS NULL", "WHERE (LOWER(b.s) = 'a') IS NULL", CODE_ROW_LOCK_REFUSED),
        ("CONCAT(b.s, 'x') = 'Ax' IS NULL", "(b.s || 'x' = 'Ax') IS NULL", CODE_ROW_LOCK_REFUSED),
        ("b.x + 1 > 2 IS UNKNOWN", "WHERE (b.x + 1 > 2) IS NULL", CODE_ROW_LOCK_REFUSED),
        ("NOT (b.x + 1 = 2 IS TRUE)", "NOT ((b.x + 1 = 2) IS TRUE)", CODE_ROW_LOCK_REFUSED),
        ("NOT (ABS(b.x) > 2 IS TRUE)", "NOT ((ABS(b.x) > 2) IS TRUE)", CODE_ROW_LOCK_REFUSED),
        ("NOT (b.x + 1 = 2 IS FALSE)", "NOT ((b.x + 1 = 2) IS FALSE)", CODE_ROW_LOCK_REFUSED),
        # The ALL / ANY (SELECT ...) under the IS test counts for no table.
        (
            "b.x + 1 = ALL (SELECT x FROM v) IS TRUE",
            "WHERE (b.x + 1 = ALL (SELECT x FROM v)) IS TRUE",
            CODE_ROW_LOCK_REFUSED,
        ),
        (
            "b.x = ALL (SELECT x FROM v) IS TRUE",
            "WHERE (b.x = ALL (SELECT x FROM v)) IS TRUE",
            CODE_ROW_LOCK_REFUSED,
        ),
        (
            "b.x + 1 = ANY (SELECT x FROM v) IS TRUE",
            "WHERE (b.x + 1 = ANY (SELECT x FROM v)) IS TRUE",
            CODE_ROW_LOCK_REFUSED,
        ),
        (
            "b.x = ANY (SELECT x FROM v) IS TRUE",
            "WHERE (b.x = ANY (SELECT x FROM v)) IS TRUE",
            CODE_ROW_LOCK_REFUSED,
        ),
        # Inside a value: an IS test is not strict.
        ("(b.x = 1 IS NULL) IS TRUE", "((b.x = 1) IS NULL) IS TRUE", CODE_ROW_LOCK_REFUSED),
        ("b.x = b.y IS NULL = 1", "CAST((b.x = b.y) IS NULL AS INT) = 1", CODE_ROW_LOCK_REFUSED),
        # Controls: (cmp) IS TRUE / IS FALSE is false for the NULL row, so the join is inner.
        ("b.x + 1 = 2 IS FALSE", "WHERE (b.x + 1 = 2) IS FALSE FOR", CODE_ROW_LOCK_OCC),
        ("b.x + 1 = 2 IS TRUE", "WHERE (b.x + 1 = 2) IS TRUE FOR", CODE_ROW_LOCK_OCC),
        # NOT ((b.x = 1) IS NULL) is (b.x = 1) IS NOT NULL.
        ("NOT (b.x = 1 IS NULL)", "WHERE NOT ((b.x = 1) IS NULL) FOR", CODE_ROW_LOCK_OCC),
        # b.x = 1 IS NOT NULL / IS NOT FALSE, and with Evaluation's types:
        # tests/test_v595_qc_expressions.py.
    ],
)
def test_mysql_lock_reads_a_comparison_before_is_as_postgresql_does(
    where: str, fragment: str, code: str
) -> None:
    result = _convert_as("mysql", _OUTER_LOCK.format(where))
    (warning,) = _lock_warnings(result)
    assert warning.code == code, warning.message
    assert fragment in result.converted_sql, result.converted_sql


def test_mysql_lock_not_refused_through_arithmetic_on_a_reserved_alias() -> None:
    """The reserved-name quoting runs before the lock check: the quoted qualifier still names
    the nullable side."""
    result = _convert_as(
        "mysql",
        "SELECT a.id FROM t a LEFT JOIN u AS end ON end.k = a.id WHERE end.x + 1 = 2 FOR UPDATE",
    )
    (warning,) = _lock_warnings(result)
    assert warning.code == CODE_ROW_LOCK_OCC, warning.message
    assert '"end".x + 1 = 2' in result.converted_sql, result.converted_sql


def test_strict_value_rels_reads_the_converted_tree() -> None:
    """The cases the converted tree holds but a query rarely shows: CONCAT_WS (a subclass of
    CONCAT) is not strict even when it does not coalesce, a coalescing CONCAT is not either,
    and ALL is never strict."""
    from sqlglot import exp

    from dsql_migrator.core.mysql_view_sql import _strict_value_rels

    column = exp.column("s", table="B")
    comma = exp.Literal.string(",")
    assert _strict_value_rels(column) == {"b"}
    assert _strict_value_rels(exp.Concat(expressions=[column, comma], coalesce=False)) == {"b"}
    assert _strict_value_rels(exp.Concat(expressions=[column, comma], coalesce=True)) == set()
    assert _strict_value_rels(exp.ConcatWs(expressions=[comma, column], coalesce=False)) == set()
    assert _strict_value_rels(exp.All(this=column)) == set()
    assert _strict_value_rels(exp.Anonymous(this="octet_length", expressions=[column])) == {"b"}
    assert _strict_value_rels(exp.Anonymous(this="md5", expressions=[column])) == set()
    # A division that is not MySQL's NULL-on-zero one counts its divisor.
    assert _strict_value_rels(exp.Div(this=exp.Literal.number(2), expression=column)) == {"b"}
    assert _strict_value_rels(
        exp.Div(this=exp.Literal.number(2), expression=column, safe=True)
    ) == set()
    # A NULL constant makes a strict value NULL whatever its column is: PostgreSQL folds it.
    zero, two = exp.Literal.number(0), exp.Literal.number(2)
    assert _strict_value_rels(exp.Add(this=column, expression=exp.Null())) == set()
    assert _strict_value_rels(exp.Div(this=column, expression=zero, safe=True)) == set()
    assert _strict_value_rels(exp.Div(this=column, expression=two, safe=True)) == {"b"}
    assert _strict_value_rels(
        exp.Mod(this=column, expression=exp.Nullif(this=zero, expression=zero.copy()))
    ) == set()
    assert _strict_value_rels(
        exp.Mod(this=column, expression=exp.Nullif(this=two, expression=zero.copy()))
    ) == {"b"}


# v0.1.593 final review: the locks Aurora DSQL does not have at all. FAILS WITHOUT THE FIX:
# LOCK TABLES, UNLOCK TABLES, a PostgreSQL cursor and an advisory-lock call converted AUTO,
# PostgreSQL's ``LOCK t`` was written as the query ``LOCK AS t``, and LOCK TABLE t READ,
# LOCK TABLE ... IN ... MODE and a MySQL cursor were a parse error.


@pytest.mark.parametrize(
    "source, sql",
    [
        ("mysql", "LOCK TABLES t WRITE"),
        ("mysql", "LOCK TABLE t READ"),
        ("mysql", "lock tables t read, u write"),
        ("postgres", "LOCK t"),
        ("postgres", "LOCK TABLE t"),
        ("postgres", "LOCK TABLE ONLY t IN ACCESS EXCLUSIVE MODE NOWAIT"),
    ],
)
def test_a_table_lock_gets_the_table_lock_note(source: str, sql: str) -> None:
    from dsql_migrator.core.query_converter import CODE_TABLE_LOCK

    result = _convert_as(source, sql)
    assert result.classification is Classification.MANUAL
    (warning,) = result.warnings
    assert warning.code == CODE_TABLE_LOCK
    assert warning.classification is Classification.MANUAL
    assert "Aurora DSQL has no table locks and no LOCK statement" in warning.message
    assert "select those rows FOR UPDATE" in warning.message
    assert "40001" in warning.message
    # Kept as written, never re-rendered as another statement.
    assert result.converted_sql is not None
    assert result.converted_sql.upper() == sql.upper(), result.converted_sql
    assert " AS " not in result.converted_sql


@pytest.mark.parametrize("sql", ["UNLOCK TABLES", "UNLOCK TABLE"])
def test_unlock_tables_gets_its_own_note(sql: str) -> None:
    from dsql_migrator.core.query_converter import CODE_TABLE_LOCK

    result = _convert_as("mysql", sql)
    (warning,) = result.warnings
    assert warning.code == CODE_TABLE_LOCK
    assert warning.classification is Classification.MANUAL
    assert "UNLOCK TABLES has nothing to release" in warning.message
    assert result.converted_sql == sql


def test_a_block_with_table_locks_gets_each_note_once() -> None:
    from dsql_migrator.core.query_converter import CODE_TABLE_LOCK

    result = _convert_as(
        "mysql", "BEGIN; LOCK TABLES t WRITE; UPDATE t SET x = 1; LOCK TABLES u WRITE; "
        "UNLOCK TABLES; COMMIT"
    )
    assert result.classification is Classification.MANUAL
    assert [w.code for w in result.warnings] == [CODE_TABLE_LOCK, CODE_TABLE_LOCK]
    assert "LOCK TABLES t WRITE; UPDATE t SET x = 1; LOCK TABLES u WRITE;" in (
        result.converted_sql
    ), result.converted_sql


@pytest.mark.parametrize(
    "sql, calls",
    [
        ("SELECT pg_advisory_xact_lock(1)", "the call to pg_advisory_xact_lock() fails"),
        ("SELECT pg_try_advisory_lock(1), pg_advisory_unlock(1)",
         "the calls to pg_try_advisory_lock(), pg_advisory_unlock() fail"),
    ],
)
def test_an_advisory_lock_call_gets_the_advisory_lock_note(sql: str, calls: str) -> None:
    from dsql_migrator.core.query_converter import CODE_ADVISORY_LOCK

    result = _convert_as("postgres", sql)
    assert result.classification is Classification.MANUAL
    (warning,) = result.warnings
    assert warning.code == CODE_ADVISORY_LOCK
    assert warning.classification is Classification.MANUAL
    assert f"Aurora DSQL has no advisory locks, so {calls} there" in warning.message
    assert "guard row FOR UPDATE" in warning.message


@pytest.mark.parametrize(
    "source, sql",
    [
        ("postgres", "DECLARE c CURSOR FOR SELECT id FROM t FOR SHARE"),
        ("mysql", "DECLARE c CURSOR FOR SELECT id FROM t"),
    ],
)
def test_a_cursor_gets_the_declare_cursor_note(source: str, sql: str) -> None:
    from dsql_migrator.core.query_converter import CODE_DECLARE_CURSOR

    result = _convert_as(source, sql)
    assert result.classification is Classification.MANUAL
    (warning,) = result.warnings
    assert warning.code == CODE_DECLARE_CURSOR
    assert "does not support server-side cursors" in warning.message
    assert result.converted_sql == sql


@pytest.mark.parametrize(
    "source, sql",
    [
        ("mysql", "SELECT `lock` FROM t"),
        ("postgres", "SELECT lock FROM t"),
        ("postgres", "SELECT unlock, declare_cursor FROM t"),
    ],
)
def test_a_column_named_lock_is_read_as_before(source: str, sql: str) -> None:
    result = _convert_as(source, sql)
    assert result.classification is Classification.AUTO, result.warnings
    assert result.warnings == []


def test_a_mysql_variable_declare_is_not_called_a_cursor() -> None:
    result = _convert_as("mysql", "DECLARE x INT DEFAULT 0")
    assert [w.code for w in result.warnings] == [CODE_PARSE_ERROR]


def test_pg_source_lock_is_not_refusal_checked() -> None:
    """A PostgreSQL-source query already obeys PostgreSQL's locking rules."""
    result = _convert_as("postgres", "SELECT count(*) FROM t FOR UPDATE")
    assert [w.code for w in result.warnings] == [CODE_ROW_LOCK_OCC]


def test_each_lock_clause_gets_its_own_note() -> None:
    result = _convert_as(
        "postgres", "SELECT * FROM t JOIN u ON u.id = t.id FOR UPDATE OF t FOR SHARE OF u"
    )
    assert result.converted_sql.endswith("FOR UPDATE OF t FOR UPDATE OF u")
    assert [w.code for w in _lock_warnings(result)] == [CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REWRITTEN]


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
    assert result.converted_sql == (sql if source == "postgres" else "SAVEPOINT sp1")
    assert source == "mysql" or rendered(sql) == "SAVEPOINT sp1"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.statement_kind is StatementKind.OTHER


@pytest.mark.parametrize("source", ["mysql", "postgres"])
@pytest.mark.parametrize("sql", ["RELEASE SAVEPOINT sp1", "RELEASE sp1", "release savepoint sp1"])
def test_release_savepoint_passes_through(source: str, sql: str) -> None:
    # RELEASE SAVEPOINT sp1 did not parse at all, and RELEASE sp1 became RELEASE AS sp1.
    # PostgreSQL's RELEASE sp1 is written with the SAVEPOINT too; its full form is left alone.
    result = _convert_as(source, sql)
    unchanged = source == "postgres" and "savepoint" in sql.lower()
    assert result.converted_sql == (sql if unchanged else "RELEASE SAVEPOINT sp1")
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
    assert result.converted_sql == (sql if source == "postgres" else "ROLLBACK TO sp1")
    assert source == "mysql" or rendered(sql) == "ROLLBACK TO sp1"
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
    sql = "/* step 2 */ SAVEPOINT sp1 -- before the batch"
    converted = "/* step 2 */ /* before the batch */ SAVEPOINT sp1"
    assert _convert_as(source, sql).converted_sql == (sql if source == "postgres" else converted)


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


# A savepoint named savepoint: the word is the optional SAVEPOINT keyword only when a name
# follows it. MySQL's grammar has no RELEASE without SAVEPOINT, so the RELEASE rows are
# PostgreSQL's (RELEASE ColId); the MySQL rows are forms MySQL accepts.


@pytest.mark.parametrize("sql", ["RELEASE savepoint", "release savepoint;"])
def test_pg_release_of_a_savepoint_named_savepoint(sql: str) -> None:
    # It became RELEASE AS savepoint (a column alias), AUTO: a syntax error on Aurora DSQL.
    result = _convert_as("postgres", sql)
    assert result.converted_sql == "RELEASE SAVEPOINT savepoint"
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("postgres", "ROLLBACK TO savepoint"),
        ("postgres", "ROLLBACK WORK TO savepoint"),
        ("postgres", "ROLLBACK TRANSACTION TO savepoint;"),
        ("mysql", "ROLLBACK TO savepoint"),
    ],
)
def test_rollback_to_a_savepoint_named_savepoint_keeps_its_name(source: str, sql: str) -> None:
    # It became a plain ROLLBACK, AUTO: the whole transaction rolled back instead of
    # returning to the savepoint. sqlglot read the name as the optional SAVEPOINT keyword.
    result = _convert_as(source, sql)
    assert result.converted_sql == (sql if source == "postgres" else "ROLLBACK TO savepoint")
    assert source == "mysql" or rendered(sql) == "ROLLBACK TO savepoint"
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("source", "sql"), [("postgres", 'ROLLBACK TO "savepoint"'), ("mysql", "ROLLBACK TO `savepoint`")]
)
def test_rollback_to_a_quoted_savepoint_named_savepoint_keeps_its_name(source: str, sql: str) -> None:
    # The keyword match ignores quoting, so the quoted name was lost the same way.
    result = _convert_as(source, sql)
    assert result.converted_sql == 'ROLLBACK TO "savepoint"'
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_pg_release_savepoint_alone_names_the_savepoint() -> None:
    # PostgreSQL reads RELEASE SAVEPOINT / ROLLBACK TO SAVEPOINT with nothing after the
    # word as the savepoint named savepoint (an unquoted name it folds).
    result = _convert_as("postgres", "RELEASE SAVEPOINT")
    assert result.converted_sql == "RELEASE SAVEPOINT SAVEPOINT"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    result = _convert_as("postgres", "ROLLBACK TO SAVEPOINT")
    assert result.converted_sql == "ROLLBACK TO SAVEPOINT"
    assert result.classification is Classification.AUTO


def test_pg_transaction_block_with_a_savepoint_named_savepoint() -> None:
    sql = "BEGIN; SAVEPOINT savepoint; RELEASE savepoint; ROLLBACK TO savepoint; COMMIT"
    result = _convert_as("postgres", sql)
    assert result.converted_sql == (
        "BEGIN; SAVEPOINT savepoint; RELEASE SAVEPOINT savepoint; ROLLBACK TO savepoint; COMMIT"
    )
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("source", "sql", "expected"),
    [
        ("postgres", "RELEASE SAVEPOINT savepoint", "RELEASE SAVEPOINT savepoint"),
        ("mysql", "RELEASE SAVEPOINT `savepoint`", 'RELEASE SAVEPOINT "savepoint"'),
        ("postgres", "ROLLBACK TO SAVEPOINT savepoint", "ROLLBACK TO SAVEPOINT savepoint"),
        ("mysql", "ROLLBACK TO SAVEPOINT savepoint", "ROLLBACK TO savepoint"),
        ("postgres", "ROLLBACK", "ROLLBACK"),
        ("mysql", "ROLLBACK", "ROLLBACK"),
    ],
)
def test_savepoint_keyword_before_a_name_is_still_the_keyword(
    source: str, sql: str, expected: str
) -> None:
    result = _convert_as(source, sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


# ---------------------------------------------------------------------------
# The query dialects read as their base dialects do, savepoints aside
# ---------------------------------------------------------------------------


def test_pg_query_reads_an_e_string_with_an_escaped_quote() -> None:
    # A query dialect that declared no tokenizer got a new subclass of PostgreSQL's, whose
    # byte-string escapes sqlglot reset to the plain-string ones: E'it\'s' failed to
    # tokenize (MANUAL, PARSE_ERROR) though PostgreSQL runs it. It is now kept as written
    # (it was written e'it''s', the same value).
    result = _convert_as("postgres", r"SELECT * FROM t WHERE a = E'it\'s'")
    assert result.converted_sql == r"SELECT * FROM t WHERE a = E'it\'s'"
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    result = _convert_as("postgres", r"UPDATE t SET note = E'it\'s' WHERE id = 1")
    assert result.converted_sql == r"UPDATE t SET note = E'it\'s' WHERE id = 1"
    assert result.classification is Classification.AUTO
    for literal in (r"E'a\nb'", r"e'\x41'", r"E'\101'", r"E'\u00e9'"):
        result = _convert_as("postgres", f"SELECT {literal}")
        assert result.converted_sql == f"SELECT {literal}"
        assert result.classification is Classification.AUTO
        assert result.warnings == []


# A PostgreSQL escape string is kept as written. sqlglot decodes \\ to \ (and \b, \f, \n
# ... to the characters) but keeps \x41 raw, and never doubles a backslash again: E'a\\b'
# (a\b, 3 characters) came out e'a\b' (a and a backspace) on Aurora DSQL, graded AUTO.


@pytest.mark.parametrize(
    "literal",
    [r"E'a\\b'", r"E'C:\\dir\\file'", r"E'^\\d+$'", r"E'\\'", r"E'a\\\\b'", r"E'\\x4142'"],
)
@pytest.mark.parametrize(
    "template",
    ["SELECT {}", "INSERT INTO t VALUES ({})", "SELECT * FROM t WHERE s ~ {}"],
)
def test_pg_e_string_with_escaped_backslash_is_kept_as_written(template: str, literal: str) -> None:
    result = _convert_as("postgres", template.format(literal))
    assert result.converted_sql is not None
    assert literal in result.converted_sql
    assert result.converted_sql == template.format(literal)
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_pg_lone_backslash_e_string_stays_terminated() -> None:
    # Written e'\' it was a string that never ends.
    result = _convert_as("postgres", r"SELECT E'\\'")
    assert result.converted_sql == r"SELECT E'\\'"
    assert result.classification is Classification.AUTO
    sqlglot.tokenize(result.converted_sql, read="postgres")  # raises on an unterminated string


def test_pg_e_string_hex_escape_is_not_confused_with_an_escaped_backslash() -> None:
    # E'\\x41' is the four characters \x41; E'\x41' is the one character A. Decoded, the
    # two read the same.
    result = _convert_as("postgres", r"SELECT E'\\x41', E'\x41'")
    assert result.converted_sql == r"SELECT E'\\x41', E'\x41'"
    assert result.classification is Classification.AUTO


def test_pg_e_string_kept_pretty_in_blocks_and_rewrites() -> None:
    pretty = rendered(r"SELECT E'a\\b' AS p FROM t WHERE id = 1", pretty=True)
    assert "\n" in pretty
    assert r"E'a\\b'" in pretty
    block = _convert_as("postgres", r"BEGIN; UPDATE t SET p = E'C:\\x' WHERE id = 1; COMMIT")
    assert block.converted_sql == r"BEGIN; UPDATE t SET p = E'C:\\x' WHERE id = 1; COMMIT"
    assert block.classification is Classification.AUTO
    # Through the row-lock rewrite, which copies the tree.
    locked = _convert_as("postgres", r"SELECT * FROM t WHERE p = E'a\\b' FOR SHARE")
    assert locked.converted_sql == r"SELECT * FROM t WHERE p = E'a\\b' FOR UPDATE"
    assert [w.code for w in locked.warnings] == ["ROW_LOCK_REWRITTEN"]
    upsert = _convert_as(
        "postgres", r"INSERT INTO t (a) VALUES (E'\\') ON CONFLICT (a) DO UPDATE SET a = E'q\\'"
    )
    assert r"VALUES (E'\\')" in upsert.converted_sql
    assert r"SET a = E'q\\'" in upsert.converted_sql
    assert upsert.classification is Classification.AUTO


def test_pg_unicode_escape_string_is_kept() -> None:
    # sqlglot read U&'...' as the column u AND a string (U & '...'), graded AUTO: 42703 on
    # Aurora DSQL. With UESCAPE it could not be read at all (MANUAL, PARSE_ERROR).
    for sql in (
        r"SELECT U&'d\0061t\+000061'",
        r"SELECT u&'d\0061t'",
        r"SELECT U&'d!0061t' UESCAPE '!' AS x",
        r"SELECT * FROM t WHERE s = U&'d!0061t' UESCAPE '!'",
    ):
        result = _convert_as("postgres", sql)
        assert result.converted_sql == sql
        assert result.classification is Classification.AUTO
        assert result.warnings == []
    # Spaced, it is still the bitwise AND of a column and a string.
    from dsql_migrator.core.query_converter import _PostgresQueryDialect

    spaced = _convert_as("postgres", "SELECT u & 'x' FROM t")
    assert spaced.converted_sql == "SELECT u & 'x' FROM t"
    tree = sqlglot.parse_one("SELECT u & 'x' FROM t", read=_PostgresQueryDialect)
    assert tree.find(sqlglot.exp.BitwiseAnd) is not None
    assert tree.find(sqlglot.exp.UnicodeString) is None


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t (a) VALUES (E'x\r\ny')",
        "SELECT a FROM t WHERE s = E'line1\nline2' AND x = 1",
        "SELECT E'x\ny'",
        "SELECT U&'l1\nl2'",
        "SELECT E'x\ny' FROM t WHERE s = U&'a\nb' UESCAPE '!'",
    ],
)
def test_pg_multi_line_escape_string_is_kept_pretty(sql: str) -> None:
    # Pretty mode indents every line of a nested expression: a newline inside a kept
    # literal got the indentation spaces in its value (E'line1\n  line2'), graded AUTO.
    import re

    pretty = rendered(sql, pretty=True)
    assert "\n  " in pretty
    for literal in re.findall(r"(?:E|U&)'[^']*'", sql):
        assert literal in pretty
    result = _convert_as("postgres", sql)
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        r'SELECT U&"d\0061t" FROM t',
        r'SELECT u&"d\0061t" FROM t',
        """SELECT U&"d!0061t" UESCAPE '!' FROM t""",
        r'SELECT t.U&"x" FROM t',
    ],
)
def test_pg_unicode_escape_identifier_is_manual(sql: str) -> None:
    # It was read as the column u AND a quoted name (U & "d\0061t"), graded AUTO: on Aurora
    # DSQL that reads the column u (42703 when there is none), not the column dat.
    result = _convert_as("postgres", sql)
    assert result.converted_sql is None
    assert result.classification is Classification.MANUAL
    # Aurora DSQL reads the name, so Test on target sends the SELECT as written.
    assert [w.code for w in result.warnings] == ["PARSE_ERROR", "TEST_AS_WRITTEN"]
    assert result.test_as_written and result.statement_kind is StatementKind.SELECT
    assert "Unicode escape identifier" in result.warnings[0].message
    assert "write the name with its characters" in result.warnings[0].message


def test_pg_spaced_u_and_quoted_name_is_still_the_operator() -> None:
    # PostgreSQL reads U&" as one token only with nothing in between.
    for sql in ('SELECT U & "x" FROM t', 'SELECT U& "x" FROM t', 'SELECT "U"&"x" FROM t'):
        result = _convert_as("postgres", sql)
        assert result.converted_sql == sql and " & " in rendered(sql)
        assert result.classification is Classification.AUTO
    # In a string it is text.
    assert _convert_as("postgres", "SELECT 'U&\"x\"' FROM t").classification is Classification.AUTO
    # MySQL has no such identifier: unchanged there.
    mysql = _convert_as("mysql", "SELECT u&`x` FROM t")
    assert mysql.converted_sql == 'SELECT u & "x" FROM t'
    assert mysql.classification is Classification.AUTO


def test_pg_dollar_quoted_and_plain_strings_still_convert() -> None:
    # In a statement written again; one with nothing to change keeps the quotes it has.
    assert rendered(r"SELECT $$a\b$$") == r"SELECT 'a\b'"
    assert rendered("SELECT $q$it's$q$") == "SELECT 'it''s'"
    assert rendered(r"SELECT 'a\b'") == r"SELECT 'a\b'"
    assert rendered("SELECT B'101', X'1F'") == "SELECT b'101', x'1F'"
    assert _convert_as("postgres", "SELECT $q$it's$q$").converted_sql == "SELECT $q$it's$q$"


# PostgreSQL LIKE / ILIKE / SIMILAR TO ... ESCAPE E'...' and a string continued on the next
# line (its lexer joins '...'<spaces holding a line break>'...'): both were refused (MANUAL,
# PARSE_ERROR) after an E'...' / U&'...', and two plain parts were written CONCAT(...) --
# text, so 42883 against a date column on Aurora DSQL, graded Automatic.


@pytest.mark.parametrize(
    "operator", ["LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE", "SIMILAR TO", "NOT SIMILAR TO"]
)
@pytest.mark.parametrize("escape", [r"E'\\'", "e'#'"])
@pytest.mark.parametrize("pattern", [r"E'a\\_b'", "'a#_b'"])
def test_pg_like_escape_e_string_is_kept(operator: str, escape: str, pattern: str) -> None:
    sql = f"SELECT * FROM t WHERE a {operator} {pattern} ESCAPE {escape}"
    result = _convert_as("postgres", sql)
    # sqlglot writes NOT a SIMILAR TO ... (the same reading), as for any NOT SIMILAR TO.
    expected = (
        f"SELECT * FROM t WHERE NOT a SIMILAR TO {pattern} ESCAPE {escape}"
        if operator == "NOT SIMILAR TO"
        else sql
    )
    assert result.converted_sql == sql and rendered(sql) == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_pg_like_escape_e_string_through_rewrites() -> None:
    locked = _convert_as(
        "postgres", r"SELECT * FROM t WHERE a LIKE E'a\\_b' ESCAPE E'\\' FOR SHARE"
    )
    assert locked.converted_sql == r"SELECT * FROM t WHERE a LIKE E'a\\_b' ESCAPE E'\\' FOR UPDATE"
    assert [w.code for w in locked.warnings] == ["ROW_LOCK_REWRITTEN"]
    pretty = rendered(r"SELECT id FROM t WHERE a ILIKE E'a\\_b' ESCAPE E'\\'", pretty=True)
    assert "\n" in pretty
    assert r"ILIKE E'a\\_b' ESCAPE E'\\'" in pretty


@pytest.mark.parametrize(
    "literal",
    [
        "E'a'\n'b'",
        "E'x\\ty'\n'\\t'",
        "E'a'\r\n'b'",
        "E'a'\n\n   'b'\n'c'",
        "U&'d\\0061t'\n'\\0061'",
        "U&'d!0061t'\n'!0061' UESCAPE '!'",
    ],
)
@pytest.mark.parametrize(
    "template",
    ["SELECT {}", "INSERT INTO t (a) VALUES ({})", "SELECT * FROM t WHERE s = {} AND x = 1"],
)
def test_pg_continued_escape_string_is_kept_with_its_line_break(
    template: str, literal: str
) -> None:
    from dsql_migrator.core.models import SourceType

    sql = template.format(literal)
    result = _convert_as("postgres", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    # Pretty mode indents nested lines; the run's own lines keep their text.
    pretty = QueryConverter(source_type=SourceType.POSTGRES).convert(sql, pretty=True)
    assert literal in pretty.converted_sql
    assert pretty.classification is Classification.AUTO


def test_pg_continued_escape_string_parts_are_not_joined() -> None:
    # PostgreSQL reads E'\x4' then '1' as chr(4) and '1' (two characters); joined, E'\x41'
    # is the one character A.
    result = _convert_as("postgres", "SELECT E'\\x4'\n'1'")
    assert result.converted_sql == "SELECT E'\\x4'\n'1'"
    assert "E'\\x41'" not in result.converted_sql
    assert result.classification is Classification.AUTO


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM t WHERE d > '2024-01-'\n'01'", "SELECT * FROM t WHERE d > '2024-01-01'"),
        ("INSERT INTO t (d) VALUES ('2024-01-'\n'01')", "INSERT INTO t (d) VALUES ('2024-01-01')"),
        ("SELECT '{\"a\":'\n'1}'::jsonb", "SELECT CAST('{\"a\":1}' AS JSONB)"),
        ("SELECT 'it''s'\n'ok'", "SELECT 'it''sok'"),
        ("SELECT 'a'\n  'b'\n\t'c' FROM t", "SELECT 'abc' FROM t"),
        ("SELECT 'a' -- c\n'b' AS x", "SELECT 'ab' AS x /* c */"),
    ],
)
def test_pg_continued_plain_string_is_one_literal(sql: str, expected: str) -> None:
    result = _convert_as("postgres", sql)
    assert result.converted_sql == sql and rendered(sql) == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT E'a' 'b'",  # one line: 42601 on PostgreSQL too
        "SELECT 'a'\nE'b'",
        "SELECT $$a$$\n'b'",
        "SELECT E'a'\n'x\\' , 'y'",  # PostgreSQL reads \' in the continued part as a quote
    ],
)
def test_pg_strings_the_converter_does_not_join_are_a_parse_error(sql: str) -> None:
    result = _convert_as("postgres", sql)
    assert result.converted_sql is None
    assert result.classification is Classification.MANUAL
    # Testable as written: Aurora DSQL's own reading (or its 42601) is the verdict.
    assert [w.code for w in result.warnings] == ["PARSE_ERROR", "TEST_AS_WRITTEN"]


@pytest.mark.parametrize(
    ("sql", "expected", "codes"),
    [
        # PostgreSQL 16 continues each (v0.1.597; tests/test_v597_continued_strings.py).
        ("SELECT E'a' -- c\n'b'", "SELECT E'a' -- c\n'b'", []),
        ("SELECT N'a'\n'b'", "SELECT N'ab'", []),
        ("SELECT B'1'\n'0'", "SELECT b'10'", ["BIT_STRING"]),
        ("SELECT X'1'\n'F'", "SELECT x'1F'", ["BIT_STRING"]),
    ],
)
def test_pg_strings_postgresql_continues_are_joined(
    sql: str, expected: str, codes: list[str]
) -> None:
    result = _convert_as("postgres", sql)
    assert result.converted_sql == sql and rendered(sql) == expected
    assert [w.code for w in result.warnings] == codes


def test_pg_same_line_and_block_comment_plain_strings_are_not_joined() -> None:
    # Not a continuation in PostgreSQL (42601 there): never made the one string 'ab'.
    for sql in ("SELECT 'a' 'b'", "SELECT 'a' /* c */\n'b'"):
        result = _convert_as("postgres", sql)
        assert result.converted_sql is not None and "'ab'" not in result.converted_sql


# MySQL reads quoted strings next to each other as one string, with or without a line break
# or a comment between them: they were written '2024-01-' || '01', text, so 42883 against a
# date column on Aurora DSQL, graded Automatic.


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 'a'\n'b'", "SELECT 'ab'"),
        ("SELECT 'a' 'b' 'c'", "SELECT 'abc'"),
        ("SELECT * FROM t WHERE d > '2024-01-' '01'", "SELECT * FROM t WHERE d > '2024-01-01'"),
        ("INSERT INTO t (d) VALUES ('2024-01-'\n'01')", "INSERT INTO t (d) VALUES ('2024-01-01')"),
        ("SELECT 'it''s' 'ok'", "SELECT 'it''sok'"),
        ("SELECT 'it\\'s' \"ok\"", "SELECT 'it''sok'"),
        ("SELECT 'a' /* c */ 'b' AS x", "SELECT 'ab' AS x /* c */"),
        ("SELECT 'a' # c\n'b' AS x", "SELECT 'ab' AS x /* c */"),
        ("SELECT DATE('2024-01-' '01')", "SELECT CAST('2024-01-01' AS DATE)"),
    ],
)
def test_mysql_adjacent_strings_are_one_literal(sql: str, expected: str) -> None:
    result = _convert_as("mysql", sql)
    assert result.converted_sql == expected
    assert "||" not in result.converted_sql
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_mysql_string_after_a_temporal_literal_is_its_alias_and_escape_unchanged() -> None:
    # DATE '...' takes one string: the next is an alias in MySQL, read so (v0.1.597; it was a
    # parse error), never joined into DATE '2024-01-01d'.
    for sql, written in (
        ("SELECT DATE '2024-01-01' 'd'", "SELECT CAST('2024-01-01' AS DATE) AS \"d\""),
        ("SELECT TIMESTAMP '2024-01-01 10:00:00' 'd'",
         "SELECT CAST('2024-01-01 10:00:00' AS TIMESTAMP) AS \"d\""),
    ):
        result = _convert_as("mysql", sql)
        assert result.converted_sql == written
        assert result.classification is Classification.AUTO
    # A CONCAT call and an ESCAPE are not adjacent strings.
    assert _convert_as("mysql", "SELECT CONCAT('a', 'b')").converted_sql == "SELECT 'a' || 'b'"
    escaped = _convert_as("mysql", "SELECT * FROM t WHERE a LIKE 'a|_b' ESCAPE '|'")
    assert escaped.converted_sql == "SELECT * FROM t WHERE CAST(a AS TEXT) LIKE 'a|_b' ESCAPE '|'"
    assert escaped.classification is Classification.AUTO


@pytest.mark.parametrize(
    ("sql", "joined", "alias"),
    [
        ("SELECT id, attrs->>'$.color' 'color' FROM products", "colorcolor", ' AS "color"'),
        ("SELECT id, attrs->'$.size' \"size\" FROM products", "sizesize", ' AS "size"'),
    ],
)
def test_mysql_string_after_a_json_path_is_not_joined_into_it(
    sql: str, joined: str, alias: str
) -> None:
    # MySQL's -> / ->> take one string: the next is the column's alias. Joined, the path was
    # '$.colorcolor' (NULL on every row), the alias lost, graded Automatic. Left unjoined it
    # was the path '$.color' || 'color' (Review needed); since v0.1.597 it is the alias.
    result = _convert_as("mysql", sql)
    assert joined not in (result.converted_sql or "")
    assert "||" not in result.converted_sql and result.converted_sql.endswith(f"{alias} FROM products")
    assert result.classification is Classification.AUTO


def test_mysql_string_after_collate_or_an_alias_is_not_joined_into_it() -> None:
    # COLLATE '...' and AS '...' take one string too: never the collation utf8mb4_binx, and
    # AS 'al' 'ias' (which MySQL refuses) stays refused, not the alias "alias".
    collated = _convert_as("mysql", "SELECT 'a' COLLATE 'utf8mb4_bin' 'x'")
    assert collated.converted_sql is not None and "utf8mb4_binx" not in collated.converted_sql
    aliased = _convert_as("mysql", "SELECT x AS 'al' 'ias'")
    assert aliased.converted_sql is None
    assert [w.code for w in aliased.warnings] == ["PARSE_ERROR"]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT N'2024-01-' '01'", "SELECT '2024-01-01'"),
        ("SELECT n'a'\n'b' 'c'", "SELECT 'abc'"),
        ("SELECT N'it''s' 'ok'", "SELECT 'it''sok'"),
        ("INSERT INTO t (a) VALUES (N'a' 'b')", "INSERT INTO t (a) VALUES ('ab')"),
    ],
)
def test_mysql_national_string_and_the_strings_after_it_are_one_literal(
    sql: str, expected: str
) -> None:
    # MySQL reads N'2024-01-' '01' as N'2024-01-01'; it was N'2024-01-' AS "01", graded
    # Automatic (the value cut short, an alias made up). MySQL's N'x' is _utf8'x'; PostgreSQL's
    # is a character(n), whose trailing spaces a concatenation drops.
    result = _convert_as("mysql", sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize("sql", ["SELECT N'a' N'b'", "SELECT 'a' N'b'"])
def test_mysql_national_string_after_a_string_is_not_joined(sql: str) -> None:
    # MySQL joins only plain strings onto a run: these are syntax errors there.
    result = _convert_as("mysql", sql)
    assert result.converted_sql is None
    assert [w.code for w in result.warnings] == ["PARSE_ERROR"]


def test_mysql_backslash_string_is_not_written_as_an_e_string() -> None:
    result = _convert_as("mysql", r"SELECT 'a\\b'")
    assert result.converted_sql == r"SELECT 'a\b'"
    assert "E'" not in result.converted_sql and "e'" not in result.converted_sql


def test_query_dialects_tokenize_as_their_base_dialects() -> None:
    from sqlglot.dialects.postgres import Postgres

    from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
    from dsql_migrator.core.query_converter import _MySqlQueryDialect, _PostgresQueryDialect

    def settings(klass: type) -> dict:
        return {name: getattr(klass, name) for name in dir(klass) if name.isupper()}

    # MySQL's subclasses the base tokenizer (to join adjacent strings) with its settings, but
    # for the type words MySQL reads otherwise than sqlglot (INT8 a BIGINT, REAL a DOUBLE).
    from dsql_migrator.core.query_converter import _MYSQL_TYPE_WORDS

    mysql_tokenizer = _MySqlQueryDialect.tokenizer_class
    assert issubclass(mysql_tokenizer, MYSQL_EXPRESSION_DIALECT.tokenizer_class)
    ours = settings(mysql_tokenizer)
    base = settings(MYSQL_EXPRESSION_DIALECT.tokenizer_class)
    assert {name for name in ours if ours[name] != base[name]} == {"KEYWORDS"}
    assert ours["KEYWORDS"] == {**base["KEYWORDS"], **_MYSQL_TYPE_WORDS}
    assert settings(_MySqlQueryDialect) == settings(MYSQL_EXPRESSION_DIALECT)
    # PostgreSQL's adds the U&'...' string: it keeps the base's byte-string escapes (an
    # undeclared subclass's would be reset to the plain-string ones), and the dialect
    # settings differ only in where a Unicode string starts and ends.
    tokenizer = _PostgresQueryDialect.tokenizer_class
    assert issubclass(tokenizer, Postgres.tokenizer_class)
    assert tokenizer.BYTE_STRING_ESCAPES == Postgres.tokenizer_class.BYTE_STRING_ESCAPES
    ours, base = settings(_PostgresQueryDialect), settings(Postgres)
    assert ours.keys() == base.keys()
    assert {name for name in ours if ours[name] != base[name]} == {"UNICODE_START", "UNICODE_END"}


# ---------------------------------------------------------------------------
# A MySQL name PostgreSQL reserves (user, end, offset, do, ...) is written quoted
# ---------------------------------------------------------------------------


def test_a_mysql_column_named_user_is_quoted() -> None:
    # It came back unchanged and AUTO: Aurora DSQL read it as the SQL function and returned
    # the role's name instead of the column, and Test on target passed it.
    result = _convert("SELECT user FROM accounts")
    assert result.converted_sql == 'SELECT "user" FROM accounts'
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize("word", ["end", "offset", "do", "only", "some", "verbose", "session_user"])
def test_a_mysql_name_postgresql_reserves_is_quoted(word: str) -> None:
    # Unquoted, Aurora DSQL refused each as a syntax error (42601), or read session_user as
    # the SQL function.
    result = _convert(f"SELECT id, {word} FROM t")
    assert result.converted_sql == f'SELECT id, "{word}" FROM t'
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_a_label_after_as_is_left_as_written() -> None:
    # Aurora DSQL takes a reserved word as the label after AS; the reference is quoted, and
    # folded it names the same label.
    result = _convert("SELECT id AS user FROM t ORDER BY user")
    assert result.converted_sql == 'SELECT id AS user FROM t ORDER BY "user" NULLS FIRST'
    assert result.classification is Classification.AUTO
    assert _convert("SELECT x end FROM t").converted_sql == "SELECT x AS end FROM t"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT x FROM user", 'SELECT x FROM "user"'),
        ("SELECT do.x FROM t AS do", 'SELECT "do".x FROM t AS "do"'),
        (
            "WITH user AS (SELECT 1 AS x) SELECT x FROM user",
            'WITH "user" AS (SELECT 1 AS x) SELECT x FROM "user"',
        ),
        ("SELECT a FROM t JOIN u USING (user)", 'SELECT a FROM t JOIN u USING ("user")'),
        ("SELECT x FROM (SELECT 1 AS x) AS a (user)", 'SELECT x FROM (SELECT 1 AS x) AS a("user")'),
        ("SELECT d.do FROM (SELECT 1 AS do) AS d", 'SELECT d."do" FROM (SELECT 1 AS do) AS d'),
        ("SELECT * FROM user.end", 'SELECT * FROM "user"."end"'),
        (
            "SELECT session_user, current_schema FROM t",
            'SELECT "session_user", "current_schema" FROM t',
        ),
    ],
)
def test_a_reserved_name_is_quoted_wherever_it_names_something(sql: str, expected: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # MySQL matches the label whatever its case; Aurora DSQL names it "User".
        (
            "SELECT id AS `User` FROM t ORDER BY user",
            'SELECT id AS "User" FROM t ORDER BY "User" NULLS FIRST',
        ),
        # The result column keeps the label MySQL gives it, user.
        (
            "SELECT d.user FROM (SELECT `User` FROM t) d",
            'SELECT d."User" AS user FROM (SELECT "User" FROM t) AS d',
        ),
    ],
)
def test_a_reference_to_a_quoted_label_is_quoted_as_the_label(sql: str, expected: str) -> None:
    assert _convert(sql).converted_sql == expected


def test_a_reserved_name_in_a_lock_of_list_is_quoted() -> None:
    result = _convert("SELECT a FROM t AS end FOR UPDATE OF end")
    assert result.converted_sql == 'SELECT a FROM t AS "end" FOR UPDATE OF "end"'
    assert [w.code for w in result.warnings] == [CODE_ROW_LOCK_OCC]


def test_a_reserved_name_in_dml_is_quoted() -> None:
    result = _convert("UPDATE accounts SET user = 'x' WHERE end = 1")
    assert result.converted_sql == "UPDATE accounts SET \"user\" = 'x' WHERE \"end\" = 1"
    assert result.classification is Classification.AUTO
    result = _convert(
        "INSERT INTO accounts (id, user) VALUES (1, 'a') "
        "ON DUPLICATE KEY UPDATE user = VALUES(user)"
    )
    assert '(id, "user")' in result.converted_sql
    assert 'SET "user" = EXCLUDED."user"' in result.converted_sql
    assert _codes(result) == {CODE_ON_DUPLICATE_KEY_UPDATE}


def test_a_reserved_name_with_upper_case_is_quoted_and_still_noted() -> None:
    result = _convert("SELECT End FROM t")
    assert result.converted_sql == 'SELECT "end" FROM t'
    assert CODE_MIXED_CASE_NAME in _codes(result)
    assert result.classification is Classification.MANUAL


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # SET x = DEFAULT's keyword, which sqlglot reads as a column: DEFAULT is a MySQL word.
        ("UPDATE t SET x = DEFAULT", "UPDATE t SET x = DEFAULT"),
        ("SELECT a FROM t LIMIT 5 OFFSET 2", "SELECT a FROM t LIMIT 5 OFFSET 2"),
        ("SELECT CASE WHEN a THEN 1 END FROM t", "SELECT CASE WHEN a THEN 1 END FROM t"),
        ("SELECT `user` FROM t", 'SELECT "user" FROM t'),
        ("SELECT name, value FROM t", "SELECT name, value FROM t"),
    ],
)
def test_keywords_and_other_names_are_left_as_before(sql: str, expected: str) -> None:
    assert _convert(sql).converted_sql == expected
    # The function and the keyword stay what they are.
    assert _convert("SELECT USER(), CURRENT_USER").converted_sql == "SELECT USER(), CURRENT_USER"


def test_a_postgresql_source_reserved_name_is_left_as_written() -> None:
    # PostgreSQL's own SQL: an unquoted user there is the function the application means.
    result = _convert_as("postgres", "SELECT user FROM t")
    assert result.converted_sql == "SELECT user FROM t"
    assert result.classification is Classification.AUTO


def test_the_reserved_names_quoted_are_postgresql_reserved_words_mysql_takes() -> None:
    from sqlglot.dialects.mysql import MySQL

    from dsql_migrator.core.query_converter import (
        _MYSQL_NAMES_POSTGRES_RESERVES,
        _POSTGRES_RESERVED_WORDS,
    )

    assert _MYSQL_NAMES_POSTGRES_RESERVES <= _POSTGRES_RESERVED_WORDS
    assert "default" not in _MYSQL_NAMES_POSTGRES_RESERVES
    mysql_reserved = {word.lower() for word in MySQL.Generator.RESERVED_KEYWORDS}
    only_from_8_0 = {"window", "lateral", "except", "intersect"}
    assert not (_MYSQL_NAMES_POSTGRES_RESERVES - only_from_8_0) & mysql_reserved
    assert _MYSQL_NAMES_POSTGRES_RESERVES == (
        _POSTGRES_RESERVED_WORDS - mysql_reserved
    ) | only_from_8_0


def test_a_having_label_named_by_a_reserved_word_is_still_inlined() -> None:
    # The quoting runs after the HAVING inlining, which matches the label unquoted.
    result = _convert("SELECT COUNT(*) AS end FROM t GROUP BY a HAVING end > 1")
    assert result.converted_sql == "SELECT COUNT(*) AS end FROM t GROUP BY a HAVING COUNT(*) > 1"
    assert result.classification is Classification.AUTO


# The Evaluation inventory spells a column User: Schema Conversion keeps it so ("User"), so a
# reference to it is quoted as the inventory spells it.


def _inventory_converter() -> QueryConverter:
    from dsql_migrator.core.converter import table_type_index
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.core.query_converter import table_column_names

    tables = [
        TableDef(
            name=f"shop.{name}",
            columns=[ColumnDef(name=column, mysql_type="int") for column in columns],
            primary_key=[columns[0]],
        )
        for name, columns in {
            "accounts": ("id", "User", "End"),
            "logins": ("id", "account_id", "user"),
        }.items()
    ]
    return QueryConverter(
        column_types=tuple(table_type_index(tables).values()),
        column_names=table_column_names(tables),
    )


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A select-list column keeps the label MySQL gives it (as written, user), so a
        # client reading the result by name still finds it.
        ("SELECT user FROM accounts", 'SELECT "User" AS user FROM accounts'),
        (
            "SELECT a.user, a.end FROM accounts a",
            'SELECT a."User" AS user, a."End" AS end FROM accounts AS a',
        ),
        ("SELECT user FROM logins", 'SELECT "user" FROM logins'),
        (
            "SELECT user FROM accounts ORDER BY user",
            'SELECT "User" AS user FROM accounts ORDER BY "User" NULLS FIRST',
        ),
        (
            "UPDATE accounts SET user = 'x' WHERE end = 1",
            "UPDATE accounts SET \"User\" = 'x' WHERE \"End\" = 1",
        ),
        # Through a derived table or a CTE, whose output keeps the label user.
        (
            "SELECT d.user FROM (SELECT user FROM accounts) d",
            'SELECT d."user" FROM (SELECT "User" AS user FROM accounts) AS d',
        ),
        (
            "WITH c AS (SELECT user FROM accounts) SELECT c.user FROM c",
            'WITH c AS (SELECT "User" AS user FROM accounts) SELECT c."user" FROM c',
        ),
        ("SELECT * FROM (SELECT user FROM accounts) d", (
            'SELECT * FROM (SELECT "User" AS user FROM accounts) AS d'
        )),
        (
            "SELECT * FROM (SELECT user FROM accounts) d JOIN logins USING (user)",
            'SELECT * FROM (SELECT "User" AS user FROM accounts) AS d JOIN logins USING ("user")',
        ),
        # A set operation's ORDER BY names its output, the first branch's label.
        (
            "SELECT user FROM accounts UNION SELECT user FROM accounts ORDER BY user",
            'SELECT "User" AS user FROM accounts UNION SELECT "User" AS user FROM accounts '
            'ORDER BY "user" NULLS FIRST',
        ),
        # USING, when both sides spell the column alike.
        (
            "SELECT * FROM accounts a JOIN accounts b USING (end)",
            'SELECT * FROM accounts AS a JOIN accounts AS b USING ("End")',
        ),
        # A column qualified with its database, and a correlated reference, which MySQL
        # reads from the query around it when no FROM item of its own holds the name.
        (
            "SELECT shop.accounts.user FROM shop.accounts",
            'SELECT shop.accounts."User" AS user FROM shop.accounts',
        ),
        (
            "SELECT a.id FROM accounts a WHERE EXISTS "
            "(SELECT 1 FROM logins l WHERE l.id = a.id AND end = 1)",
            "SELECT a.id FROM accounts AS a WHERE EXISTS"
            '(SELECT 1 FROM logins AS l WHERE l.id = a.id AND "End" = 1)',
        ),
        (
            "SELECT a.id FROM accounts a WHERE EXISTS "
            "(SELECT 1 FROM logins l WHERE l.id = a.id AND user = 'x')",
            "SELECT a.id FROM accounts AS a WHERE EXISTS"
            "(SELECT 1 FROM logins AS l WHERE l.id = a.id AND \"user\" = 'x')",
        ),
    ],
)
def test_a_reserved_column_is_quoted_as_the_inventory_spells_it(sql: str, expected: str) -> None:
    result = _inventory_converter().convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_an_insert_column_is_quoted_as_the_inventory_spells_it() -> None:
    result = _inventory_converter().convert(
        "INSERT INTO accounts (id, user) VALUES (1, 'a') "
        "ON DUPLICATE KEY UPDATE user = VALUES(user)"
    )
    assert '(id, "User")' in result.converted_sql
    assert 'SET "User" = EXCLUDED."User"' in result.converted_sql


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A table the inventory lacks, or two tables holding the name: folded, as without one.
        ("SELECT user FROM other", 'SELECT "user" FROM other'),
        (
            "SELECT user FROM accounts JOIN other ON 1 = 1",
            'SELECT "user" FROM accounts JOIN other ON 1 = 1',
        ),
        (
            "SELECT user FROM accounts JOIN logins ON 1 = 1",
            'SELECT "user" FROM accounts JOIN logins ON 1 = 1',
        ),
        # A * whose columns are not followed, and a label after AS.
        (
            "SELECT d.user FROM (SELECT * FROM accounts) d",
            'SELECT d."user" FROM (SELECT * FROM accounts) AS d',
        ),
        (
            "SELECT id AS user FROM accounts ORDER BY user",
            'SELECT id AS user FROM accounts ORDER BY "user" NULLS FIRST',
        ),
        (
            "SELECT d.user FROM (SELECT id AS user FROM accounts) d",
            'SELECT d."user" FROM (SELECT id AS user FROM accounts) AS d',
        ),
        # USING over two spellings (User, user): either may be meant.
        (
            "SELECT * FROM accounts JOIN logins USING (user)",
            'SELECT * FROM accounts JOIN logins USING ("user")',
        ),
        # A database-qualified column whose table the FROM aliases (MySQL refuses it).
        (
            "SELECT shop.accounts.user FROM shop.accounts a",
            'SELECT shop.accounts."user" FROM shop.accounts AS a',
        ),
    ],
)
def test_a_reserved_column_the_inventory_cannot_spell_is_folded(sql: str, expected: str) -> None:
    assert _inventory_converter().convert(sql).converted_sql == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # MySQL reads a GROUP BY name as a FROM column first: the End column, not the label.
        (
            "SELECT DATE(end) AS end, COUNT(*) FROM accounts GROUP BY end",
            'SELECT CAST("End" AS DATE) AS end, COUNT(*) FROM accounts GROUP BY "End"',
        ),
        (
            "SELECT MAX(id) AS end FROM accounts GROUP BY end",
            'SELECT MAX(id) AS end FROM accounts GROUP BY "End"',
        ),
        # ORDER BY the other way round: the label.
        (
            "SELECT DATE(end) AS end FROM accounts ORDER BY end",
            'SELECT CAST("End" AS DATE) AS end FROM accounts ORDER BY "end" NULLS FIRST',
        ),
        # No FROM item holds the name: the GROUP BY names the label.
        (
            "SELECT COUNT(*) AS end FROM logins GROUP BY end",
            'SELECT COUNT(*) AS end FROM logins GROUP BY "end"',
        ),
    ],
)
def test_a_group_by_name_is_read_as_a_from_column_first(sql: str, expected: str) -> None:
    result = _inventory_converter().convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO


def test_a_respelled_column_keeps_the_label_as_written() -> None:
    converter = _inventory_converter()
    # Written with upper-case letters, the label keeps them, quoted.
    result = converter.convert("SELECT USER FROM accounts")
    assert result.converted_sql == 'SELECT "User" AS "USER" FROM accounts'
    # Written as the schema spells it, as SELECT user is: nothing to check.
    assert result.classification is Classification.AUTO
    # Spelled as the inventory spells it, the column already labels itself so.
    result = converter.convert("SELECT user, User FROM accounts")
    assert result.converted_sql == 'SELECT "User" AS user, "User" FROM accounts'
    # A set operation's ORDER BY names that label.
    result = converter.convert(
        "SELECT * FROM (SELECT USER FROM accounts UNION SELECT user FROM accounts "
        "ORDER BY user) d"
    )
    assert result.converted_sql == (
        'SELECT * FROM (SELECT "User" AS "USER" FROM accounts UNION SELECT "User" AS user '
        'FROM accounts ORDER BY "USER" NULLS FIRST) AS d'
    )


@pytest.mark.parametrize(
    ("sql", "of_list"),
    [
        # The OF list a refused lock's note offers, as PostgreSQL is to read it.
        ("SELECT end.x FROM t AS end LEFT JOIN u ON u.id = end.id FOR UPDATE", 'OF "end"'),
        ("SELECT x FROM user LEFT JOIN u ON u.id = user.id FOR UPDATE", 'OF "user"'),
        ("SELECT `End`.x FROM t AS `End` LEFT JOIN u ON u.id = `End`.id FOR UPDATE", 'OF "End"'),
        ("SELECT a.x FROM t a LEFT JOIN u ON u.id = a.id FOR UPDATE", "OF a"),
        ("SELECT `a`.x FROM t `a` LEFT JOIN u ON u.id = `a`.id FOR UPDATE", "OF a"),
        (
            "SELECT end.x FROM t AS end JOIN (SELECT COUNT(*) AS n FROM v) d ON 1 = 1 FOR UPDATE",
            'OF and name the tables whose rows the transaction relies on ("end")',
        ),
    ],
)
def test_a_refused_lock_note_quotes_the_names_it_offers(sql: str, of_list: str) -> None:
    result = _convert(sql)
    (refused,) = [w for w in result.warnings if w.code == CODE_ROW_LOCK_REFUSED]
    assert f"write FOR UPDATE {of_list}" in refused.message


def test_pg_quote_if_needed_quotes_only_what_bare_would_read_otherwise() -> None:
    from dsql_migrator.core.pg_names import pg_quote_if_needed

    assert [pg_quote_if_needed(n) for n in ("a", "t_1$", "end", "user", "End", "my t", 'a"b')] == [
        "a", "t_1$", '"end"', '"user"', '"End"', '"my t"', '"a""b"'
    ]


# MySQL 5.7 takes lateral, intersect and except as names; sqlglot reads one written unquoted in a
# select list as the keyword, followed by a query that starts with FROM (another statement).


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, lateral FROM t",
        "SELECT x lateral FROM t",
        "SELECT intersect FROM t",
        "SELECT id, intersect FROM t",
        "SELECT id, except FROM t",
    ],
)
def test_a_keyword_name_read_as_another_statement_is_manual(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql is None
    assert result.classification is Classification.MANUAL
    (warning,) = result.warnings
    assert warning.code == CODE_PARSE_ERROR
    word = sql.split()[-3]
    assert f"if {word} is a name, write it in backquotes (`{word}`)" in warning.message


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT t.lateral FROM t", 'SELECT t."lateral" FROM t'),
        ("SELECT t.except FROM t", 'SELECT t."except" FROM t'),
        ("SELECT x FROM window", 'SELECT x FROM "window"'),
        ("SELECT id, window FROM t", 'SELECT id, "window" FROM t'),
        ("UPDATE t SET window = 1", 'UPDATE t SET "window" = 1'),
        ("SELECT x FROM t AS intersect", 'SELECT x FROM t AS "intersect"'),
        # The keywords themselves.
        ("SELECT a FROM t INTERSECT SELECT a FROM u", "SELECT a FROM t INTERSECT SELECT a FROM u"),
        ("SELECT a FROM t EXCEPT SELECT a FROM u", "SELECT a FROM t EXCEPT SELECT a FROM u"),
        (
            "SELECT a FROM t JOIN LATERAL (SELECT 1 AS y) AS l ON TRUE",
            "SELECT a FROM t JOIN LATERAL (SELECT 1 AS y) AS l ON TRUE",
        ),
    ],
)
def test_a_keyword_name_sqlglot_reads_as_a_name_is_quoted(sql: str, expected: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO


# ---------------------------------------------------------------------------
# MySQL's SET time_zone is written as Aurora DSQL's SET TIME ZONE (v0.1.594)
# ---------------------------------------------------------------------------

_PLUS_NINE = "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE"


def _time_zone_notes(result: QueryConversionResult) -> "list[str]":
    from dsql_migrator.core.query_converter import CODE_TIME_ZONE

    return [warning.message for warning in result.warnings if warning.code == CODE_TIME_ZONE]


def test_a_mysql_set_time_zone_offset_is_written_as_an_interval() -> None:
    # It came back unchanged and Automatic, and failed on Aurora DSQL, which has no
    # time_zone parameter (42704). SET TIME ZONE '+09:00' would be read as a POSIX zone,
    # UTC-09:00, so the offset is an INTERVAL.
    result = _convert("SET time_zone = '+09:00'")
    assert result.converted_sql == _PLUS_NINE
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.statement_kind is StatementKind.OTHER


@pytest.mark.parametrize(
    "sql",
    [
        "SET SESSION time_zone = '+09:00'",
        "SET LOCAL time_zone = '+09:00'",
        "SET @@time_zone = '+09:00'",
        "SET @@session.time_zone = '+09:00'",
        "SET @@SESSION.TIME_ZONE = '+09:00'",
        "SET @@local.time_zone = '+09:00'",
        "SET `time_zone` = '+09:00'",
        # mysqldump's spelling: it also got a false MIXED_CASE_NAME note.
        "SET TIME_ZONE = '+09:00'",
        "SET time_zone := '+09:00'",
        "set time_zone='+09:00';",
    ],
)
def test_every_spelling_of_the_sessions_time_zone_is_written_alike(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == _PLUS_NINE
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_mysql_set_local_time_zone_is_not_postgresqls_set_local() -> None:
    # MySQL's LOCAL is the session's setting; PostgreSQL's SET LOCAL lasts only for the
    # transaction.
    for value, written in (("'+09:00'", _PLUS_NINE), ("'Asia/Seoul'", "SET TIME ZONE 'Asia/Seoul'")):
        converted = _convert(f"SET LOCAL time_zone = {value}").converted_sql
        assert converted == written
        assert not converted.upper().startswith("SET LOCAL")


@pytest.mark.parametrize(
    ("value", "written"),
    [
        ("'+9:00'", "INTERVAL '+09:00' HOUR TO MINUTE"),
        ("'-05:30'", "INTERVAL '-05:30' HOUR TO MINUTE"),
        ("'+14:00'", "INTERVAL '+14:00' HOUR TO MINUTE"),
        ("'+00:00'", "'UTC'"),
        ("'-00:00'", "'UTC'"),
        ("'UTC'", "'UTC'"),
        ("'GMT'", "'UTC'"),
        ("UTC", "'UTC'"),
        ("'Asia/Seoul'", "'Asia/Seoul'"),
        ("'asia/seoul'", "'asia/seoul'"),
        ("'America/Argentina/Salta'", "'America/Argentina/Salta'"),
        ("'Etc/GMT-9'", "'Etc/GMT-9'"),
        # A tzdata link is written as the zone it links to, as Schema Conversion writes the
        # source's zone: a PostgreSQL build need not have the link.
        ("'US/Eastern'", "'America/New_York'"),
        ("'Japan'", "'Asia/Tokyo'"),
        # tzdata's posix/ copy of a zone is the zone; Aurora DSQL refuses the prefix (22023).
        ("'posix/Asia/Seoul'", "'Asia/Seoul'"),
    ],
)
def test_a_readable_time_zone_is_written_as_set_time_zone(value: str, written: str) -> None:
    result = _convert(f"SET time_zone = {value}")
    assert result.converted_sql == f"SET TIME ZONE {written}"
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("sql", "as_written"),
    [
        ("SET time_zone = SYSTEM", "SET time_zone = SYSTEM"),
        ("SET time_zone = 'SYSTEM'", "SET time_zone = 'SYSTEM'"),
        ("SET time_zone = DEFAULT", "SET time_zone = DEFAULT"),
        ("SET time_zone = @old_tz", "SET time_zone = @old_tz"),
        ("SET TIME_ZONE = @OLD_TIME_ZONE", "SET TIME_ZONE = @OLD_TIME_ZONE"),
        ("SET time_zone = CONCAT('+0', '9:00')", "SET time_zone = '+0' || '9:00'"),
        ("SET time_zone = 9", "SET time_zone = 9"),
        ("SET time_zone = ''", "SET time_zone = ''"),
        ("SET time_zone = '+15:00'", "SET time_zone = '+15:00'"),
        # A word the zone-name shape takes, but no zone tzdata gives: Aurora DSQL refuses it.
        ("SET time_zone = 'foo'", "SET time_zone = 'foo'"),
        ("SET time_zone = 'Foo/Bar'", "SET time_zone = 'Foo/Bar'"),
        # tzdata's right/ copy counts leap seconds: its clock is not the zone's.
        ("SET time_zone = 'right/Asia/Seoul'", "SET time_zone = 'right/Asia/Seoul'"),
        ("SET GLOBAL time_zone = '+09:00'", "SET GLOBAL time_zone = '+09:00'"),
        ("SET PERSIST time_zone = '+09:00'", "SET PERSIST time_zone = '+09:00'"),
        ("SET PERSIST_ONLY time_zone = 'UTC'", "SET PERSIST_ONLY time_zone = 'UTC'"),
        ("SET @@global.time_zone = '+09:00'", "SET @@global.time_zone = '+09:00'"),
        ("SET @@persist.time_zone = '+09:00'", "SET @@persist.time_zone = '+09:00'"),
    ],
)
def test_a_time_zone_the_conversion_cannot_write_is_left_as_written_for_review(
    sql: str, as_written: str
) -> None:
    result = _convert(sql)
    assert result.converted_sql == as_written
    assert result.classification is Classification.MANUAL
    assert len(_time_zone_notes(result)) == 1
    assert CODE_MIXED_CASE_NAME not in _codes(result)


def test_a_time_zone_variable_keeps_its_user_variable_note() -> None:
    from dsql_migrator.core.query_converter import CODE_TIME_ZONE, CODE_USER_VARIABLE

    result = _convert("SET time_zone = @old_tz")
    assert _codes(result) == {CODE_TIME_ZONE, CODE_USER_VARIABLE}
    (note,) = _time_zone_notes(result)
    assert note.startswith("time_zone is set to @old_tz, which the conversion cannot read as a zone.")
    assert "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE for a fixed offset" in note


def test_each_time_zone_note_says_why_and_what_to_write() -> None:
    (system,) = _time_zone_notes(_convert("SET time_zone = SYSTEM"))
    assert system.startswith(
        "time_zone = SYSTEM gives the session the MySQL server's own zone, its host's "
        "(@@system_time_zone), and DEFAULT the server's GLOBAL time_zone (@@GLOBAL.time_zone): "
        "the statement names neither."
    )
    # Not Evaluation's SOURCE_TIME_ZONE, the zone a session starts in (init_connect's, else the
    # GLOBAL time_zone): neither SYSTEM's zone nor, with init_connect, DEFAULT's.
    assert "SOURCE_TIME_ZONE" not in system
    # Without the settings Evaluation reads, the note says Convert writes both from them.
    assert system.endswith(
        " Or run Evaluation, then convert again: from the settings it reads, SYSTEM is written "
        "SET TIME ZONE 'UTC' when the server's own zone is UTC, and DEFAULT as the GLOBAL "
        "time_zone."
    )
    assert _time_zone_notes(_convert("SET time_zone = DEFAULT")) == [system]
    (server,) = _time_zone_notes(_convert("SET GLOBAL time_zone = '+09:00'"))
    assert "Aurora DSQL has no server-wide setting" in server
    assert f"have the application run {_PLUS_NINE} on every new connection." in server
    # A value it cannot read gives no statement of its own.
    (unread,) = _time_zone_notes(_convert("SET GLOBAL time_zone = @tz"))
    assert "run SET TIME ZONE 'Area/City' on every new connection." in unread
    (foo,) = _time_zone_notes(_convert("SET time_zone = 'foo'"))
    assert foo.startswith("time_zone is set to 'foo', which the conversion cannot read as a zone.")


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        (
            "SET NAMES utf8mb4, time_zone = '+00:00'",
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'",
        ),
        ("SET time_zone = '+09:00', sql_mode = ''", f"{_PLUS_NINE}; SET sql_mode = ''"),
        (
            "SET @a = 1, time_zone = 'US/Eastern'",
            "SET @a = 1; SET TIME ZONE 'America/New_York'",
        ),
    ],
)
def test_a_set_of_several_variables_has_its_time_zone_written_as_a_set_of_its_own(
    sql: str, converted: str
) -> None:
    # v0.1.597: one SET per setting (it was left as written, with the statement to run).
    result = _convert(sql)
    assert result.converted_sql == converted
    assert _time_zone_notes(result) == []


def test_a_scope_keyword_holds_for_the_assignments_after_it() -> None:
    # As in MySQL: SET GLOBAL a = ..., b = ... sets both GLOBAL.
    result = _convert("SET GLOBAL sql_mode = '', time_zone = '+00:00'")
    assert result.converted_sql == "SET GLOBAL sql_mode = ''; SET GLOBAL time_zone = '+00:00'"
    (note,) = _time_zone_notes(result)
    assert "Aurora DSQL has no server-wide setting" in note
    result = _convert("SET GLOBAL sql_mode = '', SESSION time_zone = '+00:00'")
    assert result.converted_sql == "SET GLOBAL sql_mode = ''; SET TIME ZONE 'UTC'"
    assert _time_zone_notes(result) == []


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("/* app */ SET time_zone = '+09:00'", f"/* app */ {_PLUS_NINE}"),
        ("SET time_zone = 'UTC' /* d */", "/* d */ SET TIME ZONE 'UTC'"),
        # Outside the block's transaction: before its BEGIN, or after its COMMIT / ROLLBACK.
        (
            "SET time_zone='+09:00'; BEGIN; SELECT 1; COMMIT",
            f"{_PLUS_NINE}; BEGIN; SELECT 1; COMMIT",
        ),
        (
            "START TRANSACTION; SELECT 1; ROLLBACK; SET time_zone = 'Asia/Seoul'",
            "BEGIN; SELECT 1; ROLLBACK; SET TIME ZONE 'Asia/Seoul'",
        ),
    ],
)
def test_a_time_zone_in_a_block_or_with_a_comment_is_written_in_place(sql: str, expected: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("sql", "expected", "statement"),
    [
        (
            "START TRANSACTION; SET time_zone = '+09:00'; UPDATE t SET d = NOW(); ROLLBACK",
            f"BEGIN; {_PLUS_NINE}; UPDATE t SET d = DATE_TRUNC('second', LOCALTIMESTAMP); "
            "ROLLBACK",
            _PLUS_NINE,
        ),
        (
            "BEGIN; SET time_zone='+09:00'; SELECT 1; COMMIT",
            f"BEGIN; {_PLUS_NINE}; SELECT 1; COMMIT",
            _PLUS_NINE,
        ),
        # A transaction the block leaves open, and one a ROLLBACK TO a savepoint keeps open.
        ("BEGIN; SET time_zone = 'UTC'", "BEGIN; SET TIME ZONE 'UTC'", "SET TIME ZONE 'UTC'"),
        (
            "BEGIN; SAVEPOINT sp; ROLLBACK TO sp; SET time_zone = 'Asia/Seoul'; COMMIT",
            "BEGIN; SAVEPOINT sp; ROLLBACK TO sp; SET TIME ZONE 'Asia/Seoul'; COMMIT",
            "SET TIME ZONE 'Asia/Seoul'",
        ),
    ],
)
def test_a_time_zone_set_inside_a_transaction_is_written_and_flagged(
    sql: str, expected: str, statement: str
) -> None:
    # MySQL's system variables are not transactional: the zone stays set after a ROLLBACK.
    # Aurora DSQL, as PostgreSQL, undoes a SET made in a transaction that does not commit --
    # a ROLLBACK, or a COMMIT that fails with 40001 -- and the session is back in UTC.
    result = _convert(sql)
    assert result.converted_sql == expected
    assert result.classification is Classification.MANUAL
    assert _time_zone_notes(result) == [
        f"{statement} is written inside a transaction. MySQL keeps a time_zone set there when "
        "the transaction rolls back; Aurora DSQL, as PostgreSQL does, undoes a SET made in a "
        "transaction that does not commit -- a ROLLBACK, or a COMMIT that fails with 40001 -- "
        "and the session goes back to its earlier zone (UTC unless it set one). Run "
        f"{statement} outside the transaction, on every new connection."
    ]
    assert len(result.warnings) == 1


def test_one_note_for_a_time_zone_set_twice_alike() -> None:
    result = _convert("BEGIN; SET time_zone = SYSTEM; SELECT 1; SET time_zone = SYSTEM; COMMIT")
    assert len(_time_zone_notes(result)) == 1


@pytest.mark.parametrize(
    "sql",
    [
        "SET time_zone = SYSTEM",
        "SET time_zone = DEFAULT",
        "SET time_zone = @old_tz",
        "SET time_zone = '+15:00'",
        "SET time_zone = 'foo'",
        "SET GLOBAL time_zone = '+09:00'",
        "SET GLOBAL time_zone = @tz",
        # A SET of several is one SET per setting since v0.1.597, except in a routine's body.
        "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4, time_zone = '+09:00'; END",
        "CREATE PROCEDURE p() BEGIN SET time_zone = '-05:30', sql_mode = ''; END",
    ],
)
def test_no_time_zone_note_offers_an_offset_as_a_zone_name(sql: str) -> None:
    notes = _time_zone_notes(_convert(sql))
    assert notes
    for note in notes:
        assert "SET TIME ZONE '+" not in note and "SET TIME ZONE '-" not in note


@pytest.mark.parametrize(
    ("settings", "system", "default"),
    [
        # The server reports UTC: SYSTEM is UTC, and DEFAULT (GLOBAL time_zone SYSTEM) too.
        ({"time_zone": "SYSTEM", "system_time_zone": "UTC"}, "'UTC'", "'UTC'"),
        # SYSTEM is the server's own zone, not its GLOBAL time_zone; DEFAULT is that.
        ({"time_zone": "Asia/Seoul", "system_time_zone": "UTC"}, "'UTC'", "'Asia/Seoul'"),
        ({"time_zone": "+09:00", "system_time_zone": "UTC"}, "'UTC'", "INTERVAL '+09:00' HOUR TO MINUTE"),
        # DEFAULT is the GLOBAL value, not the one init_connect sets.
        (
            {"time_zone": "US/Eastern", "time_zone (init_connect)": "UTC"},
            None,
            "'America/New_York'",
        ),
        # An abbreviation tells no zone.
        ({"time_zone": "SYSTEM", "system_time_zone": "KST"}, None, None),
        ({"system_time_zone": "UTC"}, "'UTC'", None),
        ({}, None, None),
    ],
)
def test_system_and_default_are_written_as_the_zone_evaluation_read(
    settings: dict, system: "str | None", default: "str | None"
) -> None:
    converter = QueryConverter(server_settings=settings)
    for sql, written in (
        ("SET time_zone = SYSTEM", system),
        ("SET SESSION time_zone = 'system'", system),
        ("SET time_zone = DEFAULT", default),
    ):
        result = converter.convert(sql)
        if written is None:
            assert result.classification is Classification.MANUAL, sql
            (note,) = _time_zone_notes(result)
            # Run Evaluation and convert again only when it has not read the settings: once it
            # has, they do not tell the zone, and the note names what to look up instead.
            assert ("Or run Evaluation, then convert again" in note) is (not settings), sql
            assert "@@system_time_zone" in note and "@@GLOBAL.time_zone" in note, sql
        else:
            assert result.converted_sql == f"SET TIME ZONE {written}", sql
            assert result.warnings == [], sql
    # The server's default is never written for the session, whatever the settings.
    assert converter.convert("SET GLOBAL time_zone = SYSTEM").classification is Classification.MANUAL


def test_a_postgresql_source_is_left_as_before_and_another_mysql_setting_is_flagged() -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.core.query_converter import CODE_SESSION_SETTING

    postgres = QueryConverter(source_type=SourceType.POSTGRES)
    for sql in ("SET TIME ZONE 'UTC'", "SET timezone = 'UTC'", "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE"):
        result = postgres.convert(sql)
        assert result.converted_sql == sql
        assert result.classification is Classification.AUTO
    # v0.1.595: MySQL's sql_mode, which Aurora DSQL has no parameter for (42704), was Automatic.
    result = _convert("SET sql_mode = ''")
    assert result.converted_sql == "SET sql_mode = ''"
    assert result.classification is Classification.MANUAL
    assert [warning.code for warning in result.warnings] == [CODE_SESSION_SETTING]
