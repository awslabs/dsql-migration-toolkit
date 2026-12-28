# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Statements Aurora DSQL refuses, which the Query Converter graded "Converted cleanly".

Its DML is INSERT, UPDATE and DELETE only (a MERGE is refused, 0A000), it has no TRUNCATE
and no temporary tables, it takes an identity only on a bigint column with its CACHE stated
and a sequence only with CACHE 1 or at least 65536, and its ALTER TABLE has DROP NOT NULL but
no SET NOT NULL. A PostgreSQL ALTER TABLE sqlglot read only as written was checked for its
ADD CONSTRAINTs alone; MySQL's DROP INDEX / FOREIGN KEY / PRIMARY KEY passed through; and
the CREATE INDEX ASYNC the converter's own notes give was mangled into ``CREATE INDEX ASYNC
ON ix ON T(a)``.
"""

from __future__ import annotations

from typing import Any

import re

import pytest
import sqlglot

from dsql_migrator.core.assessor import _MAX_KEY_COLUMNS
from dsql_migrator.core.converter import (
    _BTREE_METHOD_LOST,
    _BTREE_METHOD_LOST_ADVICE,
    _BTREE_ONLY,
    _BTREE_SERVES_THE_SAME,
    _JSON_EXPRESSION_INDEX_ADVICE,
    _prefix_index_message,
    _unsupported_index_type_message,
)
import dsql_migrator.core.query_converter as qc
from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_INDEX_ASYNC,
    _ADD_COLUMN_CONSTRAINT,
    _ALTER_COLUMN_TYPE,
    _DROP_FOREIGN_KEY,
    _DROP_PRIMARY_KEY,
    _CREATE_TABLE_AS_NOTE,
    _MATERIALIZED_VIEW_NOTE,
    _MERGE_NOTE,
    _QUALIFIED_INDEX_NAME,
    _UNREAD_MYSQL_INDEX_CLAUSES,
    _index_collation_note,
    _SEQUENCE_CACHE_NOTE,
    _SET_NOT_NULL,
    _TEMPORARY_NOTE,
    _TRUNCATE_NOTE,
    _UNREAD_ALTER_COLUMN,
    QueryConverter,
    StatementKind,
    _MySqlQueryDialect,
    _PostgresQueryDialect,
    _identity_options,
    _with_async_index,
    _with_nulls_distinct,
    _without_async_index,
    classify_statement,
)
from dsql_migrator.core.query_playground import ProbeMode, ProbeOutcome, probe_statement
from tests._rendered_query import rendered

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL
SOURCES = ["mysql", "postgresql"]


def _convert(source: str, sql: str, *, pretty: bool = False):
    source_type = SourceType.POSTGRES if source == "postgresql" else SourceType.MYSQL
    return QueryConverter(source_type=source_type).convert(sql, pretty=pretty)


def _pg(sql: str):
    return _convert("postgresql", sql)


def _mysql(sql: str):
    return _convert("mysql", sql)


def _beside_the_routine(result):
    """``result`` without the note a MySQL procedure or function gets of its own (Review needed,
    tests/test_v602_stored_programs.py), for what the converter says of the statements in or
    after it."""
    warnings = [w for w in result.warnings if w.code != qc.CODE_STORED_PROGRAM]
    return result.model_copy(
        update={"warnings": warnings, "classification": qc._overall_classification(warnings)}
    )


def _notes(result) -> list[tuple[str, str]]:
    return [(w.code, w.message) for w in result.warnings]


# --- MERGE --------------------------------------------------------------------------------------


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    "sql",
    [
        "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a "
        "WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, s.a)",
        "WITH s AS (SELECT 1 AS id) MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "MERGE INTO t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN MATCHED THEN DELETE",
    ],
)
def test_a_merge_is_flagged(source: str, sql: str) -> None:
    # "Converted cleanly"; Aurora DSQL refuses it (unsupported statement type: MERGE, 0A000).
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert _notes(result) == [("MERGE", _MERGE_NOTE)]
    assert result.statement_kind is StatementKind.DML  # never sent to the target


def test_the_merge_note_says_what_to_write_instead() -> None:
    assert "INSERT ... ON CONFLICT (key) DO UPDATE" in _MERGE_NOTE
    assert "WHERE NOT EXISTS" in _MERGE_NOTE and "WHEN MATCHED THEN DELETE" in _MERGE_NOTE


def test_an_insert_on_conflict_is_not_a_merge() -> None:
    result = _pg("INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 2")
    assert result.classification is AUTO and result.warnings == []


_MERGE = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"


@pytest.mark.parametrize(
    "sql",
    [
        f"EXPLAIN {_MERGE}",
        f"EXPLAIN ANALYZE VERBOSE {_MERGE}",
        f"EXPLAIN (ANALYZE, BUFFERS) {_MERGE}",
        f"PREPARE p AS {_MERGE}",
        "PREPARE p (int) AS MERGE INTO t USING s ON t.id = $1 WHEN MATCHED THEN DELETE",
    ],
)
def test_an_explained_or_prepared_merge_is_flagged(sql: str) -> None:
    # sqlglot reads EXPLAIN and PREPARE only as written: each "Converted cleanly".
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL
    assert _notes(result) == [("MERGE", _MERGE_NOTE)]


@pytest.mark.parametrize(
    "sql",
    [
        "EXPLAIN SELECT merge FROM t",
        'EXPLAIN SELECT 1 AS "MERGE"',
        "EXPLAIN (FORMAT JSON) SELECT merge FROM t",
        "PREPARE p AS SELECT merge FROM t",
    ],
)
def test_an_explained_or_prepared_statement_with_no_merge_is_unflagged(sql: str) -> None:
    assert "MERGE" not in [w.code for w in _pg(sql).warnings]


# --- TRUNCATE -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("mysql", "TRUNCATE TABLE t"),
        ("mysql", "TRUNCATE t"),
        ("postgresql", "TRUNCATE t"),
        ("postgresql", "TRUNCATE TABLE ONLY t RESTART IDENTITY CASCADE"),
        ("postgresql", "TRUNCATE a, b CONTINUE IDENTITY RESTRICT"),
    ],
)
def test_a_truncate_is_flagged(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert _notes(result) == [("TRUNCATE", _TRUNCATE_NOTE)]
    assert "DELETE FROM" in _TRUNCATE_NOTE and "3,000 rows" in _TRUNCATE_NOTE


@pytest.mark.parametrize("source", SOURCES)
def test_a_delete_is_no_truncate(source: str) -> None:
    result = _convert(source, "DELETE FROM t WHERE id < 3000")
    assert result.classification is AUTO and result.warnings == []


# --- A PostgreSQL ALTER TABLE sqlglot reads only as written: its columns, from its tokens -------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "ALTER TABLE t ADD COLUMN a int NOT NULL DEFAULT 0, ADD CHECK (b > 0) NOT VALID",
            [("ALTER_COLUMN", f"Column a: {_ADD_COLUMN_CONSTRAINT}")],
        ),
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER COLUMN b TYPE bigint",
            [("ALTER_COLUMN", f"Column b: {_ALTER_COLUMN_TYPE}")],
        ),
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER COLUMN b SET DATA TYPE bigint",
            [("ALTER_COLUMN", f"Column b: {_ALTER_COLUMN_TYPE}")],
        ),
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER b SET NOT NULL",
            [("ALTER_COLUMN", f"Column b: {_SET_NOT_NULL}")],
        ),
        # A column named "type": its change is SET NOT NULL, not a new type.
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER COLUMN type SET NOT NULL",
            [("ALTER_COLUMN", f"Column type: {_SET_NOT_NULL}")],
        ),
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ADD COLUMN IF NOT EXISTS d serial8",
            [("ALTER_COLUMN", f"Column d: {_ADD_COLUMN_CONSTRAINT}")],
        ),
    ],
)
def test_an_unread_pg_alters_column_change_is_flagged(sql: str, expected: list) -> None:
    # Each was "Converted cleanly": only its ADD CONSTRAINTs were checked.
    result = _pg(sql)
    assert result.converted_sql == sql  # read only as written
    assert result.classification is MANUAL
    assert _notes(result) == expected


@pytest.mark.parametrize(
    ("sql", "column", "written", "target"),
    [
        (
            "ALTER TABLE t ADD COLUMN tags text[], ADD CONSTRAINT u UNIQUE USING INDEX ix",
            "tags", "text[]", "jsonb",
        ),
        (
            'ALTER TABLE IF EXISTS ONLY s."T" * ADD CHECK (a > 0) NOT VALID, '
            "ADD c numeric(10, 2) ARRAY",
            "c", "numeric(10, 2) ARRAY", "jsonb",
        ),
        (
            "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ADD COLUMN m money",
            "m", "money", "numeric(23,4)",
        ),
    ],
)
def test_an_unread_pg_alters_column_type_is_flagged(
    sql: str, column: str, written: str, target: str
) -> None:
    result = _pg(sql)
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "COLUMN_TYPE"
    assert note.message == (
        f"Column {column}: Aurora DSQL has no {written} column type, and the converter could "
        "read this ALTER TABLE only as written, so the type is left as written: make it "
        f"{target}, as Schema Conversion does."
    )


@pytest.mark.parametrize(
    "sql",
    [
        # Only constraints, each NOT VALID: as before.
        "ALTER TABLE t ADD CONSTRAINT a CHECK (x > 0) NOT VALID, "
        "ADD CONSTRAINT b CHECK (y > 0) NOT VALID",
        "ALTER TABLE t ADD CONSTRAINT uq UNIQUE USING INDEX ix, ADD CHECK (a > 0) NOT VALID",
        # A bare column of a type Aurora DSQL has, and an ALTER COLUMN it takes.
        "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ADD COLUMN c int",
        "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER COLUMN c SET DEFAULT 'TYPE'",
        "ALTER TABLE t ADD CHECK (a > 0) NOT VALID, ALTER COLUMN c DROP NOT NULL",
    ],
)
def test_an_unread_pg_alter_dsql_takes_is_unflagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


# --- serial / identity: a bigint identity with its CACHE, as Schema Conversion writes a key ------


_IDENTITY = "GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)"


@pytest.mark.parametrize(
    ("column", "converted", "says"),
    [
        ("id serial PRIMARY KEY", f"id BIGINT {_IDENTITY} PRIMARY KEY", "SERIAL is written"),
        ("id smallserial PRIMARY KEY", f"id BIGINT {_IDENTITY} PRIMARY KEY", "SMALLSERIAL"),
        ("id serial4 PRIMARY KEY", f"id BIGINT {_IDENTITY} PRIMARY KEY", "SERIAL4"),
        ("id bigserial PRIMARY KEY", f"id BIGINT {_IDENTITY} PRIMARY KEY", "BIGSERIAL"),
        (
            "id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
            "id BIGINT GENERATED ALWAYS AS IDENTITY (CACHE 65536) PRIMARY KEY",
            "GENERATED ALWAYS AS IDENTITY is written",
        ),
        (
            "id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY",
            f"id BIGINT {_IDENTITY} PRIMARY KEY",
            "GENERATED BY DEFAULT AS IDENTITY is written",
        ),
        (
            "id bigint GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 2) "
            "PRIMARY KEY",
            "id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 2 CACHE "
            "65536) PRIMARY KEY",
            "(START WITH 10 INCREMENT BY 2) is written",
        ),
    ],
)
def test_a_serial_or_identity_column_is_a_bigint_identity_with_its_cache(
    column: str, converted: str, says: str
) -> None:
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE

    # serial was INT GENERATED BY DEFAULT AS IDENTITY NOT NULL, an identity kept its type and
    # had no CACHE: each "Converted cleanly", and Aurora DSQL refused it.
    assert _IDENTITY_CACHE_SIZE == 65536
    result = _pg(f"CREATE TABLE t ({column}, name text)")
    assert result.converted_sql == f"CREATE TABLE t ({converted}, name TEXT)"
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "COLUMN_TYPE"
    assert note.message.startswith("Column id: ") and says in note.message
    assert "with its CACHE stated" in note.message and "CACHE 1 keeps them" in note.message
    widened = not column.startswith(("id big", "id bigserial"))
    assert ("widened from" in note.message) is widened


def test_a_widened_identity_names_its_integer() -> None:
    result = _pg("CREATE TABLE t (a smallserial PRIMARY KEY, b int GENERATED ALWAYS AS IDENTITY)")
    a_note, b_note = (w.message for w in result.warnings)
    assert "widened from smallint to bigint" in a_note
    assert "widened from integer to bigint" in b_note


@pytest.mark.parametrize(
    ("column", "converted", "says"),
    [
        (
            # sqlglot wrote a MINVALUE / MAXVALUE only beside START, INCREMENT or CYCLE.
            "id bigint GENERATED BY DEFAULT AS IDENTITY (MINVALUE 1 MAXVALUE 1000) PRIMARY KEY",
            "id BIGINT GENERATED BY DEFAULT AS IDENTITY (MINVALUE 1 MAXVALUE 1000 CACHE 65536) "
            "PRIMARY KEY",
            "GENERATED BY DEFAULT AS IDENTITY (MINVALUE 1 MAXVALUE 1000) is written",
        ),
        (
            # ... and MAXVALUE 100CYCLE, which PostgreSQL refuses.
            "id bigint GENERATED BY DEFAULT AS IDENTITY (MAXVALUE 100 CYCLE) PRIMARY KEY",
            "id BIGINT GENERATED BY DEFAULT AS IDENTITY (MAXVALUE 100 CYCLE CACHE 65536) "
            "PRIMARY KEY",
            "GENERATED BY DEFAULT AS IDENTITY (MAXVALUE 100 CYCLE) is written",
        ),
        (
            "id int GENERATED ALWAYS AS IDENTITY (CYCLE) PRIMARY KEY",
            "id BIGINT GENERATED ALWAYS AS IDENTITY (CYCLE CACHE 65536) PRIMARY KEY",
            "GENERATED ALWAYS AS IDENTITY (CYCLE) is written",
        ),
        (
            "id bigint GENERATED ALWAYS AS IDENTITY (START WITH 5 INCREMENT BY 2 MINVALUE 5 "
            "MAXVALUE 99 CYCLE) PRIMARY KEY",
            "id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 5 INCREMENT BY 2 MINVALUE 5 "
            "MAXVALUE 99 CYCLE CACHE 65536) PRIMARY KEY",
            "GENERATED ALWAYS AS IDENTITY (START WITH 5 INCREMENT BY 2 MINVALUE 5 MAXVALUE 99 "
            "CYCLE) is written",
        ),
    ],
)
def test_an_identitys_options_are_each_kept(column: str, converted: str, says: str) -> None:
    result = _pg(f"CREATE TABLE t ({column})")
    assert result.converted_sql == f"CREATE TABLE t ({converted})"
    (note,) = result.warnings
    assert note.code == "COLUMN_TYPE" and says in note.message
    assert f"is written BIGINT {converted[len('id BIGINT '):-len(' PRIMARY KEY')]}," in note.message


def test_an_identitys_no_cycle_is_kept() -> None:
    # sqlglot reads no NO CYCLE in an identity's options; one it would read stays NO CYCLE.
    from sqlglot import exp

    identity = exp.GeneratedAsIdentityColumnConstraint(
        this=False, start=exp.Literal.number(1), cycle=False
    )
    assert _identity_options(identity) == ["START WITH 1", "NO CYCLE"]


def test_a_computed_column_is_no_identity() -> None:
    sql = "CREATE TABLE t (id BIGINT PRIMARY KEY, n INT GENERATED ALWAYS AS (id + 1) STORED)"
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize("kind", ["serial", "bigserial", "smallserial"])
def test_an_added_serial_column_is_flagged(kind: str) -> None:
    # "Converted cleanly", while ADD COLUMN c bigint GENERATED ... AS IDENTITY was flagged:
    # Aurora DSQL's ADD COLUMN takes no identity.
    result = _pg(f"ALTER TABLE t ADD COLUMN c {kind}")
    assert result.classification is MANUAL
    assert _notes(result) == [("ALTER_COLUMN", f"Column c: {_ADD_COLUMN_CONSTRAINT}")]


def test_an_added_bigint_column_is_unflagged() -> None:
    result = _pg("ALTER TABLE t ADD COLUMN c bigint")
    assert result.classification is AUTO and result.warnings == []


# --- CREATE / ALTER SEQUENCE: CACHE 1 or at least 65536 -----------------------------------------


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    "sql",
    [
        "CREATE SEQUENCE s",
        "CREATE SEQUENCE s CACHE 100",
        "CREATE SEQUENCE s CACHE 2",
        "CREATE SEQUENCE s START WITH 1 INCREMENT BY 1 CACHE 65535",
    ],
)
def test_a_sequence_cache_dsql_refuses_is_flagged(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert _notes(result) == [("SEQUENCE_CACHE", _SEQUENCE_CACHE_NOTE)]


@pytest.mark.parametrize(
    "sql",
    [
        # sqlglot reads these only as written: told from their words.
        "ALTER SEQUENCE s CACHE 100",
        "CREATE SEQUENCE s NO MAXVALUE CACHE 100",
    ],
)
def test_an_unread_pg_sequence_cache_dsql_refuses_is_flagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert _notes(result) == [("SEQUENCE_CACHE", _SEQUENCE_CACHE_NOTE)]


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        *(
            (source, sql)
            for source in SOURCES
            for sql in (
                "CREATE SEQUENCE s CACHE 1",
                "CREATE SEQUENCE s CACHE 65536",
                "CREATE SEQUENCE s START WITH 1 INCREMENT BY 1 CACHE 100000",
            )
        ),
        ("postgresql", "ALTER SEQUENCE s CACHE 65536"),
        # An ALTER SEQUENCE that states no CACHE keeps the sequence's own.
        ("postgresql", "ALTER SEQUENCE s RESTART WITH 5"),
        ("postgresql", "CREATE SEQUENCE s NO MAXVALUE CACHE 65536"),
    ],
)
def test_a_sequence_cache_dsql_takes_is_unflagged(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("sql", "refused"),
    [
        # Read only as written: CACHE is read after the sequence's name, which may be cache.
        ("CREATE SEQUENCE cache NO MAXVALUE CACHE 65536", False),
        ("CREATE SEQUENCE cache NO MAXVALUE CACHE 100", True),
        ("ALTER SEQUENCE IF EXISTS s.cache CACHE 100", True),
        ("ALTER SEQUENCE IF EXISTS cache RESTART WITH 5", False),
    ],
)
def test_an_unread_sequence_named_cache(sql: str, refused: bool) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert (_notes(result) == [("SEQUENCE_CACHE", _SEQUENCE_CACHE_NOTE)]) is refused


# --- ALTER COLUMN ... SET NOT NULL ---------------------------------------------------------------


@pytest.mark.parametrize("source", SOURCES)
def test_set_not_null_is_flagged(source: str) -> None:
    result = _convert(source, "ALTER TABLE t ALTER COLUMN a SET NOT NULL")
    assert result.converted_sql == "ALTER TABLE t ALTER COLUMN a SET NOT NULL"
    assert result.classification is MANUAL
    assert _notes(result) == [("ALTER_COLUMN", f"Column a: {_SET_NOT_NULL}")]
    assert "DROP NOT NULL but no SET NOT NULL" in _SET_NOT_NULL
    assert "CHECK (column IS NOT NULL)" in _SET_NOT_NULL and "NOT VALID" in _SET_NOT_NULL


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE t ALTER COLUMN a DROP NOT NULL",
        "ALTER TABLE t ALTER COLUMN a SET DEFAULT 0",
        "ALTER TABLE t ALTER COLUMN a DROP DEFAULT",
    ],
)
def test_an_alter_column_dsql_takes_is_unflagged(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    "change",
    [
        "SET STATISTICS 10",
        "SET STORAGE PLAIN",
        "SET COMPRESSION pglz",
        "SET (n_distinct = 100)",
        "SET GENERATED ALWAYS",
        "SET INCREMENT BY 2",
        # The statement whole: its other action is read, this one is not.
        "SET STATISTICS 10, ALTER COLUMN b SET DEFAULT 1",
    ],
)
def test_an_alter_column_sqlglot_misreads_is_left_as_written(change: str) -> None:
    # Was ALTER COLUMN a DROP DEFAULT, <change>: a DROP DEFAULT the statement never asked for,
    # "Converted cleanly".
    result = _pg(f"ALTER TABLE t ALTER COLUMN a {change}")
    assert result.converted_sql is None
    assert result.classification is MANUAL and result.statement_kind is StatementKind.DDL
    assert _notes(result)[0] == ("ALTER_COLUMN", f"Column a: {_UNREAD_ALTER_COLUMN}")
    # Test on target sends the statement as written, in a transaction rolled back.
    assert result.test_as_written is True
    assert [w.code for w in result.warnings] == ["ALTER_COLUMN", "TEST_AS_WRITTEN"]


def test_the_unread_alter_column_note_says_test_it_on_the_target() -> None:
    assert "test it on the target" in _UNREAD_ALTER_COLUMN
    assert "SET DEFAULT, DROP DEFAULT, DROP NOT NULL" in _UNREAD_ALTER_COLUMN


@pytest.mark.parametrize(
    "sql",
    [
        # sqlglot reads these only as written, so they stay as written: noted.
        "ALTER TABLE t ALTER COLUMN a RESET (n_distinct)",
        "ALTER TABLE t ALTER COLUMN b DROP IDENTITY, ALTER COLUMN a RESET (n_distinct)",
    ],
)
def test_an_unread_pg_alter_column_form_is_flagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert _notes(result) == [("ALTER_COLUMN", f"Column a: {_UNREAD_ALTER_COLUMN}")]


@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE t ALTER COLUMN a DROP IDENTITY",
        "ALTER TABLE t ALTER COLUMN a DROP EXPRESSION",
        "ALTER TABLE t ALTER COLUMN a RESTART WITH 5",
    ],
)
def test_an_unread_pg_alter_column_form_dsql_lists_is_unflagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


# --- MySQL's ALTER TABLE ... DROP INDEX / FOREIGN KEY / PRIMARY KEY -------------------------------


def test_a_mysql_drop_index_is_flagged_with_its_own_statement() -> None:
    # A PostgreSQL syntax error, "Converted cleanly".
    result = _mysql("ALTER TABLE p.t DROP INDEX ix")
    assert result.converted_sql == "ALTER TABLE p.t DROP INDEX ix"
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "MYSQL_ONLY_DDL"
    assert "DROP INDEX p.ix" in note.message and "<table>_<index>" in note.message


def test_a_mysql_drop_foreign_key_is_written_drop_constraint() -> None:
    result = _mysql("ALTER TABLE t DROP FOREIGN KEY fk_order")
    assert result.converted_sql == "ALTER TABLE t DROP CONSTRAINT fk_order"
    assert result.classification is MANUAL
    assert _notes(result) == [("MYSQL_ONLY_DDL", _DROP_FOREIGN_KEY)]


def test_a_mysql_drop_primary_key_is_flagged() -> None:
    result = _mysql("ALTER TABLE t DROP PRIMARY KEY")
    assert result.converted_sql == "ALTER TABLE t DROP PRIMARY KEY"
    assert result.classification is MANUAL
    assert _notes(result) == [("MYSQL_ONLY_DDL", _DROP_PRIMARY_KEY)]


@pytest.mark.parametrize(
    "sql", ["ALTER TABLE t DROP COLUMN c", "ALTER TABLE t DROP CONSTRAINT fk_order"]
)
def test_a_mysql_drop_dsql_takes_is_unflagged(sql: str) -> None:
    result = _mysql(sql)
    assert result.converted_sql == sql
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("sql", "converted", "options"),
    [
        # "Converted cleanly" as written, a syntax error on Aurora DSQL.
        ("DROP INDEX ix ON t", "DROP INDEX ix", False),
        # sqlglot read neither (a parse error).
        ("DROP INDEX `ix` ON `s`.`t`", 'DROP INDEX "s"."ix"', False),
        ("DROP INDEX ix ON s.t ALGORITHM = INPLACE LOCK = NONE", "DROP INDEX s.ix", True),
        ("DROP INDEX ix ON t LOCK DEFAULT", "DROP INDEX ix", True),
    ],
)
def test_a_mysql_drop_index_on_a_table_is_written_as_aurora_dsql_drops_one(
    sql: str, converted: str, options: bool
) -> None:
    result = _mysql(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL and result.statement_kind is StatementKind.DDL
    (note,) = result.warnings
    assert note.code == "MYSQL_ONLY_DDL"
    assert "without its ON table" in note.message and "<table>_<index>" in note.message
    assert ("ALGORITHM / LOCK" in note.message) is options


def test_a_mysql_drop_index_in_a_block_is_written_in_each_statement() -> None:
    result = _mysql("DROP INDEX ix ON t; DROP INDEX iy ON s.u")
    assert result.converted_sql == "DROP INDEX ix; DROP INDEX s.iy"
    assert [w.code for w in result.warnings] == ["MYSQL_ONLY_DDL"]


def test_a_mysql_drop_index_primary_is_the_primary_key() -> None:
    result = _mysql("DROP INDEX `PRIMARY` ON t")
    assert result.converted_sql == 'DROP INDEX "PRIMARY" ON t'
    assert result.classification is MANUAL
    assert _notes(result) == [("MYSQL_ONLY_DDL", _DROP_PRIMARY_KEY)]


def test_a_mysql_rename_index_is_flagged() -> None:
    result = _mysql("ALTER TABLE s.t RENAME INDEX a TO b")
    assert result.converted_sql == "ALTER TABLE s.t RENAME INDEX a TO b"
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "MYSQL_ONLY_DDL"
    assert "ALTER INDEX s.a RENAME TO b" in note.message and "test it on the target" in note.message
    assert "DROP INDEX s.a" in note.message and "CREATE INDEX ASYNC" in note.message


@pytest.mark.parametrize("visibility", ["INVISIBLE", "VISIBLE"])
def test_a_mysql_index_visibility_is_flagged(visibility: str) -> None:
    result = _mysql(f"ALTER TABLE t ALTER INDEX ix {visibility}")
    assert result.converted_sql == f"ALTER TABLE t ALTER INDEX ix {visibility}"
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "MYSQL_ONLY_DDL"
    assert "no invisible indexes" in note.message and "DROP INDEX ix" in note.message


# --- Temporary tables ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("mysql", "CREATE TEMPORARY TABLE tt (id INT)"),
        ("postgresql", "CREATE TEMPORARY TABLE tt (id int)"),
        ("postgresql", "CREATE TEMP TABLE tt (id int)"),
        ("postgresql", "CREATE TEMPORARY TABLE tt AS SELECT * FROM t"),
        ("postgresql", "CREATE OR REPLACE TEMP VIEW v AS SELECT 1"),
        ("postgresql", "SELECT * INTO TEMP tt FROM t"),
        # sqlglot reads ON COMMIT DROP only as written.
        ("postgresql", "CREATE TEMPORARY TABLE tt (id int) ON COMMIT DROP"),
    ],
)
def test_a_temporary_table_is_flagged(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert ("TEMPORARY_TABLE", _TEMPORARY_NOTE) in _notes(result)
    assert result.statement_kind is StatementKind.DDL


@pytest.mark.parametrize("source", SOURCES)
def test_a_regular_table_is_no_temporary_one(source: str) -> None:
    result = _convert(source, "CREATE TABLE tt (id INT PRIMARY KEY)")
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # Read only as written, their words were split on spaces: a name temp, temporary or
        # sequence was read as the keyword (TEMPORARY_TABLE, SEQUENCE_CACHE). A CREATE INDEX
        # with NULLS NOT DISTINCT was read only as written too; it is read now.
        (
            "CREATE UNIQUE INDEX ASYNC temp ON t (a) NULLS NOT DISTINCT",
            "CREATE UNIQUE INDEX ASYNC temp ON t(a) NULLS NOT DISTINCT",
        ),
        ("CREATE SCHEMA temp AUTHORIZATION admin", "CREATE SCHEMA temp AUTHORIZATION admin"),
        (
            "CREATE INDEX ASYNC ON sequence (a) NULLS NOT DISTINCT",
            "CREATE INDEX ASYNC ON sequence(a) NULLS NOT DISTINCT",
        ),
        (
            "CREATE INDEX ASYNC ix ON temporary (a) NULLS NOT DISTINCT",
            "CREATE INDEX ASYNC ix ON temporary(a) NULLS NOT DISTINCT",
        ),
        (
            "ALTER TABLE sequence ALTER COLUMN temp DROP IDENTITY",
            "ALTER TABLE sequence ALTER COLUMN temp DROP IDENTITY",
        ),
    ],
)
def test_a_name_temp_or_sequence_is_no_keyword(sql: str, converted: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql and rendered(sql) == converted
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE GLOBAL TEMPORARY TABLE tt (id int) ON COMMIT DELETE ROWS",
        "CREATE TEMP SEQUENCE s CACHE 1",
    ],
)
def test_a_temporary_head_is_flagged(sql: str) -> None:
    assert ("TEMPORARY_TABLE", _TEMPORARY_NOTE) in _notes(_pg(sql))


@pytest.mark.parametrize("sql", ["DROP TEMPORARY TABLE IF EXISTS tt", "DROP TEMPORARY TABLE tt"])
def test_a_mysql_drop_temporary_table_is_flagged(sql: str) -> None:
    # "Converted cleanly", as written: PostgreSQL has no DROP TEMPORARY.
    result = _mysql(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL
    assert _notes(result) == [("TEMPORARY_TABLE", _TEMPORARY_NOTE)]


def test_a_mysql_drop_table_is_no_temporary_one() -> None:
    result = _mysql("DROP TABLE IF EXISTS tt")
    assert result.classification is AUTO and result.warnings == []


# --- CREATE INDEX: written as Aurora DSQL takes it (CREATE INDEX ASYNC) --------------------------
#
# Live (gate cluster, 2026-12-23): a plain CREATE [UNIQUE] INDEX is refused (0A000 "unsupported
# mode. please use CREATE INDEX ASYNC."), on an empty table too; so are CONCURRENTLY, USING
# btree (and hash / brin / gist / gin), ASC / DESC, COLLATE, an operator class, WITH (...),
# TABLESPACE and ON ONLY, each 0A000. IF NOT EXISTS, an unnamed index, INCLUDE, WHERE,
# NULLS FIRST / LAST, an expression key, a quoted "async" name and USING btree_index are taken.


def _index_note(result) -> str:
    notes = [w for w in result.warnings if w.code == CODE_INDEX_ASYNC]
    assert len(notes) == 1, result.warnings
    assert notes[0].classification is AUTO
    return notes[0].message


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        ("postgresql", "CREATE INDEX ASYNC ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        (
            "postgresql",
            "CREATE UNIQUE INDEX ASYNC ux ON t (a, b)",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a, b)",
        ),
        (
            "postgresql",
            "  create unique index async if not exists ux on t (a, b)",
            "CREATE UNIQUE INDEX ASYNC IF NOT EXISTS ux ON t(a, b)",
        ),
        ("postgresql", "CREATE INDEX ASYNC ON t (a)", "CREATE INDEX ASYNC ON t(a)"),
        (
            "postgresql",
            "CREATE INDEX ASYNC ix ON t USING btree_index (a)",
            "CREATE INDEX ASYNC ix ON t USING btree_index(a)",
        ),
        # A MySQL index's column sorts its NULLs first, as on the source.
        ("mysql", "CREATE INDEX ASYNC ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)"),
        (
            "mysql",
            "CREATE UNIQUE INDEX ASYNC ux ON t (a, b)",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a NULLS FIRST, b NULLS FIRST)",
        ),
    ],
)
def test_create_index_async_is_written_as_given(
    source: str, sql: str, converted: str, pretty: bool
) -> None:
    # Was CREATE INDEX ASYNC ON ix ON T(a): ASYNC read as the index's name ("Converted
    # cleanly" from PostgreSQL, a bogus function-call note from MySQL). Already ASYNC, with
    # nothing left out: no note, and a PostgreSQL one is the source's own text.
    result = _convert(source, sql, pretty=pretty)
    if source == "postgresql":
        assert result.converted_sql == sql and rendered(sql, pretty=pretty) == converted
    else:
        assert result.converted_sql == converted
    assert result.classification is AUTO and result.warnings == []
    assert result.statement_kind is StatementKind.DDL


def test_create_index_async_after_a_comment_keeps_the_comment() -> None:
    result = _pg("/* build it */ CREATE INDEX ASYNC ix ON t (a)")
    assert result.converted_sql == "/* build it */ CREATE INDEX ASYNC ix ON t (a)"
    assert result.classification is AUTO


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        # Was written as given, which Aurora DSQL refuses (0A000), graded "Converted cleanly".
        ("postgresql", "CREATE INDEX ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        ("postgresql", "CREATE INDEX ix ON t (async)", "CREATE INDEX ASYNC ix ON t(async)"),
        ("postgresql", "CREATE UNIQUE INDEX ux ON t (a)", "CREATE UNIQUE INDEX ASYNC ux ON t(a)"),
        ("postgresql", "CREATE INDEX ON t ((lower(c)))", "CREATE INDEX ASYNC ON t((LOWER(c)))"),
        ("postgresql", "CREATE INDEX ix ON t (lower(c))", "CREATE INDEX ASYNC ix ON t(LOWER(c))"),
        (
            "postgresql",
            "CREATE INDEX IF NOT EXISTS ix ON s.t (a)",
            "CREATE INDEX ASYNC IF NOT EXISTS ix ON s.t(a)",
        ),
        (
            "postgresql",
            "CREATE INDEX ix ON t (a) INCLUDE (b, c)",
            "CREATE INDEX ASYNC ix ON t(a) INCLUDE (b, c)",
        ),
        (
            "postgresql",
            "CREATE INDEX ix ON t (a NULLS FIRST, b NULLS LAST)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST, b)",
        ),
        ("postgresql", 'CREATE INDEX "async" ON t (a)', 'CREATE INDEX ASYNC "async" ON t(a)'),
        ("mysql", "CREATE INDEX ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)"),
        ("mysql", "CREATE INDEX ix ON t (async)", "CREATE INDEX ASYNC ix ON t(async NULLS FIRST)"),
        (
            "mysql",
            "CREATE UNIQUE INDEX ux ON db.t (a, b)",
            "CREATE UNIQUE INDEX ASYNC ux ON db.t(a NULLS FIRST, b NULLS FIRST)",
        ),
        (
            "mysql",
            "CREATE INDEX ix ON t ((lower(name)))",
            "CREATE INDEX ASYNC ix ON t((LOWER(name)) NULLS FIRST)",
        ),
    ],
)
def test_create_index_without_async_is_written_with_it(
    source: str, sql: str, converted: str, pretty: bool
) -> None:
    result = _convert(source, sql, pretty=pretty)
    # sqlglot's pretty print puts an expression key on its own lines.
    assert re.sub(r"\s+\)", ")", re.sub(r"\(\s+", "(", result.converted_sql)) == converted
    assert result.classification is AUTO
    assert result.statement_kind is StatementKind.DDL
    note = _index_note(result)
    assert note.startswith(
        "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC. "
    )
    assert "Left out" not in note


def test_the_index_async_note_says_how_the_build_runs() -> None:
    # Live: the statement returns a job_id; CALL sys.wait_for_job(id) returns one row,
    # succeeded true or false; sys.jobs shows the job.
    assert _index_note(_pg("CREATE INDEX ix ON t (a)")) == (
        "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC. The "
        "statement returns a job id at once, and the index builds in the background. Queries "
        "use the index once it is built. CALL sys.wait_for_job('<job id>') blocks until the "
        "build ends and returns succeeded true or false, and sys.jobs shows the job."
    )


@pytest.mark.parametrize("source", SOURCES)
def test_a_unique_index_note_says_a_duplicate_fails_the_build_not_the_statement(
    source: str,
) -> None:
    # Live: CREATE UNIQUE INDEX ASYNC over duplicate rows returns a job_id, and
    # sys.wait_for_job returns false; the invalid index still refuses duplicates.
    note = _index_note(_convert(source, "CREATE UNIQUE INDEX ux ON t (a)"))
    assert note.endswith(
        "If rows already repeat a key of a UNIQUE index, its build fails later, not the "
        "statement. The invalid index still refuses duplicates until you drop it."
    )
    assert "UNIQUE" not in _index_note(_convert(source, "CREATE INDEX ix ON t (a)"))
    # Already ASYNC: the build already failed later, so nothing to tell.
    assert _convert(source, "CREATE UNIQUE INDEX ASYNC ux ON t (a)").warnings == []


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("sql", "converted", "left_out"),
    [
        ("CREATE INDEX CONCURRENTLY ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)", "CONCURRENTLY"),
        (
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix ON t (a)",
            "CREATE INDEX ASYNC IF NOT EXISTS ix ON t(a)",
            "CONCURRENTLY",
        ),
        ("CREATE INDEX ix ON t USING btree (a)", "CREATE INDEX ASYNC ix ON t(a)", "USING btree"),
        ("CREATE INDEX ix ON t USING BTREE (a)", "CREATE INDEX ASYNC ix ON t(a)", "USING btree"),
        # A DESC key's NULLs order is turned round with it: the btree read backward is the
        # source's order (and a plain key, as Schema Conversion writes it). Keys of one
        # direction only: a mixed list is test_a_key_list_of_mixed_directions_....
        ("CREATE INDEX ix ON t (a DESC)", "CREATE INDEX ASYNC ix ON t(a)", "ASC / DESC"),
        (
            "CREATE INDEX ix ON t (a DESC NULLS LAST, b DESC, c DESC NULLS FIRST)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST, b, c)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        ("CREATE INDEX ix ON t (a ASC, b)", "CREATE INDEX ASYNC ix ON t(a, b)", "ASC / DESC"),
        # A COLLATE that compares as Aurora DSQL's C does (a non-C one is
        # test_a_key_collation_that_is_not_c_...).
        ('CREATE INDEX ix ON t (c COLLATE "C")', "CREATE INDEX ASYNC ix ON t(c)", "COLLATE"),
        ('CREATE INDEX ix ON t (c COLLATE "POSIX")', "CREATE INDEX ASYNC ix ON t(c)", "COLLATE"),
        ('CREATE INDEX ix ON t (c COLLATE "default")', "CREATE INDEX ASYNC ix ON t(c)", "COLLATE"),
        (
            'CREATE INDEX ix ON t (c COLLATE pg_catalog."default")',
            "CREATE INDEX ASYNC ix ON t(c)",
            "COLLATE",
        ),
        (
            "CREATE INDEX ix ON t (c text_pattern_ops)",
            "CREATE INDEX ASYNC ix ON t(c)",
            "the operator class",
        ),
        (
            "CREATE INDEX ix ON t (lower(c) text_pattern_ops)",
            "CREATE INDEX ASYNC ix ON t(LOWER(c))",
            "the operator class",
        ),
        (
            "CREATE INDEX ix ON t (a) WITH (fillfactor = 70)",
            "CREATE INDEX ASYNC ix ON t(a)",
            "WITH (...)",
        ),
        (
            "CREATE INDEX ix ON t (a) TABLESPACE pg_default",
            "CREATE INDEX ASYNC ix ON t(a)",
            "TABLESPACE",
        ),
        # Was a parse error, tested as written.
        ("CREATE INDEX ix ON ONLY t (a)", "CREATE INDEX ASYNC ix ON t(a)", "ONLY"),
        (
            'CREATE INDEX ix ON t (c COLLATE "C" text_pattern_ops DESC)',
            "CREATE INDEX ASYNC ix ON t(c)",
            "ASC / DESC, COLLATE, the operator class",
        ),
    ],
)
def test_a_postgresql_index_is_written_without_what_aurora_dsql_refuses(
    sql: str, converted: str, left_out: str, pretty: bool
) -> None:
    result = _convert("postgresql", sql, pretty=pretty)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    note = _index_note(result)
    them = "them" if "," in left_out else "it"
    assert (
        f"Left out: {left_out}. Aurora DSQL refuses {them}, and its index works the same "
        f"without {them}."
    ) in note


def test_an_async_index_with_a_part_left_out_gets_the_note_without_async_added() -> None:
    # Live: CONCURRENTLY is refused with ASYNC too.
    result = _pg("CREATE INDEX ASYNC CONCURRENTLY ix ON t (a) WITH (fillfactor = 70)")
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON t(a)"
    note = _index_note(result)
    assert note.startswith(
        "Left out: CONCURRENTLY, WITH (...). Aurora DSQL refuses them, and its index works the "
        "same without them."
    )
    assert "ASYNC is added" not in note


@pytest.mark.parametrize(
    ("source", "sql", "converted", "listed", "unique"),
    [
        (
            "postgresql",
            "CREATE UNIQUE INDEX ux_email ON public.users USING btree "
            '(email COLLATE "und-x-icu-ks-level2")',
            "CREATE UNIQUE INDEX ASYNC ux_email ON public.users(email)",
            'ux_email (email COLLATE "und-x-icu-ks-level2")',
            True,
        ),
        (
            "postgresql",
            "CREATE UNIQUE INDEX ASYNC ux ON users (email COLLATE case_insensitive)",
            "CREATE UNIQUE INDEX ASYNC ux ON users(email)",
            "ux (email COLLATE case_insensitive)",
            True,
        ),
        (
            "postgresql",
            'CREATE INDEX ix ON t (c COLLATE "en_US")',
            "CREATE INDEX ASYNC ix ON t(c)",
            'ix (c COLLATE "en_US")',
            False,
        ),
        # A collation named C in another schema is not Aurora DSQL's C.
        (
            "postgresql",
            'CREATE INDEX ix ON t (c COLLATE public."C")',
            "CREATE INDEX ASYNC ix ON t(c)",
            'ix (c COLLATE public."C")',
            False,
        ),
        # A MySQL _ci collation, as Schema Conversion judges a column's.
        (
            "mysql",
            "CREATE UNIQUE INDEX ux ON t (a COLLATE utf8mb4_general_ci)",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a NULLS FIRST)",
            "ux (a COLLATE utf8mb4_general_ci)",
            True,
        ),
    ],
)
def test_a_key_collation_that_is_not_c_is_flagged_as_schema_conversion_flags_a_columns(
    source: str, sql: str, converted: str, listed: str, unique: bool
) -> None:
    # Was AUTO, "Left out: COLLATE. Aurora DSQL refuses it, and its index works the same
    # without it.": a case- or accent-insensitive collation's UNIQUE index refused 'Bob'
    # beside 'bob', and Aurora DSQL's C one accepts both.
    result = _convert(source, sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    assert ("INDEX_FORM", _index_collation_note(listed, unique=unique)) in _notes(result)
    assert not any(
        "COLLATE" in w.message for w in result.warnings if w.code == CODE_INDEX_ASYNC
    )


def test_the_key_collation_note_says_order_and_unique_follow_c() -> None:
    assert _index_collation_note('ux (email COLLATE "x")', unique=True) == (
        'Aurora DSQL refuses a COLLATE on an index key (0A000), so it is left out of ux (email '
        'COLLATE "x"), and the index follows Aurora DSQL\'s C collation instead, by code '
        "point: the data migrates exactly, but ORDER BY order changes on mixed-case or "
        "accented text. A UNIQUE index compares its keys in C too: if the collation was case- "
        "or accent-INSENSITIVE, a UNIQUE index that rejected 'Bob' beside 'bob' will now "
        "accept both. Have the application store a normalised key column (folded at write "
        "time) and index that."
    )
    assert "UNIQUE" not in _index_collation_note('ix (c COLLATE "x")', unique=False)


def test_a_c_and_a_non_c_key_collation_in_one_index_are_told_apart() -> None:
    result = _pg('CREATE INDEX ix ON t (a COLLATE "C", b COLLATE "en_US")')
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON t(a, b)"
    assert ("INDEX_FORM", _index_collation_note('ix (b COLLATE "en_US")', unique=False)) in (
        _notes(result)
    )
    assert "Left out: COLLATE. " in _index_note(result)


_MIXED_DIRECTIONS = (
    "Aurora DSQL refuses it and builds every key ascending, so an ORDER BY that mixes "
    "directions as the source index's keys did is no longer served in index order, and needs "
    "a sort."
)


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("source", "sql", "converted", "turned"),
    [
        (
            "postgresql",
            "CREATE INDEX ix ON t (a DESC, b ASC)",
            "CREATE INDEX ASYNC ix ON t(a, b)",
            False,
        ),
        ("postgresql", "CREATE INDEX ix ON t (a DESC, b)", "CREATE INDEX ASYNC ix ON t(a, b)", False),
        (
            "postgresql",
            "CREATE INDEX ix ON t (a DESC NULLS LAST, b ASC, c ASC NULLS FIRST)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST, b, c NULLS FIRST)",
            True,
        ),
        # A real descending key since MySQL 8.0, its NULLs last.
        (
            "mysql",
            "CREATE INDEX ix ON t (a ASC, b DESC)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST, b NULLS FIRST)",
            True,
        ),
    ],
)
def test_a_key_list_of_mixed_directions_is_no_longer_served_in_index_order(
    source: str, sql: str, converted: str, turned: bool, pretty: bool
) -> None:
    # Was "Left out: ASC / DESC. ... its index works the same without it.": every key is
    # ascending now, so ORDER BY a DESC, b ASC, which the source index served, sorts.
    result = _convert(source, sql, pretty=pretty)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    note = _index_note(result)
    clause = " (a DESC NULLS LAST key is written NULLS FIRST)" if turned else ""
    assert f"ASC / DESC is left out{clause}: {_MIXED_DIRECTIONS}" in note
    assert "Left out" not in note and "works the same" not in note


def test_mixed_directions_beside_another_part_left_out() -> None:
    note = _index_note(_pg("CREATE INDEX ix ON t USING btree (a DESC, b)"))
    assert (
        "Left out: USING btree. Aurora DSQL refuses it, and its index works the same without "
        f"it. ASC / DESC is left out too: {_MIXED_DIRECTIONS}"
    ) in note


@pytest.mark.parametrize("pretty", [False, True])
def test_every_refused_part_of_one_index_is_left_out_and_named_once(pretty: bool) -> None:
    result = _convert(
        "postgresql",
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ux ON ONLY s.t USING btree "
        "(a DESC, b COLLATE \"C\" text_pattern_ops DESC) INCLUDE (c) NULLS NOT DISTINCT "
        "WITH (fillfactor = 70) TABLESPACE pg_default WHERE a > 0 AND b <> ''",
        pretty=pretty,
    )
    assert result.converted_sql == (
        "CREATE UNIQUE INDEX ASYNC IF NOT EXISTS ux ON s.t(a, b) INCLUDE (c) NULLS NOT DISTINCT"
        + ("\nWHERE\n  a > 0 AND b <> ''" if pretty else " WHERE a > 0 AND b <> ''")
    )
    assert result.classification is AUTO
    assert [w.code for w in result.warnings] == [CODE_INDEX_ASYNC]
    assert (
        "Left out: CONCURRENTLY, ONLY, USING btree, ASC / DESC, COLLATE, the operator class, "
        "WITH (...), TABLESPACE. "
    ) in _index_note(result)


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # Was read only as written (sqlglot has no NULLS NOT DISTINCT), so the other parts
        # could not be left out: it is read now, and written again where Aurora DSQL takes it.
        (
            "CREATE UNIQUE INDEX ASYNC ux ON t (a) NULLS NOT DISTINCT",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a) NULLS NOT DISTINCT",
        ),
        (
            "CREATE INDEX ASYNC IF NOT EXISTS ix ON t (a) NULLS NOT DISTINCT",
            "CREATE INDEX ASYNC IF NOT EXISTS ix ON t(a) NULLS NOT DISTINCT",
        ),
        (
            "CREATE INDEX ASYNC ON t (a) NULLS NOT DISTINCT",
            "CREATE INDEX ASYNC ON t(a) NULLS NOT DISTINCT",
        ),
        (
            "CREATE UNIQUE INDEX ASYNC ux ON t (a) INCLUDE (b) NULLS DISTINCT WHERE b > 0",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a) INCLUDE (b) NULLS DISTINCT WHERE b > 0",
        ),
    ],
)
def test_nulls_not_distinct_is_kept_where_aurora_dsql_takes_it(sql: str, converted: str) -> None:
    result = _pg(sql)
    assert result.converted_sql == sql and rendered(sql) == converted
    assert result.classification is AUTO and result.warnings == []


def test_test_on_target_sends_create_index_async() -> None:
    # The UI converts with pretty=True and sends converted_sql: a plain CREATE INDEX, which
    # Aurora DSQL refuses, is sent ASYNC.
    executed: list[str] = []

    class _Cursor:
        def execute(self, statement: Any) -> None:
            executed.append(str(statement))

        def close(self) -> None:
            pass

    class _Connection:
        autocommit = True

        def cursor(self) -> _Cursor:
            return _Cursor()

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    for source, sql, sent in (
        ("postgresql", "CREATE INDEX ASYNC ix ON t (a)", "CREATE INDEX ASYNC ix ON t (a)"),
        ("postgresql", "CREATE INDEX CONCURRENTLY ix ON t (a DESC)", "CREATE INDEX ASYNC ix ON t(a)"),
        ("mysql", "CREATE UNIQUE INDEX ux ON t (a)", "CREATE UNIQUE INDEX ASYNC ux ON t(a NULLS FIRST)"),
    ):
        executed.clear()
        result = _convert(source, sql, pretty=True)
        probe = probe_statement(result.converted_sql, result.statement_kind, _Connection)
        assert probe.outcome is ProbeOutcome.PASSED
        assert probe.mode is ProbeMode.DRY_RUN_ROLLBACK
        assert executed == [sent]


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("source", "sql", "converted", "noted"),
    [
        # Was CREATE INDEX ASYNC ON ix ON T(a): only the first statement was read.
        (
            "postgresql",
            "BEGIN; CREATE INDEX ASYNC ix ON t (a); COMMIT",
            "BEGIN; CREATE INDEX ASYNC ix ON t (a); COMMIT",
            False,
        ),
        (
            "postgresql",
            "BEGIN; CREATE INDEX ix ON t (a); COMMIT",
            "BEGIN; CREATE INDEX ASYNC ix ON t(a); COMMIT",
            True,
        ),
        (
            "postgresql",
            "CREATE INDEX ASYNC ix ON t (a); CREATE INDEX iy ON t (b); "
            "CREATE UNIQUE INDEX ASYNC iz ON t (c)",
            "CREATE INDEX ASYNC ix ON t(a); CREATE INDEX ASYNC iy ON t(b); "
            "CREATE UNIQUE INDEX ASYNC iz ON t(c)",
            True,
        ),
        (
            "postgresql",
            "CREATE UNIQUE INDEX ASYNC ux ON t (a) NULLS NOT DISTINCT; "
            "CREATE INDEX CONCURRENTLY iy ON t (b) NULLS DISTINCT",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a) NULLS NOT DISTINCT; "
            "CREATE INDEX ASYNC iy ON t(b) NULLS DISTINCT",
            True,
        ),
        (
            "mysql",
            "CREATE INDEX ix ON t (a); CREATE INDEX ASYNC iy ON t (b)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST); CREATE INDEX ASYNC iy ON t(b NULLS FIRST)",
            True,
        ),
        (
            "mysql",
            "CREATE INDEX ix USING BTREE ON t (a); DROP TABLE u; CREATE INDEX iy ON t (b) LOCK=NONE",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST); DROP TABLE u; "
            "CREATE INDEX ASYNC iy ON t(b NULLS FIRST)",
            True,
        ),
    ],
)
def test_create_index_in_a_block_is_written_async_in_each_statement(
    source: str, sql: str, converted: str, noted: bool, pretty: bool
) -> None:
    result = _convert(source, sql, pretty=pretty)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert [w.code for w in result.warnings] == ([CODE_INDEX_ASYNC] if noted else [])


@pytest.mark.parametrize(
    "sql",
    ["CREATE INDEX async ON t (a)", "CREATE INDEX ASYNC ON t (a)", "CREATE INDEX `async` ON t (a)"],
)
def test_a_mysql_index_named_async_keeps_its_name(sql: str) -> None:
    # A MySQL index needs a name: was CREATE INDEX ASYNC ON t(...), which Aurora DSQL reads as
    # its ASYNC keyword, naming the index for its table and columns. Live: a quoted "async"
    # name is taken.
    result = _mysql(sql)
    assert result.converted_sql == 'CREATE INDEX ASYNC "async" ON t(a NULLS FIRST)'
    assert result.classification is AUTO


def test_a_mysql_index_named_concurrently_keeps_its_name() -> None:
    # MySQL has no CONCURRENTLY: was CREATE INDEX CONCURRENTLY ON t(...), an unnamed index
    # built as PostgreSQL's CONCURRENTLY.
    result = _mysql("CREATE INDEX concurrently ON t (a)")
    assert result.converted_sql == 'CREATE INDEX ASYNC "concurrently" ON t(a NULLS FIRST)'
    assert "Left out" not in _index_note(result)


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("sql", "converted", "left_out"),
    [
        # Was CREATE INDEX ASYNC ON t(a): with the CONCURRENTLY cut before the parse, sqlglot
        # read the quoted name as the keyword, so the index was named t_a_idx.
        (
            'CREATE INDEX CONCURRENTLY "concurrently" ON t (a)',
            'CREATE INDEX ASYNC "concurrently" ON t(a)',
            True,
        ),
        # Was CREATE INDEX ASYNC ON t(a), noted "Left out: CONCURRENTLY", which it never had.
        (
            'CREATE INDEX "concurrently" ON t (a)',
            'CREATE INDEX ASYNC "concurrently" ON t(a)',
            False,
        ),
        (
            'CREATE UNIQUE INDEX "concurrently" ON t (a)',
            'CREATE UNIQUE INDEX ASYNC "concurrently" ON t(a)',
            False,
        ),
        (
            'CREATE INDEX "CONCURRENTLY" ON t (a)',
            'CREATE INDEX ASYNC "CONCURRENTLY" ON t(a)',
            False,
        ),
        (
            'BEGIN; CREATE INDEX "concurrently" ON t (a); CREATE INDEX CONCURRENTLY ON u (b); '
            "COMMIT",
            'BEGIN; CREATE INDEX ASYNC "concurrently" ON t(a); CREATE INDEX ASYNC ON u(b); COMMIT',
            True,
        ),
        # Unquoted, PostgreSQL reads the keyword: an unnamed index.
        ("CREATE INDEX concurrently ON t (a)", "CREATE INDEX ASYNC ON t(a)", True),
    ],
)
def test_a_postgresql_index_named_a_quoted_concurrently_keeps_its_name(
    sql: str, converted: str, left_out: bool, pretty: bool
) -> None:
    result = _convert("postgresql", sql, pretty=pretty)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert ("Left out: CONCURRENTLY." in _index_note(result)) is left_out


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("sql", "converted", "left_out"),
    [
        # Was a parse error, then "could not read ... left as written": InnoDB builds a btree
        # for USING HASH too.
        ("CREATE INDEX ix USING BTREE ON t (a)", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)", "USING BTREE"),
        ("CREATE INDEX ix USING HASH ON t (a)", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)", "USING HASH"),
        ("CREATE INDEX ix ON t (a) USING BTREE", "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)", "USING BTREE"),
        (
            "CREATE UNIQUE INDEX ux ON t (a) using hash",
            "CREATE UNIQUE INDEX ASYNC ux ON t(a NULLS FIRST)",
            "USING HASH",
        ),
        (
            "CREATE INDEX ix ON t (a) ALGORITHM=INPLACE LOCK=NONE",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
            "ALGORITHM, LOCK",
        ),
        (
            "CREATE INDEX ix ON t (a) LOCK = SHARED ALGORITHM COPY",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
            "ALGORITHM, LOCK",
        ),
        (
            "CREATE INDEX ix ON t (a DESC, b DESC)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST, b NULLS FIRST)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        # COLLATE as MySQL's _bin compares, as Aurora DSQL's C does.
        (
            "CREATE INDEX ix ON t (a COLLATE utf8mb4_bin)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
            "COLLATE",
        ),
    ],
)
def test_a_mysql_index_is_read_without_what_aurora_dsql_refuses(
    sql: str, converted: str, left_out: str, pretty: bool
) -> None:
    result = _convert("mysql", sql, pretty=pretty)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert f"Left out: {left_out}." in _index_note(result)


def test_a_mysql_table_named_like_an_option_is_kept() -> None:
    # ALGORITHM / LOCK only after the columns: a table may be named algorithm.
    result = _mysql("CREATE INDEX ix ON algorithm (a)")
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON algorithm(a NULLS FIRST)"
    assert "Left out" not in _index_note(result)


def test_a_mysql_index_sqlglot_reads_only_as_written_still_gets_async() -> None:
    # COMMENT: read only as written, and flagged as before; ASYNC written after its INDEX.
    result = _mysql("CREATE INDEX ix ON t (a) USING BTREE COMMENT 'by email'")
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON t (a) COMMENT 'by email'"
    assert result.classification is MANUAL
    assert [w.code for w in result.warnings] == ["MYSQL_ONLY_DDL", CODE_INDEX_ASYNC]
    assert "Left out: USING BTREE." in _index_note(result)
    # Was "so it is left as written", beside the note on ASYNC added and USING BTREE cut.
    assert _notes(result)[0] == ("MYSQL_ONLY_DDL", _UNREAD_MYSQL_INDEX_CLAUSES)
    assert _UNREAD_MYSQL_INDEX_CLAUSES == (
        "The converter could not read this CREATE INDEX's MySQL clauses (such as COMMENT, "
        "VISIBLE or KEY_BLOCK_SIZE), so they are left as written, and Aurora DSQL refuses them: "
        "write the index for Aurora DSQL by hand without them (Schema Conversion, Step 2, "
        "converts the source's tables in full). The statement's other notes name what was "
        "changed."
    )
    for sql in ("CREATE UNIQUE INDEX ux ON t (a) INVISIBLE", "CREATE INDEX ix ON t (a) VISIBLE"):
        assert ("MYSQL_ONLY_DDL", _UNREAD_MYSQL_INDEX_CLAUSES) in _notes(_mysql(sql))


@pytest.mark.parametrize(
    ("sql", "converted", "names"),
    [
        # Was NAME(10) NULLS FIRST, flagged as a call of name().
        ("CREATE INDEX ix ON t (name(10))", "CREATE INDEX ASYNC ix ON t(name NULLS FIRST)", "ix(name(10))"),
        (
            "CREATE INDEX ix ON t (`Name`(10) DESC, b, c (255))",
            'CREATE INDEX ASYNC ix ON t("Name" NULLS FIRST, b NULLS FIRST, c NULLS FIRST)',
            "ix(Name(10)), ix(c(255))",
        ),
    ],
)
def test_a_mysql_prefix_key_part_is_the_whole_column_with_schema_conversions_note(
    sql: str, converted: str, names: str
) -> None:
    result = _mysql(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    assert ("INDEX_FORM", _prefix_index_message(names)) in _notes(result)
    assert "UNTRANSLATED_CALL" not in [w.code for w in result.warnings]


@pytest.mark.parametrize(
    ("sql", "names"),
    [
        ("CREATE FULLTEXT INDEX ft ON t (body)", "ft (FULLTEXT)"),
        ("CREATE SPATIAL INDEX sp ON t (g)", "sp (SPATIAL)"),
    ],
)
def test_a_mysql_fulltext_or_spatial_index_gets_schema_conversions_note(
    sql: str, names: str
) -> None:
    # Was the generic "could not read this statement's MySQL clauses".
    result = _mysql(sql)
    assert result.converted_sql == sql
    assert result.classification is MANUAL
    assert _notes(result) == [(
        "INDEX_FORM",
        _unsupported_index_type_message(names, "the statement is left as written and fails there"),
    )]


@pytest.mark.parametrize(
    ("sql", "converted", "note"),
    [
        # The key's type unknown (no Evaluation inventory): the btree is built only if Aurora
        # DSQL can index it (live: USING gin over a jsonb column was refused, 0A000, under a
        # note that said a btree is created). PostgreSQL builds a hash or brin index over a
        # jsonb, an array or an interval too, which were told a btree "serves every
        # comparison those methods did".
        (
            "CREATE INDEX ix ON t USING hash (a)",
            "CREATE INDEX ASYNC ix ON t(a)",
            _BTREE_ONLY + _BTREE_SERVES_THE_SAME.format(listed="ix (hash)") + ".{unknown}",
        ),
        (
            "CREATE INDEX ix ON t USING brin (a)",
            "CREATE INDEX ASYNC ix ON t(a)",
            _BTREE_ONLY + _BTREE_SERVES_THE_SAME.format(listed="ix (brin)") + ".{unknown}",
        ),
        (
            "CREATE INDEX jh ON public.j USING hash (doc)",
            "CREATE INDEX ASYNC jh ON public.j(doc)",
            _BTREE_ONLY + _BTREE_SERVES_THE_SAME.format(listed="jh (hash)") + ".{unknown}",
        ),
        (
            "CREATE INDEX ix ON t USING gin (tags)",
            "CREATE INDEX ASYNC ix ON t(tags)",
            _BTREE_ONLY + _BTREE_METHOD_LOST.format(listed="ix (gin)") + "."
            + _BTREE_METHOD_LOST_ADVICE + "{unknown}",
        ),
        (
            "CREATE INDEX ON t USING gist (g)",
            "CREATE INDEX ASYNC ON t(g)",
            _BTREE_ONLY + _BTREE_METHOD_LOST.format(listed="ON t (gist)") + "."
            + _BTREE_METHOD_LOST_ADVICE + "{unknown}",
        ),
        (
            "CREATE INDEX ix ON t USING spgist (p)",
            "CREATE INDEX ASYNC ix ON t(p)",
            _BTREE_ONLY + _BTREE_METHOD_LOST.format(listed="ix (spgist)") + "."
            + _BTREE_METHOD_LOST_ADVICE + "{unknown}",
        ),
    ],
)
def test_a_non_btree_method_is_written_as_a_btree_with_schema_conversions_note(
    sql: str, converted: str, note: str
) -> None:
    # Live: USING hash / brin / gist / gin are refused.
    result = _pg(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    note = note.replace("{unknown}", getattr(qc, "_INDEX_KEY_TYPE_UNKNOWN", ""))
    assert ("INDEX_FORM", note) in _notes(result)
    assert "Left out" not in _index_note(result)


@pytest.mark.parametrize(
    ("sql", "converted", "listed", "json"),
    [
        (
            "CREATE INDEX ix ON t USING gin (a jsonb_path_ops)",
            "CREATE INDEX ASYNC ix ON t(a)",
            "ix (a jsonb_path_ops, for jsonb)",
            True,
        ),
        (
            "CREATE INDEX ix ON t USING gin (a jsonb_ops)",
            "CREATE INDEX ASYNC ix ON t(a)",
            "ix (a jsonb_ops, for jsonb)",
            True,
        ),
        (
            "CREATE INDEX ix ON t (b bytea_ops)",
            "CREATE INDEX ASYNC ix ON t(b)",
            "ix (b bytea_ops, for bytea)",
            False,
        ),
    ],
)
def test_an_operator_class_for_a_type_aurora_dsql_cannot_index_is_refused_not_a_btree(
    sql: str, converted: str, listed: str, json: bool
) -> None:
    # Live: a jsonb key is refused when the statement runs (0A000 "datatype jsonb is not
    # supported in a key"). Was "a plain btree index is created instead", "Left out: the
    # operator class ... works the same", and a job id the statement never returns.
    result = _pg(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    assert _notes(result) == [
        (
            "INDEX_FORM",
            "Aurora DSQL cannot index json, jsonb, interval, time with time zone or bytea "
            f"columns, and refuses such an index when the statement runs (0A000): {listed} is "
            "over one, as its operator class shows, so it fails there."
            + (_JSON_EXPRESSION_INDEX_ADVICE if json else ""),
        ),
        (
            CODE_INDEX_ASYNC,
            "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC.",
        ),
    ]


def test_schema_conversion_gives_the_same_json_index_advice() -> None:
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef

    table = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="integer"),
            ColumnDef(name="doc", mysql_type="jsonb"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_doc", columns=["doc"])],
    )
    notes = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).warnings
    assert any(note.message.endswith("." + _JSON_EXPRESSION_INDEX_ADVICE) for note in notes)


# --- CREATE INDEX over a column of a type Aurora DSQL cannot index -------------------------------
#
# Live (gate cluster, 2026-12-23): CREATE INDEX ix_pg20 ON p600q.t (doc), doc jsonb, was graded
# AUTO and refused (0A000 "datatype jsonb is not supported in a key"), also with the column types
# the Query Playground passes after Evaluation; USING gin (doc) was told "a plain btree index is
# created instead", and refused the same way.

# The column types as the Query Playground passes them (query_column_types): each table by its
# schema-qualified inventory name, its lower-cased columns with their source types.
_PG_TYPES = (
    (
        "p600q.t",
        (
            ("id", "integer"), ("a", "integer"), ("doc", "jsonb"), ("tags", "integer[]"),
            ("iv", "interval day to second"), ("tz", "time(3) with time zone"), ("b", "bytea"),
            ("tsv", "tsvector"), ("mood", "mood"),
        ),
    ),
)
_MYSQL_TYPES = (("shop.t", (("id", "bigint"), ("a", "int"), ("b", "varbinary(16)"))),)
_CANNOT_INDEX = (
    "Aurora DSQL cannot index json, jsonb, interval, time with time zone or bytea columns, and "
    "refuses such an index when the statement runs (0A000): "
)
_ASYNC_ADDED = "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC."


def _typed(source: str, sql: str, *, pretty: bool = False):
    if source == "postgresql":
        return QueryConverter(source_type=SourceType.POSTGRES, column_types=_PG_TYPES).convert(
            sql, pretty=pretty
        )
    return QueryConverter(source_type=SourceType.MYSQL, column_types=_MYSQL_TYPES).convert(
        sql, pretty=pretty
    )


@pytest.mark.parametrize(
    ("source", "sql", "converted", "listed", "json"),
    [
        (
            "postgresql",
            "CREATE INDEX ix_pg20 ON p600q.t (doc)",
            "CREATE INDEX ASYNC ix_pg20 ON p600q.t(doc)",
            "ix_pg20 (doc jsonb)",
            True,
        ),
        # The table written without its schema or in upper case, the key in parentheses or
        # quoted: the same column.
        ("postgresql", "CREATE INDEX ix ON t ((doc))", "CREATE INDEX ASYNC ix ON t((doc))", "ix (doc jsonb)", True),
        (
            "postgresql",
            'CREATE UNIQUE INDEX ux ON P600Q.T ("doc")',
            'CREATE UNIQUE INDEX ASYNC ux ON P600Q.T("doc")',
            "ux (doc jsonb)",
            True,
        ),
        # A non-btree method over one: refused, not a btree (was "a plain btree index is
        # created instead").
        (
            "postgresql",
            "CREATE INDEX ix_pg16 ON p600q.t USING gin (doc)",
            "CREATE INDEX ASYNC ix_pg16 ON p600q.t(doc)",
            "ix_pg16 (doc jsonb)",
            True,
        ),
        # An array is jsonb on Aurora DSQL, as Schema Conversion makes it.
        (
            "postgresql",
            "CREATE INDEX ix ON p600q.t (a, tags)",
            "CREATE INDEX ASYNC ix ON p600q.t(a, tags)",
            "ix (tags integer[], now jsonb)",
            True,
        ),
        (
            "postgresql",
            "CREATE INDEX ix ON p600q.t (iv)",
            "CREATE INDEX ASYNC ix ON p600q.t(iv)",
            "ix (iv interval day to second)",
            False,
        ),
        (
            "postgresql",
            "CREATE INDEX ix ON p600q.t (tz)",
            "CREATE INDEX ASYNC ix ON p600q.t(tz)",
            "ix (tz time(3) with time zone)",
            False,
        ),
        ("postgresql", "CREATE INDEX ix ON p600q.t (b)", "CREATE INDEX ASYNC ix ON p600q.t(b)", "ix (b bytea)", False),
        # A MySQL BINARY / VARBINARY / BLOB is bytea on Aurora DSQL.
        (
            "mysql",
            "CREATE INDEX ix ON t (b)",
            "CREATE INDEX ASYNC ix ON t(b NULLS FIRST)",
            "ix (b varbinary(16), now bytea)",
            False,
        ),
    ],
)
def test_a_key_column_of_a_type_aurora_dsql_cannot_index_is_refused(
    source: str, sql: str, converted: str, listed: str, json: bool
) -> None:
    result = _typed(source, sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    assert _notes(result) == [
        (
            "INDEX_FORM",
            f"{_CANNOT_INDEX}{listed} is over one, so it fails there."
            + (_JSON_EXPRESSION_INDEX_ADVICE if json else ""),
        ),
        # Refused when the statement runs: no job id, no build.
        (CODE_INDEX_ASYNC, _ASYNC_ADDED),
    ]


def test_refused_index_keys_are_listed_and_counted_per_index() -> None:
    result = _typed(
        "postgresql", "CREATE INDEX ix ON p600q.t (doc); CREATE INDEX iy ON p600q.t (iv, b)"
    )
    assert _notes(result)[0] == (
        "INDEX_FORM",
        f"{_CANNOT_INDEX}ix (doc jsonb), iy (iv interval day to second), iy (b bytea) are over "
        "one, so they fail there." + _JSON_EXPRESSION_INDEX_ADVICE,
    )
    assert _index_note(result) == _ASYNC_ADDED
    # Beside an index that builds, the note still says how the build runs.
    result = _typed("postgresql", "CREATE INDEX ix ON p600q.t (doc); CREATE INDEX iy ON p600q.t (a)")
    assert result.classification is MANUAL
    assert "returns a job id at once" in _index_note(result)


def test_a_refusing_operator_class_is_named_once_beside_the_column_type() -> None:
    result = _typed("postgresql", "CREATE INDEX ix ON p600q.t USING gin (doc jsonb_path_ops)")
    assert _notes(result)[0] == (
        "INDEX_FORM",
        f"{_CANNOT_INDEX}ix (doc jsonb_path_ops, for jsonb) is over one, as its operator class "
        "shows, so it fails there." + _JSON_EXPRESSION_INDEX_ADVICE,
    )


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE INDEX ix ON p600q.t (a)",
        # An expression's type is not the column's: Aurora DSQL indexes doc->>'sku', text.
        "CREATE INDEX ix ON p600q.t ((doc->>'sku'))",
        # A user-defined type the inventory names only, its kind unknown: not judged.
        "CREATE INDEX ix ON p600q.t (mood)",
        # A table the inventory does not have, and a column it does not list.
        "CREATE INDEX ix ON other.t (doc)",
        "CREATE INDEX ix ON p600q.t (gone)",
    ],
)
def test_a_key_aurora_dsql_can_index_or_of_an_unknown_type_stays_automatic(sql: str) -> None:
    result = _typed("postgresql", sql)
    assert result.classification is AUTO
    assert [w.code for w in result.warnings] == [CODE_INDEX_ASYNC]
    assert "returns a job id at once" in _index_note(result)


def test_a_gin_note_tells_a_btree_is_built_only_where_the_key_can_be_indexed() -> None:
    # Without the column types (no Evaluation inventory), or over an expression: the note said
    # "a plain btree index is created instead", which Aurora DSQL refused over a jsonb column.
    lost = (
        _BTREE_ONLY + _BTREE_METHOD_LOST.format(listed="ix (gin)") + "." + _BTREE_METHOD_LOST_ADVICE
    )
    unknown = (
        " The btree is built only if Aurora DSQL can index the key's type, which the converter "
        "does not know here: it refuses a json, jsonb, interval, time with time zone or bytea key "
        "when the statement runs (0A000), and a gin index's key is most often jsonb or an array, "
        "which is jsonb there. Test on target shows whether it can."
    )
    for result in (
        _pg("CREATE INDEX ix ON p600q.t USING gin (doc)"),
        _typed("postgresql", "CREATE INDEX ix ON p600q.t USING gin (tsv, (doc->>'a'))"),
    ):
        assert result.classification is MANUAL
        assert ("INDEX_FORM", lost + unknown) in _notes(result)
    # Over a column whose type Aurora DSQL indexes (a tsvector is text there): a btree is built.
    result = _typed("postgresql", "CREATE INDEX ix ON p600q.t USING gin (tsv)")
    assert ("INDEX_FORM", lost) in _notes(result)
    assert "returns a job id at once" in _index_note(result)



@pytest.mark.parametrize("method", ["hash", "brin"])
def test_a_hash_or_brin_note_tells_a_btree_is_built_only_where_the_key_can_be_indexed(
    method: str,
) -> None:
    same = _BTREE_ONLY + _BTREE_SERVES_THE_SAME.format(listed=f"ix ({method})") + "."
    # Over a key of an unknown type: the column's (no inventory, or a column it does not
    # list), or an expression's.
    for result in (
        _pg(f"CREATE INDEX ix ON p600q.t USING {method} (doc)"),
        _typed("postgresql", f"CREATE INDEX ix ON p600q.t USING {method} (gone)"),
        _typed("postgresql", f"CREATE INDEX ix ON p600q.t USING {method} (a, (doc->>'a'))"),
    ):
        assert ("INDEX_FORM", same + qc._INDEX_KEY_TYPE_UNKNOWN) in _notes(result)
    # Over a column the inventory types as one Aurora DSQL indexes: as before.
    result = _typed("postgresql", f"CREATE INDEX ix ON p600q.t USING {method} (a)")
    assert ("INDEX_FORM", same) in _notes(result)
    # Over one it cannot index: refused, no btree promised.
    result = _typed("postgresql", f"CREATE INDEX ix ON p600q.t USING {method} (iv)")
    assert _notes(result)[0] == (
        "INDEX_FORM", f"{_CANNOT_INDEX}ix (iv interval day to second) is over one, so it fails there."
    )


def test_the_playground_grades_a_jsonb_key_by_the_evaluation_inventory() -> None:
    """The UI path: after Evaluation, the screen's converter has the inventory's column types
    (query_column_types), so the live check's statement is MANUAL, not "Converted cleanly"."""
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.query_playground import query_column_types

    tables = [
        TableDef(
            name="p600q.t",
            columns=[
                ColumnDef(name="id", mysql_type="integer"),
                ColumnDef(name="doc", mysql_type="jsonb"),
            ],
            primary_key=["id"],
        )
    ]
    converter = QueryConverter(
        source_type=SourceType.POSTGRES, column_types=query_column_types(tables)
    )
    result = converter.convert("CREATE INDEX ix_pg20 ON p600q.t (doc)")
    assert result.classification is MANUAL
    assert _notes(result)[0] == (
        "INDEX_FORM",
        f"{_CANNOT_INDEX}ix_pg20 (doc jsonb) is over one, so it fails there."
        + _JSON_EXPRESSION_INDEX_ADVICE,
    )


# --- CREATE INDEX: the NULLS order of a DESC key written out -------------------------------------


@pytest.mark.parametrize(
    ("source", "sql", "converted", "left_out"),
    [
        # Live (pg02): taken, and the btree read backward is DESC NULLS LAST; the note named
        # only USING btree and ASC / DESC.
        (
            "postgresql",
            "CREATE UNIQUE INDEX ux_pg02 ON p600q.t USING btree (a DESC NULLS LAST)",
            "CREATE UNIQUE INDEX ASYNC ux_pg02 ON p600q.t(a NULLS FIRST)",
            "USING btree, ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        # MySQL's DESC sorts its NULLs last.
        (
            "mysql",
            "CREATE INDEX ix ON t (a DESC)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        # PostgreSQL's DESC sorts its NULLs first: no NULLS is written.
        ("postgresql", "CREATE INDEX ix ON t (a DESC)", "CREATE INDEX ASYNC ix ON t(a)", "ASC / DESC"),
        (
            "postgresql",
            "CREATE INDEX ix ON t (a DESC NULLS FIRST)",
            "CREATE INDEX ASYNC ix ON t(a)",
            "ASC / DESC",
        ),
    ],
)
def test_a_desc_key_written_nulls_first_is_told(
    source: str, sql: str, converted: str, left_out: str
) -> None:
    result = _convert(source, sql)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    note = _index_note(result)
    assert f"Left out: {left_out}. Aurora DSQL refuses " in note


# --- CREATE INDEX: a key's COLLATE in parentheses, and PostgreSQL's exact collation names -------


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize(
    ("source", "sql", "converted", "listed", "unique"),
    [
        # PostgreSQL reads (a COLLATE x) as the key's collation, as a COLLATE x: was left in,
        # graded AUTO, and refused (0A000 "COLLATE not supported for index keys").
        (
            "postgresql",
            'CREATE INDEX ix ON t ((c COLLATE "en_US"))',
            "CREATE INDEX ASYNC ix ON t((c))",
            'ix (c COLLATE "en_US")',
            False,
        ),
        (
            "postgresql",
            'CREATE UNIQUE INDEX ux ON t (((email COLLATE "und-x-icu-ks-level2")))',
            "CREATE UNIQUE INDEX ASYNC ux ON t(((email)))",
            'ux (email COLLATE "und-x-icu-ks-level2")',
            True,
        ),
        (
            "postgresql",
            'CREATE INDEX ix ON t ((lower(c) COLLATE "en_US"))',
            "CREATE INDEX ASYNC ix ON t((LOWER(c)))",
            'ix (LOWER(c) COLLATE "en_US")',
            False,
        ),
        (
            "mysql",
            "CREATE UNIQUE INDEX ux ON t ((a COLLATE utf8mb4_general_ci))",
            "CREATE UNIQUE INDEX ASYNC ux ON t((a) NULLS FIRST)",
            "ux (a COLLATE utf8mb4_general_ci)",
            True,
        ),
        # PostgreSQL's names are case-sensitive: a quoted "c", "posix" or "Default" is a
        # collation a user created, not its C, POSIX or default (was left out as lossless).
        ("postgresql", 'CREATE INDEX ix ON t (c COLLATE "c")', "CREATE INDEX ASYNC ix ON t(c)", 'ix (c COLLATE "c")', False),
        (
            "postgresql",
            'CREATE INDEX ix ON t (c COLLATE "posix")',
            "CREATE INDEX ASYNC ix ON t(c)",
            'ix (c COLLATE "posix")',
            False,
        ),
        (
            "postgresql",
            'CREATE UNIQUE INDEX ux ON t (c COLLATE "Default")',
            "CREATE UNIQUE INDEX ASYNC ux ON t(c)",
            'ux (c COLLATE "Default")',
            True,
        ),
        (
            "postgresql",
            'CREATE INDEX ix ON t (c COLLATE pg_catalog."c")',
            "CREATE INDEX ASYNC ix ON t(c)",
            'ix (c COLLATE pg_catalog."c")',
            False,
        ),
        # Unquoted, PostgreSQL folds the name to lower case: C, posix and pg_catalog.C name a
        # collation c or posix a user created, which may be case-insensitive (PostgreSQL 16:
        # without one, collation "c" does not exist; pg_get_indexdef writes it COLLATE c).
        # They were left out as PostgreSQL's own C, the UNIQUE one told nothing.
        (
            "postgresql",
            "CREATE UNIQUE INDEX ux ON public.t USING btree (c COLLATE c)",
            "CREATE UNIQUE INDEX ASYNC ux ON public.t(c)",
            "ux (c COLLATE c)",
            True,
        ),
        ("postgresql", "CREATE INDEX ix ON t (c COLLATE C)", "CREATE INDEX ASYNC ix ON t(c)", "ix (c COLLATE C)", False),
        (
            "postgresql",
            "CREATE INDEX ix ON t (c COLLATE posix)",
            "CREATE INDEX ASYNC ix ON t(c)",
            "ix (c COLLATE posix)",
            False,
        ),
        (
            "postgresql",
            "CREATE INDEX ix ON t (c COLLATE pg_catalog.C)",
            "CREATE INDEX ASYNC ix ON t(c)",
            "ix (c COLLATE pg_catalog.C)",
            False,
        ),
        # A quoted schema is its exact name too: "PG_CATALOG" is not pg_catalog.
        (
            "postgresql",
            'CREATE INDEX ix ON t (c COLLATE "PG_CATALOG"."C")',
            "CREATE INDEX ASYNC ix ON t(c)",
            'ix (c COLLATE "PG_CATALOG"."C")',
            False,
        ),
    ],
)
def test_a_key_collation_in_parentheses_or_of_another_case_is_flagged(
    source: str, sql: str, converted: str, listed: str, unique: bool, pretty: bool
) -> None:
    result = _convert(source, sql, pretty=pretty)
    assert re.sub(r"\s+\)", ")", re.sub(r"\(\s+", "(", result.converted_sql)) == converted
    assert result.classification is MANUAL
    assert ("INDEX_FORM", _index_collation_note(listed, unique=unique)) in _notes(result)
    assert not any(
        "COLLATE" in w.message for w in result.warnings if w.code == CODE_INDEX_ASYNC
    )


@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        ("postgresql", 'CREATE INDEX ix ON t (((c COLLATE "C")))', "CREATE INDEX ASYNC ix ON t(((c)))"),
        ("postgresql", 'CREATE INDEX ix ON t ((c COLLATE pg_catalog."POSIX"))', "CREATE INDEX ASYNC ix ON t((c))"),
        ("mysql", "CREATE INDEX ix ON t ((a COLLATE utf8mb4_bin))", "CREATE INDEX ASYNC ix ON t((a) NULLS FIRST)"),
        # PostgreSQL folds an unquoted name to lower case: pg_catalog.default and
        # PG_CATALOG."C" are its own (a bare default, a reserved word there, is read so too).
        ("postgresql", "CREATE INDEX ix ON t (c COLLATE pg_catalog.default)", "CREATE INDEX ASYNC ix ON t(c)"),
        ("postgresql", "CREATE INDEX ix ON t (c COLLATE PG_CATALOG.\"C\")", "CREATE INDEX ASYNC ix ON t(c)"),
        ("postgresql", "CREATE INDEX ix ON t (c COLLATE default)", "CREATE INDEX ASYNC ix ON t(c)"),
    ],
)
def test_a_key_collation_that_compares_as_c_is_left_out_in_parentheses_too(
    source: str, sql: str, converted: str
) -> None:
    result = _convert(source, sql)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert "Left out: COLLATE. " in _index_note(result)


def test_a_key_collation_and_operator_class_in_parentheses_are_both_left_out() -> None:
    result = _pg('CREATE INDEX ix ON t ((c COLLATE "en_US") text_pattern_ops)')
    assert result.converted_sql == "CREATE INDEX ASYNC ix ON t((c))"
    assert ("INDEX_FORM", _index_collation_note('ix (c COLLATE "en_US")', unique=False)) in (
        _notes(result)
    )
    assert "Left out: the operator class. " in _index_note(result)


# --- CREATE INDEX in a stored program's body: left as written ------------------------------------
#
# A CREATE INDEX in a body runs when the program runs; the converter read the first one as part
# of the CREATE PROCEDURE (its DESC dropped, no ASYNC, no note) and each later one as a statement
# of its own (ASYNC and a note). Each is now as before Aurora DSQL's CREATE INDEX was written.


@pytest.mark.parametrize(
    ("source", "sql", "converted", "codes"),
    [
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN CREATE INDEX ix ON t (a DESC); END",
            "CREATE PROCEDURE p() AS BEGIN CREATE INDEX ix ON t(a DESC NULLS LAST); END",
            [],
        ),
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN CREATE INDEX ix ON t (a DESC); "
            "CREATE INDEX iy ON t (b DESC) USING BTREE; END",
            "CREATE PROCEDURE p() AS BEGIN CREATE INDEX ix ON t(a DESC NULLS LAST); "
            "CREATE INDEX iy ON t (b DESC) USING BTREE; END",
            ["MYSQL_ONLY_DDL"],
        ),
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN SELECT 1; CREATE INDEX iy ON t (b DESC); END",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; CREATE INDEX iy ON t(b DESC NULLS LAST); END",
            [],
        ),
        # An ASYNC there is kept, as it was.
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN SELECT 1; CREATE INDEX ASYNC iy ON t (b); END",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; CREATE INDEX ASYNC iy ON t(b NULLS FIRST); END",
            [],
        ),
        # A trigger's body: USING BTREE, a prefix key part and ALGORITHM left as written.
        (
            "mysql",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN "
            "CREATE INDEX ix USING BTREE ON t (a(10)) ALGORITHM=INPLACE; END",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN "
            "CREATE INDEX ix USING BTREE ON t (a(10)) ALGORITHM=INPLACE; END",
            ["MYSQL_ONLY_DDL"],
        ),
        (
            "mysql",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET @x = 1; "
            "CREATE INDEX ix ON t (a DESC) USING BTREE; END",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET @x = 1; "
            "CREATE INDEX ix ON t (a DESC) USING BTREE; END",
            ["MYSQL_ONLY_DDL"],
        ),
        (
            "mysql",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET @x = 1; "
            "CREATE FULLTEXT INDEX ft ON t (b); END",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET @x = 1; "
            "CREATE FULLTEXT INDEX ft ON t (b); END",
            ["MYSQL_ONLY_DDL"],
        ),
        (
            "mysql",
            "CREATE DEFINER=`root`@`%` PROCEDURE p() BEGIN CREATE INDEX ix ON t (a DESC); END",
            'CREATE DEFINER="root"@"%" PROCEDURE p() AS BEGIN CREATE INDEX ix ON t(a DESC NULLS LAST); END',
            [],
        ),
        (
            "postgresql",
            "CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC SELECT 1; "
            "CREATE INDEX ix ON t (a DESC); END",
            "CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC SELECT 1; "
            "CREATE INDEX ix ON t (a DESC); END",
            [],
        ),
    ],
)
def test_a_create_index_in_a_stored_programs_body_is_left_as_written(
    source: str, sql: str, converted: str, codes: list
) -> None:
    result = _beside_the_routine(_convert(source, sql))
    assert result.converted_sql == converted
    assert [w.code for w in result.warnings] == codes
    if codes:
        # Read only as written, as every such statement: not the CREATE INDEX note, which
        # says ASYNC was written and its other notes name what changed.
        assert _notes(result) == [(
            "MYSQL_ONLY_DDL",
            "The converter could not read this statement's MySQL clauses, so it is left as "
            "written: write it for Aurora DSQL by hand (Schema Conversion, Step 2, converts the "
            "source's tables in full).",
        )]


def test_the_parts_aurora_dsql_refuses_are_not_cut_from_a_body() -> None:
    # Was CREATE PROCEDURE p() LANGUAGE sql AS BEGIN ATOMIC; CREATE INDEX ASYNC ix ON t(a); END,
    # graded AUTO: the parts cut before the parse made a statement of the body's, and its
    # SELECT 1 was lost. Left whole, the statement is read as it was before.
    sql = (
        "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC SELECT 1; CREATE INDEX CONCURRENTLY ix "
        "ON ONLY t USING btree (a DESC) TABLESPACE x; END"
    )
    result = _pg(sql)
    assert result.converted_sql is None
    assert result.classification is MANUAL
    assert [w.code for w in result.warnings] == ["PARSE_ERROR"]


@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        # Before a program, an index is written as Aurora DSQL takes it; one in the body is not.
        (
            "mysql",
            "CREATE INDEX ix ON t (a DESC); CREATE PROCEDURE p() BEGIN SELECT 1; "
            "CREATE INDEX iy ON t (b DESC); END",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST); CREATE PROCEDURE p() AS BEGIN SELECT 1; "
            "CREATE INDEX iy ON t(b DESC NULLS LAST); END",
        ),
        # A body in quotes ends with the program: the index after it is written too.
        (
            "postgresql",
            "CREATE INDEX ix ON t (a DESC); CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ "
            "LANGUAGE sql; CREATE INDEX iy ON t (b DESC)",
            "CREATE INDEX ASYNC ix ON t(a); CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ "
            "LANGUAGE sql; CREATE INDEX ASYNC iy ON t(b)",
        ),
    ],
)
def test_a_create_index_beside_a_stored_program_is_written_as_aurora_dsql_takes_it(
    source: str, sql: str, converted: str
) -> None:
    result = _beside_the_routine(_convert(source, sql))
    assert result.converted_sql == converted
    assert result.classification is AUTO
    note = _index_note(result)
    assert note.startswith(_ASYNC_ADDED + " Left out: ASC / DESC")
    assert "returns a job id at once" in note


# --- CREATE INDEX after a stored program's BEGIN ... END body: written as Aurora DSQL takes it --
#
# Each statement after a body in BEGIN ... END (or BEGIN ATOMIC) was left as written, the spans
# telling no body's statement from the next statement's: a CONCURRENTLY, USING btree and DESC
# index after a function graded AUTO with no note (Aurora DSQL refuses each part, 0A000),
# CREATE INDEX CONCURRENTLY ASYNC written "CREATE INDEX CONCURRENTLY ASYNC ON ix ON T(a)", a
# MySQL USING BTREE ... ALGORITHM a parse error, a prefix key part a call of name(). Each is
# now as before Aurora DSQL's CREATE INDEX was written for a body.

_ADD_ONE = (
    "CREATE FUNCTION add_one(i integer) RETURNS integer LANGUAGE sql BEGIN ATOMIC SELECT i + 1; END"
)
_UNREAD_MYSQL_CLAUSES = (
    "The converter could not read this statement's MySQL clauses, so it is left as written: "
    "write it for Aurora DSQL by hand (Schema Conversion, Step 2, converts the source's tables "
    "in full)."
)


@pytest.mark.parametrize(
    ("source", "sql", "converted", "left_out"),
    [
        (
            "postgresql",
            f"{_ADD_ONE}; CREATE UNIQUE INDEX CONCURRENTLY ux ON t USING btree (a DESC NULLS LAST)",
            f"{_ADD_ONE}; CREATE UNIQUE INDEX ASYNC ux ON t(a NULLS FIRST)",
            "CONCURRENTLY, USING btree, ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        ("postgresql", f"{_ADD_ONE}; CREATE INDEX ix ON t (a)", f"{_ADD_ONE}; CREATE INDEX ASYNC ix ON t(a)", ""),
        # Its own ASYNC after CONCURRENTLY, cut with it.
        (
            "postgresql",
            f"{_ADD_ONE}; CREATE INDEX CONCURRENTLY ASYNC ix ON t (a)",
            f"{_ADD_ONE}; CREATE INDEX ASYNC ix ON t(a)",
            "CONCURRENTLY",
        ),
        # A body with a CASE expression's END and a PostgreSQL one-statement body.
        (
            "postgresql",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN 1 > 0 "
            "THEN 1 ELSE 0 END; END; CREATE INDEX ix ON t (a DESC)",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN 1 > 0 "
            "THEN 1 ELSE 0 END; END; CREATE INDEX ASYNC ix ON t(a)",
            "ASC / DESC",
        ),
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN SELECT 1; END; CREATE INDEX ix ON t (a DESC)",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
    ],
)
def test_a_create_index_after_a_stored_programs_body_is_written_as_aurora_dsql_takes_it(
    source: str, sql: str, converted: str, left_out: str
) -> None:
    result = _beside_the_routine(_convert(source, sql))
    assert result.converted_sql == converted
    assert result.classification is AUTO
    note = _index_note(result)
    if "ASYNC" not in sql.split("END;", 1)[1]:
        assert note.startswith(_ASYNC_ADDED)
    if left_out:
        assert f"Left out: {left_out}. Aurora DSQL refuses " in note
    else:
        assert "Left out" not in note
    assert "returns a job id at once" in note


def test_a_mysql_index_after_a_body_has_its_refused_clauses_cut() -> None:
    # Was a parse error: USING BTREE before ON was no longer cut after the trigger's body.
    trigger = "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END"
    result = _mysql(f"{trigger}; CREATE INDEX ix USING BTREE ON t (a) ALGORITHM=INPLACE")
    assert result.converted_sql == f"{trigger}; CREATE INDEX ASYNC ix ON t(a NULLS FIRST)"
    # The trigger itself is read only as written, as before.
    assert _notes(result)[0] == ("MYSQL_ONLY_DDL", _UNREAD_MYSQL_CLAUSES)
    assert "Left out: USING BTREE, ALGORITHM. " in _index_note(result)


def test_a_mysql_prefix_key_part_after_a_body_gets_its_note() -> None:
    # Was CREATE INDEX ix ON t(NAME(10) NULLS FIRST), name() an untranslated call.
    result = _beside_the_routine(_mysql("CREATE PROCEDURE p() BEGIN SELECT 1; END; CREATE INDEX ix ON t (name(10))"))
    assert result.converted_sql == (
        "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; CREATE INDEX ASYNC ix ON t(name NULLS FIRST)"
    )
    assert _notes(result)[0] == ("INDEX_FORM", _prefix_index_message("ix(name(10))"))
    assert [w.code for w in result.warnings] == ["INDEX_FORM", CODE_INDEX_ASYNC]


def test_a_mysql_fulltext_index_after_a_body_gets_schema_conversions_note() -> None:
    # Was the note on a statement read only as written.
    sql = "CREATE PROCEDURE p() BEGIN SELECT 1; END; CREATE FULLTEXT INDEX ft ON t (b)"
    result = _beside_the_routine(_mysql(sql))
    assert result.converted_sql == "CREATE PROCEDURE p() AS BEGIN SELECT 1; END; CREATE FULLTEXT INDEX ft ON t (b)"
    assert _notes(result) == [(
        "INDEX_FORM",
        _unsupported_index_type_message("ft (FULLTEXT)", "the statement is left as written and fails there"),
    )]


def test_indexes_in_and_after_a_body_are_each_written_as_their_place_needs() -> None:
    # Before, in and after the body: the first and last as Aurora DSQL takes them, the body's
    # as written (no ASYNC, its DESC kept), and the note counts the two.
    result = _pg(
        "CREATE INDEX i0 ON t (a DESC); CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC "
        "SELECT 1; CREATE INDEX i1 ON t (b DESC); END; CREATE UNIQUE INDEX i2 ON t (c) NULLS NOT "
        "DISTINCT"
    )
    assert result.converted_sql == (
        "CREATE INDEX ASYNC i0 ON t(a); CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC "
        "SELECT 1; CREATE INDEX i1 ON t(b DESC); END; CREATE UNIQUE INDEX ASYNC i2 ON t(c) NULLS "
        "NOT DISTINCT"
    )
    assert result.classification is AUTO
    note = _index_note(result)
    assert "Left out: ASC / DESC. " in note
    # A UNIQUE index ASYNC was added to: a duplicate fails the build.
    assert "duplicate" in note


def _places(source: str, sql: str) -> "list[tuple[str, str]]":
    read = qc._PostgresQueryDialect if source == "postgresql" else qc._MySqlQueryDialect
    tokens = qc._tokenized(sql, read)
    return [
        (place, " ".join(token.text for token in tokens[start:end]))
        for start, end, place in qc._span_places(tokens, mysql=source == "mysql")
    ]


@pytest.mark.parametrize(
    ("source", "body"),
    [
        # Nested compound statements of each kind, labels, a handler's BEGIN ... END, and a
        # CREATE INDEX in the body.
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END; "
            "IF x THEN SELECT 1; ELSEIF y THEN SELECT 2; ELSE IF z THEN SELECT 3; END IF; END IF; "
            "lbl: LOOP LEAVE lbl; END LOOP lbl; WHILE i < 3 DO SET i = i + 1; END WHILE; "
            "REPEAT SET i = i - 1; UNTIL i = 0 END REPEAT; "
            "CASE i WHEN 1 THEN SELECT 1; ELSE SELECT CASE WHEN a THEN 1 END; END CASE; "
            "inner_block: BEGIN CREATE INDEX inner_ix ON t (a); END inner_block; END",
        ),
        # A body that is one compound statement, with no BEGIN.
        ("mysql", "CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW IF NEW.a < 0 THEN SET NEW.a = 0; END IF"),
        ("mysql", "CREATE PROCEDURE p() lbl: LOOP CREATE INDEX inner_ix ON t (a); END LOOP lbl"),
        ("mysql", "CREATE PROCEDURE p() WHILE i < 3 DO CREATE INDEX inner_ix ON t (a); END WHILE"),
        # MySQL's REPEAT() and IF() functions, and a column named end, open and close nothing.
        ("mysql", "CREATE PROCEDURE p() REPEAT SET s = REPEAT('a', 2); UNTIL s END REPEAT"),
        (
            "mysql",
            "CREATE PROCEDURE IF NOT EXISTS p() BEGIN SELECT start, end FROM t; "
            "SELECT IF(a, 1, 2), CASE WHEN b THEN IF(c, 1, 2) ELSE 0 END FROM t; END",
        ),
        ("mysql", "CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW SET NEW.a = IF(NEW.a < 0, 0, NEW.a)"),
        ("mysql", "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN DELETE FROM t; END"),
        (
            "postgresql",
            "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (1); "
            "CREATE INDEX inner_ix ON t (a); END",
        ),
        ("postgresql", "CREATE FUNCTION f(i int) RETURNS int LANGUAGE sql RETURN CASE WHEN i > 0 THEN 1 END"),
        ("postgresql", "CREATE FUNCTION f() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql"),
    ],
)
def test_a_stored_programs_body_ends_at_the_end_that_closes_it(source: str, body: str) -> None:
    places = _places(source, f"{body}; CREATE INDEX ix ON t (a)")
    assert [place for place, _text in places[:-1]] == ["body"] * (len(places) - 1)
    assert places[-1] == ("top", "CREATE INDEX ix ON t ( a )")


_UNREAD_NOTE = (
    "The converter could not tell where the stored program's body ends, so the CREATE INDEX "
    "{statements} for {listed} after its start {is_} left as written. In the body, an index is "
    "created when the program runs. After it, Aurora DSQL takes an index only as CREATE INDEX "
    "ASYNC, without CONCURRENTLY, USING, ASC / DESC, COLLATE, an operator class, WITH (...) or "
    "TABLESPACE (and from MySQL without ALGORITHM, LOCK or a prefix length): write {it} so by "
    "hand."
)


@pytest.mark.parametrize(
    ("source", "sql", "converted"),
    [
        # No END: the index may be the body's. It is left as the source wrote it, as its note
        # says (it was written t(a DESC NULLS LAST)).
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN SELECT 1; CREATE INDEX ix ON t (a DESC)",
            "CREATE PROCEDURE p() AS BEGIN SELECT 1; CREATE INDEX ix ON t (a DESC)",
        ),
        # An END IF that closes no IF: where the body ends is not known.
        (
            "mysql",
            "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END IF; "
            "CREATE INDEX ix ON t (a DESC)",
            'CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.a = 1; END IF; '
            "CREATE INDEX ix ON t (a DESC)",
        ),
    ],
)
def test_an_index_after_a_body_whose_end_is_not_known_is_never_automatic(
    source: str, sql: str, converted: str
) -> None:
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert result.converted_sql == converted
    assert ("INDEX_FORM", _UNREAD_NOTE.format(statements="statement", listed="ix", is_="is", it="it")) in (
        _notes(result)
    )
    assert not any(w.code == CODE_INDEX_ASYNC for w in result.warnings)


def test_each_index_after_a_body_whose_end_is_not_known_is_named_and_keeps_its_async() -> None:
    result = _pg(
        "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC SELECT 1; CREATE INDEX ix ON t (a DESC); "
        "CREATE UNIQUE INDEX ASYNC iy ON t (b); CREATE INDEX ON t (c)"
    )
    assert result.converted_sql.endswith(
        "CREATE INDEX ix ON t (a DESC); CREATE UNIQUE INDEX ASYNC iy ON t (b); CREATE INDEX ON t (c)"
    )
    assert result.classification is MANUAL
    assert _notes(result) == [(
        "INDEX_FORM",
        _UNREAD_NOTE.format(statements="statements", listed="ix, iy, ON t", is_="are", it="each"),
    )]


# --- A name begin, or PostgreSQL's loop / while / repeat, opens no block -------------------------
#
# A BEGIN was counted as a block's anywhere, and a PostgreSQL loop, while or repeat after THEN or
# ELSE as a loop: a parameter f(begin date), a column begin (SELECT begin, end FROM periods, SET
# end = ..., WHERE begin < ...) or CASE WHEN ... THEN loop. The body's end was then found too
# late (a top-level index after it read as the body's: AUTO, left as written, though Aurora DSQL
# refuses each of its parts, 0A000) or never (a MANUAL "could not tell" note, or a parse error
# for the whole script, on an index 2fed1d22 converted).

_PERIODS = "CREATE TABLE periods (id int PRIMARY KEY, begin datetime, end datetime)"
_PERIODS_DSQL = 'CREATE TABLE periods (id INT PRIMARY KEY, begin TIMESTAMP, "end" TIMESTAMP)'
_A_ATOMIC = "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC"


@pytest.mark.parametrize(
    ("source", "sql", "converted", "left_out"),
    [
        # In a BEGIN; ... END; block: the index after the function was read as its body's.
        (
            "postgresql",
            "BEGIN; CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; "
            "END; CREATE INDEX ix ON t (a DESC); END",
            "BEGIN; CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; "
            "END; CREATE INDEX ASYNC ix ON t(a); END",
            "ASC / DESC",
        ),
        (
            "postgresql",
            f"BEGIN; {_A_ATOMIC} SELECT begin FROM t; END; CREATE INDEX ix ON t (a DESC); END",
            f"BEGIN; {_A_ATOMIC} SELECT begin FROM t; END; CREATE INDEX ASYNC ix ON t(a); END",
            "ASC / DESC",
        ),
        # The body's end never found.
        (
            "postgresql",
            "CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; "
            "CREATE INDEX ix ON t (a DESC)",
            "CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; "
            "CREATE INDEX ASYNC ix ON t(a)",
            "ASC / DESC",
        ),
        (
            "postgresql",
            f"{_A_ATOMIC} SELECT CASE WHEN i > 0 THEN loop ELSE 0 END FROM t; END; "
            "CREATE INDEX iy ON t (b DESC)",
            f"{_A_ATOMIC} SELECT CASE WHEN i > 0 THEN loop ELSE 0 END FROM t; END; "
            "CREATE INDEX ASYNC iy ON t(b)",
            "ASC / DESC",
        ),
        (
            "postgresql",
            f"{_A_ATOMIC} SELECT CASE WHEN i > 0 THEN while ELSE repeat END FROM t; END; "
            "CREATE INDEX iy ON t (b DESC)",
            f"{_A_ATOMIC} SELECT CASE WHEN i > 0 THEN while ELSE repeat END FROM t; END; "
            "CREATE INDEX ASYNC iy ON t(b)",
            "ASC / DESC",
        ),
        (
            "mysql",
            f"{_PERIODS}; CREATE PROCEDURE p() BEGIN SELECT begin, end FROM periods; END; "
            "CREATE INDEX ix ON periods (begin DESC)",
            f"{_PERIODS_DSQL}; CREATE PROCEDURE p() AS BEGIN SELECT begin, \"end\" FROM periods; END; "
            "CREATE INDEX ASYNC ix ON periods(begin NULLS FIRST)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
        # Was a parse error for the whole script: USING BTREE was not cut.
        (
            "mysql",
            f"{_PERIODS}; CREATE PROCEDURE p() BEGIN SELECT begin, end FROM periods; END; "
            "CREATE INDEX ix USING BTREE ON periods (begin)",
            f"{_PERIODS_DSQL}; CREATE PROCEDURE p() AS BEGIN SELECT begin, \"end\" FROM periods; END; "
            "CREATE INDEX ASYNC ix ON periods(begin NULLS FIRST)",
            "USING BTREE",
        ),
        (
            "mysql",
            f"{_PERIODS}; CREATE PROCEDURE p() BEGIN UPDATE periods SET end = NOW() WHERE begin < "
            "NOW(); END; CREATE INDEX ix ON periods (begin DESC)",
            f"{_PERIODS_DSQL}; CREATE PROCEDURE p() AS BEGIN UPDATE periods SET \"end\" = "
            "DATE_TRUNC('second', LOCALTIMESTAMP) WHERE begin < DATE_TRUNC('second', "
            "LOCALTIMESTAMP); END; CREATE INDEX ASYNC ix ON periods(begin NULLS FIRST)",
            "ASC / DESC (a DESC NULLS LAST key is written NULLS FIRST)",
        ),
    ],
)
def test_an_index_after_a_body_with_a_name_begin_is_written_as_aurora_dsql_takes_it(
    source: str, sql: str, converted: str, left_out: str
) -> None:
    result = _beside_the_routine(_convert(source, sql))
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert f"Left out: {left_out}. Aurora DSQL refuses " in _index_note(result)
    assert not any("could not tell" in w.message for w in result.warnings)


def test_a_unique_index_after_a_function_with_a_parameter_begin_gets_its_collation_note() -> None:
    # Was AUTO as written, CONCURRENTLY, USING btree and the COLLATE kept, with no note.
    result = _pg(
        "BEGIN; CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; "
        'CREATE UNIQUE INDEX CONCURRENTLY ux ON t USING btree (email COLLATE "und-x-icu"); END'
    )
    assert result.converted_sql == (
        "BEGIN; CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; "
        "CREATE UNIQUE INDEX ASYNC ux ON t(email); END"
    )
    assert result.classification is MANUAL
    code, note = _notes(result)[0]
    assert code == "INDEX_FORM"
    assert note.startswith('Aurora DSQL refuses a COLLATE on an index key (0A000), so it is left out of ux (email COLLATE "und-x-icu")')
    assert "Left out: CONCURRENTLY, USING btree" in _index_note(result)


@pytest.mark.parametrize(
    ("source", "sql", "tail"),
    [
        # A one-statement body's bare alias begin, then a later BEGIN ... END program: the
        # alias opened a block the later program's END closed, so the index between them
        # was read as body text and passed as written, AUTO.
        (
            "mysql",
            "CREATE PROCEDURE p() SELECT MIN(start_at) begin FROM periods; "
            "CREATE INDEX ix ON periods (start_at DESC); CREATE PROCEDURE q() BEGIN SELECT 1; END",
            "CREATE INDEX ASYNC ix ON periods(start_at NULLS FIRST); "
            "CREATE PROCEDURE q() AS BEGIN SELECT 1; END",
        ),
        (
            "mysql",
            "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE begin FROM sessions begin WHERE "
            "begin.x < 1; CREATE INDEX ix ON t (a DESC); CREATE PROCEDURE q() BEGIN SELECT 1; END",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST); CREATE PROCEDURE q() AS BEGIN SELECT 1; END",
        ),
        # A column named end in an IF's condition (NEW.end) is a name: the IF opens, and its
        # END IF closes it, so the index after the trigger is converted, not left unread.
        (
            "mysql",
            "CREATE TRIGGER trg BEFORE INSERT ON periods FOR EACH ROW BEGIN IF NEW.end < NEW.begin "
            "THEN SET NEW.end = NEW.begin; END IF; END; CREATE INDEX ix ON periods (begin DESC)",
            "CREATE INDEX ASYNC ix ON periods(begin NULLS FIRST)",
        ),
        (
            "mysql",
            "CREATE TRIGGER trg BEFORE INSERT ON periods FOR EACH ROW BEGIN IF NEW.end IS NULL "
            "THEN SET NEW.end = NOW(); END IF; END; CREATE INDEX ix ON periods (a DESC)",
            "CREATE INDEX ASYNC ix ON periods(a NULLS FIRST)",
        ),
        # RETURN starts a one-statement body: the CASE after it is an expression and its
        # begin a name.
        (
            "mysql",
            "CREATE FUNCTION f(begin INT) RETURNS INT DETERMINISTIC RETURN CASE begin WHEN 1 THEN 2 "
            "ELSE 3 END; CREATE INDEX ix ON t (a DESC)",
            "CREATE INDEX ASYNC ix ON t(a NULLS FIRST)",
        ),
        (
            "postgresql",
            "CREATE FUNCTION f(begin int) RETURNS int LANGUAGE sql RETURN CASE begin WHEN 1 THEN 2 "
            "ELSE 3 END; CREATE INDEX ix ON t (a DESC)",
            "CREATE INDEX ASYNC ix ON t(a)",
        ),
    ],
)
def test_an_index_after_a_one_statement_body_or_a_qualified_end_is_converted(
    source: str, sql: str, tail: str
) -> None:
    result = _convert(source, sql)
    assert result.converted_sql.endswith(tail)
    assert CODE_INDEX_ASYNC in [w.code for w in result.warnings]
    assert not any("could not tell" in w.message for w in result.warnings)


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        # Unchanged: a header's own words before BEGIN, a trigger's event, PostgreSQL's SET
        # clause before BEGIN ATOMIC -- the body still ends at its END, and its index stays.
        ("mysql", "CREATE PROCEDURE p() DETERMINISTIC BEGIN CREATE INDEX ix ON t (a DESC); END"),
        ("mysql", "CREATE TRIGGER trg BEFORE UPDATE ON t FOR EACH ROW BEGIN CREATE INDEX ix ON t (a DESC); END"),
        ("mysql", "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN CREATE INDEX ix ON t (a DESC); END"),
        (
            "postgresql",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET search_path = public BEGIN ATOMIC "
            "CREATE INDEX ix ON t (a DESC); END",
        ),
    ],
)
def test_a_body_opened_after_its_headers_own_words_still_keeps_its_index(
    source: str, sql: str
) -> None:
    result = _convert(source, f"{sql}; CREATE INDEX iy ON t (b DESC)")
    assert "ASYNC ix" not in result.converted_sql
    assert "CREATE INDEX ASYNC iy ON t(b" in result.converted_sql


@pytest.mark.parametrize(
    ("source", "body"),
    [
        ("mysql", "CREATE PROCEDURE p() BEGIN SELECT begin, end FROM periods; END"),
        ("mysql", "CREATE PROCEDURE p() BEGIN UPDATE t SET end = NOW() WHERE begin < NOW(); END"),
        (
            "mysql",
            "CREATE FUNCTION f(begin INT) RETURNS INT DETERMINISTIC BEGIN DECLARE end INT; "
            "SET end = begin; RETURN end; END",
        ),
        # A handler's statement starts after its conditions, a block there too.
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN DECLARE EXIT HANDLER FOR SQLSTATE VALUE '23000', NOT FOUND, "
            "1062 BEGIN SELECT begin FROM t; END; SELECT 1; END",
        ),
        # A body of one statement.
        ("mysql", "CREATE PROCEDURE p() SELECT begin, end FROM periods"),
        ("mysql", "CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW SET NEW.begin = NOW()"),
        ("postgresql", "CREATE FUNCTION f(begin date) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END"),
        ("postgresql", "CREATE FUNCTION f(begin date) RETURNS date LANGUAGE sql RETURN begin + 1"),
        ("postgresql", f"{_A_ATOMIC} SELECT begin FROM t; END"),
        ("postgresql", f"{_A_ATOMIC} SELECT CASE WHEN i > 0 THEN loop ELSE 0 END FROM t; END"),
        ("postgresql", f"{_A_ATOMIC} SELECT loop, while, repeat FROM t; END"),
        # Unchanged: a CASE expression after a CASE statement's THEN, and an IF whose condition
        # is in parentheses, each a body's.
        (
            "mysql",
            "CREATE PROCEDURE p() BEGIN CASE WHEN a THEN SELECT CASE WHEN b THEN CASE WHEN c THEN "
            "1 END ELSE 0 END; END CASE; END",
        ),
        ("mysql", "CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW IF (NEW.a < 0) THEN SET NEW.a = 0; END IF"),
    ],
)
def test_a_name_begin_or_a_postgresql_loop_opens_no_block(source: str, body: str) -> None:
    places = _places(source, f"{body}; CREATE INDEX ix ON t (a)")
    assert [place for place, _text in places[:-1]] == ["body"] * (len(places) - 1)
    assert places[-1] == ("top", "CREATE INDEX ix ON t ( a )")


# --- A CREATE INDEX after a body whose end is not known: left as the source wrote it -------------
#
# Its MANUAL note says it is left as written, but sqlglot wrote it: CONCURRENTLY ASYNC as
# "CREATE INDEX CONCURRENTLY ASYNC ON ix ON T(a)", a name "concurrently" as the keyword, s.ix as
# "s ON ix ON T(a)" (and without the schema-in-name note 2fed1d22 gave), and an ON ONLY ...
# TABLESPACE was a parse error for the whole script.

_NO_END = {
    "postgresql": "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1",
    "mysql": "CREATE PROCEDURE p() BEGIN SELECT 1",
}
_NO_END_DSQL = {
    "postgresql": _NO_END["postgresql"],
    "mysql": "CREATE PROCEDURE p() AS BEGIN SELECT 1",
}


@pytest.mark.parametrize(
    ("source", "statement", "listed", "qualified"),
    [
        ("postgresql", "CREATE INDEX CONCURRENTLY ASYNC ix ON t (a)", "ix", False),
        ("postgresql", 'CREATE INDEX "concurrently" ON t (a)', "concurrently", False),
        ("mysql", "CREATE INDEX concurrently ON t (a)", "concurrently", False),
        ("postgresql", "CREATE INDEX s.ix ON t (a)", "s.ix", True),
        ("postgresql", "CREATE INDEX ix ON ONLY t (a) TABLESPACE x", "ix", False),
        ("mysql", "CREATE INDEX ix USING BTREE ON t (a) ALGORITHM=INPLACE", "ix", False),
    ],
)
def test_an_index_after_a_body_whose_end_is_not_known_is_left_as_the_source_wrote_it(
    source: str, statement: str, listed: str, qualified: bool
) -> None:
    result = _beside_the_routine(_convert(source, f"{_NO_END[source]}; {statement}"))
    assert result.converted_sql == f"{_NO_END_DSQL[source]}; {statement}"
    assert result.classification is MANUAL
    unread = _UNREAD_NOTE.format(statements="statement", listed=listed, is_="is", it="it")
    assert _notes(result) == [("INDEX_FORM", unread)] + (
        [("INDEX_FORM", qc._QUALIFIED_INDEX_NAME)] if qualified else []
    )
    # Pretty-printed too.
    assert _convert(source, f"{_NO_END[source]}; {statement}", pretty=True).converted_sql.endswith(
        f"; {statement}"
    )


@pytest.mark.parametrize(
    ("source", "statement", "converted", "left_out"),
    [
        ("postgresql", "CREATE INDEX CONCURRENTLY ASYNC ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)", "CONCURRENTLY"),
        ("postgresql", 'CREATE INDEX "concurrently" ON t (a)', 'CREATE INDEX ASYNC "concurrently" ON t(a)', ""),
        ("mysql", "CREATE INDEX concurrently ON t (a)", 'CREATE INDEX ASYNC "concurrently" ON t(a NULLS FIRST)', ""),
        ("postgresql", "CREATE INDEX ix ON ONLY t (a) TABLESPACE x", "CREATE INDEX ASYNC ix ON t(a)", "ONLY, TABLESPACE"),
    ],
)
def test_the_unread_rows_after_a_body_with_a_column_begin_are_converted(
    source: str, statement: str, converted: str, left_out: str
) -> None:
    # The verifier's rows: the body's end is known now (its begin is a column), so each
    # statement is a top-level one, as on 2fed1d22.
    body = {
        "postgresql": f"{_A_ATOMIC} SELECT begin FROM t; END",
        "mysql": "CREATE PROCEDURE p() BEGIN SELECT begin FROM t; END",
    }[source]
    written = body.replace("p() BEGIN", "p() AS BEGIN")
    result = _beside_the_routine(_convert(source, f"{body}; {statement}"))
    assert result.converted_sql == f"{written}; {converted}"
    assert result.classification is AUTO
    note = _index_note(result)
    if left_out:
        assert f"Left out: {left_out}. Aurora DSQL refuses " in note
    else:
        assert note.startswith(_ASYNC_ADDED)


def test_a_schema_in_an_index_name_after_a_body_with_a_column_begin_is_flagged() -> None:
    result = _pg(f"{_A_ATOMIC} SELECT begin FROM t; END; CREATE INDEX s.ix ON t (a)")
    assert result.converted_sql is None
    assert _notes(result) == [("INDEX_FORM", qc._QUALIFIED_INDEX_NAME)]


@pytest.mark.parametrize("source", SOURCES)
def test_more_than_8_key_columns_is_flagged_and_include_does_not_count(source: str) -> None:
    # Live: 9 key columns, 54011 at statement time; 8 keys + INCLUDE (i) taken.
    keys = ", ".join("abcdefghi"[:_MAX_KEY_COLUMNS + 1])
    result = _convert(source, f"CREATE INDEX ix ON t ({keys})")
    assert result.converted_sql.startswith("CREATE INDEX ASYNC ix ON t(a")
    assert result.classification is MANUAL
    assert (
        "INDEX_FORM",
        f"Aurora DSQL refuses an index of more than {_MAX_KEY_COLUMNS} key columns when the "
        f"statement runs (error 54011), so ix ({_MAX_KEY_COLUMNS + 1} key columns) fails "
        f"there: its key columns are left as written. Keep at most {_MAX_KEY_COLUMNS} key "
        "columns, the most selective first. Columns in INCLUDE (...) do not count toward the "
        "limit.",
    ) in _notes(result)
    # Refused when the statement runs: no job id, no build (the note used to say both).
    assert _index_note(result) == (
        "ASYNC is added: Aurora DSQL creates an index only with CREATE INDEX ASYNC."
    )
    # Beside an index that builds, the note still says how the build runs.
    result = _convert(source, f"CREATE INDEX ix ON t ({keys}); CREATE INDEX iy ON t (a)")
    assert "returns a job id at once" in _index_note(result)
    if source == "postgresql":
        eight = ", ".join("abcdefgh"[:_MAX_KEY_COLUMNS])
        result = _pg(f"CREATE INDEX ix ON t ({eight}) INCLUDE (i)")
        assert result.classification is AUTO
        assert [w.code for w in result.warnings] == [CODE_INDEX_ASYNC]


@pytest.mark.parametrize("source", SOURCES)
def test_an_index_name_with_a_schema_is_flagged(source: str) -> None:
    # Live: 42601 (PostgreSQL forbids it too). sqlglot read CREATE INDEX s ON ix ON T(a),
    # graded "Converted cleanly".
    result = _convert(source, "CREATE INDEX s.ix ON t (a)")
    assert result.converted_sql is None
    assert result.classification is MANUAL
    assert ("INDEX_FORM", _QUALIFIED_INDEX_NAME) in _notes(result)
    assert result.test_as_written is (source == "postgresql")


def test_without_async_index_says_whether_any_statement_had_it() -> None:
    # The chat drawer leaves a statement unformatted only when it had ASYNC.
    assert _without_async_index("CREATE INDEX ix ON t (a)", _PostgresQueryDialect) == (
        "CREATE INDEX ix ON t (a)", []
    )
    assert _without_async_index(
        "CREATE INDEX ix ON t (a); CREATE INDEX ASYNC iy ON t (b)", _PostgresQueryDialect
    ) == ("CREATE INDEX ix ON t (a); CREATE INDEX iy ON t (b)", [False, True])


def test_async_with_no_create_index_to_write_it_in_is_none() -> None:
    # Never silently a CREATE INDEX without its ASYNC: the conversion is flagged instead.
    assert _with_async_index("SELECT 1", [True], _PostgresQueryDialect) is None
    assert _with_async_index("SELECT 1", [False], _PostgresQueryDialect) == "SELECT 1"
    assert _with_nulls_distinct("SELECT 1", ["NULLS NOT DISTINCT"], _PostgresQueryDialect) is None


def test_a_render_with_no_create_index_left_fails_closed(monkeypatch) -> None:
    # Every CREATE INDEX gets ASYNC now, so the fail-closed check applies to each one.
    import dsql_migrator.core.query_converter as qc

    monkeypatch.setattr(qc, "_with_async_index", lambda *_a: None)
    result = _pg("CREATE INDEX ix ON t (a)")
    assert result.converted_sql is None
    assert [w.code for w in result.warnings][0] == "RENDER_ERROR"


# --- SELECT ... INTO: DDL only when it names a table ----------------------------------------------


def test_select_into_a_user_variable_is_a_select() -> None:
    # Was DDL since SELECT ... INTO became one: MySQL's INTO @x creates no table.
    tree = sqlglot.parse_one("SELECT a INTO @x FROM t", read=_MySqlQueryDialect)
    assert classify_statement(tree) is StatementKind.SELECT
    result = _mysql("SELECT a INTO @x FROM t")
    assert result.statement_kind is StatementKind.SELECT
    assert [w.code for w in result.warnings] == ["USER_VARIABLE"]


@pytest.mark.parametrize("sql", ["SELECT * INTO t2 FROM t", "SELECT * INTO s.t2 FROM t"])
def test_select_into_a_table_stays_ddl(sql: str) -> None:
    # It creates the table: tested in a transaction rolled back, never by EXPLAIN ANALYZE.
    assert classify_statement(sqlglot.parse_one(sql, read="postgres")) is StatementKind.DDL
    assert _pg(sql).statement_kind is StatementKind.DDL


# --- CREATE SEQUENCE ... NO CYCLE: never converted to CYCLE --------------------------------------


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
@pytest.mark.parametrize(
    "sql",
    [
        "CREATE SEQUENCE s NO CYCLE CACHE 65536",
        "CREATE SEQUENCE s CACHE 65536 NO CYCLE",
        "CREATE SEQUENCE s START WITH 5 NO CYCLE INCREMENT BY 1 CACHE 1",
    ],
)
def test_a_sequences_no_cycle_never_becomes_cycle(engine: str, sql: str) -> None:
    # sqlglot read the NO as nothing and the CYCLE after it as the option: a NO CYCLE before
    # another option was converted to CYCLE, a sequence that wraps round, graded Automatic.
    result = _pg(sql) if engine == "postgres" else _mysql(sql)
    assert result.converted_sql is not None
    assert not re.search(r"(?<!NO )CYCLE", result.converted_sql), result.converted_sql
    assert result.classification is AUTO, _notes(result)


def test_a_sequences_cycle_is_kept() -> None:
    result = _pg("CREATE SEQUENCE s CYCLE CACHE 65536")
    assert result.converted_sql is not None and "CYCLE" in result.converted_sql


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # Was ... CACHE 1 CYCLE: only the first statement was read.
        (
            "BEGIN; CREATE SEQUENCE s NO CYCLE CACHE 1; COMMIT",
            "BEGIN; CREATE SEQUENCE s CACHE 1; COMMIT",
        ),
        (
            "CREATE TABLE t (id bigint PRIMARY KEY); CREATE SEQUENCE s NO CYCLE CACHE 65536",
            "CREATE TABLE t (id BIGINT PRIMARY KEY); CREATE SEQUENCE s CACHE 65536",
        ),
    ],
)
def test_a_sequences_no_cycle_in_a_block_never_becomes_cycle(
    engine: str, sql: str, converted: str
) -> None:
    result = _pg(sql) if engine == "postgres" else _mysql(sql)
    if engine == "postgres":
        assert result.converted_sql == sql and rendered(sql) == converted
    else:
        assert result.converted_sql == converted
    assert result.classification is AUTO, _notes(result)


def test_an_unread_sequences_no_cycle_leaves_no_double_space() -> None:
    # NO MAXVALUE makes sqlglot read it only as written: the text itself is written again.
    sql = "CREATE SEQUENCE s NO CYCLE NO MAXVALUE CACHE 65536"
    result = _pg(sql)
    assert result.converted_sql == sql
    assert rendered(sql) == "CREATE SEQUENCE s NO MAXVALUE CACHE 65536"


# --- Test on target: a connection it could not open is no rejection ------------------------------


def test_a_connection_that_cannot_be_opened_is_not_called_a_rejection(monkeypatch) -> None:
    # Live: at a credential's expiry, Test on target read "Aurora DSQL rejected the statement:
    # connection failed: ... access denied", though nothing was sent.
    from dsql_migrator.ui import query_playground as ui_playground

    def _refused() -> Any:
        raise RuntimeError("connection failed: FATAL: unable to accept connection, access denied")

    result = _pg("SELECT 1")
    probe = probe_statement(result.converted_sql, result.statement_kind, _refused)
    assert probe.outcome is ProbeOutcome.FAILED and probe.connected is False
    assert probe.detail.startswith("Could not connect to Aurora DSQL, so the statement was not")
    assert "rejected" not in probe.detail

    shown: list[dict] = []
    monkeypatch.setattr(ui_playground, "render_notice", lambda _ui, **kw: shown.append(kw))
    ui_playground._render_probe(object(), probe)
    assert shown[0]["header"] == "Could not connect to Aurora DSQL"
    assert shown[0]["tone"] == "error"


def test_a_statement_the_target_refuses_is_still_a_rejection(monkeypatch) -> None:
    from dsql_migrator.ui import query_playground as ui_playground

    class _Cursor:
        def execute(self, _statement: Any) -> None:
            raise RuntimeError("syntax error")

        def close(self) -> None:
            pass

    class _Connection:
        autocommit = True

        def cursor(self) -> _Cursor:
            return _Cursor()

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    result = _pg("SELECT 1")
    probe = probe_statement(result.converted_sql, result.statement_kind, _Connection)
    assert probe.outcome is ProbeOutcome.FAILED and probe.connected is True
    assert probe.detail.startswith("Aurora DSQL rejected the statement")
    shown: list[dict] = []
    monkeypatch.setattr(ui_playground, "render_notice", lambda _ui, **kw: shown.append(kw))
    ui_playground._render_probe(object(), probe)
    assert shown[0]["header"] == "Aurora DSQL rejected the statement"


def test_the_chat_drawer_shows_create_index_async_as_written() -> None:
    # Display only: sqlglot's pretty print read ASYNC as the index's name.
    from dsql_migrator.ui.query_playground import _pretty_sql

    assert _pretty_sql("CREATE INDEX ASYNC ix ON t(a)") == "CREATE INDEX ASYNC ix ON t(a)"
    assert _pretty_sql("CREATE UNIQUE INDEX ASYNC ux ON t (a, b);") == (
        "CREATE UNIQUE INDEX ASYNC ux ON t (a, b)"
    )


# --- A table created from a query, and a materialized view (live 0A000 CreateTableAs) -----------


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("postgresql", "CREATE TABLE s.t AS SELECT id FROM s.o"),
        ("postgresql", "CREATE TABLE t (a, b) AS SELECT 1, 2"),
        ("postgresql", "CREATE TABLE t AS SELECT 1 WITH NO DATA"),
        ("postgresql", "CREATE TABLE IF NOT EXISTS t AS VALUES (1)"),
        ("postgresql", "SELECT id INTO s.t FROM s.o"),
        ("postgresql", "WITH x AS (SELECT 1) SELECT * INTO t FROM x"),
        ("mysql", "CREATE TABLE t AS SELECT id FROM o"),
        ("mysql", "CREATE TABLE t SELECT id FROM o"),
        ("mysql", "CREATE TABLE t (id int primary key) SELECT id FROM o"),
    ],
)
def test_a_table_created_from_a_query_needs_review(source: str, sql: str) -> None:
    result = _convert(source, sql)
    assert result.classification is MANUAL
    assert [(w.code, w.message) for w in result.warnings] == [
        ("CREATE_TABLE_AS", _CREATE_TABLE_AS_NOTE)
    ]


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE MATERIALIZED VIEW s.mv AS SELECT id FROM s.o",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT 1 WITH NO DATA",
    ],
)
def test_a_materialized_view_needs_review(sql: str) -> None:
    result = _pg(sql)
    assert result.classification is MANUAL
    assert [(w.code, w.message) for w in result.warnings] == [
        ("MATERIALIZED_VIEW", _MATERIALIZED_VIEW_NOTE)
    ]


def test_a_temporary_table_from_a_query_gets_both_notes() -> None:
    assert [w.code for w in _pg("CREATE TEMP TABLE t AS SELECT 1").warnings] == [
        "TEMPORARY_TABLE",
        "CREATE_TABLE_AS",
    ]


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("postgresql", "CREATE VIEW v AS SELECT 1"),
        ("postgresql", "CREATE TABLE t (id int primary key)"),
        ("postgresql", "INSERT INTO t SELECT * FROM o"),
        ("mysql", "SELECT id INTO @x FROM o"),
    ],
)
def test_a_view_a_plain_table_and_insert_select_get_no_create_table_as_note(
    source: str, sql: str
) -> None:
    codes = [w.code for w in _convert(source, sql).warnings]
    assert "CREATE_TABLE_AS" not in codes and "MATERIALIZED_VIEW" not in codes


def test_the_playground_heads_the_new_refusals() -> None:
    from dsql_migrator.ui.query_playground import _WARNING_HEADERS

    assert _WARNING_HEADERS["CREATE_TABLE_AS"] == "No CREATE TABLE AS on Aurora DSQL"
    assert _WARNING_HEADERS["MATERIALIZED_VIEW"] == "No materialized views on Aurora DSQL"


def test_the_result_pane_shows_a_truncate_without_padding() -> None:
    # sqlglot's pretty print wrote 'TRUNCATE TABLE   s.t'.
    from dsql_migrator.ui.query_playground import _pretty_sql

    assert _pretty_sql("TRUNCATE TABLE p.t_orders") == "TRUNCATE TABLE p.t_orders"
    for source in SOURCES:
        result = _convert(source, "TRUNCATE TABLE p.t_orders", pretty=True)
        assert result.converted_sql == "TRUNCATE TABLE p.t_orders", source
        assert _convert(source, "TRUNCATE TABLE a, b", pretty=True).converted_sql == (
            "TRUNCATE TABLE a, b"
        )
    assert _pretty_sql("select a from t") == "SELECT\n  a\nFROM t"
