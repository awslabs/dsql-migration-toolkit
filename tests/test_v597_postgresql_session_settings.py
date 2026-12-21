# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 10: from a PostgreSQL source, a SET or BEGIN Aurora DSQL refuses is Review
needed, with what to do instead.

The Query Converter checked a session setting only for a MySQL source: a PostgreSQL source's
SET or BEGIN was written as it is, Automatic, also where Aurora DSQL refuses it (v0.1.595's
known issue). Aurora DSQL (live) lets a session SET only the parameters its documentation
lists -- application_name, client_encoding, DateStyle, extra_float_digits, IntervalStyle,
TimeZone (and SET TIME ZONE), search_path, the enable_* planner settings and
dsql.enable_batched_nestloop -- and a custom dotted name (myapp.tenant; under dsql. only that
one), and refuses any other (0A000 'setting configuration parameter ... not supported', also
with SET LOCAL and set_config()); SET <another> TO DEFAULT it ran for work_mem (nothing to
change) and refused for session_replication_role (42501). It refuses every SET TRANSACTION, an
isolation level other than REPEATABLE READ and [NOT] DEFERRABLE in BEGIN and SET SESSION
CHARACTERISTICS, SET ROLE except SET LOCAL ROLE in a transaction, and SET SESSION
AUTHORIZATION; it runs BEGIN READ WRITE, SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY /
READ WRITE / ISOLATION LEVEL REPEATABLE READ, and RESET. Each refused statement is left as
written, with a MANUAL SESSION_SETTING note.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_SESSION_SETTING,
    QueryConversionResult,
    QueryConverter,
)

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL


def _convert(sql: str, source: SourceType = SourceType.POSTGRES) -> QueryConversionResult:
    return QueryConverter(source_type=source).convert(sql)


def _notes(result: QueryConversionResult) -> "list[str]":
    """The SESSION_SETTING notes of a Review-needed result (one per mode it refuses)."""
    assert result.classification is MANUAL
    assert result.warnings
    for warning in result.warnings:
        assert warning.code == CODE_SESSION_SETTING
        assert warning.classification is MANUAL
    return [warning.message for warning in result.warnings]


def _note(result: QueryConversionResult) -> str:
    """The one SESSION_SETTING note of a Review-needed result."""
    (note,) = _notes(result)
    return note


# -- A parameter Aurora DSQL does not let a session set ---------------------------------------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        ("SET session_replication_role = replica", None),
        ("SET session_replication_role TO 'replica'", "SET session_replication_role = 'replica'"),
        ("SET SESSION session_replication_role = replica", None),
        ("SET LOCAL session_replication_role = replica", None),
        ("SET statement_timeout = 1000", None),
        ("SET lock_timeout = '5s'", None),
        ("SET LOCAL lock_timeout = '5s'", None),
        ("SET work_mem = '64MB'", None),
        ('SET "Work_Mem" = \'1MB\'', None),
        ("SET client_min_messages = warning", None),
        ("SET synchronous_commit = off", None),
        ("SET temp_tablespaces TO ts1, ts2", None),
    ],
)
def test_a_parameter_aurora_dsql_refuses_is_review_needed(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == (written or sql)
    note = _note(result)
    assert "is left as written" in note and "(0A000)" in note


def test_the_note_names_the_parameter_and_what_to_do() -> None:
    note = _note(_convert("SET session_replication_role = replica"))
    assert note.startswith("SET session_replication_role is left as written")
    # The advice a MySQL source's foreign_key_checks gets, reused.
    assert "ALTER TABLE ... DISABLE TRIGGER" in note
    other = _note(_convert("SET work_mem = '64MB'"))
    assert "Aurora DSQL lets a session set only" in other and "search_path" in other
    assert _note(_convert('SET "Work_Mem" = \'1MB\'')).startswith("SET work_mem is left")


@pytest.mark.parametrize(
    ("sql", "advice"),
    [
        ("SET default_transaction_isolation = 'read committed'", "REPEATABLE READ and refuses"),
        ("SET transaction_isolation TO 'serializable'", "FOR UPDATE to have them checked"),
        ("SET default_transaction_isolation = 'repeatable read'", "every Aurora DSQL transaction"),
        ("SET default_transaction_read_only = on", "only refuses writes"),
        ("SET transaction_read_only = off", "only refuses writes"),
    ],
)
def test_an_isolation_or_access_mode_parameter_gets_that_advice(sql: str, advice: str) -> None:
    note = _note(_convert(sql))
    assert "(0A000)" in note and advice in note


def test_an_unknown_dsql_parameter_is_review_needed() -> None:
    note = _note(_convert("SET dsql.no_such_param = 1"))
    assert note.startswith("SET dsql.no_such_param is left as written") and "(42602)" in note


# -- SET TRANSACTION, SET SESSION CHARACTERISTICS, BEGIN --------------------------------------


@pytest.mark.parametrize(
    ("sql", "written", "advice"),
    [
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", None, "REPEATABLE READ and refuses"),
        ("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", None, "FOR UPDATE to have them"),
        ("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", None, "every Aurora DSQL transaction"),
        ("SET TRANSACTION READ ONLY", None, "only refuses writes"),
        ("SET TRANSACTION READ WRITE", None, "only refuses writes"),
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY", None, "only refuses writes"),
        ("SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
         "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "FOR UPDATE to have them"),
        ("SET LOCAL TRANSACTION READ ONLY", None, "only refuses writes"),
    ],
)
def test_every_set_transaction_is_review_needed(sql: str, written: str, advice: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == (written or sql)
    notes = _notes(result)
    assert all("refuses every SET TRANSACTION (0A000)" in note for note in notes)
    assert any(advice in note for note in notes)


def test_a_set_transaction_of_two_modes_has_a_note_for_each() -> None:
    notes = _notes(_convert("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY"))
    assert len(notes) == 2
    assert "REPEATABLE READ and refuses" in notes[0] and "only refuses writes" in notes[1]


@pytest.mark.parametrize(
    ("modes", "advice"),
    [
        ("ISOLATION LEVEL READ COMMITTED", "REPEATABLE READ and refuses"),
        ("ISOLATION LEVEL READ UNCOMMITTED", "REPEATABLE READ and refuses"),
        ("ISOLATION LEVEL SERIALIZABLE", "FOR UPDATE to have them"),
        ("ISOLATION LEVEL READ COMMITTED, READ ONLY", "REPEATABLE READ and refuses"),
        ("DEFERRABLE", "SERIALIZABLE READ ONLY"),
        ("NOT DEFERRABLE", "SERIALIZABLE READ ONLY"),
    ],
)
def test_set_session_characteristics_aurora_dsql_refuses_is_review_needed(
    modes: str, advice: str
) -> None:
    sql = f"SET SESSION CHARACTERISTICS AS TRANSACTION {modes}"
    result = _convert(sql)
    assert result.converted_sql == sql
    # One note: READ ONLY is a mode Aurora DSQL runs.
    note = _note(result)
    assert note.startswith(f"{sql} is left as written") and "(0A000)" in note and advice in note


@pytest.mark.parametrize(
    ("sql", "written", "advice"),
    [
        ("BEGIN ISOLATION LEVEL READ COMMITTED", None, "REPEATABLE READ and refuses"),
        ("BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED",
         "BEGIN ISOLATION LEVEL READ COMMITTED", "REPEATABLE READ and refuses"),
        ("BEGIN WORK ISOLATION LEVEL READ UNCOMMITTED",
         "BEGIN ISOLATION LEVEL READ UNCOMMITTED", "REPEATABLE READ and refuses"),
        ("BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE",
         "BEGIN ISOLATION LEVEL SERIALIZABLE", "FOR UPDATE to have them"),
        ("BEGIN DEFERRABLE", None, "SERIALIZABLE READ ONLY"),
        ("BEGIN NOT DEFERRABLE", None, "SERIALIZABLE READ ONLY"),
    ],
)
def test_a_begin_aurora_dsql_refuses_is_review_needed(sql: str, written: str, advice: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == (written or sql)
    note = _note(result)
    assert "is left as written, and fails on Aurora DSQL (0A000)" in note and advice in note
    assert "write BEGIN without" in note


def test_a_block_with_a_set_transaction_is_review_needed() -> None:
    sql = "BEGIN; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SELECT 1; COMMIT"
    result = _convert(sql)
    assert result.converted_sql == sql
    assert "refuses every SET TRANSACTION" in _note(result)


# -- SET ROLE, SET SESSION AUTHORIZATION -------------------------------------------------------


@pytest.mark.parametrize(
    "sql", ["SET ROLE admin", "SET SESSION ROLE admin", "SET ROLE NONE", "SET role = admin"]
)
def test_set_role_outside_set_local_is_review_needed(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == sql
    note = _note(result)
    assert "SET LOCAL ROLE" in note and "(0A000)" in note


@pytest.mark.parametrize(
    "sql",
    [
        "SET SESSION AUTHORIZATION admin",
        "SET LOCAL SESSION AUTHORIZATION admin",
        "SET SESSION AUTHORIZATION DEFAULT",
        "SET session_authorization = admin",
    ],
)
def test_set_session_authorization_is_review_needed(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == sql
    note = _note(result)
    assert "SET SESSION AUTHORIZATION" in note and "IAM authentication token" in note


# -- What Aurora DSQL runs stays Automatic -----------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "BEGIN",
        "BEGIN TRANSACTION",
        "START TRANSACTION",
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
        "BEGIN READ WRITE",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
        "SET search_path = public",
        "SET search_path TO a, b",
        'SET search_path = "$user", public',
        "SET LOCAL search_path = app",
        "SET Search_Path = public",
        "SET application_name = 'x'",
        "SET SESSION application_name = 'x'",
        "SET client_encoding = 'UTF8'",
        "SET DateStyle = ISO, MDY",
        "SET intervalstyle = 'iso_8601'",
        "SET extra_float_digits = 3",
        "SET timezone = 'UTC'",
        "SET TIME ZONE 'UTC'",
        "SET TIME ZONE LOCAL",
        "SET enable_seqscan = off",
        "SET enable_hashjoin TO on",
        "SET dsql.enable_batched_nestloop = off",
        "SET myapp.tenant = '1'",
        "SET LOCAL myapp.tenant = '1'",
        "SET pg_catalog.foo = '1'",
        "SET LOCAL ROLE admin",
        "SET LOCAL role = admin",
        "RESET ALL",
        "RESET work_mem",
        "RESET ROLE",
        "COMMIT AND CHAIN",
        "BEGIN; SELECT 1; COMMIT",
    ],
)
def test_what_aurora_dsql_runs_stays_automatic(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql is not None
    assert result.classification is AUTO, sql
    assert result.warnings == [], sql


@pytest.mark.parametrize(
    ("sql", "classification"),
    [
        # A MySQL source's SETs keep their own rewrite and notes.
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", MANUAL),
        ("SET search_path = public", AUTO),
        ("SET work_mem = '64MB'", MANUAL),
        ("BEGIN", AUTO),
    ],
)
def test_a_mysql_sources_sets_are_unchanged(sql: str, classification: Classification) -> None:
    result = _convert(sql, SourceType.MYSQL)
    assert result.classification is classification
    assert "Aurora DSQL lets a session set only" not in " ".join(w.message for w in result.warnings)


# -- Review follow-up: set_config(), SET ... TO DEFAULT, a SET inside another statement --------


@pytest.mark.parametrize(
    ("sql", "name", "code", "advice"),
    [
        ("SELECT set_config('work_mem', '64MB', false)", "work_mem", "(0A000)",
         "Aurora DSQL lets a session set only"),
        ("SELECT set_config('statement_timeout', '5s', true)", "statement_timeout", "(0A000)",
         "Leave it out."),
        ("SELECT pg_catalog.set_config('lock_timeout', '1s', false)", "lock_timeout", "(0A000)",
         "Aurora DSQL lets a session set only"),
        ("SELECT set_config('Work_Mem', '1MB', false)", "work_mem", "(0A000)",
         "Aurora DSQL lets a session set only"),
        ("SELECT set_config('session_replication_role', 'replica', false)",
         "session_replication_role", "(0A000)", "ALTER TABLE ... DISABLE TRIGGER"),
        ("SELECT set_config('default_transaction_isolation', 'read committed', false)",
         "default_transaction_isolation", "(0A000)", "REPEATABLE READ and refuses"),
        ("SELECT set_config('dsql.no_such_param', '1', false)", "dsql.no_such_param", "(42602)",
         "Aurora DSQL lets a session set only"),
        ("SELECT id FROM t WHERE set_config('work_mem', '1MB', true) IS NOT NULL", "work_mem",
         "(0A000)", "Aurora DSQL lets a session set only"),
    ],
)
def test_a_set_config_of_a_parameter_aurora_dsql_refuses_is_review_needed(
    sql: str, name: str, code: str, advice: str
) -> None:
    # Aurora DSQL refuses set_config('work_mem', ...) as it refuses SET work_mem (0A000, live).
    note = _note(_convert(sql))
    assert note.startswith(f"set_config('{name}', ...) is left as written")
    assert code in note and advice in note


def test_a_set_config_of_role_outside_a_local_one_is_review_needed() -> None:
    note = _note(_convert("SELECT set_config('role', 'admin', false)"))
    assert note.startswith("set_config('role', ...) is left as written")
    assert "SET LOCAL ROLE" in note and "(0A000)" in note


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT set_config('search_path', 'app, public', false)",
        "SELECT set_config('application_name', 'x', true)",
        "SELECT set_config('TimeZone', 'UTC', false)",
        "SELECT set_config('myapp.tenant', '1', false)",
        "SELECT set_config('dsql.enable_batched_nestloop', 'off', false)",
        "SELECT set_config('role', 'admin', true)",
        "SELECT set_config(t.name, t.value, false) FROM t",
        "SELECT current_setting('work_mem')",
    ],
)
def test_a_set_config_aurora_dsql_runs_stays_automatic(sql: str) -> None:
    result = _convert(sql)
    assert result.classification is AUTO, sql
    assert result.warnings == [], sql


@pytest.mark.parametrize(
    "sql",
    [
        "SET work_mem TO DEFAULT",
        "SET work_mem = DEFAULT",
        "SET LOCAL work_mem TO DEFAULT",
        "SET statement_timeout TO DEFAULT",
    ],
)
def test_set_to_default_of_a_parameter_a_session_cannot_change_is_not_needed(sql: str) -> None:
    # Live: Aurora DSQL ran SET work_mem TO DEFAULT (a no-op): it is flagged as not needed,
    # not as refused.
    note = _note(_convert(sql))
    name = sql.split()[-3]
    assert note.startswith(f"SET {name} = DEFAULT is left as written")
    assert f"does not let a session change {name}" in note and "not needed" in note
    assert "0A000" not in note and "fails" not in note


def test_set_session_replication_role_to_default_names_what_aurora_dsql_refuses_it_with() -> None:
    # Live: 42501 permission denied, not 0A000.
    note = _note(_convert("SET session_replication_role TO DEFAULT"))
    assert note.startswith("SET session_replication_role = DEFAULT is left as written")
    assert "(42501 permission denied)" in note and "0A000" not in note
    assert "ALTER TABLE ... DISABLE TRIGGER" in note


@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE t ALTER COLUMN c SET (n_distinct = 100)",
        "ALTER TABLE t ALTER COLUMN c SET (n_distinct = 100, n_distinct_inherited = 10)",
    ],
)
def test_a_set_inside_another_statement_gets_no_session_setting_note(sql: str) -> None:
    result = _convert(sql)
    assert all(w.code != CODE_SESSION_SETTING for w in result.warnings), result.warnings


def test_a_list_valued_set_in_a_block_is_still_review_needed() -> None:
    result = _convert("BEGIN; SET temp_tablespaces TO a, b; COMMIT")
    assert result.classification is MANUAL
    assert "SET temp_tablespaces is left as written" in _note(result)
