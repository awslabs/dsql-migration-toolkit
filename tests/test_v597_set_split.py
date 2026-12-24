# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 9: a MySQL SET of several settings is written as one SET per setting, each
converted or flagged on its own.

MySQL's SET takes several settings (``SET NAMES utf8mb4, time_zone = '+00:00'``, the commonest
driver init SQL); Aurora DSQL's takes one. The statement was left as written, Review needed,
with a note per setting saying which statement to run on its own. It is now one SET per
setting, in order, which the session-setting rewrites convert one by one: only a setting
Aurora DSQL has no form for is flagged. As in MySQL, a server scope keyword (GLOBAL, PERSIST)
holds for the settings after it that name none, and ``@@global.x`` does not (the bare ``x``
after it is the session's); the keyword is never put on a variable written with an at sign
(``@@x`` is the session's, ``@x`` a user variable). The statement's comments stay on the first
SET; a later statement's UPDATE / DELETE IGNORE moves with the SETs added before it. A SET in a
routine's body is not a statement of its own and is left as before.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_ONLY_DML,
    CODE_SESSION_SETTING,
    CODE_TIME_ZONE,
    CODE_USER_VARIABLE,
    QueryConversionResult,
    QueryConverter,
)

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL
_PLUS_NINE = "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE"


def _convert(sql: str, source: SourceType = SourceType.MYSQL) -> QueryConversionResult:
    return QueryConverter(source_type=source).convert(sql)


def _notes(result: QueryConversionResult) -> "list[tuple[str, Classification, str]]":
    return [(w.code, w.classification, w.message) for w in result.warnings]


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        (
            "SET NAMES utf8mb4, time_zone = '+00:00'",
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'",
        ),
        (
            "SET time_zone = '+09:00', NAMES utf8mb4",
            f"{_PLUS_NINE}; SET client_encoding = 'UTF8'",
        ),
        (
            "SET search_path = public, application_name = 'x'",
            "SET search_path = public; SET application_name = 'x'",
        ),
        (
            "SET SESSION transaction_isolation = 'REPEATABLE-READ', NAMES utf8mb4",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ; "
            "SET client_encoding = 'UTF8'",
        ),
        (
            "SET LOCAL application_name = 'x', search_path = public",
            "SET SESSION application_name = 'x'; SET search_path = public",
        ),
        (
            "set names 'utf8mb4', time_zone = 'Asia/Seoul';",
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'Asia/Seoul'",
        ),
    ],
)
def test_a_set_of_settings_aurora_dsql_has_is_one_automatic_set_per_setting(
    sql: str, converted: str
) -> None:
    result = _convert(sql)
    assert result.converted_sql == converted
    assert result.classification is AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    "items",
    [
        ["NAMES utf8mb4", "sql_mode = ''"],
        ["FOREIGN_KEY_CHECKS=0", "UNIQUE_CHECKS=0"],
        ["@x = 1", "sql_mode = ''"],
        ["@a = 1", "@b = 2"],
        ["innodb_lock_wait_timeout = 5", "max_execution_time = 10"],
        ["@@innodb_lock_wait_timeout = 5", "@@max_execution_time = 10"],
        ["transaction_isolation = 'REPEATABLE-READ'", "autocommit = 1"],
        ["client_encoding = 'utf8mb4'", "sql_mode = ''"],
        ["NAMES utf8mb4 COLLATE 'utf8mb4_general_ci'", "sql_mode=''"],
        ["time_zone = '-05:30'", "sql_mode = ''"],
        ["@a = 1", "time_zone = 'US/Eastern'"],
        ["NAMES latin1", "time_zone = SYSTEM", "autocommit = 0"],
    ],
)
def test_a_set_of_several_converts_as_one_set_per_setting(items: "list[str]") -> None:
    # The same SQL and the same notes as the settings written one SET each.
    result = _convert("SET " + ", ".join(items))
    one_each = _convert("; ".join(f"SET {item}" for item in items))
    assert result.converted_sql == one_each.converted_sql
    assert result.classification is one_each.classification
    assert _notes(result) == _notes(one_each)
    assert "This SET also sets" not in str(_notes(result))


def test_only_the_setting_aurora_dsql_has_no_form_for_is_flagged() -> None:
    result = _convert("SET NAMES utf8mb4, sql_mode = ''")
    assert result.converted_sql == "SET client_encoding = 'UTF8'; SET sql_mode = ''"
    assert result.classification is MANUAL
    ((code, classification, message),) = _notes(result)
    assert (code, classification) == (CODE_SESSION_SETTING, MANUAL)
    assert message.startswith("sql_mode is left as written: Aurora DSQL has no sql_mode setting")

    result = _convert("SET @x = 1, NAMES utf8mb4")
    assert result.converted_sql == "SET @x = 1; SET client_encoding = 'UTF8'"
    assert [code for code, _c, _m in _notes(result)] == [CODE_USER_VARIABLE]


def test_a_server_scope_holds_for_the_settings_after_it_that_name_none() -> None:
    # As in MySQL: SET GLOBAL a = ..., b = ... sets both GLOBAL.
    result = _convert("SET GLOBAL sql_mode = '', time_zone = '+00:00'")
    assert result.converted_sql == "SET GLOBAL sql_mode = ''; SET GLOBAL time_zone = '+00:00'"
    assert result.classification is MANUAL
    codes = [code for code, _c, _m in _notes(result)]
    assert sorted(codes) == [CODE_SESSION_SETTING, CODE_TIME_ZONE]
    (zone,) = [m for code, _c, m in _notes(result) if code == CODE_TIME_ZONE]
    assert zone.startswith("SET GLOBAL time_zone (or PERSIST) sets the MySQL server's default")
    assert "have the application run SET TIME ZONE 'UTC' on every new connection." in zone
    (mode,) = [m for code, _c, m in _notes(result) if code == CODE_SESSION_SETTING]
    assert mode.startswith("SET GLOBAL (or PERSIST) sets the MySQL server's default")

    result = _convert("SET PERSIST sql_mode = '', autocommit = 1")
    assert result.converted_sql == "SET PERSIST sql_mode = ''; SET PERSIST autocommit = 1"
    assert all(m.startswith("SET GLOBAL (or PERSIST)") for _code, _c, m in _notes(result))


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # A SESSION keyword ends the GLOBAL one.
        (
            "SET GLOBAL sql_mode = '', SESSION time_zone = '+00:00'",
            "SET GLOBAL sql_mode = ''; SET TIME ZONE 'UTC'",
        ),
        # @@global. is the one setting's own scope: the bare time_zone after it is the session's.
        (
            "SET @@global.time_zone = '+00:00', time_zone = '+09:00'",
            f"SET @@global.time_zone = '+00:00'; {_PLUS_NINE}",
        ),
    ],
)
def test_a_setting_after_a_session_keyword_or_its_own_global_scope_is_the_sessions(
    sql: str, converted: str
) -> None:
    result = _convert(sql)
    assert result.converted_sql == converted
    # Only the server-wide setting is flagged.
    ((code, classification, message),) = _notes(result)
    assert classification is MANUAL
    assert "server" in message


@pytest.mark.parametrize(
    ("sql", "one_each", "converted"),
    [
        # @@x is the session's setting whatever scope keyword is before it.
        (
            "SET PERSIST max_connections = 10, @@time_zone = 'Asia/Seoul'",
            "SET PERSIST max_connections = 10; SET @@time_zone = 'Asia/Seoul'",
            "SET PERSIST max_connections = 10; SET TIME ZONE 'Asia/Seoul'",
        ),
        # ... and the keyword still holds for a bare name after it.
        (
            "SET GLOBAL a = 1, @@time_zone = '+05:00', time_zone = '+04:00'",
            "SET GLOBAL a = 1; SET @@time_zone = '+05:00'; SET GLOBAL time_zone = '+04:00'",
            "SET GLOBAL a = 1; SET TIME ZONE INTERVAL '+05:00' HOUR TO MINUTE; "
            "SET GLOBAL time_zone = '+04:00'",
        ),
        # A user variable has no scope; @@session.x and @@global.x name their own.
        (
            "SET GLOBAL sql_mode = '', @x = 1",
            "SET GLOBAL sql_mode = ''; SET @x = 1",
            "SET GLOBAL sql_mode = ''; SET @x = 1",
        ),
        (
            "SET GLOBAL sql_mode = '', @@session.application_name = 'x'",
            "SET GLOBAL sql_mode = ''; SET @@session.application_name = 'x'",
            "SET GLOBAL sql_mode = ''; SET @@session.application_name = 'x'",
        ),
        (
            "SET GLOBAL sql_mode = '', @@global.time_zone = '+00:00'",
            "SET GLOBAL sql_mode = ''; SET @@global.time_zone = '+00:00'",
            "SET GLOBAL sql_mode = ''; SET @@global.time_zone = '+00:00'",
        ),
    ],
)
def test_a_scope_keyword_is_not_put_on_a_variable_written_with_an_at_sign(
    sql: str, one_each: str, converted: str
) -> None:
    # MySQL refuses SET GLOBAL @@x, SET GLOBAL @@session.x and SET GLOBAL @x (1064).
    result = _convert(sql)
    assert result.converted_sql == converted
    alone = _convert(one_each)
    assert alone.converted_sql == converted
    assert result.classification is alone.classification
    assert _notes(result) == _notes(alone)


def test_an_unqualified_system_variable_after_a_global_keyword_is_converted() -> None:
    result = _convert("SET GLOBAL sql_mode = '', @@time_zone = '+00:00'")
    assert result.converted_sql == "SET GLOBAL sql_mode = ''; SET TIME ZONE 'UTC'"
    ((code, classification, message),) = _notes(result)
    assert (code, classification) == (CODE_SESSION_SETTING, MANUAL)
    assert message.startswith("SET GLOBAL (or PERSIST) sets the MySQL server's default")
    assert "sql_mode is left as written" in message


def test_an_unqualified_system_variable_in_a_routines_set_of_several_is_the_sessions() -> None:
    # In a routine's body, where the SET is left as written: @@time_zone after SET GLOBAL sets
    # the session's zone, so its note is the statement to run, not the server-wide one.
    sql = "CREATE PROCEDURE p() BEGIN SET GLOBAL sql_mode = '', @@time_zone = '+00:00'; END"
    result = _convert(sql)
    assert result.converted_sql == (
        "CREATE PROCEDURE p() AS BEGIN SET GLOBAL sql_mode = '', @@time_zone = '+00:00'; END"
    )
    (zone,) = [m for code, _c, m in _notes(result) if code == CODE_TIME_ZONE]
    assert zone.startswith("This SET also sets sql_mode. ")
    assert "run SET TIME ZONE 'UTC' as a statement of its own" in zone

    result = _convert(
        "CREATE PROCEDURE p() BEGIN SET GLOBAL sql_mode = '', @@application_name = 'x'; END"
    )
    (name,) = [m for _code, _c, m in _notes(result) if "application_name" in m]
    assert name.startswith("@@application_name is left as written, and fails on Aurora DSQL")
    assert name.endswith("Run SET application_name = 'x' instead.")


def test_the_statements_comment_stays_on_the_first_set() -> None:
    result = _convert("/* init */ SET NAMES utf8mb4, time_zone = '+00:00'")
    assert result.converted_sql == "/* init */ SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'"
    assert result.classification is AUTO


# UPDATE / DELETE IGNORE, whose IGNORE the conversion puts back by the statement's place (an
# INSERT IGNORE stays in the parsed statement, so it moves with it whatever the place).
@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        (
            "SET NAMES utf8mb4, time_zone = '+00:00'; DELETE IGNORE FROM t WHERE a = 1",
            "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'; DELETE IGNORE FROM t WHERE a = 1",
        ),
        (
            "SET NAMES utf8mb4, sql_mode = '', autocommit = 1; UPDATE IGNORE t SET a = 1",
            "SET client_encoding = 'UTF8'; SET sql_mode = ''; SET autocommit = 1; "
            "UPDATE IGNORE t SET a = 1",
        ),
        # With a chained COMMIT before it: both the BEGIN and the SET it adds move the IGNORE.
        (
            "COMMIT AND CHAIN; SET NAMES utf8mb4, time_zone = '+09:00'; UPDATE IGNORE t SET a = 1",
            f"COMMIT; BEGIN; SET client_encoding = 'UTF8'; {_PLUS_NINE}; "
            "UPDATE IGNORE t SET a = 1",
        ),
        # Two splits around a chained COMMIT, and two IGNOREs after them.
        (
            "SET a = 1, b = 2; COMMIT AND CHAIN; SET c = 1, d = 2, e = 3; "
            "UPDATE IGNORE t SET a = 1; DELETE IGNORE FROM t",
            "SET a = 1; SET b = 2; COMMIT; BEGIN; SET c = 1; SET d = 2; SET e = 3; "
            "UPDATE IGNORE t SET a = 1; DELETE IGNORE FROM t",
        ),
        # An IGNORE before the SET does not move.
        (
            "UPDATE IGNORE t SET a = 1; SET NAMES utf8mb4, time_zone = '+00:00'",
            "UPDATE IGNORE t SET a = 1; SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'",
        ),
    ],
)
def test_a_later_statements_ignore_moves_with_the_sets_added_before_it(
    sql: str, converted: str
) -> None:
    result = _convert(sql)
    assert result.converted_sql == converted
    assert CODE_MYSQL_ONLY_DML in [code for code, _c, _m in _notes(result)]


def test_a_time_zone_split_out_inside_a_transaction_gets_its_note() -> None:
    result = _convert("BEGIN; SET NAMES utf8mb4, time_zone = '+09:00'; COMMIT")
    assert result.converted_sql == (
        f"BEGIN; SET client_encoding = 'UTF8'; {_PLUS_NINE}; COMMIT"
    )
    assert result.classification is MANUAL
    ((code, _classification, message),) = _notes(result)
    assert code == CODE_TIME_ZONE
    assert message.startswith(f"{_PLUS_NINE} is written inside a transaction.")


def test_a_set_of_several_in_a_routines_body_is_left_as_before() -> None:
    # Not a statement of its own: the body is the routine's, and keeps its notes.
    sql = "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4, time_zone = '+00:00'; END"
    result = _convert(sql)
    assert result.converted_sql == (
        "CREATE PROCEDURE p() AS BEGIN SET NAMES utf8mb4, time_zone = '+00:00'; END"
    )
    assert result.classification is MANUAL
    # After the procedure's own note (it does not run on Aurora DSQL).
    (code, _c, _m), *settings = _notes(result)
    assert code == "STORED_PROGRAM"
    messages = [m for _code, _c, m in settings]
    assert messages[0].startswith("This SET also sets NAMES. ")
    assert messages[1].startswith("This SET also sets time_zone. ")

    body = _convert("CREATE PROCEDURE p() BEGIN SET a = 1, b = 2; END")
    assert body.converted_sql == "CREATE PROCEDURE p() AS BEGIN SET a = 1, b = 2; END"


def test_a_postgresql_sources_set_is_not_split() -> None:
    # MySQL's SET only.
    sql = "SET search_path = public, application_name = 'x'"
    assert _convert(sql, SourceType.POSTGRES).converted_sql == sql
