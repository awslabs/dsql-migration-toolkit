# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595: chained COMMIT / ROLLBACK and MySQL's session SETs in the Query Converter.

* Aurora DSQL refuses ``AND CHAIN`` (0A000, live) and accepts ``AND NO CHAIN``. MySQL and
  PostgreSQL end the transaction and start a new one; ``COMMIT [WORK] AND CHAIN`` was
  written unchanged and ``ROLLBACK [WORK] AND CHAIN`` as a plain ``ROLLBACK``, both graded
  Automatic, so the statements after it ran outside a transaction. Each is now written as
  the two statements it is, ``COMMIT; BEGIN`` / ``ROLLBACK; BEGIN``, Automatic, for both
  sources; PostgreSQL's ``END ... AND CHAIN`` and ``ABORT ...`` too (``ABORT WORK`` was
  written ``ABORT AS WORK``), and PostgreSQL's ``START TRANSACTION`` is written ``BEGIN``
  (it was ``START AS TRANSACTION``).
* ``AND NO CHAIN`` and MySQL's ``NO RELEASE`` are left out, their comments kept. MySQL's
  ``RELEASE`` (close the connection after it), a parse error before, is left out with a
  Review needed note (``SESSION_SETTING``).
* The new BEGIN is seen by the checks after it (a ``SET time_zone`` in the chained
  transaction gets its note) and moves a later statement's IGNORE with it, counted as the
  IGNORE's place is: without empty statements (``;;``) or a comment between two ``;``.
* MySQL's session SETs were written unchanged and graded Automatic, and Aurora DSQL refuses
  them (live). ``SET NAMES utf8mb4`` is now written ``SET client_encoding = 'UTF8'`` and ``SET
  [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`` ``SET SESSION CHARACTERISTICS AS
  TRANSACTION ISOLATION LEVEL REPEATABLE READ``; ``sql_mode``, ``autocommit``,
  ``foreign_key_checks``, another level, ``SET GLOBAL``, any other system variable ... are left
  as written, Review needed (``SESSION_SETTING``), with what to do instead. An upper-case name
  (``SET SQL_MODE``) no longer gets a false ``MIXED_CASE_NAME`` note.
"""

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_MIXED_CASE_NAME,
    CODE_MYSQL_ONLY_DML,
    CODE_PARSE_ERROR,
    CODE_SESSION_SETTING,
    CODE_TIME_ZONE,
    CODE_USER_VARIABLE,
    QueryConversionResult,
    QueryConverter,
    StatementKind,
)

SOURCES = ["mysql", "postgres"]


def _convert(source: str, sql: str, *, pretty: bool = False) -> QueryConversionResult:
    source_type = SourceType.POSTGRES if source == "postgres" else SourceType.MYSQL
    return QueryConverter(source_type=source_type).convert(sql, pretty=pretty)


def _assert_auto(result: QueryConversionResult, converted: str) -> None:
    assert result.converted_sql == converted
    assert result.classification is Classification.AUTO
    assert result.warnings == []
    assert result.statement_kind is StatementKind.OTHER


# Both engines' chained COMMIT / ROLLBACK (MySQL has no ROLLBACK TRANSACTION).
_CHAINS = [
    ("COMMIT AND CHAIN", "COMMIT; BEGIN"),
    ("COMMIT WORK AND CHAIN", "COMMIT; BEGIN"),
    ("commit work and chain", "COMMIT; BEGIN"),
    ("ROLLBACK AND CHAIN", "ROLLBACK; BEGIN"),
    ("ROLLBACK WORK AND CHAIN", "ROLLBACK; BEGIN"),
    ("rollback work and chain;", "ROLLBACK; BEGIN"),
]


@pytest.mark.parametrize("sql, converted", _CHAINS)
def test_mysql_chained_commit_and_rollback_become_two_statements(sql, converted) -> None:
    # Was COMMIT AND CHAIN (0A000 on Aurora DSQL) and a plain ROLLBACK, both Automatic.
    _assert_auto(_convert("mysql", sql), converted)


@pytest.mark.parametrize(
    "sql, converted",
    [
        *_CHAINS,
        ("ROLLBACK TRANSACTION AND CHAIN", "ROLLBACK; BEGIN"),
        ("END AND CHAIN", "COMMIT; BEGIN"),
        ("END WORK AND CHAIN", "COMMIT; BEGIN"),
        ("END TRANSACTION AND CHAIN", "COMMIT; BEGIN"),
        ("ABORT AND CHAIN", "ROLLBACK; BEGIN"),
        ("abort transaction and chain", "ROLLBACK; BEGIN"),
        ("ABORT WORK", "ROLLBACK"),
        ("ABORT TRANSACTION", "ROLLBACK"),
        ("ABORT", "ROLLBACK"),
        ("ABORT AND NO CHAIN", "ROLLBACK"),
        ("ABORT; ABORT AND CHAIN", "ROLLBACK; ROLLBACK; BEGIN"),
    ],
)
def test_postgres_chained_end_abort_commit_and_rollback(sql, converted) -> None:
    # ABORT WORK was ABORT AS WORK and ABORT AND CHAIN the boolean ABORT AND CHAIN.
    _assert_auto(_convert("postgres", sql), converted)


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT AND NO CHAIN", "COMMIT"),
        ("COMMIT WORK AND NO CHAIN", "COMMIT"),
        ("ROLLBACK AND NO CHAIN", "ROLLBACK"),
    ],
)
def test_no_chain_is_left_out(source, sql, converted) -> None:
    _assert_auto(_convert(source, sql), converted)


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT NO RELEASE", "COMMIT"),
        ("COMMIT AND NO CHAIN NO RELEASE", "COMMIT"),
        ("ROLLBACK AND NO CHAIN NO RELEASE", "ROLLBACK"),
        ("ROLLBACK AND CHAIN NO RELEASE", "ROLLBACK; BEGIN"),
        ("commit work and chain no release", "COMMIT; BEGIN"),
    ],
)
def test_mysql_no_release_is_left_out(sql, converted) -> None:
    # A parse error before.
    _assert_auto(_convert("mysql", sql), converted)


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT RELEASE", "COMMIT"),
        ("commit work release", "COMMIT"),
        ("ROLLBACK RELEASE", "ROLLBACK"),
        ("ROLLBACK WORK AND NO CHAIN RELEASE", "ROLLBACK"),
    ],
)
def test_mysql_release_is_left_out_with_a_session_setting_note(sql, converted) -> None:
    # A parse error before: written without it, Review needed, the connection the app's.
    result = _convert("mysql", sql)
    assert result.converted_sql == converted
    assert result.classification is Classification.MANUAL
    assert [warning.code for warning in result.warnings] == [CODE_SESSION_SETTING]
    message = result.warnings[0].message
    assert result.warnings[0].classification is Classification.MANUAL
    assert message == (
        "MySQL's RELEASE also closes the connection after the COMMIT (or ROLLBACK). Aurora "
        "DSQL has no such option, so the statement is written without it: where the "
        "application relied on the server closing the connection, close it in the application."
    )


def test_two_releases_give_one_note() -> None:
    result = _convert("mysql", "COMMIT RELEASE; ROLLBACK RELEASE")
    assert result.converted_sql == "COMMIT; ROLLBACK"
    assert [warning.code for warning in result.warnings] == [CODE_SESSION_SETTING]


@pytest.mark.parametrize(
    "source, sql",
    [
        # MySQL's grammar refuses a chain and RELEASE together (ERROR 1064, live).
        ("mysql", "COMMIT AND CHAIN RELEASE"),
        ("mysql", "ROLLBACK WORK AND CHAIN RELEASE"),
        # PostgreSQL has no RELEASE option.
        ("postgres", "COMMIT RELEASE"),
        ("postgres", "COMMIT NO RELEASE"),
        # Not MySQL's option: the statement goes on after it.
        ("mysql", "COMMIT NO RELEASE x"),
        # An AND with no CHAIN after it, which sqlglot read as a chain.
        ("mysql", "COMMIT AND"),
        ("postgres", "COMMIT AND NO"),
        ("postgres", "ABORT AND"),
    ],
)
def test_statements_neither_engine_runs_stay_parse_errors(source, sql) -> None:
    result = _convert(source, sql)
    assert result.converted_sql is None
    assert result.classification is Classification.MANUAL
    assert [warning.code for warning in result.warnings] == [CODE_PARSE_ERROR]


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT", "COMMIT"),
        ("ROLLBACK", "ROLLBACK"),
        ("COMMIT WORK", "COMMIT"),
        ("ROLLBACK TO sp1", "ROLLBACK TO sp1"),
        ("ROLLBACK TO savepoint", "ROLLBACK TO savepoint"),
        # A savepoint named chain is not a chain.
        ("ROLLBACK TO chain", "ROLLBACK TO chain"),
        ("COMMIT; RELEASE SAVEPOINT a", "COMMIT; RELEASE SAVEPOINT a"),
    ],
)
def test_unchained_statements_are_unchanged(source, sql, converted) -> None:
    _assert_auto(_convert(source, sql), converted)


@pytest.mark.parametrize("source", SOURCES)
def test_a_chain_in_a_block_gets_its_begin_in_place(source) -> None:
    sql = "BEGIN; INSERT INTO t VALUES (1); COMMIT AND CHAIN; INSERT INTO t VALUES (2); COMMIT"
    result = _convert(source, sql)
    assert result.converted_sql == (
        "BEGIN; INSERT INTO t VALUES (1); COMMIT; BEGIN; INSERT INTO t VALUES (2); COMMIT"
    )
    assert result.classification is Classification.AUTO
    assert result.warnings == []


def test_a_set_time_zone_in_the_chained_transaction_gets_its_note() -> None:
    # Was AUTO: the SET runs in MySQL's chained transaction, which the note did not see.
    sql = "START TRANSACTION; SELECT 1; ROLLBACK AND CHAIN; SET time_zone = '+09:00'; COMMIT"
    result = _convert("mysql", sql)
    assert result.converted_sql == (
        "BEGIN; SELECT 1; ROLLBACK; BEGIN; SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE; COMMIT"
    )
    assert result.classification is Classification.MANUAL
    assert [warning.code for warning in result.warnings] == [CODE_TIME_ZONE]
    assert result.warnings[0].message.startswith(
        "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE is written inside a transaction"
    )


@pytest.mark.parametrize("source", SOURCES)
def test_a_comment_stays_on_the_commit(source) -> None:
    # sqlglot writes a COMMIT's comment after it, chained or not.
    _assert_auto(_convert(source, "/* end */ COMMIT AND CHAIN"), "COMMIT /* end */; BEGIN")


@pytest.mark.parametrize("source", SOURCES)
def test_pretty_keeps_both_statements(source) -> None:
    sql = "BEGIN; INSERT INTO t VALUES (1); COMMIT AND CHAIN; INSERT INTO t VALUES (2); COMMIT"
    converted = _convert(source, sql, pretty=True).converted_sql
    assert "COMMIT; BEGIN; INSERT INTO t" in converted
    assert converted.endswith("; COMMIT")
    assert _convert(source, "ROLLBACK AND CHAIN", pretty=True).converted_sql == "ROLLBACK; BEGIN"


def test_ignore_stays_on_its_statement_after_a_new_begin() -> None:
    # IGNORE is put back by the statement's place; the new BEGIN moved it onto the DELETE.
    sql = "BEGIN; COMMIT AND CHAIN; DELETE FROM a; UPDATE IGNORE b SET x = 1; COMMIT"
    result = _convert("mysql", sql)
    assert result.converted_sql == (
        "BEGIN; COMMIT; BEGIN; DELETE FROM a; UPDATE IGNORE b SET x = 1; COMMIT"
    )
    assert [warning.code for warning in result.warnings] == [CODE_MYSQL_ONLY_DML]
    assert "IGNORE" in result.warnings[0].message


def test_ignore_after_two_chains_and_a_comment_between_statements() -> None:
    # A comment after a ';' is a statement of its own in sqlglot's block, not in the count.
    sql = (
        "COMMIT AND CHAIN; /* next */ UPDATE IGNORE b SET y = 1; ROLLBACK AND CHAIN; "
        "DELETE FROM c; DELETE IGNORE FROM d"
    )
    result = _convert("mysql", sql)
    converted = result.converted_sql
    assert converted.startswith("COMMIT; BEGIN;")
    assert converted.endswith(
        "UPDATE IGNORE b SET y = 1; ROLLBACK; BEGIN; DELETE FROM c; DELETE IGNORE FROM d"
    )
    assert converted.count("IGNORE") == 2


@pytest.mark.parametrize(
    "sql, converted",
    [
        # An empty statement (;;) is not a statement of the count IGNORE is put back by.
        (
            "DELETE FROM a;; COMMIT AND CHAIN; UPDATE IGNORE b SET x = 1",
            "DELETE FROM a; COMMIT; BEGIN; UPDATE IGNORE b SET x = 1",
        ),
        (
            "DELETE FROM a;;; COMMIT AND CHAIN;; UPDATE IGNORE b SET x = 1",
            "DELETE FROM a; COMMIT; BEGIN; UPDATE IGNORE b SET x = 1",
        ),
        # Nor is a comment between two ';' before the chain.
        (
            "DELETE FROM a; /* c */ COMMIT AND CHAIN; UPDATE IGNORE b SET x = 1",
            "DELETE FROM a;  /* c */; COMMIT; BEGIN; UPDATE IGNORE b SET x = 1",
        ),
        (
            "DELETE FROM a; /* c */; COMMIT AND CHAIN; UPDATE IGNORE b SET x = 1",
            "DELETE FROM a;  /* c */; COMMIT; BEGIN; UPDATE IGNORE b SET x = 1",
        ),
    ],
)
def test_ignore_place_skips_empty_statements_and_comments_before_a_chain(sql, converted) -> None:
    # The ;; cases were DELETE FROM a; COMMIT; BEGIN IGNORE; UPDATE b SET x = 1: the IGNORE
    # on the new BEGIN (a syntax error on Aurora DSQL) and the UPDATE without it.
    for pretty in (False, True):
        result = _convert("mysql", sql, pretty=pretty)
        assert result.converted_sql == converted
        assert [warning.code for warning in result.warnings] == [CODE_MYSQL_ONLY_DML]


def test_ignore_place_in_a_pretty_block_with_an_empty_statement() -> None:
    sql = (
        "START TRANSACTION;\nUPDATE t SET a = 1 WHERE id = 1;;\nCOMMIT AND CHAIN;\n"
        "DELETE IGNORE FROM a WHERE id = 1;\nCOMMIT;"
    )
    converted = _convert("mysql", sql, pretty=True).converted_sql
    assert "; COMMIT; BEGIN; DELETE IGNORE FROM a\n" in converted
    assert converted.count("IGNORE") == 1


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT RELEASE /* close here */", "COMMIT /* close here */"),
        ("COMMIT\n-- close here\nRELEASE", "COMMIT /* close here */"),
        ("COMMIT NO RELEASE -- keep", "COMMIT /* keep */"),
        ("ROLLBACK AND CHAIN NO RELEASE /* x */", "ROLLBACK /* x */; BEGIN"),
        ("ROLLBACK WORK AND NO CHAIN RELEASE /* z */; SELECT 1", "ROLLBACK /* z */; SELECT 1"),
    ],
)
def test_a_comment_on_release_or_no_release_stays(sql, converted) -> None:
    # Was dropped: the option is read after the statement is built.
    assert _convert("mysql", sql).converted_sql == converted


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("START TRANSACTION", "BEGIN"),
        ("start transaction;", "BEGIN"),
        ("/* app */ START TRANSACTION", "BEGIN /* app */"),
        ("START TRANSACTION; COMMIT AND CHAIN; COMMIT", "BEGIN; COMMIT; BEGIN; COMMIT"),
    ],
)
def test_postgres_start_transaction_is_begin(sql, converted) -> None:
    # Was START AS TRANSACTION (the column START aliased TRANSACTION), Automatic: a syntax
    # error on Aurora DSQL.
    _assert_auto(_convert("postgres", sql), converted)


@pytest.mark.parametrize(
    "sql",
    ["START TRANSACTION READ ONLY", "START TRANSACTION ISOLATION LEVEL SERIALIZABLE"],
)
def test_postgres_start_transaction_with_a_mode_stays_a_parse_error(sql) -> None:
    result = _convert("postgres", sql)
    assert result.converted_sql is None
    assert [warning.code for warning in result.warnings] == [CODE_PARSE_ERROR]


def test_postgres_start_transaction_in_a_select_is_still_a_column() -> None:
    result = _convert("postgres", "SELECT start transaction FROM t")
    assert result.converted_sql == "SELECT start AS transaction FROM t"


# ---------------------------------------------------------------------------
# MySQL session SETs (v0.1.595 Q3). Each was written unchanged and graded Automatic, and
# Aurora DSQL refuses it (live): sql_mode, autocommit, ... 42704; SET NAMES utf8mb4 42601;
# every SET TRANSACTION 0A000, even outside a transaction.
# ---------------------------------------------------------------------------

_CLIENT_ENCODING = "SET client_encoding = 'UTF8'"
_REPEATABLE_READ = "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"


def _codes(result: QueryConversionResult) -> list[str]:
    return [warning.code for warning in result.warnings]


def _session_notes(result: QueryConversionResult) -> list[str]:
    return [w.message for w in result.warnings if w.code == CODE_SESSION_SETTING]


@pytest.mark.parametrize(
    "sql",
    [
        "SET NAMES utf8mb4",
        "set names UTF8MB3",
        "SET NAMES utf8",
        "SET NAMES 'utf8mb4'",
        "SET CHARACTER SET utf8mb4",
        "SET CHARSET 'utf8mb4'",
        # A _bin collation compares by code point, as Aurora DSQL's C collation does.
        "SET NAMES utf8mb4 COLLATE utf8mb4_bin",
        "SET NAMES 'utf8mb4' COLLATE 'utf8mb4_0900_bin'",
    ],
)
def test_set_names_utf8_is_written_client_encoding(sql) -> None:
    _assert_auto(_convert("mysql", sql), _CLIENT_ENCODING)


@pytest.mark.parametrize(
    "sql, collation",
    [
        ("SET NAMES 'utf8mb4' COLLATE 'utf8mb4_unicode_ci'", "utf8mb4_unicode_ci"),
        ("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"),
    ],
)
def test_set_names_with_another_collation_says_it_is_left_out(sql, collation) -> None:
    # Still Automatic, but the comparisons the collation made case-insensitive are not.
    result = _convert("mysql", sql)
    assert result.converted_sql == _CLIENT_ENCODING
    assert result.classification is Classification.AUTO
    assert [(w.code, w.classification) for w in result.warnings] == [
        (CODE_SESSION_SETTING, Classification.AUTO)
    ]
    message = result.warnings[0].message
    assert message.startswith(f"COLLATE {collation} is left out: ")
    assert "C collation" in message and "CI_COLLATION" in message


@pytest.mark.parametrize(
    "sql",
    [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "set session transaction isolation level repeatable read;",
        "SET transaction_isolation = 'REPEATABLE-READ'",
        "SET SESSION transaction_isolation = 'repeatable-read'",
        "SET @@session.transaction_isolation = 'REPEATABLE-READ'",
        "SET @@transaction_isolation = 'REPEATABLE-READ'",
        "SET tx_isolation='REPEATABLE-READ'",
    ],
)
def test_repeatable_read_is_written_session_characteristics(sql) -> None:
    # Aurora DSQL refuses SET TRANSACTION (0A000) and takes SET SESSION CHARACTERISTICS ...
    # REPEATABLE READ, inside a transaction too (live).
    _assert_auto(_convert("mysql", sql), _REPEATABLE_READ)


@pytest.mark.parametrize(
    "sql, converted, expected",
    [
        ("SET sql_mode = 'ANSI_QUOTES'", None, ("no sql_mode setting", "ANSI_QUOTES", "(42704)")),
        ("SET autocommit = 0", None, ("no autocommit setting", "BEGIN", "setAutoCommit(false)")),
        (
            "SET foreign_key_checks = 0",
            None,
            ("session_replication_role", "NOT VALID", "ASYNC", "referenced table before"),
        ),
        ("SET unique_checks = 0", None, ("23505",)),
        ("SET sql_safe_updates = 1", None, ("no such guard",)),
        ("SET completion_type = 1", None, ("BEGIN after each COMMIT", "close the connection")),
        ("SET character_set_client = utf8mb4", None, ("client_encoding = 'UTF8'",)),
        (
            "SET collation_connection = 'utf8mb4_0900_ai_ci'",
            None,
            ("no collation_connection setting", "client_encoding = 'UTF8'", "C collation"),
        ),
        ("SET NAMES latin1", None, ("SET NAMES latin1 is left as written", "client_encoding")),
        ("SET NAMES DEFAULT", None, ("client_encoding",)),
        ("SET CHARACTER SET latin1", None, ("client_encoding",)),
        (
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            ("REPEATABLE READ", "40001", "Leave it out."),
        ),
        (
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            None,
            ("REPEATABLE READ", "FOR UPDATE"),
        ),
        ("SET SESSION TRANSACTION READ ONLY", "SET TRANSACTION READ ONLY", ("only refuses writes",)),
        ("SET TRANSACTION READ WRITE", None, ("only refuses writes",)),
        ("SET transaction_isolation = 'READ-COMMITTED'", None, ("REPEATABLE READ", "40001")),
        ("SET transaction_read_only = 1", None, ("only refuses writes",)),
        ("SET innodb_lock_wait_timeout = 5", None, ("is a MySQL system variable", "(42704)")),
    ],
)
def test_a_setting_aurora_dsql_refuses_is_left_as_written_for_review(
    sql, converted, expected
) -> None:
    result = _convert("mysql", sql)
    assert result.converted_sql == (converted or sql)
    assert result.classification is Classification.MANUAL
    assert _codes(result) == [CODE_SESSION_SETTING]
    (note,) = _session_notes(result)
    for part in expected:
        assert part in note, part


def test_read_uncommitted_is_read_for_its_note() -> None:
    # A parse error before (sqlglot spells the level UNCOMITTED).
    result = _convert("mysql", "SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
    assert result.converted_sql == "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"
    assert _codes(result) == [CODE_SESSION_SETTING]
    assert "refuses any other level" in result.warnings[0].message


def test_a_single_plain_setting_names_42704_and_a_syntax_error_does_not() -> None:
    # PostgreSQL's grammar reads SET name = value and refuses the name (42704); @@x, a list,
    # SET GLOBAL or an expression is a syntax error there.
    (plain,) = _session_notes(_convert("mysql", "SET sql_mode = ''"))
    assert "so the statement fails there (42704). " in plain
    for sql in (
        "SET @@sql_mode = ''",
        "SET sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES')",
        "SET GLOBAL sql_mode = ''",
    ):
        (note,) = _session_notes(_convert("mysql", sql))
        assert "so the statement fails there. " in note, sql


# Every MySQL statement Aurora DSQL refused in the probes (as MySQL writes it). Not SET ROLE
# ALL (42601): sqlglot keeps it as a command, which is left as before (see below).
_REFUSED_ON_DSQL = [
    "SET sql_mode = 'STRICT_TRANS_TABLES'",
    "SET autocommit = 1",
    "SET foreign_key_checks = 0",
    "SET unique_checks = 0",
    "SET character_set_client = 'UTF8'",
    "SET sql_safe_updates = 1",
    "SET NAMES utf8mb4",
    "SET NAMES 'utf8mb4'",
    "SET NAMES latin1",
    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    "SET TRANSACTION READ ONLY",
    "SET transaction_isolation = 'READ-COMMITTED'",
    "SET transaction_read_only = 1",
    "SET completion_type = 1",
    "SET collation_connection = 'x'",
    "SET innodb_lock_wait_timeout = 5",
    "SET max_execution_time = 1000",
    "SET password = 'x'",
    "SET session_replication_role = replica",
    "SET default_transaction_isolation = 'read committed'",
    "SET statement_timeout = 1000",
]


@pytest.mark.parametrize("sql", _REFUSED_ON_DSQL)
def test_never_automatic_for_a_setting_aurora_dsql_refuses(sql) -> None:
    result = _convert("mysql", sql)
    assert result.classification is Classification.MANUAL or (
        result.converted_sql in (_CLIENT_ENCODING, _REPEATABLE_READ)
        and result.classification is Classification.AUTO
    ), (sql, result.converted_sql)


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SET SQL_MODE = 'ANSI_QUOTES'", "SET SQL_MODE = 'ANSI_QUOTES'"),
        ("SET AUTOCOMMIT=1", "SET AUTOCOMMIT = 1"),
        ("SET FOREIGN_KEY_CHECKS=0, UNIQUE_CHECKS=0", "SET FOREIGN_KEY_CHECKS = 0, UNIQUE_CHECKS = 0"),
        ("SET SESSION SQL_SAFE_UPDATES = 1", "SET SESSION SQL_SAFE_UPDATES = 1"),
        ("SET PASSWORD = 'x'", "SET PASSWORD = 'x'"),
        ("SET DateStyle = 'ISO, MDY'", "SET DateStyle = 'ISO, MDY'"),
    ],
)
def test_an_upper_case_variable_is_not_a_mixed_case_name(sql, converted) -> None:
    # It was read as a column: a false MIXED_CASE_NAME note. Written with its case.
    result = _convert("mysql", sql)
    assert result.converted_sql == converted
    assert CODE_MIXED_CASE_NAME not in _codes(result)


def test_a_column_in_an_update_keeps_its_mixed_case_note() -> None:
    assert CODE_MIXED_CASE_NAME in _codes(_convert("mysql", "UPDATE T SET A = 1"))


def test_several_settings_in_one_set() -> None:
    result = _convert("mysql", "SET FOREIGN_KEY_CHECKS=0, UNIQUE_CHECKS=0")
    assert result.converted_sql == "SET FOREIGN_KEY_CHECKS = 0, UNIQUE_CHECKS = 0"
    first, second = _session_notes(result)
    assert first.startswith("FOREIGN_KEY_CHECKS is left as written") and "NOT VALID" in first
    assert second.startswith("UNIQUE_CHECKS is left as written") and "23505" in second

    result = _convert("mysql", "SET NAMES utf8mb4, sql_mode = ''")
    assert result.converted_sql == "SET NAMES utf8mb4, sql_mode = ''"
    assert result.classification is Classification.MANUAL
    sql_mode, names = _session_notes(result)
    assert sql_mode.startswith("sql_mode is left as written")
    assert names == (
        "This SET also sets sql_mode. Aurora DSQL's SET takes one setting per statement: run "
        "SET client_encoding = 'UTF8' as a statement of its own. The statement is left as "
        "written."
    )

    result = _convert("mysql", "SET NAMES utf8mb4, time_zone = '+00:00'")
    assert _codes(result) == [CODE_TIME_ZONE, CODE_SESSION_SETTING]
    (names,) = _session_notes(result)
    assert names.startswith("This SET also sets time_zone. ")

    result = _convert("mysql", "SET @x = 1, sql_mode = ''")
    assert sorted(_codes(result)) == sorted([CODE_SESSION_SETTING, CODE_USER_VARIABLE])

    result = _convert("mysql", "SET innodb_lock_wait_timeout = 5, max_execution_time = 10")
    assert _session_notes(result) == [
        "innodb_lock_wait_timeout, max_execution_time are MySQL system variables Aurora DSQL "
        "has no parameter for: the SET is left as written and fails there. Leave them out, or "
        "set the Aurora DSQL parameters that do the same, if there are any."
    ]

    result = _convert("mysql", "SET transaction_isolation = 'REPEATABLE-READ', autocommit = 1")
    assert f"run {_REPEATABLE_READ} as a statement of its own." in _session_notes(result)[-1]


@pytest.mark.parametrize(
    "sql",
    [
        "SET GLOBAL sql_mode = ''",
        "SET PERSIST foreign_key_checks = 0",
        "SET @@global.autocommit = 0",
        "SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET GLOBAL transaction_isolation = 'REPEATABLE-READ'",
        "SET GLOBAL innodb_lock_wait_timeout = 5",
        "SET GLOBAL search_path = public",
    ],
)
def test_a_server_wide_setting_is_left_as_written(sql) -> None:
    result = _convert("mysql", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    (note,) = _session_notes(result)
    assert note.startswith("SET GLOBAL (or PERSIST) sets the MySQL server's default")


def test_a_global_scope_holds_for_the_settings_after_it() -> None:
    notes = _session_notes(_convert("mysql", "SET GLOBAL sql_mode = '', autocommit = 0"))
    assert len(notes) == 2
    assert all(note.startswith("SET GLOBAL (or PERSIST) sets") for note in notes)
    assert "every Aurora DSQL transaction is REPEATABLE READ" in _session_notes(
        _convert("mysql", "SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    )[0]


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SET NAMES utf8mb4; SELECT 1", f"{_CLIENT_ENCODING}; SELECT 1"),
        ("/* app */ SET NAMES utf8mb4", f"/* app */ {_CLIENT_ENCODING}"),
        ("BEGIN; SET NAMES utf8mb4; COMMIT", f"BEGIN; {_CLIENT_ENCODING}; COMMIT"),
        (
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ; BEGIN; SELECT 1; COMMIT",
            f"{_REPEATABLE_READ}; BEGIN; SELECT 1; COMMIT",
        ),
    ],
)
def test_a_converted_setting_in_a_block_or_with_a_comment(sql, converted) -> None:
    result = _convert("mysql", sql)
    assert result.converted_sql == converted
    assert result.classification is Classification.AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        "SET search_path = public",
        "SET application_name = 'billing'",
        "SET client_encoding = 'UTF8'",
        "SET DateStyle = 'ISO, MDY'",
        "SET IntervalStyle = 'postgres'",
        "SET extra_float_digits = 1",
        "SET timezone = 'UTC'",
    ],
)
def test_a_parameter_aurora_dsql_takes_is_written_as_it_is(sql) -> None:
    # Each live-verified on Aurora DSQL; DateStyle got a false MIXED_CASE_NAME note.
    _assert_auto(_convert("mysql", sql), sql)


def test_mysql_set_local_of_such_a_parameter_is_not_postgresqls_set_local() -> None:
    # MySQL's LOCAL is the session's setting; PostgreSQL's SET LOCAL lasts for the transaction.
    _assert_auto(_convert("mysql", "SET LOCAL search_path = public"), "SET SESSION search_path = public")
    result = _convert("mysql", "SET LOCAL application_name = 'x', autocommit = 1")
    assert result.converted_sql == "SET LOCAL application_name = 'x', autocommit = 1"
    assert (
        "run SET SESSION application_name = 'x' as a statement of its own."
        in _session_notes(result)[-1]
    )


def test_the_parameters_written_as_they_are_are_the_verified_ones() -> None:
    from dsql_migrator.core.query_converter import _DSQL_SESSION_PARAMETERS

    assert _DSQL_SESSION_PARAMETERS == {
        "search_path",
        "application_name",
        "client_encoding",
        "datestyle",
        "intervalstyle",
        "extra_float_digits",
        "timezone",
    }
    # Aurora DSQL refuses statement_timeout (0A000, live).
    assert _convert("mysql", "SET statement_timeout = 1000").classification is (
        Classification.MANUAL
    )


def test_set_password_is_flagged() -> None:
    # sqlglot reads it as a variable: it got a false MIXED_CASE_NAME note, and Aurora DSQL
    # has no passwords (IAM authentication tokens; 42704 live).
    result = _convert("mysql", "SET PASSWORD = 'x'")
    assert result.converted_sql == "SET PASSWORD = 'x'"
    assert result.classification is Classification.MANUAL
    assert _codes(result) == [CODE_SESSION_SETTING]
    assert "IAM authentication token" in result.warnings[0].message


@pytest.mark.parametrize("sql", ["SET ROLE ALL", "SET RESOURCE GROUP g", "SET DEFAULT ROLE ALL TO u"])
def test_a_set_sqlglot_keeps_as_a_command_is_left_as_before(sql) -> None:
    _assert_auto(_convert("mysql", sql), sql)


def test_a_qualified_name_is_no_system_variable() -> None:
    # A trigger body's NEW.a: graded as before, with no session-setting note.
    result = _convert("mysql", "SET NEW.a = 1")
    assert result.converted_sql == "SET NEW.a = 1"
    assert CODE_SESSION_SETTING not in _codes(result)


@pytest.mark.parametrize(
    "sql",
    [
        "SET client_encoding = 'UTF8'",
        "SET application_name = 'x'",
        "SET search_path = public",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    ],
)
def test_a_postgresql_sources_set_is_left_as_before(sql) -> None:
    _assert_auto(_convert("postgres", sql), sql)
