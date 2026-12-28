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
  Review needed note (``CONNECTION_RELEASE``: it sets nothing, so not ``SESSION_SETTING``).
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
* Automatic only where Aurora DSQL runs it: a parameter it takes, set to an expression, and a
  client_encoding other than UTF-8 are flagged (MySQL's utf8mb4 is written 'UTF8'); a
  PostgreSQL parameter it refuses (0A000) says so; SET PASSWORD FOR / SET ROLE / SET RESOURCE
  GROUP, which sqlglot keeps as commands, are flagged. A routine's own variable gets no
  system-variable note, and the COLLATE note (``COLLATION_LEFT_OUT``, for information) names
  the statement that has no COLLATE.
"""

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_COLLATION_LEFT_OUT,
    CODE_CONNECTION_RELEASE,
    CODE_MIXED_CASE_NAME,
    CODE_MYSQL_ONLY_DML,
    CODE_PARSE_ERROR,
    CODE_SESSION_SETTING,
    CODE_STORED_PROGRAM,
    CODE_TIME_ZONE,
    CODE_USER_VARIABLE,
    QueryConversionResult,
    QueryConverter,
    StatementKind,
)
from tests._rendered_query import rendered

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
def test_mysql_release_is_left_out_with_a_connection_release_note(sql, converted) -> None:
    # A parse error before: written without it, Review needed, the connection the app's. Its
    # own code: RELEASE sets no session setting (it was SESSION_SETTING, titled so in the UI).
    result = _convert("mysql", sql)
    assert result.converted_sql == converted
    assert result.classification is Classification.MANUAL
    assert [warning.code for warning in result.warnings] == [CODE_CONNECTION_RELEASE]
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
    assert [warning.code for warning in result.warnings] == [CODE_CONNECTION_RELEASE]
    # Next to a session SET, each keeps its own code.
    result = _convert("mysql", "COMMIT RELEASE; SET sql_mode = ''")
    assert result.converted_sql == "COMMIT; SET sql_mode = ''"
    assert [warning.code for warning in result.warnings] == [
        CODE_CONNECTION_RELEASE,
        CODE_SESSION_SETTING,
    ]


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
    if source == "postgres":  # the source's own text
        assert rendered(sql) == converted
        converted = sql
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
        ("COMMIT /* x */", "COMMIT /* x */"),
        ("/* x */ ROLLBACK", "ROLLBACK /* x */"),
        ("BEGIN -- x", "BEGIN /* x */"),
        ("COMMIT /* x */; SELECT 1", "COMMIT /* x */; SELECT 1"),
        # Written twice by the source: twice.
        ("COMMIT /* x */ /* x */", "COMMIT /* x */ /* x */"),
    ],
)
@pytest.mark.parametrize("source", SOURCES)
def test_a_comment_after_the_keyword_alone_is_written_once(source, sql, converted) -> None:
    # FAILS WITHOUT THE FIX: written twice (COMMIT /* x */ /* x */) -- sqlglot gave the
    # statement its keyword's comments twice when nothing followed the keyword (final review,
    # finding 2). A PostgreSQL one has nothing to change: the source's own text.
    expected = sql if source == "postgres" else converted
    assert _convert(source, sql).converted_sql == expected


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("COMMIT /* x */ RELEASE", "COMMIT /* x */"),
        ("COMMIT /* x */ NO RELEASE", "COMMIT /* x */"),
        ("/* a */ ROLLBACK /* b */ RELEASE /* c */", "ROLLBACK /* a */ /* b */ /* c */"),
    ],
)
def test_a_comment_before_release_is_written_once(sql, converted) -> None:
    # FAILS WITHOUT THE FIX: COMMIT /* x */ /* x */.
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
    sql = "SELECT start transaction FROM t"
    assert _convert("postgres", sql).converted_sql == sql
    assert rendered(sql) == "SELECT start AS transaction FROM t"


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
    "sql",
    [
        "SET NAMES `utf8mb4`",
        "SET CHARACTER SET `utf8`",
        "SET NAMES `utf8mb4` COLLATE `utf8mb4_bin`",
    ],
)
def test_a_backquoted_utf8_charset_is_written_client_encoding(sql) -> None:
    # FAILS WITHOUT THE FIX: left as written (SET NAMES "utf8mb4"), Review needed, with the
    # note that Aurora DSQL takes PostgreSQL's encoding names -- though MySQL reads `utf8mb4`
    # as utf8mb4 (final review, finding 4).
    _assert_auto(_convert("mysql", sql), _CLIENT_ENCODING)


def test_a_backquoted_charset_that_is_not_utf8_is_still_flagged() -> None:
    result = _convert("mysql", "SET NAMES `latin1`")
    assert result.converted_sql == 'SET NAMES "latin1"'
    assert [w.code for w in result.warnings] == [CODE_SESSION_SETTING]


@pytest.mark.parametrize(
    "sql, collation",
    [
        ("SET NAMES 'utf8mb4' COLLATE 'utf8mb4_unicode_ci'", "utf8mb4_unicode_ci"),
        ("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"),
    ],
)
def test_set_names_with_another_collation_says_it_is_left_out(sql, collation) -> None:
    # Still Automatic, but the comparisons the collation made case-insensitive are not. The
    # note has its own code: it is for information, not a session setting to review.
    result = _convert("mysql", sql)
    assert result.converted_sql == _CLIENT_ENCODING
    assert result.classification is Classification.AUTO
    assert [(w.code, w.classification) for w in result.warnings] == [
        (CODE_COLLATION_LEFT_OUT, Classification.AUTO)
    ]
    message = result.warnings[0].message
    assert message.startswith(f"{_CLIENT_ENCODING} has no COLLATE {collation}: ")
    assert f"strings {collation} finds equal" in message
    assert "C collation" in message and "CI_COLLATION" in message


def test_collate_default_is_the_character_sets_default_collation() -> None:
    # It named a collation called DEFAULT ("strings DEFAULT finds equal").
    result = _convert("mysql", "SET NAMES utf8mb4 COLLATE DEFAULT")
    assert result.converted_sql == _CLIENT_ENCODING
    (message,) = [w.message for w in result.warnings if w.code == CODE_COLLATION_LEFT_OUT]
    assert "strings utf8mb4's default collation finds equal" in message
    assert "strings DEFAULT" not in message


def test_a_collate_in_a_set_of_several_is_not_said_to_be_left_out() -> None:
    # v0.1.597: one SET per setting; the COLLATE note is about the SET NAMES's own statement.
    result = _convert("mysql", "SET NAMES utf8mb4 COLLATE 'utf8mb4_general_ci', sql_mode=''")
    assert result.converted_sql == f"{_CLIENT_ENCODING}; SET sql_mode = ''"
    assert _codes(result) == [CODE_COLLATION_LEFT_OUT, CODE_SESSION_SETTING]
    assert result.warnings[0].message.startswith(
        f"{_CLIENT_ENCODING} has no COLLATE utf8mb4_general_ci: "
    )
    # In a routine's body the statement is left as written, COLLATE and all: the note is about
    # the statement it tells to run, and comes after that note.
    result = _convert(
        "mysql",
        "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4 COLLATE 'utf8mb4_general_ci', sql_mode=''; END",
    )
    assert result.converted_sql == (
        "CREATE PROCEDURE p() AS BEGIN SET NAMES utf8mb4 COLLATE 'utf8mb4_general_ci', "
        "sql_mode = ''; END"
    )
    assert result.classification is Classification.MANUAL
    assert _codes(result) == [
        CODE_STORED_PROGRAM,
        CODE_SESSION_SETTING,
        CODE_SESSION_SETTING,
        CODE_COLLATION_LEFT_OUT,
    ]
    assert f"run {_CLIENT_ENCODING} as a statement of its own" in result.warnings[2].message
    collation = result.warnings[3]
    assert collation.classification is Classification.AUTO
    assert collation.message.startswith(f"{_CLIENT_ENCODING} has no COLLATE utf8mb4_general_ci: ")
    assert all("is left out" not in w.message for w in result.warnings)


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
        (
            "SET NAMES DEFAULT",
            None,
            ("Aurora DSQL runs it", "the value the session started with", "character_set_server"),
        ),
        ("SET CHARACTER SET latin1", None, ("client_encoding",)),
        # Aurora DSQL refuses it (42601), unlike SET NAMES DEFAULT (live).
        ("SET CHARACTER SET DEFAULT", None, ("it does not run on Aurora DSQL as on MySQL",)),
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
        (
            "SET innodb_lock_wait_timeout = 5",
            None,
            ("is not an Aurora DSQL parameter", "(42704)", "If it is a MySQL system variable"),
        ),
        ("SET client_encoding = 'latin1'", None, ("client_encoding = 'UTF8'", "send UTF-8")),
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


# Every MySQL statement Aurora DSQL refused in the probes (as MySQL writes it).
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
    # 22023: MySQL's name, the likely hand translation of SET NAMES utf8mb4.
    "SET client_encoding = 'utf8mb4'",
    # 42601: sqlglot keeps it as a command.
    "SET ROLE ALL",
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
        ("SET FOREIGN_KEY_CHECKS=0, UNIQUE_CHECKS=0", "SET FOREIGN_KEY_CHECKS = 0; SET UNIQUE_CHECKS = 0"),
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
    # v0.1.597: one SET per setting, each converted or flagged on its own.
    result = _convert("mysql", "SET FOREIGN_KEY_CHECKS=0, UNIQUE_CHECKS=0")
    assert result.converted_sql == "SET FOREIGN_KEY_CHECKS = 0; SET UNIQUE_CHECKS = 0"
    first, second = _session_notes(result)
    assert first.startswith("FOREIGN_KEY_CHECKS is left as written") and "NOT VALID" in first
    assert second.startswith("UNIQUE_CHECKS is left as written") and "23505" in second

    result = _convert("mysql", "SET NAMES utf8mb4, sql_mode = ''")
    assert result.converted_sql == f"{_CLIENT_ENCODING}; SET sql_mode = ''"
    assert result.classification is Classification.MANUAL
    (sql_mode,) = _session_notes(result)
    assert sql_mode.startswith("sql_mode is left as written")
    # In a routine's body the statement is left as written, with the statement to run.
    result = _convert("mysql", "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4, sql_mode = ''; END")
    assert result.classification is Classification.MANUAL
    sql_mode, names = _session_notes(result)
    assert sql_mode.startswith("sql_mode is left as written")
    assert names == (
        "This SET also sets sql_mode. Aurora DSQL's SET takes one setting per statement: run "
        "SET client_encoding = 'UTF8' as a statement of its own. The statement is left as "
        "written."
    )

    result = _convert("mysql", "SET NAMES utf8mb4, time_zone = '+00:00'")
    _assert_auto(result, f"{_CLIENT_ENCODING}; SET TIME ZONE 'UTC'")
    result = _convert(
        "mysql", "CREATE PROCEDURE p() BEGIN SET NAMES utf8mb4, time_zone = '+00:00'; END"
    )
    assert _codes(result) == [CODE_STORED_PROGRAM, CODE_TIME_ZONE, CODE_SESSION_SETTING]
    (names,) = _session_notes(result)
    assert names.startswith("This SET also sets time_zone. ")

    result = _convert("mysql", "SET @x = 1, sql_mode = ''")
    assert sorted(_codes(result)) == sorted([CODE_SESSION_SETTING, CODE_USER_VARIABLE])

    result = _convert("mysql", "SET innodb_lock_wait_timeout = 5, max_execution_time = 10")
    assert _session_notes(result) == [
        "innodb_lock_wait_timeout, max_execution_time are not Aurora DSQL parameters: the SET is "
        "left as written and fails there (42704). If they are MySQL system variables, leave them "
        "out, or set the Aurora DSQL parameters that do the same, if there are any; if they are "
        "variables a stored routine DECLAREs, assign them in the routine's PL/pgSQL body "
        "instead (name := ...)."
    ]
    # @@x is a MySQL system variable, never a routine's.
    result = _convert("mysql", "SET @@innodb_lock_wait_timeout = 5, @@max_execution_time = 10")
    assert _session_notes(result) == [
        "@@innodb_lock_wait_timeout, @@max_execution_time are MySQL system variables Aurora "
        "DSQL has no parameter for: the SET is left as written and fails there. Leave them out, "
        "or set the Aurora DSQL parameters that do the same, if there are any."
    ]

    result = _convert("mysql", "SET transaction_isolation = 'REPEATABLE-READ', autocommit = 1")
    assert result.converted_sql == f"{_REPEATABLE_READ}; SET autocommit = 1"
    (autocommit,) = _session_notes(result)
    assert autocommit.startswith("autocommit is left as written")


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
    # v0.1.597: one SET per setting.
    result = _convert("mysql", "SET LOCAL application_name = 'x', autocommit = 1")
    assert result.converted_sql == "SET SESSION application_name = 'x'; SET autocommit = 1"
    (autocommit,) = _session_notes(result)
    assert autocommit.startswith("autocommit is left as written")
    # In a routine's body the statement is left as written, with the statement to run.
    result = _convert(
        "mysql", "CREATE PROCEDURE p() BEGIN SET LOCAL application_name = 'x', autocommit = 1; END"
    )
    assert "SET LOCAL application_name = 'x', autocommit = 1" in result.converted_sql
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


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SET client_encoding = 'utf8mb4'", _CLIENT_ENCODING),
        ("SET client_encoding = utf8mb3", _CLIENT_ENCODING),
        ("SET client_encoding = 'utf8'", _CLIENT_ENCODING),
        ("SET LOCAL client_encoding = 'UTF8MB4'", _CLIENT_ENCODING),
    ],
)
def test_client_encoding_with_mysqls_utf8_name_is_written_utf8(sql, converted) -> None:
    # Aurora DSQL refuses 'utf8mb4' (22023, live); it was written unchanged, Automatic.
    _assert_auto(_convert("mysql", sql), converted)


def test_client_encoding_in_a_set_of_several_is_run_as_utf8() -> None:
    # v0.1.597: one SET per setting.
    result = _convert("mysql", "SET client_encoding = 'utf8mb4', sql_mode = ''")
    assert result.converted_sql == f"{_CLIENT_ENCODING}; SET sql_mode = ''"
    # In a routine's body the statement is left as written, with the statement to run.
    result = _convert(
        "mysql", "CREATE PROCEDURE p() BEGIN SET client_encoding = 'utf8mb4', sql_mode = ''; END"
    )
    assert "SET client_encoding = 'utf8mb4', sql_mode = ''" in result.converted_sql
    assert f"run {_CLIENT_ENCODING} as a statement of its own." in _session_notes(result)[-1]


@pytest.mark.parametrize(
    "sql, converted, shown",
    [
        (
            "SET application_name = CONCAT('a', 'b')",
            "SET application_name = 'a' || 'b'",
            "application_name",
        ),
        ("SET search_path = LOWER('PUBLIC')", "SET search_path = LOWER('PUBLIC')", "search_path"),
        ("SET extra_float_digits = 1 + 1", "SET extra_float_digits = 1 + 1", "extra_float_digits"),
    ],
)
def test_a_parameter_set_to_an_expression_is_flagged(sql, converted, shown) -> None:
    # PostgreSQL's SET takes a plain value: Automatic before, and a syntax error there.
    result = _convert("mysql", sql)
    assert result.converted_sql == converted
    assert result.classification is Classification.MANUAL
    assert _session_notes(result) == [
        f"{shown} is left as written, and fails on Aurora DSQL. Aurora DSQL's SET takes a plain "
        "value (a string, a number or a word), not an expression or a variable: write the value "
        "itself."
    ]


def test_a_parameter_set_to_a_user_variable_is_flagged() -> None:
    result = _convert("mysql", "SET application_name = @app")
    assert result.classification is Classification.MANUAL
    assert CODE_USER_VARIABLE in _codes(result)
    (note,) = _session_notes(result)
    assert "not an expression or a variable" in note


@pytest.mark.parametrize(
    "sql, name, advice",
    [
        ("SET statement_timeout = 1000", "statement_timeout", "Leave it out."),
        (
            "SET default_transaction_isolation = 'read committed'",
            "default_transaction_isolation",
            "refuses any other level",
        ),
        (
            "SET default_transaction_isolation = 'repeatable read'",
            "default_transaction_isolation",
            "every Aurora DSQL transaction is REPEATABLE READ",
        ),
        ("SET session_replication_role = replica", "session_replication_role", "DISABLE TRIGGER"),
    ],
)
def test_a_postgresql_parameter_aurora_dsql_refuses_says_so(sql, name, advice) -> None:
    # Aurora DSQL refuses each for any value (0A000, live). The note called them MySQL system
    # variables it has no parameter for (42704).
    result = _convert("mysql", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    (note,) = _session_notes(result)
    assert note.startswith(
        f"{name} is left as written: Aurora DSQL does not let a session set {name} (0A000). "
    )
    assert advice in note
    assert "42704" not in note and "MySQL system variable" not in note


def test_a_refused_parameter_names_0a000_only_where_postgresql_reads_the_set() -> None:
    (note,) = _session_notes(_convert("mysql", "SET @@statement_timeout = 1000"))
    assert note.startswith(
        "@@statement_timeout is left as written: Aurora DSQL does not let a session set "
        "statement_timeout. "
    )
    (note,) = _session_notes(_convert("mysql", "SET GLOBAL statement_timeout = 1000"))
    assert note.startswith("SET GLOBAL (or PERSIST) sets the MySQL server's default")
    assert "does not let a session set statement_timeout. " in note


@pytest.mark.parametrize(
    "sql, note",
    [
        (
            "SET GLOBAL search_path = public",
            "SET GLOBAL (or PERSIST) sets the MySQL server's default for new sessions; Aurora "
            "DSQL has no server-wide settings. Set search_path in each session instead, with "
            "SET search_path = public.",
        ),
        (
            "SET @@global.client_encoding = 'utf8mb4'",
            "SET GLOBAL (or PERSIST) sets the MySQL server's default for new sessions; Aurora "
            "DSQL has no server-wide settings. Set client_encoding in each session instead, "
            "with SET client_encoding = 'UTF8'.",
        ),
        (
            "SET @@search_path = public",
            "@@search_path is left as written, and fails on Aurora DSQL: its SET names the "
            "parameter alone, without MySQL's @@. Run SET search_path = public instead.",
        ),
        (
            "SET @@session.application_name = 'x'",
            "@@session.application_name is left as written, and fails on Aurora DSQL: its SET "
            "names the parameter alone, without MySQL's @@. Run SET application_name = 'x' "
            "instead.",
        ),
    ],
)
def test_a_parameter_aurora_dsql_takes_set_server_wide_or_as_at_at(sql, note) -> None:
    # The scope or the spelling is the problem, not the parameter: the note said Aurora DSQL
    # has no search_path parameter.
    result = _convert("mysql", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    assert _session_notes(result) == [note]


def test_set_password_is_flagged() -> None:
    # sqlglot reads it as a variable: it got a false MIXED_CASE_NAME note, and Aurora DSQL
    # has no passwords (IAM authentication tokens; 42704 live).
    result = _convert("mysql", "SET PASSWORD = 'x'")
    assert result.converted_sql == "SET PASSWORD = 'x'"
    assert result.classification is Classification.MANUAL
    assert _codes(result) == [CODE_SESSION_SETTING]
    assert "IAM authentication token" in result.warnings[0].message


@pytest.mark.parametrize(
    "sql, head, advice",
    [
        (
            "SET PASSWORD FOR 'app'@'%' = 'secret'",
            "SET PASSWORD is left as written, and fails on Aurora DSQL. ",
            "IAM authentication token",
        ),
        ("SET ROLE ALL", "SET ROLE is left as written. ", "none of MySQL's accounts or roles"),
        ("set role 'r1'", "SET ROLE is left as written. ", "none of MySQL's accounts or roles"),
        (
            "SET DEFAULT ROLE ALL TO u",
            "SET DEFAULT ROLE is left as written. ",
            "none of MySQL's accounts or roles",
        ),
        ("SET RESOURCE GROUP g", "SET RESOURCE GROUP is left as written. ", "resource group"),
    ],
)
def test_a_set_sqlglot_keeps_as_a_command_is_flagged(sql, head, advice) -> None:
    # Automatic before; Aurora DSQL refuses SET ROLE ALL (42601, live) and PostgreSQL's
    # grammar has no SET PASSWORD FOR. The note never repeats the password.
    result = _convert("mysql", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    (note,) = _session_notes(result)
    assert note.startswith(head) and advice in note
    assert "secret" not in note


def test_another_set_sqlglot_keeps_as_a_command_is_left_as_before() -> None:
    # A list of schemas: PostgreSQL's SET takes it.
    sql = "SET search_path = public, app"
    _assert_auto(_convert("mysql", sql), sql)


def test_a_qualified_name_is_no_system_variable() -> None:
    # A trigger body's NEW.a: graded as before, with no session-setting note.
    result = _convert("mysql", "SET NEW.a = 1")
    assert result.converted_sql == "SET NEW.a = 1"
    assert CODE_SESSION_SETTING not in _codes(result)


def test_a_variable_a_routine_body_sets_gets_no_system_variable_note() -> None:
    # Most likely the routine's DECLAREd variable: "Leave it out" would delete its logic.
    for sql in (
        "CREATE PROCEDURE p() BEGIN DECLARE v INT; SET v = 1; END",
        "CREATE PROCEDURE p() BEGIN SET v_count = v_count + 1; END",
    ):
        assert CODE_SESSION_SETTING not in _codes(_convert("mysql", sql)), sql
    # A MySQL setting in a routine body is still flagged.
    result = _convert("mysql", "CREATE PROCEDURE p() BEGIN SET autocommit = 0; END")
    assert CODE_SESSION_SETTING in _codes(result)


def test_an_unknown_name_set_alone_may_be_a_routines_variable() -> None:
    # Pasted from a routine's body: the note says what to do for either.
    result = _convert("mysql", "SET v_count = v_count + 1")
    assert result.converted_sql == "SET v_count = v_count + 1"
    assert _session_notes(result) == [
        "v_count is not an Aurora DSQL parameter: the SET is left as written and fails there. "
        "If it is a MySQL system variable, leave it out, or set the Aurora DSQL parameter that "
        "does the same, if there is one; if it is a variable a stored routine DECLAREs, assign "
        "it in the routine's PL/pgSQL body instead (v_count := ...)."
    ]


@pytest.mark.parametrize(
    "sql",
    [
        "SET client_encoding = 'UTF8'",
        "SET application_name = 'x'",
        "SET search_path = public",
        # (A SET Aurora DSQL refuses -- SET TRANSACTION ... -- is Review needed since
        # v0.1.597: tests/test_v597_postgresql_session_settings.py.)
    ],
)
def test_a_postgresql_sources_set_is_left_as_before(sql) -> None:
    _assert_auto(_convert("postgres", sql), sql)


@pytest.mark.parametrize("sql", ["DISCARD ALL", "DISCARD PLANS"])
def test_a_discard_is_kept_as_written_and_flagged(sql: str) -> None:
    # Was DISCARD AS ALL, a syntax error, graded Automatic.
    result = _convert("postgres", sql)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    assert _codes(result) == [CODE_SESSION_SETTING]
    assert "RESET ALL, which Aurora DSQL runs" in result.warnings[0].message
    _assert_auto(_convert("postgres", "RESET ALL"), "RESET ALL")
    assert _convert("postgres", "SELECT discard FROM t").converted_sql == "SELECT discard FROM t"
