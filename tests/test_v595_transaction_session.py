# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595: chained COMMIT / ROLLBACK in the Query Converter.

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
"""

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_ONLY_DML,
    CODE_PARSE_ERROR,
    CODE_SESSION_SETTING,
    CODE_TIME_ZONE,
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
