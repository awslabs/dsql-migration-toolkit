# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 review follow-up: operands the Query Converter wrote so that Aurora DSQL read or
stored another value than MySQL, graded Automatic.

* MySQL's lexer reads two adjacent ``!!`` as one ``!`` (MySQL 8.0 and 8.4: ``SELECT !!1`` is
  0, ``!!!!1`` 1, ``! !1`` 1). The converter wrote ``!!x`` as a double negation.
* A REGEXP_LIKE written as ``~`` / ``~*``: PostgreSQL binds ``~`` on the level of ``||``, left
  to right, so ``s ~ '^' || 'A'`` is ``(s ~ '^') || 'A'``, the text 'trueA'; and ``+`` more
  tightly, so ``s ~* '^a' + 0`` is ``s ~* ('^a' + 0)``. An operand that is an operator is
  now written in parentheses (MySQL queries and views, and a PostgreSQL source's
  ``regexp_like()`` call; that source's own ``~`` is left as written), and a REGEXP_LIKE
  MySQL reads as a number is cast to an integer, as a comparison is.
* A boolean stored in a string column: Aurora DSQL's assignment cast stores 'true' / 'false',
  MySQL '1' / '0'. And an IF / CASE / COALESCE of booleans stored in a number column, which
  Aurora DSQL refuses (42804), as it does a bare one (cast already).
* A shift or ``~`` MySQL tests as a condition is tested ``<> 0``, as ``&``, ``|`` and ``^``
  are (Aurora DSQL refused the bare value, 42804), and a boolean under ``~`` is its integer
  (42883 otherwise).
* A boolean before IN (SELECT ...) of numbers is its integer, as before ANY / ALL (42883).

Each converted statement below was run on PostgreSQL 16 over the rows it was run on MySQL
8.0 with, and agrees.
"""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
from dsql_migrator.core.query_converter import CODE_SESSION_SETTING, QueryConverter
from tests._rendered_query import rendered

AUTO = Classification.AUTO

_TYPED = (
    ("t13", (("id", "int"), ("x", "int"), ("y", "int"))),
    ("t", (("id", "int"), ("a", "int"), ("qty", "int"), ("paid", "tinyint(1)"),
           ("s", "varchar(20)"), ("c", "char(5)"))),
    ("b", (("id", "int"), ("s", "varchar(20)"), ("p", "varchar(20)"))),
    ("k", (("v", "int"),)),
)


def _convert(sql: str, *, source: SourceType = SourceType.MYSQL):
    return QueryConverter(source_type=source, column_types=_TYPED).convert(sql)


def _auto(sql: str) -> str:
    result = _convert(sql)
    assert result.classification is AUTO and result.warnings == [], result.warnings
    return result.converted_sql


# -- 1. MySQL's !! ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # FAILS WITHOUT THE FIX: NOT NOT (x <> 0), true where MySQL's !!x is false.
        ("!!x", "NOT (x <> 0)"),
        ("!!!!x", "NOT NOT (x <> 0)"),
        ("!!!x", "NOT NOT (x <> 0)"),
        # Apart, or with a comment between, they are two.
        ("! !x", "NOT NOT (x <> 0)"),
        ("!/* c */!x", "NOT NOT (x <> 0)"),
    ],
)
def test_two_adjacent_bangs_are_one(expression: str, written: str) -> None:
    assert _auto(f"SELECT id FROM t13 WHERE {expression}") == f"SELECT id FROM t13 WHERE {written}"


def test_the_parser_reads_two_adjacent_bangs_as_one() -> None:
    tree = sqlglot.parse_one("SELECT !!x", read=MYSQL_EXPRESSION_DIALECT)
    bang = tree.expressions[0]
    assert isinstance(bang, exp.Not) and isinstance(bang.this, exp.Column)


# -- 2. REGEXP_LIKE written as ~ / ~* ------------------------------------------------------------


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # FAILS WITHOUT THE FIX: s ~ '^' || 'A', the text 'trueA' / 'falseA'.
        ("REGEXP_LIKE(s, CONCAT('^', 'A'))", "s ~ ('^' || 'A')"),
        ("REGEXP_LIKE(s, CONCAT('^', p), 'c')", "s ~ ('^' || p)"),
        ("s REGEXP CONCAT('^', p)", "s ~ ('^' || p)"),
        # Read alike without them, but put in parentheses all the same.
        ("CONCAT(s, 'x') REGEXP '^A'", "(s || 'x') ~ '^A'"),
        # FAILS WITHOUT THE FIX: s ~* '^a' + 0, read as s ~* ('^a' + 0).
        ("REGEXP_LIKE(s, '^a', 'i') + 0", "CAST(s ~* '^a' AS INT) + 0"),
        ("REGEXP_LIKE(s, '^a') | 2", "CAST(s ~ '^a' AS INT) | 2"),
        ("SUM(REGEXP_LIKE(s, '^a'))", "SUM(CAST(s ~ '^a' AS INT))"),
        ("COALESCE(REGEXP_LIKE(s, '^a'), 5)", "COALESCE(CAST(s ~ '^a' AS INT), 5)"),
        ("REGEXP_LIKE(s, '^a') = 1", "CAST(s ~ '^a' AS INT) = 1"),
    ],
)
def test_a_mysql_regexp_like_keeps_its_operands(expression: str, written: str) -> None:
    assert _auto(f"SELECT id, {expression} FROM b") == f"SELECT id, {written} FROM b"


def test_a_view_regexp_like_keeps_its_operands() -> None:
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    # FAILS WITHOUT THE FIX: "t"."s" ~ '^' || "t"."p" AS "m", a text column.
    ddl, *_notes = _converted_mysql_view(
        "v",
        "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v` AS select "
        "regexp_like(`t`.`s`,concat('^',`t`.`p`),'c') AS `m` from `t`",
        (("t", (("s", "varchar(20)"), ("p", "varchar(20)"))),),
    )
    assert " ".join(ddl.split()) == 'CREATE VIEW "v" AS SELECT "t"."s" ~ ( \'^\' || "t"."p" ) AS "m" FROM "t"'


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # FAILS WITHOUT THE FIX: s ~* '^' || 'a', the text 'truea'. The call is kept.
        (
            "SELECT regexp_like(s, '^' || 'a', 'i') FROM b",
            "SELECT REGEXP_LIKE(s, '^' || 'a', 'i') FROM b",
        ),
        ("SELECT regexp_like(s, '^' || p) FROM b", "SELECT REGEXP_LIKE(s, '^' || p) FROM b"),
        ("SELECT 'x' || regexp_like(s, 'a') FROM b", "SELECT 'x' || REGEXP_LIKE(s, 'a') FROM b"),
        # The source's own ~ is left as written: PostgreSQL reads it as the source does.
        ("SELECT s ~ '^' || 'a' FROM b", "SELECT s ~ '^' || 'a' FROM b"),
        ("SELECT regexp_like(s, '^' || 'a', 'n') FROM b", "SELECT REGEXP_LIKE(s, '^' || 'a', 'n') FROM b"),
    ],
)
def test_a_postgresql_regexp_like_call_keeps_its_operands(sql: str, written: str) -> None:
    result = _convert(sql, source=SourceType.POSTGRES)
    assert result.converted_sql == sql and rendered(sql) == written
    assert result.classification is AUTO


# -- 3. A boolean stored in a string or number column ------------------------------------------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # FAILS WITHOUT THE FIX: left as written, so Aurora DSQL stored 'true' where MySQL '1'.
        ("INSERT INTO t (id, s) VALUES (10, TRUE)",
         "INSERT INTO t (id, s) VALUES (10, CAST(CAST(TRUE AS INT) AS TEXT))"),
        ("INSERT INTO t (id, c) VALUES (10, 5 > 1)",
         "INSERT INTO t (id, c) VALUES (10, CAST(CAST(5 > 1 AS INT) AS TEXT))"),
        ("UPDATE t SET s = qty > 1 WHERE id = 1",
         "UPDATE t SET s = CAST(CAST(qty > 1 AS INT) AS TEXT) WHERE id = 1"),
        ("INSERT INTO t (id, s) SELECT id, paid FROM t",
         "INSERT INTO t (id, s) SELECT id, CAST(CAST(paid AS INT) AS TEXT) FROM t"),
        # FAILS WITHOUT THE FIX: left as written, which Aurora DSQL refuses (42804).
        ("INSERT INTO t (id, a) VALUES (10, IF(1 > 0, TRUE, FALSE))",
         "INSERT INTO t (id, a) VALUES (10, CAST(CASE WHEN 1 > 0 THEN TRUE ELSE FALSE END AS INT))"),
        ("INSERT INTO t (id, a) VALUES (10, COALESCE(NULL > 1, NULL, FALSE))",
         "INSERT INTO t (id, a) VALUES (10, CAST(COALESCE(NULL > 1, NULL, FALSE) AS INT))"),
        ("UPDATE t SET a = CASE WHEN qty > 1 THEN TRUE ELSE paid END",
         "UPDATE t SET a = CAST(CASE WHEN qty > 1 THEN TRUE ELSE paid END AS INT)"),
        ("UPDATE t SET a = IF(qty > 1, TRUE, FALSE)",
         "UPDATE t SET a = CAST(CASE WHEN qty > 1 THEN TRUE ELSE FALSE END AS INT)"),
    ],
)
def test_a_boolean_is_stored_as_mysql_stores_it(sql: str, written: str) -> None:
    assert _auto(sql) == written


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # Into a TINYINT(1), a boolean on Aurora DSQL too.
        ("INSERT INTO t (id, paid) VALUES (10, 5 > 1)", "INSERT INTO t (id, paid) VALUES (10, 5 > 1)"),
        ("UPDATE t SET paid = qty > 1", "UPDATE t SET paid = qty > 1"),
        # No boolean.
        ("INSERT INTO t (id, s) VALUES (10, 'yes')", "INSERT INTO t (id, s) VALUES (10, 'yes')"),
        ("INSERT INTO t (id, a) VALUES (10, IF(5 > 1, 2, 3))",
         "INSERT INTO t (id, a) VALUES (10, CASE WHEN 5 > 1 THEN 2 ELSE 3 END)"),
        # A boolean beside a number is cast where it stands, once.
        ("INSERT INTO t (id, a) VALUES (10, IF(5 > 1, TRUE, 3))",
         "INSERT INTO t (id, a) VALUES (10, CASE WHEN 5 > 1 THEN CAST(TRUE AS INT) ELSE 3 END)"),
        ("UPDATE t SET a = qty > 1", "UPDATE t SET a = CAST(qty > 1 AS INT)"),
    ],
)
def test_what_is_no_boolean_or_goes_into_one_is_unchanged(sql: str, written: str) -> None:
    assert _auto(sql) == written


# -- 4. A shift or ~ tested as a condition; a boolean under ~ ------------------------------------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # FAILS WITHOUT THE FIX: left as written, which Aurora DSQL refuses (42804).
        ("SELECT id FROM t13 WHERE x >> 1", "SELECT id FROM t13 WHERE (CAST(x AS BIGINT) >> 1) <> 0"),
        ("SELECT id FROM t13 WHERE ~x", "SELECT id FROM t13 WHERE (~x) <> 0"),
        ("SELECT IF(x << 1, 1, 2) FROM t13", "SELECT CASE WHEN (CAST(x AS BIGINT) << 1) <> 0 THEN 1 ELSE 2 END FROM t13"),
        ("SELECT !~x FROM t13", "SELECT NOT ((~x) <> 0) FROM t13"),
        ("UPDATE t13 SET y = 1 WHERE x << 1", "UPDATE t13 SET y = 1 WHERE (CAST(x AS BIGINT) << 1) <> 0"),
        # FAILS WITHOUT THE FIX: ~ of a boolean, which Aurora DSQL has no operator for (42883).
        ("SELECT ~!x & 1 FROM t13", "SELECT (~CAST(NOT (x <> 0) AS INT)) & 1 FROM t13"),
        ("SELECT ~paid & 1 FROM t", "SELECT (~CAST(paid AS INT)) & 1 FROM t"),
    ],
)
def test_a_shift_or_a_tilde_keeps_mysqls_reading(sql: str, written: str) -> None:
    assert _auto(sql) == written


# -- 5. A boolean before IN (SELECT ...) ---------------------------------------------------------


@pytest.mark.parametrize(
    ("condition", "written"),
    [
        # FAILS WITHOUT THE FIX: a boolean = integer, which Aurora DSQL has no operator for (42883).
        ("!x IN (SELECT v FROM k)", "CAST(NOT (x <> 0) AS INT) IN (SELECT v FROM k)"),
        ("(x > 1) IN (SELECT v FROM k)", "(CAST(x > 1 AS INT)) IN (SELECT v FROM k)"),
    ],
)
def test_a_boolean_before_in_a_subquery_of_numbers_is_its_integer(condition: str, written: str) -> None:
    assert _auto(f"SELECT id FROM t13 WHERE {condition}") == f"SELECT id FROM t13 WHERE {written}"


# -- 6. A PostgreSQL source's SET XML OPTION -----------------------------------------------------


@pytest.mark.parametrize("sql", ["SET XML OPTION DOCUMENT", "SET LOCAL XML OPTION CONTENT"])
def test_a_postgresql_set_xml_option_is_review_needed(sql: str) -> None:
    # FAILS WITHOUT THE FIX: Automatic; Aurora DSQL does not let a session set xmloption.
    result = _convert(sql, source=SourceType.POSTGRES)
    assert result.classification is Classification.MANUAL
    (warning,) = result.warnings
    assert warning.code == CODE_SESSION_SETTING
    assert warning.message.startswith("SET XML OPTION is left as written")
    assert "xmloption" in warning.message


@pytest.mark.parametrize("sql", ["SET TIME ZONE 'UTC'", "SET NAMES 'UTF8'", "SET SCHEMA 'app'"])
def test_a_postgresql_set_of_a_parameter_aurora_dsql_takes_stays_automatic(sql: str) -> None:
    result = _convert(sql, source=SourceType.POSTGRES)
    assert result.classification is AUTO and result.warnings == []
