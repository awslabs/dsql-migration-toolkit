# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595: a comparison followed by an IS test in the Query Converter (Q2, sections 1-4),
and a MySQL number tested as a condition (Q6, section 5).

MySQL and PostgreSQL bind a comparison (``=``, ``<>``, ``<``, ``<=``, ``>``, ``>=``, MySQL's
``<=>``) more tightly than IS: ``x = y IS NOT NULL`` is ``(x = y) IS NOT NULL`` on both
(live, all seven IS forms). sqlglot reads ``x = (NOT (y IS NULL))``, and the converter wrote
it ``x = NOT y IS NULL`` (42883 on Aurora DSQL), ``t.x > 1 IS NOT FALSE`` ``t.x > NOT 1 IS
FALSE`` (42804) and MySQL's ``x <=> y IS TRUE`` ``x IS NOT DISTINCT FROM y IS TRUE`` (42601),
all Automatic. With Evaluation's column types, ``x = y IS NULL`` became ``x = CAST(y IS NULL
AS INT)``, which runs and returns other rows. Both readers now regroup the comparison under
the IS test after the parse, written in parentheses: ``NOT (x = y) IS NULL``. A row lock on
an outer join is judged on that reading, with or without Evaluation's types: ``b.x = 1 IS
NOT NULL`` makes the join inner (ROW_LOCK_OCC, refused before), ``b.x = 1 IS NULL`` leaves it
outer (refused; noted ROW_LOCK_OCC before once the columns were typed).

An UPDATE's or an upsert's SET item and a SET statement assign the IS test (``SET f = y IS
NULL``) and are left as they were.

An IS NOT test followed by another IS test is that test's operand, written in parentheses:
``x = y IS NOT NULL IS NULL`` is ``((x = y) IS NOT NULL) IS NULL`` on both, written ``(NOT (x
= y) IS NULL) IS NULL``. Without them, ``NOT (x = y) IS NULL IS NULL`` is ``NOT (((x = y) IS
NULL) IS NULL)`` there, the opposite result, graded Automatic (``y IS NOT NULL IS NULL`` too).

MySQL tests a number as a condition (``WHERE n``, ``NOT n``, ``HAVING COUNT(*)``, ``IF(n,
...)``, ``n IS TRUE``) true where it is not 0; Aurora DSQL needs a boolean there (42804), and
each was left as written, Automatic. A value known to be a number is now written ``(n <> 0)``,
in the Query Converter and in a MySQL view's conversion alike; a TINYINT(1) is a boolean on
Aurora DSQL and is left as it is. A Query Converter column of unknown type, and a string, a
date, JSON, an ENUM or a SET, are left as written and graded Review needed. Arithmetic, a
numeric function or aggregate of a column of unknown type is written ``(v <> 0)``: it is never
a boolean on Aurora DSQL. MIN / MAX are of their argument's type: MIN / MAX of a column of
unknown type is left as written and graded Review needed, as the column is. A USING / NATURAL
join's column, unqualified, has the type its sources agree on.
"""

import re

import pytest
import sqlglot
from sqlglot import exp

from dsql_migrator.core.converter import table_type_index
from dsql_migrator.core.models import Classification, ColumnDef, SourceType, TableDef
from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_SEMANTICS,
    CODE_ON_DUPLICATE_KEY_UPDATE,
    CODE_ROW_LOCK_OCC,
    CODE_ROW_LOCK_REFUSED,
    CODE_USER_VARIABLE,
    QueryConversionResult,
    QueryConverter,
    _PostgresQueryDialect,
)
from tests._rendered_query import rendered

SOURCES = ["mysql", "postgres"]

_TABLES = [
    TableDef(
        name=f"shop.{name}",
        columns=[ColumnDef(name=column, mysql_type="int") for column in columns],
        primary_key=["id"],
    )
    for name, columns in {"t": ("id", "x", "y", "z", "f"), "u": ("id", "k", "x", "y")}.items()
]


def _source_type(source: str) -> SourceType:
    return SourceType.POSTGRES if source == "postgres" else SourceType.MYSQL


def _convert(source: str, sql: str, *, typed: bool = False) -> QueryConversionResult:
    """``sql`` converted from ``source``; ``typed``: with Evaluation's column types (every
    column of t and u an int)."""
    column_types = tuple(table_type_index(_TABLES).values()) if typed else ()
    return QueryConverter(source_type=_source_type(source), column_types=column_types).convert(sql)


def _assert_auto(result: QueryConversionResult, converted: str) -> None:
    assert result.converted_sql == converted
    assert result.classification is Classification.AUTO
    assert result.warnings == []


# -- 1. The comparison regrouped under the IS test, both sources ---------------------------

_BOTH = [
    # Was x = NOT y IS NULL (42883 on Aurora DSQL).
    ("SELECT * FROM t WHERE x = y IS NOT NULL", "SELECT * FROM t WHERE NOT (x = y) IS NULL"),
    ("SELECT * FROM t WHERE x = y IS NOT TRUE", "SELECT * FROM t WHERE NOT (x = y) IS TRUE"),
    # Was t.x > NOT 1 IS FALSE (42804).
    ("SELECT * FROM t WHERE t.x > 1 IS NOT FALSE", "SELECT * FROM t WHERE NOT (t.x > 1) IS FALSE"),
    ("SELECT x = y IS NULL FROM t", "SELECT (x = y) IS NULL FROM t"),
    ("SELECT * FROM t WHERE x <> y IS UNKNOWN", "SELECT * FROM t WHERE (x <> y) IS NULL"),
    ("SELECT * FROM t WHERE x <= y IS TRUE", "SELECT * FROM t WHERE (x <= y) IS TRUE"),
    ("SELECT * FROM t WHERE NOT x = y IS NULL", "SELECT * FROM t WHERE NOT (x = y) IS NULL"),
    (
        "SELECT * FROM t WHERE x = ANY (SELECT 1) IS NULL",
        "SELECT * FROM t WHERE (x = ANY (SELECT 1)) IS NULL",
    ),
    (
        "SELECT CASE WHEN x = y IS NULL THEN 1 END FROM t",
        "SELECT CASE WHEN (x = y) IS NULL THEN 1 END FROM t",
    ),
    # A chain of IS tests: under the first one.
    ("SELECT * FROM t WHERE x = y IS NULL IS NULL", "SELECT * FROM t WHERE (x = y) IS NULL IS NULL"),
    # An IS NOT test inside the chain, in parentheses: was NOT (x = y) IS NULL IS NULL, NOT
    # (((x = y) IS NULL) IS NULL) on Aurora DSQL, true where the source is false.
    (
        "SELECT * FROM t WHERE x = y IS NOT NULL IS NULL",
        "SELECT * FROM t WHERE (NOT (x = y) IS NULL) IS NULL",
    ),
    (
        "SELECT * FROM t WHERE x = y IS NOT NULL IS NOT NULL",
        "SELECT * FROM t WHERE NOT (NOT (x = y) IS NULL) IS NULL",
    ),
    (
        "SELECT * FROM t WHERE x = y IS NOT TRUE IS NULL",
        "SELECT * FROM t WHERE (NOT (x = y) IS TRUE) IS NULL",
    ),
    # Without a comparison too: was NOT y IS NULL IS NULL.
    ("SELECT * FROM t WHERE y IS NOT NULL IS NULL", "SELECT * FROM t WHERE (NOT y IS NULL) IS NULL"),
    # The last test of the chain needs none: NOT (((x = y) IS NULL) IS NULL).
    (
        "SELECT * FROM t WHERE x = y IS NULL IS NOT NULL",
        "SELECT * FROM t WHERE NOT (x = y) IS NULL IS NULL",
    ),
    # A pasted block: each statement.
    (
        "SELECT 1 FROM t WHERE x = y IS NOT NULL; SELECT 2 FROM t WHERE x <> y IS NULL",
        "SELECT 1 FROM t WHERE NOT (x = y) IS NULL; SELECT 2 FROM t WHERE (x <> y) IS NULL",
    ),
    # The UPDATE's WHERE is regrouped, its SET item is not.
    (
        "UPDATE t SET f = y IS NULL WHERE x = y IS NOT NULL",
        "UPDATE t SET f = y IS NULL WHERE NOT (x = y) IS NULL",
    ),
]

_MYSQL = [
    # Was x IS NOT DISTINCT FROM y IS TRUE (42601).
    (
        "SELECT * FROM t WHERE x <=> y IS TRUE",
        "SELECT * FROM t WHERE (x IS NOT DISTINCT FROM y) IS TRUE",
    ),
    (
        "SELECT * FROM t WHERE x <=> y IS NOT NULL",
        "SELECT * FROM t WHERE NOT (x IS NOT DISTINCT FROM y) IS NULL",
    ),
    # MySQL assigns (x = y) IS NOT NULL (:func:`_mysql_assignments`): was f = x = NOT y IS NULL.
    ("UPDATE t SET f = x = y IS NOT NULL", "UPDATE t SET f = NOT (x = y) IS NULL"),
    ("UPDATE t SET f = x = y IS NOT NULL IS NULL", "UPDATE t SET f = (NOT (x = y) IS NULL) IS NULL"),
]


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("sql, converted", _BOTH)
def test_a_comparison_before_is_is_the_is_tests_operand(source, sql, converted) -> None:
    # FAILS WITHOUT THE FIX: each was written without the parentheses, the NOT inside.
    if source == "postgres":  # nothing to change: the source's own text
        assert rendered(sql) == converted
        converted = sql
    _assert_auto(_convert(source, sql), converted)


@pytest.mark.parametrize("sql, converted", _MYSQL)
def test_a_mysql_comparison_before_is_is_the_is_tests_operand(sql, converted) -> None:
    _assert_auto(_convert("mysql", sql), converted)


# Left as they were: an IS test in parentheses, IN and BETWEEN (which bind more tightly than
# a comparison), and an assignment of an IS test.
_UNCHANGED_BOTH = [
    "SELECT * FROM t WHERE x = (y IS NULL)",
    "SELECT * FROM t WHERE x IN (1) IS TRUE",
    "SELECT * FROM t WHERE x BETWEEN 1 AND 2 IS TRUE",
    "UPDATE t SET f = y IS NULL",
]


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("sql", _UNCHANGED_BOTH)
def test_an_is_test_not_after_a_comparison_is_left_as_it_was(source, sql) -> None:
    result = _convert(source, sql)
    if source == "mysql" and sql == "SELECT * FROM t WHERE x = (y IS NULL)":
        # Written as it was; a boolean beside an x of unknown type is noted since v0.1.602.
        assert result.converted_sql == sql
        assert [w.code for w in result.warnings] == ["MYSQL_SEMANTICS"]
        return
    _assert_auto(result, sql)


def test_an_upsert_and_a_set_statement_assign_the_is_test() -> None:
    upsert = _convert(
        "mysql", "INSERT INTO t (id, f) VALUES (1, 2) ON DUPLICATE KEY UPDATE f = VALUES(f) IS NULL"
    )
    assert upsert.converted_sql == (
        "INSERT INTO t (id, f) VALUES (1, 2) ON CONFLICT DO UPDATE SET f = EXCLUDED.f IS NULL"
    )
    assert [w.code for w in upsert.warnings] == [CODE_ON_DUPLICATE_KEY_UPDATE]
    variable = _convert("mysql", "SET @v = x IS NULL")
    assert variable.converted_sql == "SET @v = x IS NULL"
    assert [w.code for w in variable.warnings] == [CODE_USER_VARIABLE]
    conflict = "INSERT INTO t (id, f) VALUES (1, 2) ON CONFLICT(id) DO UPDATE SET f = EXCLUDED.f IS NULL"
    _assert_auto(_convert("postgres", conflict), conflict)


# -- 2. With Evaluation's column types (MySQL) ---------------------------------------------


@pytest.mark.parametrize(
    "sql, converted",
    [
        # Was x = CAST(y IS NULL AS INT): it ran, and returned other rows.
        ("SELECT * FROM t WHERE x = y IS NULL", "SELECT * FROM t WHERE (x = y) IS NULL"),
        ("SELECT x = y IS NULL FROM t", "SELECT (x = y) IS NULL FROM t"),
        ("SELECT * FROM t WHERE x = y IS NOT NULL", "SELECT * FROM t WHERE NOT (x = y) IS NULL"),
        (
            "SELECT * FROM t WHERE x = ANY (SELECT 1) IS NULL",
            "SELECT * FROM t WHERE (x = ANY (SELECT 1)) IS NULL",
        ),
        # MySQL's (x = y) = z compares an integer 0 / 1 with z.
        ("SELECT * FROM t WHERE x = y = z IS NULL", "SELECT * FROM t WHERE (CAST(x = y AS INT) = z) IS NULL"),
        ("SELECT * FROM t WHERE x = y IS NULL = 1", "SELECT * FROM t WHERE CAST((x = y) IS NULL AS INT) = 1"),
        # The assignment of an IS test is still its integer.
        ("UPDATE t SET f = y IS NULL", "UPDATE t SET f = CAST(y IS NULL AS INT)"),
        ("UPDATE t SET f = x = y IS NOT NULL", "UPDATE t SET f = CAST(NOT (x = y) IS NULL AS INT)"),
        # An IS NOT test inside a chain, in parentheses.
        (
            "SELECT * FROM t WHERE x = y IS NOT NULL IS NULL",
            "SELECT * FROM t WHERE (NOT (x = y) IS NULL) IS NULL",
        ),
        ("UPDATE t SET f = y IS NOT NULL IS NULL", "UPDATE t SET f = CAST((NOT y IS NULL) IS NULL AS INT)"),
    ],
)
def test_a_typed_comparison_before_is_is_not_cast(sql, converted) -> None:
    _assert_auto(_convert("mysql", sql, typed=True), converted)


# -- 3. The parse ---------------------------------------------------------------------------


def _assert_linked(tree: exp.Expression) -> None:
    """Every node's parent is the node that holds it."""
    for node in tree.walk():
        for child in node.iter_expressions():
            assert child.parent is node, (child, node)


@pytest.mark.parametrize("dialect", [MYSQL_EXPRESSION_DIALECT, _PostgresQueryDialect])
def test_the_parse_puts_the_comparison_under_the_is_test(dialect) -> None:
    tree = sqlglot.parse_one("SELECT x = y IS NOT NULL", read=dialect)
    test = tree.expressions[0]
    assert isinstance(test, exp.Not) and isinstance(test.this, exp.Is)
    assert isinstance(test.this.this, exp.Paren) and isinstance(test.this.this.this, exp.EQ)
    _assert_linked(tree)
    # The Schema Conversion source pane writes it back as MySQL reads it.
    assert tree.sql(dialect=dialect) == "SELECT NOT (x = y) IS NULL"
    # A bare condition: the IS test is the new top node.
    condition = sqlglot.parse_one("b.x + 1 = 2 IS FALSE", read=dialect)
    assert isinstance(condition, exp.Is) and condition.parent is None
    _assert_linked(condition)
    assert condition.sql(dialect="postgres") == "(b.x + 1 = 2) IS FALSE"


@pytest.mark.parametrize("dialect", [MYSQL_EXPRESSION_DIALECT, _PostgresQueryDialect])
@pytest.mark.parametrize(
    "sql, written",
    [
        ("SELECT x = y IS NOT NULL IS NULL", "SELECT (NOT (x = y) IS NULL) IS NULL"),
        ("SELECT y IS NOT NULL IS NULL", "SELECT (NOT y IS NULL) IS NULL"),
    ],
)
def test_the_parse_puts_an_is_not_test_under_the_next_is_test_in_parentheses(
    dialect, sql, written
) -> None:
    # FAILS WITHOUT THE FIX: written NOT (x = y) IS NULL IS NULL, NOT y IS NULL IS NULL.
    tree = sqlglot.parse_one(sql, read=dialect)
    test = tree.expressions[0]
    assert isinstance(test, exp.Is) and isinstance(test.this, exp.Paren)
    assert isinstance(test.this.this, exp.Not) and isinstance(test.this.this.this, exp.Is)
    _assert_linked(tree)
    assert tree.sql(dialect=dialect) == written
    # Written back and read again, it is the same tree (the Query Playground's display).
    assert sqlglot.parse_one(written, read=dialect) == tree


def test_a_not_before_the_value_is_not_an_is_not() -> None:
    """A NOT written before the value is not an IS NOT test: ``x = NOT y IS NULL`` is not
    regrouped through it. MySQL's ``!`` binds more tightly than IS (v0.1.597): ``x = !y IS
    NULL`` is ``(x = (!y)) IS NULL``, regrouped as ``x = y IS NULL`` is."""
    tree = sqlglot.parse_one("SELECT x = NOT y IS NULL", read=MYSQL_EXPRESSION_DIALECT)
    assert isinstance(tree.expressions[0], exp.EQ)
    tree = sqlglot.parse_one("SELECT x = !y IS NULL", read=MYSQL_EXPRESSION_DIALECT)
    assert isinstance(tree.expressions[0], exp.Is)


# -- 4. Row locks on an outer join ---------------------------------------------------------

_OUTER_LOCK = "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id WHERE {} FOR UPDATE"


def _lock_code(result: QueryConversionResult) -> str:
    (code,) = [
        w.code for w in result.warnings if w.code in (CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REFUSED)
    ]
    return code


@pytest.mark.parametrize("typed", [False, True])
@pytest.mark.parametrize(
    "where, fragment, code",
    [
        # (b.x = 1) IS NOT NULL is false for b's NULL row: the join is inner. Was written
        # b.x = NOT 1 IS NULL and refused (CAST(NOT 1 IS NULL AS INT), noted OCC, typed).
        ("b.x = 1 IS NOT NULL", "WHERE NOT (b.x = 1) IS NULL FOR", CODE_ROW_LOCK_OCC),
        # True for b's NULL row: the join stays outer. Typed, was b.x = CAST(1 IS NULL AS
        # INT), noted OCC.
        ("b.x = 1 IS NULL", "WHERE (b.x = 1) IS NULL FOR", CODE_ROW_LOCK_REFUSED),
        ("b.x = 1 IS NOT TRUE", "WHERE NOT (b.x = 1) IS TRUE FOR", CODE_ROW_LOCK_REFUSED),
        ("b.x = 1 IS NOT FALSE", "WHERE NOT (b.x = 1) IS FALSE FOR", CODE_ROW_LOCK_REFUSED),
        ("b.x = 1 IS TRUE", "WHERE (b.x = 1) IS TRUE FOR", CODE_ROW_LOCK_OCC),
        ("b.x = 1 IS FALSE", "WHERE (b.x = 1) IS FALSE FOR", CODE_ROW_LOCK_OCC),
        # (b.x = 1) IS NOT NULL is never NULL: IS NULL over it is no test of b's row.
        ("b.x = 1 IS NOT NULL IS NULL", "WHERE (NOT (b.x = 1) IS NULL) IS NULL FOR", CODE_ROW_LOCK_REFUSED),
    ],
)
def test_a_lock_is_judged_on_the_is_test_over_the_comparison(typed, where, fragment, code) -> None:
    result = _convert("mysql", _OUTER_LOCK.format(where), typed=typed)
    assert _lock_code(result) == code, result.warnings
    assert fragment in result.converted_sql, result.converted_sql


# -- 5. A MySQL number tested as a condition (Q6) ------------------------------------------
#
# MySQL tests a number as a condition -- WHERE n, NOT n, n AND ..., HAVING COUNT(*), IF(n, ...),
# CASE WHEN n, n IS TRUE -- true where it is not 0; Aurora DSQL needs a boolean there and
# refused each (42804), graded Automatic. A value known to be a number is written (n <> 0)
# (TRUE / FALSE for an integer literal), which returns MySQL 8.0's rows, NULL included (live);
# a TINYINT(1), a boolean on Aurora DSQL, is left as it is. A column of unknown type and a
# string, date, ENUM or SET are left as written, Review needed, with what to write. Arithmetic,
# a numeric function or aggregate is never a boolean on Aurora DSQL: of a column of unknown
# type too, it is written (v <> 0). A HAVING name is read once the HAVING is written in, as the
# output it names or the GROUP BY column MySQL prefers.

_Q6_TABLES = [
    TableDef(
        name="shop.t",
        columns=[
            ColumnDef(name=column, mysql_type=mysql_type)
            for column, mysql_type in (
                ("id", "int"), ("n", "int"), ("x", "int"), ("d", "decimal(5,2)"), ("r", "double"),
                ("u", "tinyint(1) unsigned"), ("f", "tinyint(1)"), ("s", "varchar(20)"),
                ("dt", "date"), ("e", "enum('a','b','')"), ("st", "set('x','y')"), ("j", "json"),
            )
        ],
        primary_key=["id"],
    ),
    TableDef(
        name="shop.u",
        columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="n", mysql_type="int")],
        primary_key=["id"],
    ),
]


def _q6(sql: str, *, typed: bool = True) -> QueryConversionResult:
    """``sql`` converted from MySQL, with Evaluation's column types of t and u (``typed``)."""
    column_types = tuple(table_type_index(_Q6_TABLES).values()) if typed else ()
    return QueryConverter(column_types=column_types).convert(sql)


_NUMBER_CONDITIONS = [
    ("SELECT id FROM t WHERE n", "SELECT id FROM t WHERE n <> 0"),
    ("SELECT id FROM t WHERE NOT n", "SELECT id FROM t WHERE NOT (n <> 0)"),
    ("SELECT id FROM t WHERE !n", "SELECT id FROM t WHERE NOT (n <> 0)"),
    ("SELECT id FROM t WHERE n AND x = 1", "SELECT id FROM t WHERE (n <> 0) AND x = 1"),
    ("SELECT id FROM t WHERE n OR d", "SELECT id FROM t WHERE (n <> 0) OR (d <> 0)"),
    (
        "SELECT id FROM t WHERE n XOR x",
        "SELECT id FROM t WHERE ((n <> 0) AND (NOT (x <> 0))) OR ((NOT (n <> 0)) AND (x <> 0))",
    ),
    ("SELECT id FROM t WHERE (n)", "SELECT id FROM t WHERE (n <> 0)"),
    ("SELECT id FROM t WHERE n IS TRUE", "SELECT id FROM t WHERE (n <> 0) IS TRUE"),
    ("SELECT id FROM t WHERE n IS NOT FALSE", "SELECT id FROM t WHERE NOT (n <> 0) IS FALSE"),
    ("SELECT n FROM t GROUP BY n HAVING COUNT(*)", "SELECT n FROM t GROUP BY n HAVING COUNT(*) <> 0"),
    ("SELECT a.id FROM t a JOIN t b ON a.n", "SELECT a.id FROM t AS a JOIN t AS b ON a.n <> 0"),
    ("SELECT CASE WHEN n THEN 1 END FROM t", "SELECT CASE WHEN n <> 0 THEN 1 END FROM t"),
    ("SELECT IF(n, 1, 0) FROM t", "SELECT CASE WHEN n <> 0 THEN 1 ELSE 0 END FROM t"),
    ("SELECT id FROM t WHERE 1", "SELECT id FROM t WHERE TRUE"),
    ("SELECT id FROM t WHERE 0", "SELECT id FROM t WHERE FALSE"),
    ("SELECT id FROM t WHERE n + 1", "SELECT id FROM t WHERE (n + 1) <> 0"),
    ("SELECT id FROM t WHERE r", "SELECT id FROM t WHERE r <> 0"),
    # An unsigned TINYINT(1) is a smallint on Aurora DSQL, a number.
    ("SELECT id FROM t WHERE u", "SELECT id FROM t WHERE u <> 0"),
    # A TINYINT(1) read as a number is its integer first.
    ("SELECT id FROM t WHERE f + 0", "SELECT id FROM t WHERE (CAST(f AS INT) + 0) <> 0"),
    ("SELECT SUM(n AND f) FROM t", "SELECT SUM(CAST((n <> 0) AND f AS INT)) FROM t"),
    # &, | and ^ of integers: an integer on both, 0 where MySQL's is.
    ("SELECT id FROM t WHERE n & 4", "SELECT id FROM t WHERE (n & 4) <> 0"),
    ("SELECT id FROM t WHERE NOT n | x", "SELECT id FROM t WHERE NOT ((n | x) <> 0)"),
    (
        "SELECT id FROM t WHERE (SELECT COUNT(*) FROM u WHERE u.id = t.id)",
        "SELECT id FROM t WHERE (SELECT COUNT(*) FROM u WHERE u.id = t.id) <> 0",
    ),
    ("UPDATE t SET n = 1 WHERE n", "UPDATE t SET n = 1 WHERE n <> 0"),
    ("DELETE FROM t WHERE n AND f", "DELETE FROM t WHERE (n <> 0) AND f"),
    # A HAVING name is the output it names, written in after (decision 5).
    (
        "SELECT n, COUNT(*) AS c FROM t GROUP BY n HAVING c",
        "SELECT n, COUNT(*) AS c FROM t GROUP BY n HAVING COUNT(*) <> 0",
    ),
    (
        "SELECT n AS n, COUNT(*) AS c FROM t GROUP BY n HAVING c AND n",
        "SELECT n AS n, COUNT(*) AS c FROM t GROUP BY n HAVING (COUNT(*) <> 0) AND (n <> 0)",
    ),
    ("SELECT n AS a FROM t HAVING a", "SELECT n AS a FROM t WHERE n <> 0"),
    # GROUP BY the alias (no column of t has its name): the group, and the HAVING name, are
    # what it names -- read after the HAVING is written in.
    (
        "SELECT n AS k, COUNT(*) AS c FROM t GROUP BY k HAVING k",
        "SELECT n AS k, COUNT(*) AS c FROM t GROUP BY k HAVING n <> 0",
    ),
    # GROUP BY a column of t that an alias names too: MySQL reads the column.
    ("SELECT x AS n FROM t GROUP BY n HAVING n", "SELECT x AS n FROM t GROUP BY n HAVING n <> 0"),
    # A number the conversion writes as another call or as date arithmetic is still one.
    ("SELECT id FROM t WHERE CHAR_LENGTH(s)", "SELECT id FROM t WHERE LENGTH(s) <> 0"),
    ("SELECT id FROM t WHERE LENGTH(s)", "SELECT id FROM t WHERE OCTET_LENGTH(s) <> 0"),
    ("SELECT id FROM t WHERE DATEDIFF(dt, dt)", "SELECT id FROM t WHERE (CAST(dt AS DATE) - CAST(dt AS DATE)) <> 0"),
    (
        "SELECT id FROM t WHERE NOT TO_DAYS(dt)",
        "SELECT id FROM t WHERE NOT ((CAST(dt AS DATE) - CAST('0001-01-01' AS DATE) + 366) <> 0)",
    ),
    ("SELECT id FROM t WHERE POW(n, 2)", "SELECT id FROM t WHERE POWER(n, 2) <> 0"),
    ("SELECT id FROM t WHERE (n + 1)", "SELECT id FROM t WHERE (n + 1) <> 0"),
]


@pytest.mark.parametrize("sql, converted", _NUMBER_CONDITIONS)
def test_a_number_tested_as_a_condition_is_written_as_a_test(sql, converted) -> None:
    # FAILS WITHOUT THE FIX: each was left as written (42804 on Aurora DSQL), Automatic.
    _assert_auto(_q6(sql), converted)


@pytest.mark.parametrize(
    "sql, converted",
    [
        # A TINYINT(1) is a boolean on Aurora DSQL.
        ("SELECT id FROM t WHERE f", "SELECT id FROM t WHERE f"),
        ("SELECT id FROM t WHERE f IS TRUE", "SELECT id FROM t WHERE f IS TRUE"),
        ("SELECT id FROM t WHERE NOT f", "SELECT id FROM t WHERE NOT f"),
        # A simple CASE compares its operand with each WHEN value: no condition.
        ("SELECT CASE n WHEN 1 THEN 2 END FROM t", "SELECT CASE n WHEN 1 THEN 2 END FROM t"),
        # A comparison under IS (step 4) is a boolean already.
        ("SELECT id FROM t WHERE n = 1 IS TRUE", "SELECT id FROM t WHERE (n = 1) IS TRUE"),
        # IS UNKNOWN is IS NULL, true for NULL alone on both.
        ("SELECT id FROM t WHERE n IS UNKNOWN", "SELECT id FROM t WHERE n IS NULL"),
        # Inside an aggregate MySQL reads a HAVING name from FROM.
        (
            "SELECT n AS c FROM t GROUP BY n HAVING SUM(IF(f, 1, 0)) > 1",
            "SELECT n AS c FROM t GROUP BY n HAVING SUM(CASE WHEN f THEN 1 ELSE 0 END) > 1",
        ),
    ],
)
def test_a_boolean_tested_as_a_condition_is_left_as_it_is(sql, converted) -> None:
    result = _q6(sql)
    _assert_auto(result, converted)
    assert "CAST(f" not in result.converted_sql


def test_a_having_count_alias_needs_no_column_types() -> None:
    # FAILS WITHOUT THE FIX: HAVING COUNT(*), 42804. Its kind is known without Evaluation.
    _assert_auto(
        _q6("SELECT n, COUNT(*) AS c FROM t GROUP BY n HAVING c", typed=False),
        "SELECT n, COUNT(*) AS c FROM t GROUP BY n HAVING COUNT(*) <> 0",
    )


# Arithmetic, &, | and ^, a numeric function or aggregate is never a boolean on Aurora DSQL:
# of a column of unknown type too, (v <> 0) is MySQL's test wherever Aurora DSQL computes it.
@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SELECT id FROM t WHERE flags & 4", "SELECT id FROM t WHERE (flags & 4) <> 0"),
        ("SELECT id FROM t WHERE qty - 1", "SELECT id FROM t WHERE (qty - 1) <> 0"),
        ("SELECT id FROM t WHERE NOT (qty * 2)", "SELECT id FROM t WHERE NOT ((qty * 2) <> 0)"),
        ("SELECT id FROM t WHERE -qty", "SELECT id FROM t WHERE -qty <> 0"),
        ("SELECT id FROM t GROUP BY id HAVING SUM(qty)", "SELECT id FROM t GROUP BY id HAVING SUM(qty) <> 0"),
        # MIN / MAX are of their argument's type: of arithmetic a number, and arithmetic of
        # one of a column of unknown type is arithmetic of a value of unknown type.
        (
            "SELECT id FROM t GROUP BY id HAVING AVG(qty) AND MAX(qty + 1)",
            "SELECT id FROM t GROUP BY id HAVING (AVG(qty) <> 0) AND (MAX(qty + 1) <> 0)",
        ),
        (
            "SELECT id FROM t GROUP BY id HAVING MIN(DISTINCT -qty)",
            "SELECT id FROM t GROUP BY id HAVING MIN(DISTINCT -qty) <> 0",
        ),
        (
            "SELECT id FROM t GROUP BY id HAVING MAX(qty) + 1",
            "SELECT id FROM t GROUP BY id HAVING (MAX(qty) + 1) <> 0",
        ),
    ],
)
def test_arithmetic_of_a_column_of_unknown_type_is_written_as_a_test(sql, converted) -> None:
    # FAILS WITHOUT THE FIX: left as written, Automatic (42804 on Aurora DSQL).
    _assert_auto(_q6(sql, typed=False), converted)


# MIN / MAX return their argument's type (MAX(name) a string, MIN(created_at) a date): of a
# column of unknown type, they were written (v <> 0), Automatic -- 42883 on Aurora DSQL for a
# string or a date (text <> integer), and not MySQL's test of a string anyway. They are left
# as written and graded Review needed, as the column alone is (final review, finding 1).
# (sql, with Evaluation's types, the conversion -- None: as written -- and the value named).
_UNTYPED_EXTREMES = [
    # A table Evaluation does not list.
    ("SELECT g FROM other GROUP BY g HAVING MAX(name)", True, None, "MAX(name)"),
    # Before Evaluation.
    ("SELECT g FROM t GROUP BY g HAVING MIN(created_at)", False, None, "MIN(created_at)"),
    # A HAVING name, written in.
    (
        "SELECT g, MAX(name) AS m FROM other GROUP BY g HAVING m",
        True,
        "SELECT g, MAX(name) AS m FROM other GROUP BY g HAVING MAX(name)",
        "MAX(name)",
    ),
    (
        "SELECT IF(MAX(dt), 1, 0) FROM t2",
        False,
        "SELECT CASE WHEN MAX(dt) THEN 1 ELSE 0 END FROM t2",
        "MAX(dt)",
    ),
    ("SELECT g FROM t2 GROUP BY g HAVING NOT MAX(DISTINCT (dt))", False, None, "MAX(DISTINCT (dt))"),
]


@pytest.mark.parametrize("sql, typed, converted, shown", _UNTYPED_EXTREMES)
def test_min_or_max_of_a_column_of_unknown_type_is_review_needed(
    sql, typed, converted, shown
) -> None:
    # FAILS WITHOUT THE FIX: written MAX(name) <> 0 (MIN(created_at) <> 0, ...), Automatic.
    result = _q6(sql, typed=typed)
    assert result.converted_sql == (converted or sql)
    assert result.classification is Classification.MANUAL
    (note,) = _semantics(result)
    assert note == (
        f"{shown} is tested as a condition, and Aurora DSQL needs a boolean there. MIN and MAX "
        f"return their column's type: for a number, write ({shown} <> 0), which is true exactly "
        "where MySQL's test is, and for a string or a date the test you mean. The converter "
        "writes this itself for a column whose type Evaluation read."
    )


def test_min_or_max_of_a_typed_column_is_read_as_the_column() -> None:
    # Evaluation's types: of an int a number, of a string the string's note.
    _assert_auto(
        _q6("SELECT n FROM t GROUP BY n HAVING MAX(n)"), "SELECT n FROM t GROUP BY n HAVING MAX(n) <> 0"
    )
    result = _q6("SELECT n FROM t GROUP BY n HAVING MAX(s)")
    assert result.converted_sql == "SELECT n FROM t GROUP BY n HAVING MAX(s)"
    (note,) = _semantics(result)
    assert note.startswith("MAX(s) (a string) is tested as a condition."), note


def test_min_and_max_of_columns_of_unknown_type_share_a_note_beside_the_columns_one() -> None:
    sql = "SELECT g FROM other GROUP BY g HAVING MAX(name) AND MIN(x) AND active AND MAX(name)"
    result = _q6(sql)
    assert result.converted_sql == sql
    column, extremes = _semantics(result)
    assert column.startswith(
        "active is tested as a condition (WHERE active, NOT active, active IS TRUE)"
    )
    assert extremes.startswith("MAX(name), MIN(x) are tested as conditions, and Aurora DSQL needs")
    assert "write (MAX(name) <> 0)" in extremes


def test_a_views_min_or_max_of_another_views_column_is_left_as_written() -> None:
    # Decision 4: a view's value of unknown type is left as written and unnoted -- was MAX(...)
    # <> 0, Automatic.
    ddl, view = _view(
        "select max(`v1`.`created_at`) AS `m` from `shop`.`v1` `v1` group by `v1`.`id` "
        "having max(`v1`.`created_at`)"
    )
    assert 'HAVING MAX("v1"."created_at")' in ddl and "<> 0" not in ddl, ddl
    assert view.auto_converted and view.warnings == []


def test_a_group_by_alias_tested_in_having_is_read_as_what_it_names() -> None:
    # FAILS WITHOUT THE FIX: the HAVING name was taken for a column of unknown type (the
    # note named k, Review needed) or a number, though HAVING k is the alias's s, a string.
    result = _q6("SELECT s AS k FROM t GROUP BY k HAVING k")
    assert result.converted_sql == "SELECT s AS k FROM t GROUP BY k HAVING s"
    (note,) = _semantics(result)
    assert note.startswith("s (a string) is tested as a condition."), note
    # Before Evaluation, the column it names is the one of unknown type.
    result = _q6("SELECT n AS k, COUNT(*) AS c FROM t GROUP BY k HAVING k", typed=False)
    assert result.converted_sql == "SELECT n AS k, COUNT(*) AS c FROM t GROUP BY k HAVING n"
    (note,) = _semantics(result)
    assert note.startswith("n is tested as a condition"), note


def test_a_day_count_is_an_integer_to_every_pass() -> None:
    # DATEDIFF / TO_DAYS, written as date arithmetic, are integers to every pass after: an
    # output as it was (no 'nested too deep' note), and made text as an integer is (the same
    # text as the bare day count's).
    _assert_auto(
        _q6("SELECT DATEDIFF(dt, dt) AS a, TO_DAYS(dt) + 1 AS b, CONCAT(DATEDIFF(dt, dt), 'd') AS c FROM t"),
        "SELECT (CAST(dt AS DATE) - CAST(dt AS DATE)) AS a, (CAST(dt AS DATE) - CAST('0001-01-01' AS DATE) "
        "+ 366) + 1 AS b, CAST((CAST(dt AS DATE) - CAST(dt AS DATE)) AS TEXT) || 'd' AS c FROM t",
    )


def _semantics(result: QueryConversionResult) -> "list[str]":
    return [w.message for w in result.warnings if w.code == CODE_MYSQL_SEMANTICS]


@pytest.mark.parametrize("typed", [False, True])
def test_a_column_of_unknown_type_tested_as_a_condition_is_review_needed(typed) -> None:
    # FAILS WITHOUT THE FIX: Automatic. No inventory, or a column Evaluation does not list.
    sql = "SELECT id FROM t WHERE active AND NOT deleted"
    result = _q6(sql, typed=typed)
    assert result.converted_sql == sql
    assert result.classification is Classification.MANUAL
    (note,) = _semantics(result)
    assert note.startswith("active, deleted are tested as conditions")
    assert "(active <> 0)" in note
    assert "A TINYINT(1) or BOOLEAN column is one on Aurora DSQL and runs as written." in note
    assert "The converter writes this itself for a column whose type Evaluation read." in note


def test_a_column_of_unknown_type_is_named_once_and_by_the_having_output() -> None:
    result = _q6("SELECT active AS a FROM t GROUP BY id HAVING a; SELECT id FROM t WHERE active")
    (note,) = _semantics(result)
    assert note.startswith("active is tested as a condition (WHERE active, NOT active, active IS TRUE)")


# A USING / NATURAL join's column, unqualified, is the one column MySQL makes of its sources'
# columns of that name: of the type they agree on (final review, finding 3). It was read as
# a column of unknown type -- left as written, Review needed, with a note saying Evaluation
# had not read a type it had.
@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SELECT * FROM t JOIN u USING (n) WHERE n", "SELECT * FROM t JOIN u USING (n) WHERE n <> 0"),
        (
            "SELECT * FROM t LEFT JOIN u USING (id, n) WHERE NOT n",
            "SELECT * FROM t LEFT JOIN u USING (id, n) WHERE NOT (n <> 0)",
        ),
        ("SELECT * FROM t NATURAL JOIN u WHERE n", "SELECT * FROM t NATURAL JOIN u WHERE n <> 0"),
        (
            "SELECT * FROM (t JOIN u USING (n)) WHERE n",
            "SELECT * FROM (t JOIN u USING (n)) WHERE n <> 0",
        ),
        (
            "SELECT n FROM t JOIN u USING (n) GROUP BY n HAVING n",
            "SELECT n FROM t JOIN u USING (n) GROUP BY n HAVING n <> 0",
        ),
        # The other passes read its type too, as t.n's.
        (
            "SELECT CONCAT(n, 'x') FROM t JOIN u USING (n)",
            "SELECT CAST(n AS TEXT) || 'x' FROM t JOIN u USING (n)",
        ),
    ],
)
def test_a_using_joins_column_has_the_type_its_sources_agree_on(sql, converted) -> None:
    # FAILS WITHOUT THE FIX: n left as written, Review needed (the untyped note).
    _assert_auto(_q6(sql), converted)


def test_a_column_two_sources_hold_outside_using_or_of_two_types_is_still_unknown() -> None:
    # Not in the USING list: MySQL refuses the name as ambiguous.
    result = _q6("SELECT * FROM t JOIN u USING (id) WHERE n")
    assert result.converted_sql == "SELECT * FROM t JOIN u USING (id) WHERE n"
    (note,) = _semantics(result)
    assert note.startswith("n is tested as a condition"), note
    # Of two types: no one type to read.
    tables = [
        TableDef(
            name=f"shop.{name}",
            columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="n", mysql_type=kind)],
            primary_key=["id"],
        )
        for name, kind in (("a", "int"), ("b", "varchar(5)"))
    ]
    column_types = tuple(table_type_index(tables).values())
    sql = "SELECT * FROM a JOIN b USING (n) WHERE n"
    result = QueryConverter(column_types=column_types).convert(sql)
    assert result.converted_sql == sql
    (note,) = _semantics(result)
    assert note.startswith("n is tested as a condition"), note


@pytest.mark.parametrize(
    "sql, start, advice",
    [
        (
            "SELECT id FROM t WHERE s",
            "s (a string) is tested as a condition. MySQL reads it as a number there ('a' is "
            "false, '1' true), and Aurora DSQL refuses it (42804: it needs a boolean).",
            "Write the test you mean, for example s <> '', s IS NOT NULL, or (CAST(s AS NUMERIC) "
            "<> 0) where it always holds a number.",
        ),
        (
            "SELECT id FROM t WHERE NOT dt",
            "dt (a DATE) is tested as a condition. MySQL reads it as a number there, and Aurora "
            "DSQL refuses it (42804: it needs a boolean).",
            "Write the test you mean, for example dt IS NOT NULL.",
        ),
        (
            "SELECT id FROM t WHERE j IS TRUE",
            "j (a JSON value) is tested as a condition.",
            "for example j IS NOT NULL.",
        ),
        # An ENUM is true for every value in its list, a declared '' too (live).
        (
            "SELECT id FROM t WHERE e",
            "e (an ENUM) is tested as a condition. MySQL reads it as its position in the list "
            "there, true for every value in the list, and Aurora DSQL refuses it",
            "Write e IS NOT NULL.",
        ),
        # A SET is false for the empty set alone (live).
        (
            "SELECT id FROM t WHERE st",
            "st (a SET) is tested as a condition. MySQL reads it as the number its members' bits "
            "make there, true for any set that is not empty, and Aurora DSQL refuses it",
            "Write st <> ''.",
        ),
    ],
)
def test_a_value_that_is_no_number_tested_as_a_condition_is_review_needed(sql, start, advice) -> None:
    # FAILS WITHOUT THE FIX: Automatic, 42804 on Aurora DSQL.
    result = _q6(sql)
    assert result.classification is Classification.MANUAL
    (note,) = _semantics(result)
    assert note.startswith(start) and note.endswith(advice), note


def test_a_lock_over_a_number_tested_as_a_condition_is_still_judged() -> None:
    # b.n <> 0 is false for b's NULL row, as b.n is: the join is inner.
    result = _q6("SELECT a.id FROM t a LEFT JOIN u b ON b.id = a.id WHERE b.n FOR UPDATE")
    assert "WHERE b.n <> 0 FOR UPDATE" in result.converted_sql
    assert [w.code for w in result.warnings] == [CODE_ROW_LOCK_OCC]


# A view: MySQL 8.0 stores WHERE n, NOT n, n IS TRUE, HAVING COUNT(*) and n AND f resolved --
# (0 <> n), (0 = n), ((0 <> n) is true) -- and keeps IF(n, ...) and CASE WHEN n bare; MySQL 5.7
# stores every one bare (live, information_schema.views).
_VIEW_CONDITIONS = [
    # MySQL 8.0 and 5.7.
    ("select if(`t`.`n`,1,0) AS `x` from `shop`.`t` `t`", 'SELECT CASE WHEN "t"."n" <> 0 THEN 1 ELSE 0 END AS "x"'),
    ("select (case when `t`.`n` then 1 end) AS `x` from `shop`.`t` `t`", '(CASE WHEN "t"."n" <> 0 THEN 1 END) AS "x"'),
    # MySQL 5.7.
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where `t`.`n`", 'WHERE "t"."n" <> 0'),
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where (not(`t`.`n`))", 'WHERE (NOT ("t"."n" <> 0))'),
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where (`t`.`n` is true)", 'WHERE (("t"."n" <> 0) IS TRUE)'),
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where (`t`.`n` and `t`.`f`)", 'WHERE (("t"."n" <> 0) AND "t"."f")'),
    (
        "select `t`.`n` AS `n`,count(0) AS `c` from `shop`.`t` `t` group by `t`.`n` having count(0)",
        "HAVING COUNT(0) <> 0",
    ),
    (
        "select `t`.`n` AS `n`,count(0) AS `c` from `shop`.`t` `t` group by `t`.`n` having `c`",
        "HAVING COUNT(0) <> 0",
    ),
    # MySQL 5.7 stores a GROUP BY alias bare: the group and the HAVING name are the alias's.
    (
        "select `t`.`n` AS `k`,count(0) AS `c` from `shop`.`t` `t` group by `k` having `k`",
        'GROUP BY "k" HAVING "t"."n" <> 0',
    ),
    (
        "select `t`.`n` AS `n`,(select count(0) from `shop`.`u` `u`) AS `pc` from `shop`.`t` `t` "
        "group by `t`.`n`,`pc` having `pc`",
        'HAVING (SELECT COUNT(0) FROM "shop"."u" AS "u") <> 0',
    ),
    # A number the conversion writes as another call or as date arithmetic.
    (
        "select if(datediff(now(),`t`.`dt`),1,0) AS `x` from `shop`.`t` `t`",
        "CASE WHEN (CAST(DATE_TRUNC('second', LOCALTIMESTAMP) AS DATE) - CAST(\"t\".\"dt\" AS DATE)) <> 0 THEN 1",
    ),
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where char_length(`t`.`s`)", 'WHERE LENGTH("t"."s") <> 0'),
    ("select `t`.`id` AS `id` from `shop`.`t` `t` where pow(`t`.`n`,2)", 'WHERE POWER("t"."n", 2) <> 0'),
]


def _view(definition: str, **options):
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ViewDef

    view = SchemaConverter().convert_view(
        ViewDef(name="shop.v", definition=definition), tables=_Q6_TABLES, **options
    )
    # The DDL with its whitespace collapsed and none just inside a parenthesis.
    ddl = re.sub(r"\s+\)", ")", re.sub(r"\(\s+", "(", " ".join(view.target_ddl.split())))
    return ddl, view


@pytest.mark.parametrize("definition, fragment", _VIEW_CONDITIONS)
def test_a_views_number_tested_as_a_condition_is_written_as_a_test(definition, fragment) -> None:
    # FAILS WITHOUT THE FIX: left as stored, Apply failed (42804).
    ddl, view = _view(definition)
    assert fragment in ddl, ddl
    assert view.auto_converted and view.warnings == []


def test_a_views_condition_mysql_80_resolved_is_left_as_it_is() -> None:
    ddl, view = _view("select `t`.`id` AS `id` from `shop`.`t` `t` where (0 <> `t`.`n`)")
    assert 'WHERE (0 <> "t"."n")' in ddl and view.warnings == []


def test_a_views_string_tested_as_a_condition_is_review_needed() -> None:
    # FAILS WITHOUT THE FIX: no note, Apply failed (42804).
    ddl, view = _view("select `t`.`id` AS `id` from `shop`.`t` `t` where `t`.`s`")
    assert 'WHERE "t"."s"' in ddl
    assert [w.message[:40] for w in view.warnings] == ['"t"."s" (a string) is tested as a condit']


def test_a_view_over_a_view_tests_another_views_column_as_written() -> None:
    """Decision 4: another view's column whose type is not read (here: no index of the views)
    is left as written and unnoted in a view -- a TINYINT(1) one, a boolean on Aurora DSQL,
    applies as it is. With the inner view typed (mysql_type_index), its TINYINT(1) stays and
    its integer is tested."""
    from dsql_migrator.core.converter import mysql_type_index
    from dsql_migrator.core.models import ViewDef

    inner = ViewDef(
        name="shop.v1", definition="select `t`.`id` AS `id`,`t`.`n` AS `n`,`t`.`f` AS `flag` from `shop`.`t` `t`"
    )
    outer = "select if(`v1`.`flag`,1,0) AS `x`,if(`v1`.`n`,1,0) AS `y` from `shop`.`v1` `v1`"
    ddl, view = _view(outer)
    assert 'CASE WHEN "v1"."flag" THEN 1 ELSE 0 END AS "x", CASE WHEN "v1"."n" THEN 1 ELSE 0 END' in ddl
    assert view.auto_converted and view.warnings == []
    index = mysql_type_index(_Q6_TABLES, [inner, ViewDef(name="shop.v", definition=outer)])
    ddl, view = _view(outer, table_index=index)
    assert 'CASE WHEN "v1"."flag" THEN 1 ELSE 0 END AS "x", CASE WHEN "v1"."n" <> 0 THEN 1 ELSE 0 END' in ddl
    assert view.auto_converted and view.warnings == []


# ---------------------------------------------------------------------------
# A TINYINT(1) AUTO_INCREMENT key (step 11 review). Schema Conversion's default makes it a
# bigint identity, not a boolean (the assessor's TINYINT_BOOLEAN rule leaves it out), but the
# column types read it as the boolean every other TINYINT(1) is: WHERE id was left as written,
# Automatic, and failed on Aurora DSQL (42804), and INSERT ... VALUES (5) was written VALUES
# (TRUE). It is typed bigint, the type it has on Aurora DSQL.
# ---------------------------------------------------------------------------

_KEYED = TableDef(
    name="shop.k",
    columns=[ColumnDef(name="id", mysql_type="tinyint(1)"), ColumnDef(name="flag", mysql_type="tinyint(1)")],
    primary_key=["id"],
    auto_increment_column="id",
)


def _keyed(sql: str, *tables: TableDef) -> QueryConversionResult:
    column_types = tuple(table_type_index(tables or [_KEYED]).values())
    return QueryConverter(source_type=SourceType.MYSQL, column_types=column_types).convert(sql)


@pytest.mark.parametrize(
    "sql, converted",
    [
        ("SELECT 1 FROM k WHERE id", "SELECT 1 FROM k WHERE id <> 0"),
        ("SELECT IF(id, 1, 0) FROM k", "SELECT CASE WHEN id <> 0 THEN 1 ELSE 0 END FROM k"),
        ("INSERT INTO k (id) VALUES (5)", "INSERT INTO k (id) VALUES (5)"),
        ("SELECT 1 FROM k WHERE id = 1", "SELECT 1 FROM k WHERE id = 1"),
        # The other TINYINT(1) is still the boolean Aurora DSQL has.
        ("SELECT 1 FROM k WHERE flag", "SELECT 1 FROM k WHERE flag"),
    ],
)
def test_a_tinyint_1_identity_key_is_an_integer(sql, converted) -> None:
    # FAILS WITHOUT THE FIX: WHERE id / IF(id, ...) left as written, VALUES (5) written TRUE.
    _assert_auto(_keyed(sql), converted)


def test_a_tinyint_1_key_is_typed_as_schema_conversion_writes_it() -> None:
    from dsql_migrator.core.converter import SchemaConverter

    # The identity key: bigint in the DDL and in the column types.
    assert '"id" BIGINT GENERATED BY DEFAULT AS IDENTITY' in SchemaConverter().convert_table(_KEYED).target_ddl
    assert table_type_index([_KEYED])["shop.k"][1] == (("id", "bigint"), ("flag", "tinyint(1)"))
    # Not the whole key: no identity (KEEP_INTEGER), so a boolean there, and a condition on it
    # is left as written.
    composite = _KEYED.model_copy(update={"primary_key": ["id", "flag"]})
    assert '"id" BOOLEAN' in SchemaConverter().convert_table(composite).target_ddl
    assert table_type_index([composite])["shop.k"][1][0] == ("id", "tinyint(1)")
    _assert_auto(_keyed("SELECT 1 FROM k WHERE id", composite), "SELECT 1 FROM k WHERE id")


def test_a_views_tinyint_1_identity_key_is_an_integer() -> None:
    # FAILS WITHOUT THE FIX: IF(id, ...) written CASE WHEN id (42804 on Apply).
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ViewDef

    view = SchemaConverter().convert_view(
        ViewDef(name="shop.v", definition="select if(`k`.`id`,1,0) AS `x` from `shop`.`k` `k`"),
        tables=[_KEYED],
    )
    assert 'CASE WHEN "k"."id" <> 0 THEN 1 ELSE 0 END' in " ".join(view.target_ddl.split())
    assert view.auto_converted and view.warnings == []
