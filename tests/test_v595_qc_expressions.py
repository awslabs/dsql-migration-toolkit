# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595: a comparison followed by an IS test in the Query Converter.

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
"""

import pytest
import sqlglot
from sqlglot import exp

from dsql_migrator.core.converter import table_type_index
from dsql_migrator.core.models import Classification, ColumnDef, SourceType, TableDef
from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
from dsql_migrator.core.query_converter import (
    CODE_ON_DUPLICATE_KEY_UPDATE,
    CODE_ROW_LOCK_OCC,
    CODE_ROW_LOCK_REFUSED,
    CODE_USER_VARIABLE,
    QueryConversionResult,
    QueryConverter,
    _PostgresQueryDialect,
)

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
    _assert_auto(_convert(source, sql), sql)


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
    """MySQL's ``!y IS NULL`` is read NOT (y IS NULL), like ``y IS NOT NULL``: not regrouped
    (its precedence is a known issue)."""
    tree = sqlglot.parse_one("SELECT x = !y IS NULL", read=MYSQL_EXPRESSION_DIALECT)
    assert isinstance(tree.expressions[0], exp.EQ)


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
