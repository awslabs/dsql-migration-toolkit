# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 11: MySQL's ``!``, chained comparisons and bit operators keep MySQL's reading.

MySQL's ``!`` binds more tightly than any binary operator (``!x = y`` is ``(!x) = y``,
``!y IS NULL`` is ``(!y) IS NULL``); sqlglot gave it NOT's place, ``NOT (x = y)``. MySQL's
comparisons (``=``, ``<>``, ``<=>``, ``<``, ``<=``, ``>``, ``>=``) are one left-associative
level (``x = y < z`` is ``(x = y) < z``); sqlglot binds ``<``/``>`` more tightly and read ``x =
(y < z)``, also when an IS test follows (``x = y < z IS TRUE``). MySQL's bit operators bind,
loosest first, ``|``, ``&``, ``<<``/``>>`` (below ``+``/``-``), and ``^`` above ``*``/``/``;
sqlglot (and PostgreSQL) put ``|``, ``&``, ``<<``, ``>>`` and ``^`` (``#``) on one level. Each
was written so Aurora DSQL computed another value, graded Automatic. They are now read as MySQL
reads them and written in parentheses where PostgreSQL would read them otherwise. Every typed
output here was run on Aurora DSQL, PostgreSQL 16 and MySQL 8.0 over the same rows and agrees
with MySQL (the v0.1.597 probes). Before Evaluation, a ``!`` over a column is Review needed:
whether it is a number is not known.
"""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.mysql_view_sql import MYSQL_EXPRESSION_DIALECT
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_SEMANTICS,
    CODE_ROW_LOCK_OCC,
    CODE_ROW_LOCK_REFUSED,
    QueryConverter,
)

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL

_TYPED = (
    ("t13", (("id", "int"), ("x", "int"), ("y", "int"), ("z", "int"))),
    ("t", (("id", "int"), ("a", "int"), ("qty", "int"), ("paid", "tinyint(1)"))),
    ("f", (("id", "int"), ("x", "int"), ("y", "int"), ("p", "tinyint(1)"), ("s", "varchar(20)"))),
    ("a", (("id", "int"), ("x", "int"))),
    ("b", (("id", "int"), ("f", "int"))),
)


def _convert(sql: str, *, typed: bool = True, source: SourceType = SourceType.MYSQL):
    return QueryConverter(source_type=source, column_types=_TYPED if typed else ()).convert(sql)


def _select(expression: str, *, typed: bool = True):
    return _convert(f"SELECT id, {expression} FROM t13", typed=typed)


# -- 1. MySQL's ! ------------------------------------------------------------------------------

_BANG = [
    ("!x = y", "CAST(NOT (x <> 0) AS INT) = y"),
    ("!y IS NULL", "(NOT (y <> 0)) IS NULL"),
    ("!y IS NOT NULL", "NOT (NOT (y <> 0)) IS NULL"),
    ("!x + 1", "CAST(NOT (x <> 0) AS INT) + 1"),
    ("!x * 2", "CAST(NOT (x <> 0) AS INT) * 2"),
    ("!x - y", "CAST(NOT (x <> 0) AS INT) - y"),
    ("!x IN (1)", "CAST(NOT (x <> 0) AS INT) IN (1)"),
    ("!x < y", "CAST(NOT (x <> 0) AS INT) < y"),
    ("!x BETWEEN 1 AND 2", "CAST(NOT (x <> 0) AS INT) BETWEEN 1 AND 2"),
    ("!x IS TRUE", "(NOT (x <> 0)) IS TRUE"),
    ("x = !y IS NULL", "(x = CAST(NOT (y <> 0) AS INT)) IS NULL"),
]


@pytest.mark.parametrize(("expression", "written"), _BANG, ids=[e for e, _ in _BANG])
def test_a_bang_is_read_before_the_operator_after_it(expression: str, written: str) -> None:
    result = _select(expression)
    assert result.converted_sql == f"SELECT id, {written} FROM t13"
    assert result.classification is AUTO
    assert result.warnings == []


@pytest.mark.parametrize("expression", ["!x = y", "!y IS NULL", "!x + 1", "!x < y"])
def test_a_bang_over_a_column_of_unknown_type_is_review_needed(expression: str) -> None:
    # Before Evaluation: whether x is a number (NOT (x <> 0)) or a boolean is not known.
    result = _select(expression, typed=False)
    assert result.classification is MANUAL
    assert CODE_MYSQL_SEMANTICS in [w.code for w in result.warnings]


def test_a_bang_in_a_where_with_and() -> None:
    result = _convert("SELECT id FROM t13 WHERE !x IS NULL AND y = 1")
    assert result.converted_sql == "SELECT id FROM t13 WHERE (NOT (x <> 0)) IS NULL AND y = 1"
    assert result.classification is AUTO


def test_the_parser_reads_a_bang_as_mysql_does() -> None:
    # x = !y IS NULL is (x = (!y)) IS NULL; !y IS NULL is (!y) IS NULL.
    tree = sqlglot.parse_one("SELECT x = !y IS NULL", read=MYSQL_EXPRESSION_DIALECT)
    top = tree.expressions[0]
    assert isinstance(top, exp.Is)
    assert isinstance(top.this, exp.Paren) and isinstance(top.this.this, exp.EQ)
    assert isinstance(top.this.this.expression, exp.Not)
    tree = sqlglot.parse_one("SELECT !y IS NULL", read=MYSQL_EXPRESSION_DIALECT)
    assert isinstance(tree.expressions[0], exp.Is)
    assert isinstance(tree.expressions[0].this, exp.Not)


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # NOT keeps NOT's place: NOT (x = y).
        ("SELECT id, NOT x = y FROM t13", "SELECT id, NOT x = y FROM t13"),
        ("SELECT id, NOT x <=> y FROM t13", "SELECT id, NOT x IS NOT DISTINCT FROM y FROM t13"),
        ("SELECT id, NOT !x FROM t13", "SELECT id, NOT NOT (x <> 0) FROM t13"),
        ("SELECT id, !(x = y) FROM t13", "SELECT id, NOT (x = y) FROM t13"),
        ("SELECT id FROM t13 WHERE !x AND y", "SELECT id FROM t13 WHERE NOT (x <> 0) AND (y <> 0)"),
    ],
)
def test_what_already_read_as_mysql_does_is_unchanged(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO


# -- 2. Chained comparisons --------------------------------------------------------------------

_CHAINS = [
    ("x = y < z", "CAST(x = y AS INT) < z"),
    ("x <=> y < z", "CAST(x IS NOT DISTINCT FROM y AS INT) < z"),
    ("x = y < z < 1", "CAST(CAST(x = y AS INT) < z AS INT) < 1"),
    ("x = y = z < 1", "CAST(CAST(x = y AS INT) = z AS INT) < 1"),
    # Followed by an IS test: (x = y) < z is the IS test's operand.
    ("x = y < z IS TRUE", "(CAST(x = y AS INT) < z) IS TRUE"),
    ("x = y < z IS FALSE", "(CAST(x = y AS INT) < z) IS FALSE"),
    ("x = y < z IS NOT TRUE", "NOT (CAST(x = y AS INT) < z) IS TRUE"),
    ("x = y < z IS NULL", "(CAST(x = y AS INT) < z) IS NULL"),
    # An IS test inside the chain: ((x = y) IS NULL) < z.
    ("x = y IS NULL < z", "CAST((x = y) IS NULL AS INT) < z"),
]


@pytest.mark.parametrize(("expression", "written"), _CHAINS, ids=[e for e, _ in _CHAINS])
def test_a_chain_of_comparisons_is_read_left_to_right(expression: str, written: str) -> None:
    result = _select(expression)
    assert result.converted_sql == f"SELECT id, {written} FROM t13"
    assert result.classification is AUTO
    assert result.warnings == []


@pytest.mark.parametrize(
    ("condition", "written"),
    [
        ("x = y < z AND id > 2", "CAST(x = y AS INT) < z AND id > 2"),
        ("x = y < z IS TRUE", "(CAST(x = y AS INT) < z) IS TRUE"),
        ("x = y < z IS FALSE", "(CAST(x = y AS INT) < z) IS FALSE"),
        ("x = y < z IS NOT TRUE", "NOT (CAST(x = y AS INT) < z) IS TRUE"),
        ("x = y < z IS NULL", "(CAST(x = y AS INT) < z) IS NULL"),
    ],
)
def test_a_chain_in_a_where(condition: str, written: str) -> None:
    result = _convert(f"SELECT id FROM t13 WHERE {condition}")
    assert result.converted_sql == f"SELECT id FROM t13 WHERE {written}"
    assert result.classification is AUTO


def test_a_null_safe_equal_before_a_comparison_is_in_parentheses_before_evaluation() -> None:
    # PostgreSQL's IS NOT DISTINCT FROM binds more loosely than =: x IS NOT DISTINCT FROM y =
    # z is x IS NOT DISTINCT FROM (y = z) there.
    result = _select("x <=> y = z", typed=False)
    assert result.converted_sql == "SELECT id, (x IS NOT DISTINCT FROM y) = z FROM t13"


def test_a_chain_in_an_assignments_value() -> None:
    # MySQL assigns ((x = y) < 1) to z; the assignment's own = is not part of the chain.
    result = _convert("UPDATE t13 SET z = x = y < 1")
    assert result.converted_sql == "UPDATE t13 SET z = CAST(CAST(x = y AS INT) < 1 AS INT)"
    assert result.classification is AUTO


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # An assignment's own = is not a comparison.
        ("UPDATE t SET qty = a < 1", "UPDATE t SET qty = CAST(a < 1 AS INT)"),
        ("UPDATE t SET paid = a = 1", "UPDATE t SET paid = a = 1"),
        # Already MySQL's reading (sqlglot reads these left to right too).
        ("SELECT id, x = y <=> z FROM t13", "SELECT id, CAST(x = y AS INT) IS NOT DISTINCT FROM z FROM t13"),
        ("SELECT id, x < y = z FROM t13", "SELECT id, CAST(x < y AS INT) = z FROM t13"),
        ("SELECT id, x <=> y = z FROM t13", "SELECT id, CAST(x IS NOT DISTINCT FROM y AS INT) = z FROM t13"),
        # Parenthesized as written.
        ("SELECT id, x = (y < z) FROM t13", "SELECT id, x = (CAST(y < z AS INT)) FROM t13"),
    ],
)
def test_assignments_and_left_to_right_chains_are_unchanged(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO


# -- 3. Bit operators --------------------------------------------------------------------------

_BITS = [
    # ^ above * / DIV % MOD (the v0.1.597 probe: MySQL 4 4 10 2, the unconverted text 7 ...).
    ("2 * 3 ^ 1", "2 * (3 # 1)"),
    ("2 + 3 ^ 1", "2 + (3 # 1)"),
    ("6 ^ 3 * 2", "(6 # 3) * 2"),
    ("7 & 3 ^ 1", "7 & (3 # 1)"),
    ("1 | 3 ^ 2", "1 | (3 # 2)"),
    ("1 << 3 ^ 1", "CAST(1 AS BIGINT) << (3 # 1)"),
    # | below &, below << >> (MySQL 4 0 5 2, the unconverted text 0 4 ...).
    ("4 | 1 & 2", "4 | (1 & 2)"),
    ("3 & 1 << 2", "3 & (1 << 2)"),
    ("1 | 1 << 2", "1 | (1 << 2)"),
    ("6 & 7 >> 1", "6 & (7 >> 1)"),
]


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize(("expression", "written"), _BITS, ids=[e for e, _ in _BITS])
def test_a_bit_operator_keeps_mysqls_place(expression: str, written: str, typed: bool) -> None:
    result = _convert(f"SELECT {expression}", typed=typed)
    assert result.converted_sql == f"SELECT {written}"
    assert result.classification is AUTO
    assert result.warnings == []


def test_a_bit_operator_over_columns() -> None:
    result = _convert("SELECT x ^ y * z FROM t13")
    assert result.converted_sql == "SELECT (x # y) * z FROM t13"
    result = _convert("SELECT x | y & z FROM t13")
    assert result.converted_sql == "SELECT x | (y & z) FROM t13"


def test_a_bit_not_before_arithmetic_is_its_own_operand() -> None:
    # MySQL's ~ binds as unary minus does, PostgreSQL's as its other operators: ~x + 1 is ~(x
    # + 1) there. (MySQL's value is still its unsigned 64-bit one.)
    result = _convert("SELECT ~x + 1 FROM t13")
    assert result.converted_sql == "SELECT (~x) + 1 FROM t13"


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # Left to right on both engines, MySQL's results 0 7 2.
        ("2 ^ 3 ^ 1", "2 # 3 # 1"),
        ("1 | 2 | 4", "1 | 2 | 4"),
        ("8 >> 1 >> 1", "CAST(8 >> 1 AS BIGINT) >> 1"),
        # + binds more tightly than << on both engines.
        ("1 << 1 + 1", "CAST(1 AS BIGINT) << 1 + 1"),
        ("(4 | 1) & 2", "(4 | 1) & 2"),
    ],
)
def test_what_both_engines_read_alike_is_unchanged(expression: str, written: str) -> None:
    result = _convert(f"SELECT {expression}")
    assert result.converted_sql == f"SELECT {written}"


def test_the_parser_reads_the_bit_levels_as_mysql_does() -> None:
    def top(sql: str) -> exp.Expression:
        return sqlglot.parse_one(f"SELECT {sql}", read=MYSQL_EXPRESSION_DIALECT).expressions[0]

    assert isinstance(top("2 * 3 ^ 1"), exp.Mul)
    assert isinstance(top("4 | 1 & 2"), exp.BitwiseOr)
    assert isinstance(top("3 & 1 << 2"), exp.BitwiseAnd)
    assert isinstance(top("1 << 1 + 1"), exp.BitwiseLeftShift)
    assert isinstance(top("2 ^ 3 ^ 1").this, exp.BitwiseXor)


# -- 4. A PostgreSQL source --------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    ["SELECT 2 * 3 # 1", "SELECT 4 | 1 & 2", "SELECT 3 & 1 << 2", "SELECT NOT x = y FROM t"],
)
def test_a_postgresql_source_is_read_as_postgresql_reads_it(sql: str) -> None:
    result = _convert(sql, typed=False, source=SourceType.POSTGRES)
    assert result.converted_sql == sql
    assert result.classification is AUTO


# -- 5. An IS NOT test, a CONCAT, a ~ before a unary operator, ANY / ALL and row locks ---------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # MySQL's x IS NOT NULL < p is (x IS NOT NULL) < p; PostgreSQL's NOT binds more loosely
        # than a comparison, so NOT x IS NULL < p is NOT ((x IS NULL) < p) there.
        ("SELECT id, x IS NOT NULL < p FROM f", "SELECT id, (NOT x IS NULL) < p FROM f"),
        ("SELECT id FROM f WHERE x = y IS NOT NULL < p", "SELECT id FROM f WHERE (NOT (x = y) IS NULL) < p"),
        ("SELECT id, x IS NOT NULL <=> p FROM f", "SELECT id, (NOT x IS NULL) IS NOT DISTINCT FROM p FROM f"),
    ],
)
def test_an_is_not_test_before_a_comparison_is_in_parentheses(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # Cast to the integer it is compared with; a condition, an IS test's operand, a NOT's,
        # an assignment's value.
        ("SELECT id, x IS NOT NULL = y FROM f", "SELECT id, CAST(NOT x IS NULL AS INT) = y FROM f"),
        ("SELECT id FROM f WHERE x IS NOT NULL", "SELECT id FROM f WHERE NOT x IS NULL"),
        ("SELECT id, x IS NOT NULL IS NULL FROM f", "SELECT id, (NOT x IS NULL) IS NULL FROM f"),
        ("SELECT id, NOT x IS NOT NULL FROM f", "SELECT id, NOT NOT x IS NULL FROM f"),
        ("UPDATE f SET p = x IS NOT NULL", "UPDATE f SET p = NOT x IS NULL"),
    ],
)
def test_an_is_not_test_elsewhere_is_unchanged(sql: str, written: str) -> None:
    assert _convert(sql).converted_sql == written


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # CONCAT is written with ||, which PostgreSQL reads on its bit operators' level, left to
        # right: s || x | 1 is (s || x) | 1 there, text | integer (42883).
        ("SELECT CONCAT(s, x | 1) FROM f", "SELECT s || (x | 1) FROM f"),
        ("SELECT CONCAT(s, x << 1) FROM f", "SELECT s || (CAST(x AS BIGINT) << 1) FROM f"),
        ("SELECT CONCAT(s, x ^ 1, s) FROM f", "SELECT s || (x # 1) || s FROM f"),
        # CONCAT_WS stays a call.
        ("SELECT CONCAT_WS(',', s, x | 1) FROM f", "SELECT CONCAT_WS(',', s, x | 1) FROM f"),
    ],
)
def test_a_bit_operator_in_a_concat_is_in_parentheses(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # PostgreSQL reads ~~ as its LIKE operator and ~- as one operator of its own (42883):
        # MySQL's ~~5 is 5, ~-5 is 4, as ~(~5) and ~(-5) are there.
        ("SELECT ~ ~5", "SELECT ~(~5)"),
        ("SELECT ~-5", "SELECT ~(-5)"),
        ("SELECT ~ -x + 1 FROM t13", "SELECT (~(-x)) + 1 FROM t13"),
        # Already written apart.
        ("SELECT -~5", "SELECT -(~5)"),
        ("SELECT x & -1 FROM t13", "SELECT x & -1 FROM t13"),
    ],
)
def test_a_bit_not_before_a_unary_operator_is_written_apart(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    # A ~ whose top bit is set shows an unsigned 64-bit number on MySQL, a negative one on
    # Aurora DSQL; ~ ~5 is 5 and ~-5 is 4 on both.
    flagged = sql in ("SELECT ~ -x + 1 FROM t13", "SELECT -~5")
    assert result.classification is (Classification.MANUAL if flagged else AUTO)


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # Compared with the subquery's integers, the boolean is cast as beside an integer:
        # boolean < integer has no operator on Aurora DSQL (42883).
        (
            "SELECT id, x = y < ANY (SELECT z FROM t13) FROM t13",
            "SELECT id, CAST(x = y AS INT) < ANY (SELECT z FROM t13) FROM t13",
        ),
        (
            "SELECT id, x = y < ALL (SELECT z FROM t13) FROM t13",
            "SELECT id, CAST(x = y AS INT) < ALL (SELECT z FROM t13) FROM t13",
        ),
        ("SELECT id, p < ANY (SELECT x FROM f) FROM f", "SELECT id, CAST(p AS INT) < ANY (SELECT x FROM f) FROM f"),
        # A number compared with them is left as it is.
        ("SELECT id, x < ANY (SELECT z FROM t13) FROM t13", "SELECT id, x < ANY (SELECT z FROM t13) FROM t13"),
    ],
)
def test_a_boolean_compared_with_any_or_all_of_integers_is_cast(sql: str, written: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO


_OUTER_LOCK = "SELECT a.id FROM a LEFT JOIN b ON b.id = a.id WHERE {} FOR UPDATE"


@pytest.mark.parametrize(
    ("where", "fragment", "code"),
    [
        # NOT and the bit operators are strict (NULL over a NULL), as PostgreSQL reads them
        # when it reduces the outer join: the WHERE is never true for b's NULL row, the join is
        # inner, and the lock is accepted.
        ("!b.f = 0", "WHERE CAST(NOT (b.f <> 0) AS INT) = 0 FOR", CODE_ROW_LOCK_OCC),
        ("!b.f < 1", "WHERE CAST(NOT (b.f <> 0) AS INT) < 1 FOR", CODE_ROW_LOCK_OCC),
        ("!b.f IS TRUE", "WHERE (NOT (b.f <> 0)) IS TRUE FOR", CODE_ROW_LOCK_OCC),
        ("(b.f & 4) = 4", "WHERE (b.f & 4) = 4 FOR", CODE_ROW_LOCK_OCC),
        ("b.f | 1 = 5", "WHERE (b.f | 1) = 5 FOR", CODE_ROW_LOCK_OCC),
        ("b.f ^ 1 = 0", "WHERE (b.f # 1) = 0 FOR", CODE_ROW_LOCK_OCC),
        ("b.f << 1 = 4", "WHERE (CAST(b.f AS BIGINT) << 1) = 4 FOR", CODE_ROW_LOCK_OCC),
        ("b.f >> 1 = 2", "WHERE (CAST(b.f AS BIGINT) >> 1) = 2 FOR", CODE_ROW_LOCK_OCC),
        ("~b.f = -1", "WHERE (~b.f) = -1 FOR", CODE_ROW_LOCK_OCC),
        # True for b's NULL row, or not NULL over it: the join stays outer.
        ("!b.f IS NULL", "WHERE (NOT (b.f <> 0)) IS NULL FOR", CODE_ROW_LOCK_REFUSED),
        ("COALESCE(b.f, 0) = 0", "WHERE COALESCE(b.f, 0) = 0 FOR", CODE_ROW_LOCK_REFUSED),
        ("(b.f IS NOT NULL) = 1", "WHERE (CAST(NOT b.f IS NULL AS INT)) = 1 FOR", CODE_ROW_LOCK_REFUSED),
        ("(COALESCE(b.f, 0) & 4) = 0", "WHERE (COALESCE(b.f, 0) & 4) = 0 FOR", CODE_ROW_LOCK_REFUSED),
    ],
)
def test_a_lock_reads_not_and_the_bit_operators_as_strict(where: str, fragment: str, code: str) -> None:
    result = _convert(_OUTER_LOCK.format(where))
    assert [w.code for w in result.warnings if w.code in (CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REFUSED)] == [code]
    assert fragment in result.converted_sql, result.converted_sql
