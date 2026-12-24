"""MySQL's bit operators, which compute in 64 unsigned bits, over Aurora DSQL's signed types.

Each expected value was compared with MySQL 8.0 and PostgreSQL 16 on the same rows."""

from __future__ import annotations

import re

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.mysql_view_sql import _converted_mysql_view
from dsql_migrator.core.query_converter import CODE_MYSQL_SEMANTICS, QueryConverter

_COLUMNS = [
    ("i", "int"), ("s", "smallint"), ("b", "bigint"), ("u", "bigint unsigned"),
    ("iu", "int unsigned"), ("d", "decimal(10,2)"), ("f", "double"), ("c", "varchar(9)"),
    ("b64", "bit(64)"), ("b8", "bit(8)"), ("tb", "tinyint(1)"), ("dt", "date"),
]
_CONVERTER = QueryConverter(column_types=[("shop.t", _COLUMNS)])
_AUTO, _MANUAL = Classification.AUTO, Classification.MANUAL


def _written(expression: str, *, grade: Classification = _AUTO, converter: QueryConverter = _CONVERTER) -> str:
    result = converter.convert(f"SELECT {expression} FROM t")
    assert result.classification is grade, (result.converted_sql, result.warnings)
    codes = {w.code for w in result.warnings}
    assert codes == (set() if grade is _AUTO else {CODE_MYSQL_SEMANTICS})
    return result.converted_sql.removeprefix("SELECT ").removesuffix(" FROM t")


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # 256 on Aurora DSQL as written, 1099511627776 on MySQL.
        ("1 << 40", "CAST(1 AS BIGINT) << 40"),
        ("i << 3", "CAST(i AS BIGINT) << 3"),
        ("s >> 2", "CAST(s AS BIGINT) >> 2"),
        ("b << 3", "b << 3"),
        ("iu << 3", "iu << 3"),
        ("u << 3", "CAST(u AS BIGINT) << 3"),
        ("(i << 2) << 3", "(CAST(i AS BIGINT) << 2) << 3"),
        # Two literals whose result an int holds are left alone.
        ("1 << 3", "1 << 3"),
        ("256 >> 4", "256 >> 4"),
        ("1 << 30", "1 << 30"),
        ("1 << 31", "CAST(1 AS BIGINT) << 31"),
        # Aurora DSQL shifts by an int only.
        ("1 << b", "CAST(1 AS BIGINT) << CAST(b AS INT)"),
        ("i >> u", "CAST(i AS BIGINT) >> CAST(u AS INT)"),
        ("b << b", "b << CAST(b AS INT)"),
        ("b << i", "b << i"),
        ("1 << (b - 1)", "CAST(1 AS BIGINT) << CAST(b - 1 AS INT)"),
        ("1 << (1 << 2)", "CAST(1 AS BIGINT) << (1 << 2)"),
        ("1 << (s << 1)", "CAST(1 AS BIGINT) << CAST(CAST(s AS BIGINT) << 1 AS INT)"),
        # MySQL shifts every bit out; Aurora DSQL counts modulo the width.
        ("i << 64", "CAST(i AS BIGINT) & 0"),
        ("i >> 64", "CAST(i AS BIGINT) & 0"),
        ("i << -1", "CAST(i AS BIGINT) & 0"),
        ("(i << 64) | 1", "(CAST(i AS BIGINT) & 0) | 1"),
        ("1 + (i << 64)", "1 + (CAST(i AS BIGINT) & 0)"),
        ("i >> 63", "CAST(i AS BIGINT) >> 63"),
    ],
)
def test_a_shift_is_computed_over_64_bits(expression: str, written: str) -> None:
    assert _written(expression) == written


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # Aurora DSQL's functions take an int here, never a bigint.
        ("SUBSTRING(c, 1 << 1)", "SUBSTRING(c FROM 1 << 1)"),
        ("LEFT(c, 1 << 1)", "LEFT(c, 1 << 1)"),
        ("LPAD(c, 1 << 2, '0')", "LPAD(c, 1 << 2, '0')"),
        ("LEFT(c, i << 1)", "LEFT(c, CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        ("RIGHT(c, i << 1)", "RIGHT(c, CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        ("RPAD(c, i << 1, '0')", "RPAD(c, CAST(CAST(i AS BIGINT) << 1 AS INT), '0')"),
        ("REPEAT(c, i << 1)", "REPEAT(c, CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        ("SPACE(i << 1)", "REPEAT(' ', CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        ("ROUND(d, i << 1)", "ROUND(d, CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        (
            "LOCATE('c', 'abcabc', (i >> 1 & 3) + 1)",
            "CASE WHEN POSITION('c' IN SUBSTRING('abcabc' FROM (CAST((CAST(i AS BIGINT) >> 1) & 3 AS INT)) + 1)) = 0 "
            "THEN 0 ELSE POSITION('c' IN SUBSTRING('abcabc' FROM (CAST((CAST(i AS BIGINT) >> 1) & 3 AS INT)) + 1)) "
            "+ (CAST((CAST(i AS BIGINT) >> 1) & 3 AS INT)) + 1 - 1 END",
        ),
        ("CHAR(i << 1)", "CHR(CAST(CAST(i AS BIGINT) << 1 AS INT))"),
        ("LEFT(c, (i << 1) + 1)", "LEFT(c, (CAST(CAST(i AS BIGINT) << 1 AS INT)) + 1)"),
        ("LEFT(c, (i << 1) & 3)", "LEFT(c, CAST((CAST(i AS BIGINT) << 1) & 3 AS INT))"),
        ("LEFT(c, u & 3)", "LEFT(c, CAST(CAST(u AS BIGINT) & 3 AS INT))"),
        ("LEFT(c, i & 3)", "LEFT(c, i & 3)"),
    ],
)
def test_an_integer_argument_stays_an_integer(expression: str, written: str) -> None:
    assert _written(expression) == written


_I2 = "CAST(CAST(i AS BIGINT) << 1 AS INT)"
_BIT = "CAST((CAST(i AS BIGINT) >> 1) & 1 AS INT)"


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        (
            "MAKETIME(i >> 12 & 31, i >> 6 & 63, i & 63)",
            "MAKE_TIME(CAST((CAST(i AS BIGINT) >> 12) & 31 AS INT), "
            "CAST((CAST(i AS BIGINT) >> 6) & 63 AS INT), i & 63)",
        ),
        ("REGEXP_SUBSTR('aca', 'c', (i >> 1 & 1) + 1)", f"REGEXP_SUBSTR('aca', 'c', ({_BIT}) + 1)"),
        ("REGEXP_SUBSTR('aca', 'c', 1, i << 1)", f"REGEXP_SUBSTR('aca', 'c', 1, {_I2})"),
        ("REGEXP_INSTR('aca', 'c', i << 1, i << 1, i >> 1 & 1)", f"REGEXP_INSTR('aca', 'c', {_I2}, {_I2}, {_BIT})"),
        ("REGEXP_REPLACE('aca', 'c', 'x', i << 1, i << 1)", f"REGEXP_REPLACE('aca', 'c', 'x', {_I2}, {_I2})"),
        ("TRUNCATE(d, i >> 1 & 1)", f"TRUNC(d, {_BIT})"),
        ("LEFT(c, NULLIF(i << 1, 0))", f"LEFT(c, NULLIF({_I2}, 0))"),
        ("LEFT(c, MAX(i << 1))", f"LEFT(c, MAX({_I2}))"),
        ("LEFT(c, (SELECT i << 1))", f"LEFT(c, (SELECT {_I2}))"),
        # Not through a node the walk passes: the whole argument.
        ("LEFT(c, MAX(i << 1) OVER ())", "LEFT(c, CAST(MAX(CAST(i AS BIGINT) << 1) OVER () AS INT))"),
        ("LEFT(c, (SELECT i << 1 AS k))", "LEFT(c, CAST((SELECT CAST(i AS BIGINT) << 1 AS k) AS INT))"),
        (
            "LEFT(c, (SELECT i << 1 UNION SELECT 2))",
            "LEFT(c, CAST((SELECT CAST(i AS BIGINT) << 1 UNION SELECT 2) AS INT))",
        ),
        # A bigint without a bit operator fails there just the same (42883).
        ("LEFT(c, b)", "LEFT(c, CAST(b AS INT))"),
        ("dt + (i << 1)", f"dt + ({_I2})"),
        # An int, a literal and an unread type stay as written.
        ("LEFT(c, i)", "LEFT(c, i)"),
        ("LEFT(c, LEAST(i & 1, 3))", "LEFT(c, CASE WHEN (i & 1) IS NULL THEN NULL ELSE LEAST(i & 1, 3) END)"),
        ("SUBSTRING(c, 2, 9223372036854775807)", "SUBSTRING(c FROM 2 FOR 9223372036854775807)"),
        ("MAKETIME(i, 1, b)", "MAKE_TIME(i, 1, b)"),
        ("REGEXP_SUBSTR('aca', 'c', i & 1)", "REGEXP_SUBSTR('aca', 'c', i & 1)"),
    ],
)
def test_a_bigint_argument_is_cast_to_the_integer_aurora_dsql_takes(expression: str, written: str) -> None:
    assert _written(expression) == written


@pytest.mark.parametrize("converter", [_CONVERTER, QueryConverter()], ids=["evaluated", "not evaluated"])
def test_a_shift_reaches_an_integer_argument_through_least_and_a_derived_table(converter: QueryConverter) -> None:
    for name in ("LEAST", "GREATEST"):
        assert f"ELSE {name}({_I2}, 3) END)" in _written(f"LEFT(c, {name}(i << 1, 3))", converter=converter)
    # Beside a column of a type not known, too.
    assert f"LEAST({_I2}, n)" in _written("LEFT('abc', LEAST(i << 1, n))", converter=QueryConverter())
    derived = _CONVERTER.convert("SELECT LEFT('abc', x.k) FROM (SELECT u & 1 AS k FROM t) AS x")
    assert "LEFT('abc', CAST(x.k AS INT))" in derived.converted_sql
    for value in ("i << 1", "LEAST(i << 1, 3)"):
        for sql in (
            f"SELECT LEFT('abc', x.k) FROM (SELECT {value} AS k FROM t) AS x",
            f"WITH x AS (SELECT {value} AS k FROM t) SELECT LEFT('abc', x.k) FROM x",
        ):
            result = converter.convert(sql)
            assert "LEFT('abc', CAST(x.k AS INT))" in result.converted_sql, result.converted_sql
            assert result.classification is _AUTO


def test_a_view_casts_an_integer_argument_too() -> None:
    types = (("shop.t", tuple(_COLUMNS)),)
    for body, written in (
        ("maketime(((`t`.`i` >> 12) & 31),1,1)", "MAKE_TIME(CAST("),
        ("left(`t`.`c`,least((`t`.`i` << 1),3))", "LEAST(CAST(CAST("),
        ("left(`t`.`c`,max((`t`.`i` << 1)))", "MAX(CAST(CAST("),
        ("regexp_substr('aca','c',(`t`.`i` << 1))", "'c', CAST(CAST("),
        ("bit_or(`t`.`tb`)", "BIT_OR(CAST("),
        ("bit_or((`t`.`i` > 1))", "BIT_OR(CAST("),
    ):
        sql, untranslated, _formats, issues = _converted_mysql_view(
            "shop.v", f"select {body} AS `a` from `shop`.`t`", types
        )
        # Without the parentheses and line breaks MySQL's stored text and the layout add.
        assert re.sub(r"[(\s]", "", written) in re.sub(r"[(\s]", "", sql) and "AS INT)" in sql, sql
        assert untranslated == () and issues == ()
    sql = _converted_mysql_view(
        "shop.v", "select left('abc',`x`.`k`) AS `a` from (select (`t`.`i` << 1) AS `k` from `shop`.`t`) `x`", types
    )[0]
    assert "LEFT('abc', CAST(" in sql


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        ("BIT_OR(tb)", "BIT_OR(CAST(tb AS INT))"),
        ("BIT_AND(DISTINCT tb)", "BIT_AND(DISTINCT CAST(tb AS INT))"),
        ("BIT_XOR(i > 1)", "BIT_XOR(CAST(i > 1 AS INT))"),
        ("BIT_OR(TRUE)", "BIT_OR(CAST(TRUE AS INT))"),
        ("BIT_OR(i)", "BIT_OR(i)"),
        ("BIT_OR(tb & 1)", "BIT_OR(CAST(tb AS INT) & 1)"),
    ],
)
def test_a_bit_aggregate_reads_a_boolean_as_an_integer(expression: str, written: str) -> None:
    assert _written(expression) == written


def test_a_negative_value_shifted_by_zero_is_not_masked() -> None:
    assert _written("-i >> 0", grade=_MANUAL) == "CAST(-i AS BIGINT) >> 0"


def test_a_recursive_column_keeps_its_first_selects_type() -> None:
    # PostgreSQL refuses a bigint recursive term beside an integer first one.
    result = _CONVERTER.convert(
        "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n << 1 FROM r WHERE n < 100) SELECT n FROM r"
    )
    assert "UNION ALL SELECT CAST(CAST(n AS BIGINT) << 1 AS INT) FROM r" in result.converted_sql
    assert result.classification is _AUTO


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # numeric & integer has no operator (42883).
        ("u & 1", "CAST(u AS BIGINT) & 1"),
        ("b64 & 1", "CAST(b64 AS BIGINT) & 1"),
        ("d | 0", "CAST(d AS BIGINT) | 0"),
        ("SUM(b) & 1", "CAST(SUM(b) AS BIGINT) & 1"),
        ("i DIV 2 & 1", "CAST(DIV(i, 2) AS BIGINT) & 1"),
        ("FLOOR(d) & 1", "CAST(FLOOR(d) AS BIGINT) & 1"),
        ("CEIL(f) & 1", "CAST(CEIL(f) AS BIGINT) & 1"),
        ("BIT_OR(u)", "BIT_OR(CAST(u AS BIGINT))"),
        ("BIT_AND(DISTINCT u)", "BIT_AND(DISTINCT CAST(u AS BIGINT))"),
        ("BIT_XOR(b64)", "BIT_XOR(CAST(b64 AS BIGINT))"),
        # A literal of 2^63 or more fits no bigint: the bigint of the same bits.
        ("u & 18446744073709551615", "CAST(u AS BIGINT) & -1"),
        ("b & 9223372036854775808", "b & CAST(-9223372036854775808 AS BIGINT)"),
        ("'5' & '3'", "5 & 3"),
        # An integer operand is left alone.
        ("i & 1", "i & 1"),
        ("b8 & 1", "b8 & 1"),
        ("iu | b", "iu | b"),
        ("SUM(i) & 1", "SUM(i) & 1"),
        ("COUNT(*) & 1", "COUNT(*) & 1"),
        ("BIT_OR(i)", "BIT_OR(i)"),
        ("i & 4294967295", "i & 4294967295"),
    ],
)
def test_a_numeric_operand_is_read_as_a_bigint(expression: str, written: str) -> None:
    assert _written(expression) == written


def test_a_quotient_is_read_as_a_bigint() -> None:
    written = _written("i / 2 & 1")
    assert written.startswith("CAST(DIV(CAST(i AS DECIMAL)") and written.endswith(" AS BIGINT) & 1")


@pytest.mark.parametrize("expression", ["f | 1", "c & 1", "dt & 1", "POW(2, 3) & 1", "1 << f"])
def test_an_operand_that_is_no_integer_is_noted(expression: str) -> None:
    result = _CONVERTER.convert(f"SELECT {expression} FROM t")
    assert result.classification is _MANUAL
    assert ["AS BIGINT)" in w.message and "42883" in w.message for w in result.warnings] == [True]


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        # -4 on Aurora DSQL as written, 9223372036854775804 on MySQL.
        ("-8 >> 1", "(CAST(-8 AS BIGINT) >> 1) & 9223372036854775807"),
        ("-1 >> 60", "(CAST(-1 AS BIGINT) >> 60) & 15"),
        ("~b >> 1", "((~b) >> 1) & 9223372036854775807"),
        ("(-8 >> 1) + 1", "((CAST(-8 AS BIGINT) >> 1) & 9223372036854775807) + 1"),
        # Cleared, or the same bits: nothing to flag.
        ("b & ~4", "b & (~4)"),
        ("~i & 7", "(~i) & 7"),
        ("~ ~i", "~(~i)"),
        ("CAST(~i AS SIGNED)", "CAST(~i AS BIGINT)"),
        ("(~i) = 0", "(~i) = 0"),
        ("(~i) IS NULL", "(~i) IS NULL"),
        ("~i = ~b", "(~i) = (~b)"),
        ("COUNT(~i)", "COUNT(~i)"),
        ("i | b", "i | b"),
        ("i ^ 1", "i # 1"),
        ("1 << i", "CAST(1 AS BIGINT) << i"),
    ],
)
def test_a_value_whose_sign_does_not_show_is_automatic(expression: str, written: str) -> None:
    assert _written(expression) == written


@pytest.mark.parametrize(
    "expression", ["~i", "~0", "i | -1", "~i ^ b", "~i & -2", "1 << 63", "i << 63", "~i << 1", "BIT_OR(~i)",
                   "CAST(~i AS UNSIGNED)", "~i + 1", "~i > 5"]
)
def test_a_set_top_bit_that_shows_is_noted(expression: str) -> None:
    result = _CONVERTER.convert(f"SELECT {expression} FROM t")
    assert result.classification is _MANUAL
    assert [w.code for w in result.warnings] == [CODE_MYSQL_SEMANTICS]
    assert "+ 18446744073709551616, 18446744073709551616)" in result.warnings[0].message


def test_an_assignment_is_noted_and_a_cleared_flag_is_not() -> None:
    # MySQL refuses ~i in a signed column (1264); Aurora DSQL would store -6.
    assert _CONVERTER.convert("UPDATE t SET i = ~i").classification is _MANUAL
    for converter in (_CONVERTER, QueryConverter()):
        cleared = converter.convert("UPDATE t SET b = b & ~4 WHERE b & 4")
        assert cleared.classification is _AUTO
        assert cleared.converted_sql == "UPDATE t SET b = b & (~4) WHERE (b & 4) <> 0"


def test_a_condition_needs_no_note() -> None:
    result = _CONVERTER.convert("SELECT i FROM t WHERE ~i AND NOT (i | -1)")
    assert result.classification is _AUTO


def test_a_group_key_is_written_as_its_select_item() -> None:
    result = _CONVERTER.convert("SELECT i >> 2, COUNT(*) FROM t GROUP BY i >> 2 HAVING i >> 2 > 1")
    assert result.converted_sql == (
        "SELECT CAST(i AS BIGINT) >> 2, COUNT(*) FROM t GROUP BY CAST(i AS BIGINT) >> 2 "
        "HAVING (CAST(i AS BIGINT) >> 2) > 1"
    )


def test_before_evaluation_a_shift_is_cast_and_the_rest_is_left_alone() -> None:
    untyped = QueryConverter()
    assert _written("x << n", converter=untyped) == "CAST(x AS BIGINT) << CAST(n AS INT)"
    assert _written("x & y | 1", converter=untyped) == "(x & y) | 1"
    assert _written("x & 1", converter=untyped) == "x & 1"


def test_a_derived_tables_column_has_the_type_its_body_computes() -> None:
    result = _CONVERTER.convert("SELECT q.n & 1, q.h & 1 FROM (SELECT i DIV 2 AS n, i AS h FROM t) AS q")
    assert result.converted_sql.startswith("SELECT CAST(q.n AS BIGINT) & 1, q.h & 1 FROM")


def test_a_thousand_operators_are_read_in_turn() -> None:
    written = _written(" | ".join(["i"] * 1000))
    assert written == " | ".join(["i"] * 1000)


def test_a_view_body_gets_the_same() -> None:
    types = (("shop.t", tuple(_COLUMNS)),)
    sql, untranslated, _formats, issues = _converted_mysql_view(
        "shop.v", "select (`t`.`i` << 40) AS `a`,(-(8) >> 1) AS `m`,(`t`.`u` & 1) AS `n` from `shop`.`t`", types
    )
    assert "CAST(" in sql and "AS BIGINT) << 40" in sql and "& 9223372036854775807" in sql
    assert untranslated == () and issues == ()
    noted = _converted_mysql_view("shop.v", "select ~(`t`.`i`) AS `a` from `shop`.`t`", types)
    assert len(noted[3]) == 1 and "18446744073709551616" in noted[3][0]


def test_a_postgresql_sources_bit_operators_are_left_alone() -> None:
    from dsql_migrator.core.source_dialect import SourceType

    result = QueryConverter(source_type=SourceType.POSTGRES).convert("SELECT 1 << 40, ~x, x >> 1 FROM t")
    assert result.converted_sql == "SELECT 1 << 40, ~x, x >> 1 FROM t"
    assert result.classification is _AUTO
