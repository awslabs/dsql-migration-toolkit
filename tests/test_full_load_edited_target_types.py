# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Full Load into a target type the operator changed in Schema Conversion.

* A MySQL ``BIT(1)`` flag, or a PostgreSQL ``smallint`` / ``integer`` one, changed to
  ``boolean``: psycopg binds the 0/1 as ``smallint``, which Aurora DSQL refuses for a boolean
  column (42804), so no row loaded.
* A text column changed to ``numeric(p,s)``: the text is sent untyped, so Aurora DSQL parses it
  and rounds the digits beyond the scale without an error. A number is refused there.
* A floating-point column changed to ``numeric``, or a MySQL ``FLOAT`` changed to a text type:
  Aurora DSQL makes 15 digits of a double, and the text of the double, so the number is sent as
  its shortest decimal.

Nothing here connects anywhere.
"""

from __future__ import annotations

import struct
import sys
from decimal import Decimal

import pytest

from dsql_migrator.core.converter import parse_target_column_types, parse_target_value_specs
from dsql_migrator.core.exporter import (
    TableExporter,
    ValueConversionError,
    ValueConverter,
    value_fit_rule,
)
from dsql_migrator.core.exporter_mysql import float4_text, shortest_decimal
from dsql_migrator.core.exporter_postgres import PostgresValueConverter
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.core.source_dialect import dialect_for
from tests.test_exporter import (
    _MYSQL_ID,
    _DescribedConnection,
    _FakeEngine,
    _pg_source_config,
    _source_config,
)

_PG_ID = ("id", 23, None, 4, None, None, False)


def _table(*columns: ColumnDef) -> TableDef:
    return TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False), *columns],
        primary_key=["id"],
    )


def _targets(columns: str) -> dict:
    return parse_target_column_types(f'CREATE TABLE "app"."t" ("id" integer PRIMARY KEY, {columns})')


def _both_paths(converter, column: str, value: object) -> object:
    """The value ``convert_value``, ``convert_row`` and ``row_converter`` agree on."""
    one = converter.convert_value(column, value)
    assert converter.convert_row({"id": 1, column: value}) == {"id": 1, column: one}
    assert converter.row_converter(["id", column])([1, value]) == {"id": 1, column: one}
    return one


# --- BIT and integer flags into boolean ------------------------------------------------


@pytest.mark.parametrize("declared", ["boolean", "bool", "BOOLEAN NOT NULL"])
@pytest.mark.parametrize("value, expected", [(b"\x00", False), (b"\x01", True), (1, True),
                                             (None, None)])
def test_a_mysql_bit_loads_into_a_boolean_column(declared, value, expected) -> None:
    converter = ValueConverter(
        _table(ColumnDef(name="active", mysql_type="bit(1)")),
        target_types=_targets(f'"active" {declared}'),
    )
    assert _both_paths(converter, "active", value) is expected


def test_a_mysql_bit_kept_as_an_integer_is_unchanged() -> None:
    table = _table(ColumnDef(name="flags", mysql_type="bit(8)"))
    for targets in (None, _targets('"flags" smallint')):
        converter = ValueConverter(table, target_types=targets)
        assert _both_paths(converter, "flags", b"\x01") == 1
        assert type(_both_paths(converter, "flags", b"\x01")) is int


def _refusal(converter, column: str, value: object) -> str:
    with pytest.raises(ValueConversionError) as raised:
        converter.convert_value(column, value)
    with pytest.raises(ValueConversionError) as again:
        converter.row_converter(["id", column])([1, value])
    assert str(again.value) == str(raised.value)
    return str(raised.value)


def test_a_wider_mysql_bit_value_is_refused_for_a_boolean_without_the_value() -> None:
    converter = ValueConverter(
        _table(ColumnDef(name="flags", mysql_type="bit(8)")),
        target_types=_targets('"flags" boolean'),
    )
    message = _refusal(converter, "flags", b"\xdb")
    assert "column 'flags'" in message and "smallint" in message
    assert "219" not in message and "xdb" not in message


@pytest.mark.parametrize("value", ["yes-secret", "", "0.5x", b"\xff\xfe"])
def test_mysql_text_that_is_not_a_number_is_refused_for_a_boolean_by_column(value) -> None:
    converter = ValueConverter(
        _table(ColumnDef(name="active", mysql_type="varchar(12)")),
        target_types=_targets('"active" boolean'),
    )
    message = _refusal(converter, "active", value)
    assert "column 'active'" in message
    assert "secret" not in message and "literal" not in message
    # '0' and '1' load, as before.
    assert _both_paths(converter, "active", "1") is True
    assert _both_paths(converter, "active", "0") is False


@pytest.mark.parametrize("source_type", ["smallint", "integer", "bigint", "numeric(1,0)"])
def test_a_postgresql_number_loads_into_a_boolean_column(source_type) -> None:
    converter = PostgresValueConverter(
        _table(ColumnDef(name="on", mysql_type=source_type)),
        target_types=_targets('"on" boolean'),
    )
    for value, expected in ((0, False), (1, True), (Decimal("1"), True), (None, None)):
        assert _both_paths(converter, "on", value) is expected
    message = _refusal(converter, "on", 37)
    assert "column 'on'" in message and "37" not in message


def test_postgresql_values_that_need_no_conversion_are_not_touched() -> None:
    table = _table(
        ColumnDef(name="b", mysql_type="boolean"),
        ColumnDef(name="n", mysql_type="smallint"),
        ColumnDef(name="s", mysql_type="text"),
    )
    # boolean -> boolean and smallint -> smallint: a plain pass-through.
    plain = PostgresValueConverter(table, target_types=_targets('"b" boolean, "n" smallint, "s" text'))
    row = {"id": 1, "b": True, "n": 7, "s": "x"}
    assert plain.convert_row(row) == row
    # text -> boolean goes as text: Aurora DSQL parses 'yes', and refuses what it cannot.
    text = PostgresValueConverter(table, target_types=_targets('"b" boolean, "n" smallint, "s" boolean'))
    assert _both_paths(text, "s", "yes") == "yes"


# --- Text into numeric(p,s) -------------------------------------------------------------


def _spec(ddl_type: str):
    return parse_target_value_specs(f"CREATE TABLE t (c {ddl_type})")["c"]


@pytest.mark.parametrize("ddl_type, value, expected", [
    ("numeric(10,2)", "12.34", None),
    ("numeric(10,2)", " 12.3400 ", None),
    ("numeric(10,2)", "12.345", "scale"),
    ("numeric(10,2)", "-1.2345e1", "scale"),
    ("numeric(10,2)", "1e-3", "scale"),
    ("numeric(10,2)", "0e-9", None),
    ("numeric(20)", "5.5", "scale"),
    ("numeric", "1.123456", None),
    ("numeric", "1.1234567", "scale"),
    # Aurora DSQL refuses these itself (22P02), or stores NaN: nothing is rounded.
    ("numeric(10,2)", "", None),
    ("numeric(10,2)", "12,345", None),
    ("numeric(10,2)", "abc", None),
    ("numeric(10,2)", "NaN", None),
    ("integer", "5.5", None),
])
def test_the_scale_rule_reads_a_number_sent_as_text(ddl_type, value, expected) -> None:
    assert value_fit_rule(value, _spec(ddl_type)) == expected


_TEXT_SOURCES = [
    (SourceType.MYSQL, [_MYSQL_ID, ("amount", 253, None, 80, 80, 0, True)]),   # VARCHAR
    (SourceType.MYSQL, [_MYSQL_ID, ("amount", 254, None, 80, 80, 0, True)]),   # CHAR
    (SourceType.MYSQL, [_MYSQL_ID, ("amount", 252, None, 80, 80, 0, True)]),   # TEXT
    (SourceType.POSTGRES, [_PG_ID, ("amount", 25, None, None, None, None, True)]),    # text
    (SourceType.POSTGRES, [_PG_ID, ("amount", 1043, None, 20, None, None, True)]),    # varchar
    (SourceType.POSTGRES, [_PG_ID, ("amount", 1042, None, 20, None, None, True)]),    # char
]


@pytest.mark.parametrize("source_type, description", _TEXT_SOURCES)
@pytest.mark.parametrize("ddl_type", ["numeric(10,2)", "numeric(18,6)"])
def test_full_load_refuses_text_the_numeric_column_would_round(
    source_type, description, ddl_type
) -> None:
    connection = _DescribedConnection(
        [{"id": 1, "amount": "12.30"}, {"id": 2, "amount": "12.34567891"}], description
    )
    postgres = source_type is SourceType.POSTGRES
    table = _table(ColumnDef(name="amount", mysql_type="varchar(20)"))
    stream = TableExporter(engine_factory=lambda _cfg: _FakeEngine(connection)).stream_converted_rows(
        _pg_source_config() if postgres else _source_config(),
        table.model_copy(update={"name": "t"}),
        target_specs={"amount": _spec(ddl_type)},
    )
    assert next(stream)["amount"] == "12.30"  # sent as it is: Aurora DSQL parses it
    with pytest.raises(ValueConversionError) as raised:
        next(stream)
    message = str(raised.value)
    assert "column 'amount'" in message and ddl_type in message and "is text" in message
    assert "12.34567891" not in message and "34567891" not in message


def test_a_text_column_into_text_or_an_integer_is_not_checked() -> None:
    from dsql_migrator.core.exporter import ValueFitGuard

    for source_type, description in _TEXT_SOURCES:
        guard = ValueFitGuard({"amount": _spec("integer")}, dialect_for(source_type), "t")
        guard.arm(description)
        assert not guard.armed, source_type


# --- Floating point into numeric and text -----------------------------------------------


@pytest.mark.parametrize("bits, text", [  # as PostgreSQL 16 prints the real of these bits
    (0x3DCCCCCD, "0.1"), (0x3F800001, "1.0000001"), (0x40490FDB, "3.1415927"),
    (0xC0490FDB, "-3.1415927"), (0x497423F8, "999999.5"), (0x47F12065, "123456.79"),
    (0x461C4000, "10000"), (0x3F800000, "1"), (0x00000000, "0"), (0x80000000, "-0"),
    (0x4996B438, "1.234567e+06"), (0x4B7FFFFF, "1.6777215e+07"), (0x4B189680, "1e+07"),
    (0x38D1B717, "0.0001"), (0x3727C5AC, "1e-05"), (0x58635FA9, "1e+15"), (0x7149F2CA, "1e+30"),
    # Powers of two, whose lower neighbour is nearer than the upper one.
    (0x4B800000, "1.6777216e+07"), (0x0C000000, "9.8607613e-32"), (0x5D800000, "1.1529215e+18"),
    (0x7F000000, "1.7014118e+38"), (0x7F7FFFFF, "3.4028235e+38"),
    (0x00800000, "1.1754944e-38"), (0x007FFFFF, "1.1754942e-38"),
    (0x00000001, "1e-45"), (0x00000002, "3e-45"), (0x00000003, "4e-45"),
])
def test_a_single_precision_number_is_spelled_as_postgresql_spells_it(bits, text) -> None:
    value = struct.unpack("<f", struct.pack("<I", bits))[0]
    assert float4_text(value) == text
    assert struct.pack("<f", float(text)) == struct.pack("<I", bits)


_F = 1234567.875  # what a FLOAT holds for 1234567.89: 1234567.9 is its shortest decimal


@pytest.mark.parametrize("source_type, text, number", [
    *[(name, "1.2345679e+06", Decimal("1234567.9"))
      for name in ("float", "FLOAT", "float unsigned", "float(10)")],
    # CDC reads a FLOAT(M,D) as a double.
    *[(name, _F, Decimal("1234567.875"))
      for name in ("float(10,2)", "FLOAT(10,2)", "float(10,2) unsigned",
                   "float(10,2) unsigned zerofill")],
])
def test_a_mysql_float_is_sent_as_the_number_or_as_its_shortest_decimal(
    source_type, text, number
) -> None:
    table = _table(ColumnDef(name="f", mysql_type=source_type))
    sent = {
        ddl_type: ValueConverter(table, target_types=_targets(f'"f" {ddl_type}'))
        for ddl_type in ("real", "double precision", "bigint", "text", "varchar(20)", "char(20)",
                         "numeric(12,2)", "numeric")
    }
    for ddl_type, converter in sent.items():
        expected = (number if ddl_type.startswith("numeric")
                    else text if ddl_type.startswith(("text", "varchar", "char")) else _F)
        value = _both_paths(converter, "f", _F)
        assert value == expected and type(value) is type(expected), ddl_type
        assert _both_paths(converter, "f", None) is None
    assert _both_paths(ValueConverter(table), "f", _F) == _F  # the type it converts to
    assert _both_paths(sent["numeric"], "f", 0.0) == 0


@pytest.mark.parametrize("ddl_type, expected", [
    ("double precision", 1234567.8901234567), ("text", 1234567.8901234567),
    ("numeric(30,10)", Decimal("1234567.8901234567")),
])
def test_a_mysql_double_is_sent_to_numeric_with_all_its_digits(ddl_type, expected) -> None:
    converter = ValueConverter(
        _table(ColumnDef(name="d", mysql_type="double")), target_types=_targets(f'"d" {ddl_type}')
    )
    assert _both_paths(converter, "d", 1234567.8901234567) == expected


@pytest.mark.parametrize("ddl_type", ["text", "varchar(20)", "char(20)"])
@pytest.mark.parametrize("source_type, sent", [
    ("float", "0"), ("double", 0.0), ("double unsigned", 0.0), ("float(10,2)", 0.0),
])
def test_a_negative_zero_is_loaded_into_text_as_cdc_writes_it(source_type, sent, ddl_type) -> None:
    # The events of a change have no -0, so CDC writes 0 and looks a deleted row up by it.
    converter = ValueConverter(
        _table(ColumnDef(name="f", mysql_type=source_type)), target_types=_targets(f'"f" {ddl_type}')
    )
    value = _both_paths(converter, "f", -0.0)
    assert repr(value) == repr(sent)  # 0.0 == -0.0


@pytest.mark.parametrize("source_type", ["real", "double precision", "float4", "float8"])
def test_postgresql_reads_a_negative_zero_for_text_as_zero(source_type) -> None:
    dialect = dialect_for(SourceType.POSTGRES)
    for column in (
        ColumnDef(name="f", mysql_type=source_type),
        ColumnDef(name="f", mysql_type="app.a_domain", base_type=source_type, type_kind="domain"),
    ):
        for target in ("text", "varchar(20)", "char(20)"):
            assert dialect.select_column_sql(column, target_type=target) == (
                'CAST("f" + CAST(0 AS real) AS text) AS "f"'
            )
        for target in (None, "numeric(10,2)", "double precision"):
            assert "CAST(0" not in dialect.select_column_sql(column, target_type=target)


@pytest.mark.parametrize("value, digits", [
    # A decimal halfway to the next double, which repr prints and PostgreSQL does not.
    (1e23, "9.999999999999999e+22"), (-1e23, "-9.999999999999999e+22"),
    (2e23, "1.9999999999999998e+23"), (2.0**54 + 4, "18014398509481988"),
    (1e22, "1e22"), (1e300, "1e300"), (9007199254740993.0, "9007199254740992"),
    (sys.float_info.max, "1.7976931348623157e308"), (5e-324, "5e-324"), (0.1, "0.1"),
])
def test_a_double_is_sent_to_numeric_with_the_digits_postgresql_prints(value, digits) -> None:
    # The CDC sink sends the same ones, and the CHECKSUM of a PostgreSQL source reads them.
    assert shortest_decimal(value) == Decimal(digits)
    assert float(shortest_decimal(value)) == value


def test_a_float_the_numeric_column_rounds_is_loaded_and_a_fraction_for_an_integer_is_not() -> None:
    from dsql_migrator.core.exporter import ValueFitGuard

    described = [_MYSQL_ID, ("f", 5, None, 23, 23, 31, True)]  # a DOUBLE expression
    table = _table(ColumnDef(name="f", mysql_type="float"))
    rounded = ValueFitGuard({"f": _spec("numeric(10,2)")}, dialect_for(SourceType.MYSQL), "t")
    rounded.arm(described)
    assert not rounded.armed
    whole = ValueFitGuard({"f": _spec("bigint")}, dialect_for(SourceType.MYSQL), "t")
    whole.arm(described)
    converter = ValueConverter(table, target_types=_targets('"f" bigint'))
    whole.check(converter.convert_row({"id": 1, "f": 16777216.0}))
    with pytest.raises(ValueConversionError, match="column 'f'.*floating point"):
        whole.check(converter.convert_row({"id": 2, "f": 0.5}))


# --- PostgreSQL columns whose value does not suit the applied type -----------------------


def _pg_converter(source_type: str, ddl_type: str, **facts) -> PostgresValueConverter:
    return PostgresValueConverter(
        _table(ColumnDef(name="c", mysql_type=source_type, **facts)),
        target_types=_targets(f'"c" {ddl_type}'),
    )


@pytest.mark.parametrize("source_type, ddl_type, value, expected", [
    # Aurora DSQL refuses a boolean for a number.
    *[("boolean", ddl_type, value, number)
      for ddl_type in ("smallint", "integer", "bigint", "numeric(5,2)", "real", "double precision")
      for value, number in ((True, 1), (False, 0))],
    ("boolean", "text", True, True),
    # The digits of a bit string are not a decimal number.
    ("bit(8)", "integer", "10101010", 170), ("bit(8)", "bigint", "00000001", 1),
    ("bit(1)", "smallint", "1", 1), ("bit varying(9)", "integer", "101", 5),
    ("bit(64)", "bigint", "1" * 64, 2**64 - 1),  # beyond a bigint: Aurora DSQL refuses it
    ("bit varying(9)", "integer", "", ""),
    ("bit(8)", "text", "10101010", "10101010"),
    # A numeric made from a real or double precision has 6 or 15 digits.
    ("real", "numeric(20,8)", 3.1415927, Decimal("3.1415927")),
    ("double precision", "numeric(30,10)", 1234567.8901234567, Decimal("1234567.8901234567")),
    ("double precision", "numeric", 1e-07, Decimal("1e-07")),
    # A real keeps the digits of its text, also where a double drops the decimal halfway to
    # the next one.
    *[(source, "numeric(60,10)", float(text), Decimal(text))
      for source in ("real", "float4")
      for text in ("5.3891247e+19", "7e+22", "1e+23", "-1.3143513e+20", "3.4028235e+38", "1e-45")],
    ("double precision", "numeric(60,10)", 1e23, Decimal("9.999999999999999e+22")),
    ("real", "numeric", float("-inf"), Decimal("-Infinity")),
    ("double precision", "numeric", float("inf"), Decimal("Infinity")),
    ("double precision", "bigint", 5.0, 5.0),
    ("numeric(10,2)", "numeric(12,4)", Decimal("1.50"), Decimal("1.50")),
])
def test_a_postgresql_value_is_sent_as_the_applied_type_takes_it(
    source_type, ddl_type, value, expected
) -> None:
    for converter in (
        _pg_converter(source_type, ddl_type),
        _pg_converter("app.a_domain", ddl_type, base_type=source_type, type_kind="domain"),
    ):
        sent = _both_paths(converter, "c", value)
        assert sent == expected and type(sent) is type(expected)
        assert _both_paths(converter, "c", None) is None


def test_a_postgresql_type_that_is_not_built_in_is_text_for_the_numeric_check() -> None:
    # citext: psycopg describes it by its own oid, which each database assigns.
    dialect = dialect_for(SourceType.POSTGRES)
    assert dialect.live_number_shape(("c", 47380, None, None, None, None, None)) == ("text", None)
    assert dialect.live_number_shape(("c", 16, None, 1, None, None, None)) is None
    connection = _DescribedConnection(
        [{"id": 1, "c": "12.30"}, {"id": 2, "c": "12.345"}],
        [_PG_ID, ("c", 47380, None, None, None, None, True)],
    )
    stream = TableExporter(engine_factory=lambda _cfg: _FakeEngine(connection)).stream_converted_rows(
        _pg_source_config(),
        _table(ColumnDef(name="c", mysql_type="citext")).model_copy(update={"name": "t"}),
        target_specs={"c": _spec("numeric(10,2)")},
    )
    assert next(stream)["c"] == "12.30"
    with pytest.raises(ValueConversionError, match="column 'c'.*is text"):
        next(stream)


def test_only_the_columns_with_a_changed_type_are_visited() -> None:
    columns = [ColumnDef(name=name, mysql_type="text") for name in "abc"]
    table = _table(*columns, ColumnDef(name="f", mysql_type="boolean"))
    converter = PostgresValueConverter(table, target_types=_targets('"a" text, "f" integer'))
    visited = []
    function = converter._functions["f"]
    converter._functions["f"] = lambda name, value: visited.append(name) or function(name, value)
    converter.convert_value = None  # type: ignore[assignment]
    names, values = ["a", "f", "b", "c"], ("x", True, "y", None)
    expected = [("a", "x"), ("f", 1), ("b", "y"), ("c", None)]
    assert list(converter.row_converter(names)(values).items()) == expected
    assert list(converter.convert_row(dict(zip(names, values))).items()) == expected
    assert visited == ["f", "f"]
