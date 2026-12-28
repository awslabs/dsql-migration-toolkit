# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Full Load into a target type the operator changed in Schema Conversion.

* A MySQL ``BIT(1)`` flag, or a PostgreSQL ``smallint`` / ``integer`` one, changed to
  ``boolean``: psycopg binds the 0/1 as ``smallint``, which Aurora DSQL refuses for a boolean
  column (42804), so no row loaded.
* A text column changed to ``numeric(p,s)``: the text is sent untyped, so Aurora DSQL parses it
  and rounds the digits beyond the scale without an error. A number is refused there.

Nothing here connects anywhere.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from dsql_migrator.core.converter import parse_target_column_types, parse_target_value_specs
from dsql_migrator.core.exporter import (
    TableExporter,
    ValueConversionError,
    ValueConverter,
    value_fit_rule,
)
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
