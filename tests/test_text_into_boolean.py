# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A text column changed to boolean in Schema Conversion: one reading of the text.

Aurora DSQL reads the text that the CDC sink and a PostgreSQL Full Load send it. A MySQL Full
Load refused 'true' and 'yes', which CDC then stored, and the CHECKSUM compared a stored true
with 'false'. ``fixtures/boolean_text_contract.tsv`` holds the one rule.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from dsql_migrator.core.converter import parse_target_value_specs
from dsql_migrator.core.exporter import ValueConversionError, ValueConverter, value_fit_rule
from dsql_migrator.core.exporter_postgres import PostgresValueConverter
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import _mysql_checksum_expr, _pg_checksum_expr

_CONTRACT = [
    tuple(line.split("\t"))
    for line in (Path(__file__).parent / "fixtures" / "boolean_text_contract.tsv")
    .read_text(encoding="utf-8").splitlines()
    if not line.startswith("#")
][1:]
_STORED = {"true": True, "false": False}
_MYSQL_TEXT = ["varchar(12)", "char(5)", "text", "enum('Y','N')"]


def _table(source_type: str) -> TableDef:
    return TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False),
                 ColumnDef(name="c", mysql_type=source_type, target_type="boolean")],
        primary_key=["id"],
    )


@pytest.mark.parametrize(("text", "stored"), _CONTRACT)
def test_a_mysql_full_load_reads_text_as_aurora_dsql_does(text: str, stored: str) -> None:
    converter = ValueConverter(_table("varchar(12)"), target_types={"c": "boolean"})
    row = converter.row_converter(["id", "c"])
    if stored in _STORED:
        assert converter.convert_value("c", text) is _STORED[stored]
        assert row([1, text]) == {"id": 1, "c": _STORED[stored]}
        return
    for convert in (lambda: converter.convert_value("c", text), lambda: row([1, text])):
        with pytest.raises(ValueConversionError) as raised:
            convert()
        assert "column 'c'" in str(raised.value) and "true, false" in str(raised.value)


@pytest.mark.parametrize(("text", "stored"), _CONTRACT)
def test_the_other_write_paths_leave_the_text_to_aurora_dsql(text: str, stored: str) -> None:
    converter = PostgresValueConverter(_table("text"), target_types={"c": "boolean"})
    assert converter.convert_value("c", text) == text
    # The CDC sink's value-fit guard, whose verdicts value_fit_contract.tsv pins to this one's.
    spec = parse_target_value_specs("CREATE TABLE t (c boolean)")["c"]
    assert value_fit_rule(text, spec) is None


@pytest.mark.parametrize("source_type", _MYSQL_TEXT)
def test_the_mysql_checksum_reads_text_as_aurora_dsql_does(source_type: str) -> None:
    column = _table(source_type).columns[1]
    source = _mysql_checksum_expr(column)
    assert _pg_checksum_expr(column, False).as_string(None) == '"c"::text'
    query = sqlite3.connect(":memory:")

    def rendered(text: "str | None") -> "str | None":
        return query.execute(f"SELECT {source} FROM (SELECT ? AS c)", (text,)).fetchone()[0]

    for text, stored in _CONTRACT:
        # A refused value is never stored, so it must not read as either boolean.
        assert rendered(text) == (stored if stored in _STORED else text), text
    assert rendered(None) is None


@pytest.mark.parametrize("source_type", ["tinyint(1)", "bit(1)", "int", "decimal(1,0)"])
def test_a_mysql_number_is_still_compared_with_zero(source_type: str) -> None:
    assert _mysql_checksum_expr(_table(source_type).columns[1]) == (
        "CASE WHEN `c` IS NULL THEN NULL WHEN `c` = 0 THEN 'false' ELSE 'true' END"
    )


@pytest.mark.parametrize("source_type", ["text", "character varying(5)", "character(5)"])
def test_the_postgres_checksum_reads_text_as_aurora_dsql_does(source_type: str) -> None:
    column = _table(source_type).columns[1]
    assert _pg_checksum_expr(column, True).as_string(None) == 'CAST("c" AS boolean)::text'
