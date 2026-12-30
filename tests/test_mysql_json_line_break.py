# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A MySQL 5.7 JSON document with a line break inside a string.

MySQL 5.7 prints a binary value as base64 text with a raw line break after every 76 characters,
which is no valid JSON: Aurora DSQL refused the row for json and jsonb, and a text column held
an invalid document. MySQL 8 and CDC write \\n there.
"""

from __future__ import annotations

import base64
import json

import pytest

from dsql_migrator.core.exporter_mysql import ValueConverter, json_text
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import _mysql_checksum_expr

_BASE64 = base64.encodebytes(bytes(range(90))).decode().rstrip("\n")
_PRINTED = '{"b": "base64:type252:' + _BASE64 + '", "t": "a\\nb"}'


def _table(source: str, target: str) -> TableDef:
    return TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False),
                 ColumnDef(name="c", mysql_type=source, target_type=target)],
        primary_key=["id"],
    )


def _converted(source: str, target: str, value: object) -> object:
    converter = ValueConverter(_table(source, target), target_types={"c": target})
    one = converter.convert_value("c", value)
    assert converter.row_converter(["id", "c"])([1, value]) == {"id": 1, "c": one}
    assert converter.convert_row({"id": 1, "c": value}) == {"id": 1, "c": one}
    return one


@pytest.mark.parametrize("target", ["json", "jsonb", "text", "varchar(400)", "character(400)"])
def test_full_load_writes_the_line_break_as_json_does(target: str) -> None:
    with pytest.raises(json.JSONDecodeError):
        json.loads(_PRINTED)
    stored = _converted("json", target, _PRINTED)
    assert stored == _PRINTED.replace("\n", "\\n")
    assert json.loads(str(stored)) == {"b": "base64:type252:" + _BASE64, "t": "a\nb"}


@pytest.mark.parametrize("value", [None, '{"a": 1}', '"a\\nb"', "null"])
def test_any_other_document_is_unchanged(value: object) -> None:
    assert _converted("json", "jsonb", value) == value
    assert json_text(value) is value


@pytest.mark.parametrize("target", ["text", "varchar(400)"])
def test_the_line_break_of_a_text_column_is_kept(target: str) -> None:
    assert _converted("text", target, "a\nb") == "a\nb"


@pytest.mark.parametrize("target", ["jsonb", "text", "varchar(400)"])
def test_the_checksum_reads_the_document_as_full_load_writes_it(target: str) -> None:
    # CHAR(92): a '\\n' in the statement would depend on the source's sql_mode.
    assert _mysql_checksum_expr(_table("json", target).columns[1]) == (
        "REPLACE(CAST(`c` AS CHAR), CHAR(10 USING utf8mb4), "
        "CONCAT(CHAR(92 USING utf8mb4), 'n'))"
    )


def test_the_checksum_of_a_text_column_is_unchanged() -> None:
    assert _mysql_checksum_expr(_table("text", "text").columns[1]) == "CAST(`c` AS CHAR)"
