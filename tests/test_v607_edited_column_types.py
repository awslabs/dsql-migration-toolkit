# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.607: the Query Converter reads a column by the type Schema Conversion changed it to.

Only a TINYINT(1) was: any other column kept its MySQL type, and what depends on the type (a
CAST's reading of a text, the note on a text read as a number, a bit-value or hexadecimal
literal) was written for a column Aurora DSQL does not have. ``CAST(coupon AS SIGNED)`` of a
``varchar`` changed to ``bigint`` was a pattern SUBSTRING of a bigint, and ``active = b'1'`` of a
``bit(1)`` changed to ``boolean`` was ``active = 1``: both Automatic, both refused (42883).
"""

from __future__ import annotations

from typing import Optional

import pytest

from dsql_migrator.core.converter import SchemaConverter, table_type_index
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.ui.query_playground import query_column_types

_MYSQL_TYPES = {
    "id": "bigint", "coupon": "varchar(32)", "active": "bit(1)", "uid": "binary(16)", "qty": "int",
    "big": "bigint unsigned", "code": "char(8)", "status": "enum('a','b')", "doc": "json", "note": "longtext",
    "created": "timestamp(3)", "placed": "datetime(6)", "f": "float", "paid": "tinyint(1)", "y": "year",
    "total": "decimal(12,2)", "photo": "blob", "at": "time(3)",
}
_TABLE = TableDef(
    name="shop.orders",
    columns=[ColumnDef(name=name, mysql_type=declared) for name, declared in _MYSQL_TYPES.items()],
    primary_key=["id"],
)
# What Schema Conversion gives each column when nothing is edited.
_DEFAULTS = {
    "id": "bigint", "coupon": "varchar(32)", "active": "smallint", "uid": "bytea", "qty": "integer",
    "big": "numeric(20,0)", "code": "char(8)", "status": "text", "doc": "json", "note": "text",
    "created": "timestamptz(3)", "placed": "timestamp", "f": "real", "paid": "boolean", "y": "smallint",
    "total": "numeric(12,2)", "photo": "bytea", "at": "time(3)",
}


def _edit(**changed: str) -> "dict[str, str]":
    columns = ", ".join(f'"{name}" {declared}' for name, declared in {**_DEFAULTS, **changed}.items())
    return {_TABLE.name: f'CREATE SCHEMA IF NOT EXISTS shop;\n\nCREATE TABLE shop.orders ({columns}, PRIMARY KEY ("id"));'}


def _types(edits: "Optional[dict[str, str]]") -> "dict[str, str]":
    ((_name, columns),) = query_column_types([_TABLE], edits)
    return dict(columns)


def _convert(sql: str, **changed: str) -> "tuple[Optional[str], list[str]]":
    result = QueryConverter(
        source_type=SourceType.MYSQL, column_types=query_column_types([_TABLE], _edit(**changed))
    ).convert(sql)
    return result.converted_sql, [w.code for w in result.warnings]


def test_a_column_the_edit_keeps_has_its_mysql_type() -> None:
    evaluated = query_column_types([_TABLE])
    assert evaluated == tuple(table_type_index([_TABLE]).values())
    assert query_column_types([_TABLE], _edit()) == evaluated
    # The script Schema Conversion itself writes for the table changes nothing either.
    script = SchemaConverter().convert_table(_TABLE).target_ddl
    assert query_column_types([_TABLE], {_TABLE.name: script}) == evaluated
    # Nor does a wider type of the same kind: an ENUM is still one, an INT UNSIGNED too.
    same = _types(_edit(status="varchar(20)", qty="bigint", note="varchar(65535)", total="numeric(20,4)"))
    assert same == _types(None)


@pytest.mark.parametrize(
    ("column", "target", "read_as"),
    [
        ("coupon", "bigint", "bigint"),
        ("coupon", "numeric(10,2)", "decimal(38,2)"),
        ("coupon", "date", "date"),
        ("coupon", "bytea", "blob"),
        ("qty", "text", "text"),
        ("qty", "boolean", "tinyint(1)"),
        ("qty", "double precision", "double precision"),
        ("active", "boolean", "tinyint(1)"),
        ("paid", "smallint", "smallint"),
        ("big", "bigint", "bigint unsigned"),  # an integer either way
        ("code", "varchar(8)", "varchar"),  # no longer padded with blanks
        ("total", "double precision", "double precision"),
        ("created", "timestamp", "datetime(3)"),  # no time zone, and the digits the data has
        ("placed", "timestamptz", "timestamp(6)"),
        ("status", "smallint", "smallint"),
        # No MySQL column type holds these: read as a column of unknown type.
        ("uid", "uuid", ""),
        ("coupon", "uuid", ""),
        ("note", "jsonb", ""),
        ("doc", "jsonb", ""),  # json_extract_path() takes a json only
        ("at", "interval", ""),
        ("coupon", "inet", ""),
        ("coupon", "mood", ""),
    ],
)
def test_a_column_changed_to_another_kind_is_read_as_that_kind(column: str, target: str, read_as: str) -> None:
    changed = _types(_edit(**{column: target}))
    assert changed == {**_types(None), column: read_as}


@pytest.mark.parametrize(
    ("changed", "sql", "expected"),
    [
        # A text changed to a number: no reading of its text, and no note.
        ({"coupon": "bigint"}, "SELECT CAST(coupon AS SIGNED) FROM orders", "SELECT CAST(coupon AS BIGINT) FROM orders"),
        ({"coupon": "bigint"}, "SELECT id FROM orders WHERE coupon = 5", "SELECT id FROM orders WHERE coupon = 5"),
        ({"coupon": "bigint"}, "SELECT SUM(coupon) FROM orders", "SELECT SUM(coupon) FROM orders"),
        ({"coupon": "bigint"}, "SELECT id FROM orders WHERE coupon = qty", "SELECT id FROM orders WHERE coupon = qty"),
        # A BIT changed to a boolean: TRUE / FALSE, or a comparison of its number.
        ({"active": "boolean"}, "SELECT id FROM orders WHERE active = b'1'",
         "SELECT id FROM orders WHERE CAST(active AS INT) = 1"),
        ({"active": "boolean"}, "SELECT id FROM orders WHERE active", "SELECT id FROM orders WHERE active"),
        ({"active": "boolean"}, "UPDATE orders SET active = b'0' WHERE id = 1",
         "UPDATE orders SET active = FALSE WHERE id = 1"),
        ({"active": "boolean"}, "INSERT INTO orders (id, active) VALUES (1, b'1')",
         "INSERT INTO orders (id, active) VALUES (1, TRUE)"),
        ({}, "SELECT doc->'$.a' FROM orders", "SELECT JSON_EXTRACT_PATH(doc, 'a') FROM orders"),
        ({"doc": "jsonb"}, "SELECT doc->'$.a' FROM orders", "SELECT JSON_EXTRACT_PATH(CAST(doc AS JSON), 'a') FROM orders"),
        # The digits of MySQL's DATETIME(6), whatever the time zone.
        ({"placed": "timestamptz"}, "SELECT CONCAT(placed, '') FROM orders",
         "SELECT TO_CHAR(placed, 'YYYY-MM-DD HH24:MI:SS.FF6') || '' FROM orders"),
    ],
)
def test_a_statement_is_written_for_the_type_aurora_dsql_has(
    changed: "dict[str, str]", sql: str, expected: str
) -> None:
    assert _convert(sql, **changed) == (expected, [])


@pytest.mark.parametrize(
    ("changed", "sql", "code"),
    [
        # No bytea is compared with, or stored in, a uuid.
        ({"uid": "uuid"}, "SELECT id FROM orders WHERE uid = 0x00112233445566778899AABBCCDDEEFF", "BIT_STRING"),
        ({"uid": "uuid"}, "INSERT INTO orders (id, uid) VALUES (1, 0x00112233445566778899AABBCCDDEEFF)", "BIT_STRING"),
        # A number changed to text is compared with one as any text is.
        ({"qty": "text"}, "SELECT id FROM orders WHERE qty = 5", "MYSQL_SEMANTICS"),
    ],
)
def test_a_statement_the_new_type_refuses_is_flagged(changed: "dict[str, str]", sql: str, code: str) -> None:
    converted, codes = _convert(sql, **changed)
    assert codes == [code] and "BYTEA" not in converted
