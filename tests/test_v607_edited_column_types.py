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
from dsql_migrator.core.query_converter import QueryConversionResult, QueryConverter
from dsql_migrator.ui.query_playground import query_column_types

_MYSQL_TYPES = {
    "id": "bigint", "coupon": "varchar(32)", "active": "bit(1)", "uid": "binary(16)", "qty": "int",
    "big": "bigint unsigned", "code": "char(8)", "status": "enum('a','b')", "doc": "json", "note": "longtext",
    "created": "timestamp(3)", "placed": "datetime(6)", "f": "float", "paid": "tinyint(1)", "y": "year",
    "total": "decimal(12,2)", "photo": "blob", "at": "time(3)", "dur": "time", "ref": "char(36)",
    "flag": "enum('0','1')", "opts": "set('1','2')", "kind": "enum('0','1')",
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
    "total": "numeric(12,2)", "photo": "bytea", "at": "time(3)", "dur": "time", "ref": "char(36)",
    "flag": "text", "opts": "text", "kind": "text",
}


def _edit(**changed: str) -> "dict[str, str]":
    columns = ", ".join(f'"{name}" {declared}' for name, declared in {**_DEFAULTS, **changed}.items())
    return {_TABLE.name: f'CREATE SCHEMA IF NOT EXISTS shop;\n\nCREATE TABLE shop.orders ({columns}, PRIMARY KEY ("id"));'}


def _types(edits: "Optional[dict[str, str]]") -> "dict[str, str]":
    ((_name, columns),) = query_column_types([_TABLE], edits)
    return dict(columns)


def _result(sql: str, **changed: str) -> QueryConversionResult:
    return QueryConverter(
        source_type=SourceType.MYSQL, column_types=query_column_types([_TABLE], _edit(**changed))
    ).convert(sql)


def _convert(sql: str, **changed: str) -> "tuple[Optional[str], list[str]]":
    result = _result(sql, **changed)
    return result.converted_sql, [w.code for w in result.warnings]


def _notes(sql: str, **changed: str) -> "list[str]":
    return [w.message for w in _result(sql, **changed).warnings]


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
        # An ENUM or a SET has a number of its own in MySQL, whatever its type is now.
        ("status", "smallint", "smallint enum"),
        ("status", "char(1)", "char enum"),
        ("flag", "boolean", "tinyint(1) enum"),
        ("opts", "numeric(3,1)", "decimal(38,1) set"),
        # A length of time is computed with as a time of day is, but its text can be longer than a day.
        ("at", "interval", "time(3) interval"),
        ("dur", "interval day to second", "time interval"),
        ("coupon", "interval", "time interval"),
        ("status", "interval", "time interval enum"),
        # No MySQL column type holds these: read as text only.
        ("ref", "uuid", "other"),
        ("uid", "uuid", "other uuid binary"),
        ("note", "jsonb", "other"),
        ("doc", "jsonb", "other"),  # json_extract_path() takes a json only
        ("coupon", "inet", "other"),
        ("coupon", "mood", "other"),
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
        # A TIME changed to an interval: added to a date, or text. Aurora DSQL casts no interval
        # to a timestamp (42846), and reads no '' as one (22007).
        ({"dur": "interval"}, "SELECT DATE_FORMAT(dur, '%H:%i') FROM orders",
         "SELECT TO_CHAR(CAST((CURRENT_DATE + dur) AS TIMESTAMP), 'HH24:MI') FROM orders"),
        ({"dur": "interval"}, "SELECT IFNULL(dur, '') FROM orders",
         "SELECT COALESCE(CAST(dur AS TEXT), '') FROM orders"),
        ({"dur": "interval"}, "SELECT IF(qty = 1, dur, '-') FROM orders",
         "SELECT CASE WHEN qty = 1 THEN CAST(dur AS TEXT) ELSE '-' END FROM orders"),
        ({"dur": "interval"}, "SELECT dur FROM orders UNION SELECT ''",
         "SELECT CAST(dur AS TEXT) AS dur FROM orders UNION SELECT ''"),
        # A type MySQL does not have is cast wherever MySQL reads text: doc || 'x' reads 'x' as a
        # jsonb (22P02), and there is no upper(uuid) (42883).
        ({"doc": "jsonb"}, "SELECT CONCAT(doc, 'x') FROM orders", "SELECT CAST(doc AS TEXT) || 'x' FROM orders"),
        ({"doc": "jsonb"}, "SELECT IFNULL(doc, '') FROM orders",
         "SELECT COALESCE(CAST(doc AS TEXT), '') FROM orders"),
        ({"doc": "jsonb"}, "SELECT LEFT(doc, 100) FROM orders", "SELECT LEFT(CAST(doc AS TEXT), 100) FROM orders"),
        ({"doc": "jsonb"}, "SELECT SUBSTRING(doc, 1, 100) FROM orders",
         "SELECT SUBSTRING(CAST(doc AS TEXT) FROM 1 FOR 100) FROM orders"),
        ({"doc": "jsonb"}, "SELECT MD5(doc), TRIM(doc), UPPER(doc), REPLACE(doc, 'a', 'b') FROM orders",
         "SELECT MD5(CAST(doc AS TEXT)), TRIM(CAST(doc AS TEXT)), UPPER(CAST(doc AS TEXT)), "
         "REPLACE(CAST(doc AS TEXT), 'a', 'b') FROM orders"),
        ({"doc": "jsonb"}, "SELECT LENGTH(doc) FROM orders", "SELECT OCTET_LENGTH(CAST(doc AS TEXT)) FROM orders"),
        ({"ref": "uuid"}, "SELECT CONCAT(d.top, '') FROM (SELECT MAX(ref) AS top FROM orders) d",
         "SELECT CAST(d.top AS TEXT) || '' FROM (SELECT MAX(CAST(ref AS TEXT)) AS top FROM orders) AS d"),
        # A jsonb and a json are two types to Aurora DSQL, which no COALESCE takes (42804).
        ({"doc": "jsonb"}, "SELECT IFNULL(doc, JSON_ARRAY()) FROM orders",
         "SELECT COALESCE(CAST(doc AS TEXT), CAST(JSON_BUILD_ARRAY() AS TEXT)) FROM orders"),
        ({"ref": "uuid"}, "SELECT UPPER(ref), LOWER(ref) FROM orders",
         "SELECT UPPER(CAST(ref AS TEXT)), LOWER(CAST(ref AS TEXT)) FROM orders"),
        ({"ref": "uuid"}, "SELECT IFNULL(ref, '') FROM orders", "SELECT COALESCE(CAST(ref AS TEXT), '') FROM orders"),
        ({"ref": "uuid"}, "SELECT ref FROM orders UNION SELECT coupon FROM orders",
         "SELECT CAST(ref AS TEXT) AS ref FROM orders UNION SELECT coupon FROM orders"),
        ({"ref": "uuid"}, "SELECT id FROM orders WHERE ref = 'a' ORDER BY ref",
         "SELECT id FROM orders WHERE ref = 'a' ORDER BY ref NULLS FIRST"),
        # Stored in its own column, a choice keeps the column's type: no text is stored in a
        # jsonb, a uuid or an interval (42804).
        ({"doc": "jsonb"}, "UPDATE orders SET doc = IFNULL(doc, '{}')", "UPDATE orders SET doc = COALESCE(doc, '{}')"),
        ({"doc": "jsonb"}, "INSERT INTO orders (id, doc) SELECT id + 1, IFNULL(doc, '{}') FROM orders",
         "INSERT INTO orders (id, doc) SELECT id + 1, COALESCE(doc, '{}') FROM orders"),
        ({"dur": "interval"}, "UPDATE orders SET dur = IFNULL(dur, '00:00:00')",
         "UPDATE orders SET dur = COALESCE(dur, '00:00:00')"),
        ({}, "UPDATE orders SET doc = IFNULL(doc, '{}')", "UPDATE orders SET doc = COALESCE(doc, '{}')"),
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
        # A number changed to text is compared with one as any text is.
        ({"qty": "text"}, "SELECT id FROM orders WHERE qty = 5", "MYSQL_SEMANTICS"),
    ],
)
def test_a_statement_the_new_type_refuses_is_flagged(changed: "dict[str, str]", sql: str, code: str) -> None:
    converted, codes = _convert(sql, **changed)
    assert codes == [code] and "BYTEA" not in converted


_AS_A_NUMBER = [
    "SELECT id FROM orders WHERE flag = 1",
    "SELECT id FROM orders WHERE 1 = flag",
    "SELECT id FROM orders WHERE flag <> 0",
    "SELECT id FROM orders WHERE flag = TRUE",
    "SELECT id FROM orders WHERE flag IN (1, 2)",
    "SELECT id FROM orders WHERE flag IN (SELECT qty FROM orders)",
    "SELECT id FROM orders WHERE flag BETWEEN 1 AND 2",
    "SELECT id FROM orders WHERE flag = qty",
    "SELECT CASE flag WHEN 1 THEN 'a' END FROM orders",
    "SELECT SUM(flag) FROM orders",
    "SELECT AVG(flag) FROM orders",
    "SELECT ROUND(flag) FROM orders",
    "SELECT CAST(flag AS UNSIGNED) FROM orders",
    "SELECT CAST(flag AS SIGNED) FROM orders",
    "SELECT id FROM orders ORDER BY flag + 0",
    "SELECT flag & 2 FROM orders",
    "SELECT d.flag * 2 FROM (SELECT flag FROM orders) d",
    "UPDATE orders SET qty = flag",
    "INSERT INTO orders (id, qty) SELECT id + 9, flag FROM orders",
    "SELECT id FROM orders WHERE qty IN (SELECT flag FROM orders)",
    "SELECT id FROM orders WHERE qty = ANY (SELECT flag FROM orders)",
    "SELECT BIT_OR(flag) FROM orders",
]


@pytest.mark.parametrize("target", ["boolean", "smallint", "numeric(3,1)"])
@pytest.mark.parametrize("sql", _AS_A_NUMBER)
def test_an_enum_changed_to_a_number_is_still_flagged_where_mysql_reads_its_position(target: str, sql: str) -> None:
    # MySQL's flag = 1 is the first value, '0'. Aurora DSQL's is the '1' rows: the opposite set.
    (note,) = _notes(sql, flag=target)
    assert "position in the list" in note and "flag" in note
    assert "changed" in note and "as text" not in note.split("Compare")[0] and "CAST(" not in note
    # As text, the statement fails: what the note says of a column the edit keeps.
    assert not any("changed" in kept for kept in _notes(sql))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM orders WHERE flag",
        "SELECT id FROM orders WHERE NOT flag",
        "SELECT id FROM orders WHERE flag IS TRUE",
        "SELECT id FROM orders WHERE flag AND qty = 1",
        "SELECT IF(flag, 'on', 'off') FROM orders",
    ],
)
@pytest.mark.parametrize("target", ["boolean", "smallint"])
def test_an_enum_changed_to_a_number_is_still_flagged_as_a_condition(target: str, sql: str) -> None:
    # MySQL's is true for every value in the list, '0' too.
    (note,) = _notes(sql, flag=target)
    assert note.startswith("flag (an ENUM") and "flag IS NOT NULL" in note
    assert "42804" not in note and "changed" in note


def test_a_set_changed_to_a_number_is_still_flagged() -> None:
    assert "sum of a SET's member bits" in _notes("SELECT id FROM orders WHERE opts & 2 = 2", opts="smallint")[0]
    (note,) = _notes("SELECT id FROM orders WHERE opts", opts="smallint")
    assert note.startswith("opts (a SET") and "<> ''" not in note


@pytest.mark.parametrize("target", ["boolean", "smallint", "text"])
@pytest.mark.parametrize(
    ("sql", "value"),
    [
        ("UPDATE orders SET flag = 1", "1"),
        ("UPDATE orders SET flag = TRUE", "TRUE"),
        ("INSERT INTO orders (id, flag) VALUES (1, 1)", "1"),
        ("INSERT INTO orders (id, flag) SELECT id, qty FROM orders", "qty"),
    ],
)
def test_a_number_stored_in_an_enum_is_flagged(target: str, sql: str, value: str) -> None:
    # MySQL's 1 stores the first value, '0'. Aurora DSQL's stores 1, or TRUE.
    (note,) = _notes(sql, flag=target)
    assert note.startswith(f"{value} is a number") and "first value" in note


@pytest.mark.parametrize("target", ["boolean", "smallint"])
@pytest.mark.parametrize(
    "sql",
    [
        # By its value, in MySQL and on Aurora DSQL.
        "SELECT id FROM orders WHERE flag = '1'",
        "SELECT id FROM orders WHERE flag IN ('0', '1')",
        "SELECT CASE flag WHEN '1' THEN 'on' ELSE 'off' END FROM orders",
        "SELECT flag, COUNT(flag), MAX(flag), IFNULL(flag, 0) FROM orders GROUP BY flag",
        "UPDATE orders SET flag = '1' WHERE flag IS NULL",
        "INSERT INTO orders (id, flag) VALUES (1, '1')",
        "INSERT INTO orders (id, flag) SELECT id + 1, flag FROM orders",
    ],
)
def test_an_enum_changed_to_a_number_read_by_its_value_is_automatic(target: str, sql: str) -> None:
    assert _notes(sql, flag=target) == []


def test_two_enums_changed_alike_are_compared_by_their_values() -> None:
    changed = {"flag": "smallint", "kind": "smallint"}
    assert _notes("SELECT id FROM orders WHERE flag = kind", **changed) == []
    assert _notes("UPDATE orders SET flag = kind", **changed) == []


def test_the_text_of_bytes_changed_to_a_uuid_is_flagged() -> None:
    # MySQL's LENGTH(uid) is 16, and MD5(uid) is over the bytes.
    for sql in ("SELECT LENGTH(uid) FROM orders", "SELECT MD5(uid) FROM orders", "SELECT CONCAT(uid, 'x') FROM orders"):
        (note,) = _notes(sql, uid="uuid")
        assert "uid" in note and "bytes" in note
    assert _notes("SELECT uid FROM orders WHERE uid = '00112233-4455-6677-8899-aabbccddeeff'", uid="uuid") == []
    assert _notes("SELECT LENGTH(ref) FROM orders", ref="uuid") == []


@pytest.mark.parametrize("declared", ["uuid", "jsonb"])
@pytest.mark.parametrize("call, written", [
    ("MAX(ref)", "MAX(CAST(ref AS TEXT))"),
    ("MIN(DISTINCT ref)", "MIN(DISTINCT CAST(ref AS TEXT))"),
    ("MAX(ref) OVER (PARTITION BY id)", "MAX(CAST(ref AS TEXT)) OVER (PARTITION BY id)"),
])
def test_min_and_max_of_a_uuid_or_jsonb_column_read_its_text(declared, call, written):
    # Aurora DSQL has neither function for these types (42883, live 2026-12-28).
    result = _result(f"SELECT {call} FROM orders", ref=declared)
    assert result.converted_sql == f"SELECT {written} FROM orders"
    assert not result.warnings


@pytest.mark.parametrize("sql", [
    "SELECT doc FROM orders ORDER BY doc", "SELECT doc, COUNT(*) FROM orders GROUP BY doc",
    "SELECT DISTINCT doc FROM orders", "SELECT id FROM orders WHERE doc = '{}'",
    "SELECT MAX(doc) FROM orders", "SELECT COUNT(DISTINCT doc) FROM orders",
])
def test_a_json_column_that_is_compared_is_flagged(sql):
    # A json value has no comparison on Aurora DSQL; jsonb, uuid and text have one.
    assert any("no comparison of json values" in w.message for w in _result(sql).warnings)
    if "MAX" not in sql:
        assert not any("json values" in w.message for w in _result(sql, doc="jsonb").warnings)


@pytest.mark.parametrize("sql", [
    "UPDATE orders SET doc = '{}' WHERE id = 1", "SELECT doc FROM orders WHERE doc IS NULL",
    "SELECT doc->>'$.a' FROM orders ORDER BY doc->>'$.a'", "SELECT COUNT(doc) FROM orders",
])
def test_a_json_column_that_is_not_compared_is_not_flagged(sql):
    assert not any("no comparison of json values" in w.message for w in _result(sql).warnings)


_UUID = "'00112233-4455-6677-8899-aabbccddeeff'"
_HEX = "0x00112233445566778899AABBCCDDEEFF"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT BIN_TO_UUID(uid) FROM orders", "SELECT CAST(uid AS TEXT) FROM orders"),
        ("SELECT BIN_TO_UUID(uid, 0) FROM orders", "SELECT CAST(uid AS TEXT) FROM orders"),
        # MySQL compares the UUID without case, and Aurora DSQL's text of one is lower case.
        ("SELECT id FROM orders WHERE BIN_TO_UUID(uid) = '00112233-4455-6677-8899-AABBCCDDEEFF'",
         f"SELECT id FROM orders WHERE CAST(uid AS TEXT) = {_UUID}"),
        (f"SELECT id FROM orders WHERE uid = UUID_TO_BIN({_UUID})",
         f"SELECT id FROM orders WHERE uid = CAST({_UUID} AS UUID)"),
        ("SELECT id FROM orders WHERE uid IN (UUID_TO_BIN(?), UUID_TO_BIN(ref))",
         "SELECT id FROM orders WHERE uid IN (CAST(? AS UUID), CAST(ref AS UUID))"),
        ("INSERT INTO orders (id, uid) VALUES (1, UUID_TO_BIN(UUID()))",
         "INSERT INTO orders (id, uid) VALUES (1, GEN_RANDOM_UUID())"),
        (f"SELECT id FROM orders WHERE uid = {_HEX}", f"SELECT id FROM orders WHERE uid = CAST({_UUID} AS UUID)"),
        (f"SELECT CASE uid WHEN {_HEX} THEN 1 ELSE 0 END FROM orders",
         f"SELECT CASE uid WHEN CAST({_UUID} AS UUID) THEN 1 ELSE 0 END FROM orders"),
        (f"INSERT INTO orders (id, uid) VALUES (1, {_HEX})",
         f"INSERT INTO orders (id, uid) VALUES (1, CAST({_UUID} AS UUID))"),
        (f"UPDATE orders SET uid = _binary {_HEX} WHERE id = 1",
         f"UPDATE orders SET uid = CAST({_UUID} AS UUID) WHERE id = 1"),
        (f"SELECT id FROM orders WHERE (uid, id) = ({_HEX}, 1)",
         f"SELECT id FROM orders WHERE (uid, id) = (CAST({_UUID} AS UUID), 1)"),
        (f"SELECT id FROM orders WHERE (id, uid) IN ((1, {_HEX}), (2, UUID_TO_BIN(?)))",
         f"SELECT id FROM orders WHERE (id, uid) IN ((1, CAST({_UUID} AS UUID)), (2, CAST(? AS UUID)))"),
        (f"SELECT id FROM orders WHERE COALESCE(uid, {_HEX}) = {_HEX}",
         f"SELECT id FROM orders WHERE COALESCE(uid, CAST({_UUID} AS UUID)) = CAST({_UUID} AS UUID)"),
        (f"SELECT IFNULL(uid, _binary {_HEX}) FROM orders",
         f"SELECT COALESCE(uid, CAST({_UUID} AS UUID)) FROM orders"),
        (f"SELECT NULLIF(uid, {_HEX}) FROM orders", f"SELECT NULLIF(uid, CAST({_UUID} AS UUID)) FROM orders"),
        ("SELECT BIN_TO_UUID(MIN(uid)) FROM orders", "SELECT CAST(MIN(CAST(uid AS TEXT)) AS TEXT) FROM orders"),
    ],
)
def test_the_bytes_of_a_column_changed_to_uuid_are_written_as_the_uuid(sql: str, expected: str) -> None:
    assert _convert(sql, uid="uuid") == (expected, [])


@pytest.mark.parametrize(
    ("sql", "named", "swapped"),
    [
        ("SELECT HEX(uid) FROM orders", "HEX(uid)", False),
        ("SELECT id FROM orders WHERE uid = UNHEX(?)", "UNHEX(?)", False),
        ("SELECT id FROM orders WHERE uid = 0x0011", "x'0011'", False),
        ("SELECT BIN_TO_UUID(uid, 1) FROM orders", "BIN_TO_UUID(uid, 1)", True),
        ("INSERT INTO orders (id, uid) VALUES (1, UUID_TO_BIN(?, TRUE))", "UUID_TO_BIN(?, TRUE)", True),
    ],
)
def test_other_forms_of_its_bytes_are_manual_and_name_the_text_of_a_uuid(sql: str, named: str, swapped: bool) -> None:
    (note,) = [n for n in _notes(sql, uid="uuid") if "36 characters with hyphens" in n]
    assert note.startswith(f"{named}: Schema Conversion changed this column of bytes to uuid")
    assert ("swaps the parts of the UUID's time" in note) is swapped


@pytest.mark.parametrize("sql", [
    f"SELECT id FROM orders GROUP BY id HAVING MAX(uid) = {_HEX}",
    f"SELECT IF(id = 1, uid, {_HEX}) FROM orders",
])
def test_the_note_of_a_literal_left_beside_a_column_changed_to_uuid_names_the_uuid(sql: str) -> None:
    # Aurora DSQL refuses the bytea string that the note names for other columns there.
    (note,) = [n for n in _notes(sql, uid="uuid") if "bytea string" in n]
    assert note.endswith(f" Beside a column that Schema Conversion changed to uuid, write {_UUID} instead.")
    assert not any("changed to uuid" in n for n in _notes(sql))
    assert not any("changed to uuid" in n for n in _notes(sql.replace(_HEX, "0x0011"), uid="uuid"))
    assert not any("changed to uuid" in n for n in _notes(f"SELECT {_HEX} FROM orders", uid="uuid"))


def test_a_column_of_bytes_that_stays_one_is_written_as_before() -> None:
    assert _convert(f"SELECT id FROM orders WHERE uid = {_HEX}") == (
        "SELECT id FROM orders WHERE uid = CAST('\\x00112233445566778899AABBCCDDEEFF' AS BYTEA)", [])
    for sql in ("SELECT BIN_TO_UUID(uid) FROM orders", "SELECT HEX(uid) FROM orders"):
        assert _convert(sql)[1] == ["UNTRANSLATED_CALL"]
