# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.609: MySQL statements graded Automatic that fail, or give another value, on Aurora DSQL.

* A column beside an aggregate in a query with no GROUP BY is reported (42803).
* ``CAST(x AS DECIMAL)`` is MySQL's DECIMAL(10,0): it rounds to a whole number.
* The text of a TIME column changed to ``interval`` keeps the hours past 24, and its sign.
* LEFT, RIGHT, REPLACE ... of a BLOB or BINARY value are reported (42883).
* The MIN or MAX of bytes, and bytes read as a number, are reported (42883, 42846).
* A SELECT alias in an ORDER BY expression (``ORDER BY n IS NULL``) is written as its value.
* A date or a time read as a number (``created > 20240101``, ``NOW() + 0``) is reported.
* GROUP_CONCAT of bytes gives their text, as CONCAT does, not their hex."""

from __future__ import annotations

import pytest

from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef, ViewDef
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.ui.query_playground import query_column_types
from tests.test_g25_docs import LANGS, _has
from tests.test_v595_manual_query_converter import _section_91


def _table(table: str, **columns: str) -> TableDef:
    return TableDef(
        name=f"shop.{table}",
        columns=[ColumnDef(name=column, mysql_type=declared) for column, declared in columns.items()],
        primary_key=["id"],
    )


_TABLES = [
    _table("users", id="bigint", name="varchar(100)", points="int"),
    _table("orders", id="bigint", user_id="bigint", qty="int", total="decimal(12,2)", wide="decimal(20,4)",
           whole="decimal(18,0)", rate="double", coupon="varchar(32)", paid="tinyint(1)", photo="blob",
           uid="binary(16)", at="time(3)", dur="time", doc="json", created="datetime", day="date"),
]
_INTERVALS = {
    "shop.orders": "CREATE TABLE shop.orders (id bigint, user_id bigint, qty integer, total numeric(12,2), "
    "wide numeric(20,4), whole numeric(18,0), rate double precision, coupon varchar(32), paid boolean, photo bytea, "
    "uid bytea, at interval, dur interval, doc json, PRIMARY KEY (id))"
}


def _mysql(sql: str, *, typed: bool = True, edits: "dict[str, str] | None" = None) -> "tuple[str, list[str]]":
    types = {"column_types": query_column_types(_TABLES, edits)} if typed else {}
    result = QueryConverter(source_type=SourceType.MYSQL, **types).convert(sql)
    assert {w.code for w in result.warnings} <= {"MYSQL_SEMANTICS"}, result.warnings
    return result.converted_sql, [w.message for w in result.warnings]


def _mysql_notes(sql: str) -> "list[str]":
    """The notes of any code."""
    types = query_column_types(_TABLES, None)
    return [w.message for w in QueryConverter(source_type=SourceType.MYSQL, column_types=types).convert(sql).warnings]


# ---------------------------------------------------------------------------
# An aggregate and no GROUP BY
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("typed", [True, False])
@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT id, COUNT(*) FROM orders WHERE id = 5", "id"),
        ("SELECT COUNT(*) FROM orders ORDER BY id", "id"),
        ("SELECT qty FROM orders HAVING COUNT(*) > 0", "qty"),
        ("SELECT id FROM orders ORDER BY COUNT(*)", "id"),
        ("SELECT MAX(o.id), UPPER(u.name) FROM orders o JOIN users u ON u.id = o.user_id", "u.name"),
        ("SELECT IF(COUNT(*) > 0, qty, 0) FROM orders", "qty"),
        ("SELECT o.*, COUNT(*) FROM orders o", "o.*"),
        ("SELECT *, COUNT(*) FROM orders", "orders.*"),
        # A window function's own columns are read after the aggregate.
        ("SELECT COUNT(*), ROW_NUMBER() OVER (ORDER BY id) FROM orders", "id"),
        ("SELECT x.n FROM (SELECT id, COUNT(*) AS n FROM orders) x", "id"),
        ("INSERT INTO users (id, points) SELECT id, COUNT(*) FROM orders", "id"),
        ("SELECT COUNT(*), RANK() OVER w FROM orders WINDOW w AS (ORDER BY id)", "id"),
        # The aggregate is the enclosing query's, whose column it reads.
        ("SELECT o.id, (SELECT MAX(o.total) FROM users) FROM orders o", "o.id"),
    ],
)
def test_a_column_beside_an_aggregate_with_no_group_by_is_reported(sql: str, named: str, typed: bool) -> None:
    (note,) = _mysql(sql, typed=typed)[1]
    assert note.startswith(f"{named} is read outside an aggregate") and "no GROUP BY" in note and "42803" in note
    assert ("ANY_VALUE() of each column" if named.endswith("*") else f"ANY_VALUE({named})") in note


@pytest.mark.parametrize("column", ["qty", "doc", "paid", "photo"])
def test_the_note_advises_a_function_that_takes_a_column_of_any_type(column: str) -> None:
    # Aurora DSQL has no max() of json, boolean or bytea (42883).
    (note,) = _mysql(f"SELECT {column}, COUNT(*) FROM orders")[1]
    assert f"ANY_VALUE({column})" in note and "MAX(" not in note
    advised = f"SELECT ANY_VALUE({column}), COUNT(*) FROM orders"
    assert _mysql(advised) == (advised, [])


@pytest.mark.parametrize("typed", [True, False])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, COUNT(*) OVER () FROM orders",
        "SELECT SUM(SUM(qty)) OVER () FROM orders",
        "SELECT COUNT(*), COUNT(*) OVER () FROM orders",
        "SELECT MAX(qty), 1, 'a', NULL, NOW() FROM orders",
        "SELECT utc_date, utc_time, utc_timestamp, COUNT(*) FROM orders",
        "SELECT user_id, COUNT(*), RANK() OVER w FROM orders GROUP BY user_id WINDOW w AS (ORDER BY user_id)",
        "SELECT COUNT(*), ANY_VALUE(qty), GROUP_CONCAT(coupon ORDER BY id) FROM orders",
        "SELECT MAX(qty) AS qty FROM orders ORDER BY qty",
        "SELECT COUNT(*) AS n FROM orders HAVING n > 1 ORDER BY n",
        "SELECT id, (SELECT COUNT(*) FROM users) FROM orders",
        "SELECT o.id, (SELECT COUNT(*) + o.qty FROM users u WHERE u.id = o.user_id) FROM orders o",
        "SELECT o.id, (SELECT COUNT(*) + qty FROM users u WHERE u.id = o.user_id) FROM orders o",
        "SELECT id FROM orders WHERE qty = (SELECT MAX(qty) FROM orders)",
        "SELECT id FROM orders HAVING id > 5",
        # A window's COUNT(*) reads no table of a grouped query either.
        "SELECT o.id, COUNT(*) OVER () FROM orders o JOIN users u ON u.id = o.user_id GROUP BY o.id",
    ],
)
def test_a_query_aurora_dsql_runs_is_not_reported(sql: str, typed: bool) -> None:
    assert _mysql(sql, typed=typed)[1] == []


def test_a_subquerys_bare_name_of_unknown_table_is_not_guessed_at() -> None:
    sql = "SELECT o.id, (SELECT COUNT(*) + points FROM users u WHERE u.id = o.user_id) FROM orders o"
    assert _mysql(sql, typed=False)[1] == []
    assert "points is read" in _mysql(sql)[1][0]


def test_a_view_with_an_aggregate_beside_a_column_is_reported() -> None:
    view = ViewDef(name="shop.v", definition="select `o`.`id` AS `id`,count(0) AS `n` from `shop`.`orders` `o` where (`o`.`id` = 5)")
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    assert any("no GROUP BY" in warning.message for warning in converted.warnings)


# ---------------------------------------------------------------------------
# A SELECT alias in an ORDER BY expression
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("typed", [True, False])
@pytest.mark.parametrize(
    ("sql", "ordered"),
    [
        ("SELECT id, name AS n FROM users ORDER BY n IS NULL, n", "name IS NULL NULLS FIRST, n NULLS FIRST"),
        ("SELECT id, name AS n FROM users ORDER BY N IS NULL", "name IS NULL NULLS FIRST"),
        ("SELECT user_id, COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY -n", "-COUNT(*) NULLS FIRST"),
        ("SELECT id, qty + user_id AS s FROM orders ORDER BY s * 2", "(qty + user_id) * 2 NULLS FIRST"),
        ("SELECT COUNT(*) AS n FROM orders ORDER BY n + 1", "COUNT(*) + 1 NULLS FIRST"),
        # Alone, both engines read the alias.
        ("SELECT id, name AS n FROM users ORDER BY n DESC", "n DESC NULLS LAST"),
        # MySQL reads a table's own column first in an expression.
        ("SELECT id, ABS(qty) AS qty FROM orders ORDER BY qty + 0", "qty + 0 NULLS FIRST"),
        ("SELECT id AS k FROM orders ORDER BY (SELECT MAX(id) FROM users)", "(SELECT MAX(id) FROM users) NULLS FIRST"),
    ],
)
def test_an_alias_in_an_order_by_expression_is_written_as_its_value(sql: str, ordered: str, typed: bool) -> None:
    # Aurora DSQL reads one only alone.
    converted, notes = _mysql(sql, typed=typed)
    assert converted == sql.partition(" ORDER BY ")[0] + f" ORDER BY {ordered}" and notes == []


def test_the_value_is_computed_as_in_the_select_list() -> None:
    converted, notes = _mysql("SELECT user_id, COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY n / 2 DESC")
    assert "ORDER BY DIV(CAST(COUNT(*) AS DECIMAL)" in converted and notes == []


def test_a_tables_column_in_the_order_by_of_one_row_is_reported() -> None:
    (note,) = _mysql("SELECT COUNT(*) AS id FROM orders ORDER BY id + 1")[1]
    assert note.startswith("id is read outside an aggregate")


def test_a_view_that_sorts_by_an_expression_of_an_alias_is_written_with_its_value() -> None:
    view = ViewDef(name="shop.v", definition=(
        "select count(0) AS `qty` from `shop`.`orders` `o` group by `o`.`user_id` order by (`qty` is null),`qty`"
    ))
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    # MySQL stores the table's own column as `o`.`qty`.
    assert "COUNT(0) IS NULL" in converted.target_ddl and '"qty" IS NULL' not in converted.target_ddl


# ---------------------------------------------------------------------------
# CAST(x AS DECIMAL)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["total", "rate", "12.5", "'12.5'", "SUM(total)", "?"])
def test_a_bare_decimal_cast_rounds_to_a_whole_number(value: str) -> None:
    assert _mysql(f"SELECT CAST({value} AS DECIMAL) FROM orders") == (
        f"SELECT CAST({value} AS DECIMAL(10, 0)) FROM orders", []
    )


def test_the_number_a_text_starts_with_is_rounded_too() -> None:
    converted, notes = _mysql("SELECT CONVERT(coupon, DECIMAL) FROM orders")
    assert "SUBSTRING(coupon" in converted and converted.endswith("END AS DECIMAL(10, 0)) FROM orders") and not notes
    assert _mysql("SELECT CAST(coupon AS DECIMAL) FROM orders", typed=False)[0] == (
        "SELECT CAST(coupon AS DECIMAL(10, 0)) FROM orders"
    )


@pytest.mark.parametrize("value", ["qty", "id", "whole", "12", "'12'", "COUNT(*)", "SUM(qty)", "qty * 2"])
def test_a_whole_number_is_left_as_written(value: str) -> None:
    # The same with and without the (10,0).
    assert _mysql(f"SELECT CAST({value} AS DECIMAL) FROM orders") == (f"SELECT CAST({value} AS DECIMAL) FROM orders", [])


def test_a_cast_with_its_own_precision_is_left_as_written() -> None:
    assert _mysql("SELECT CAST(total AS DECIMAL(12, 2)) FROM orders") == (
        "SELECT CAST(total AS DECIMAL(12, 2)) FROM orders", []
    )
    assert _mysql("SELECT CAST(paid AS DECIMAL) FROM orders")[0] == "SELECT CAST(CAST(paid AS INT) AS DECIMAL) FROM orders"


def test_a_column_of_more_than_ten_whole_digits_is_reported() -> None:
    # MySQL gives 9999999999 for a longer value; Aurora DSQL refuses it (22003).
    converted, (note,) = _mysql("SELECT CAST(wide AS DECIMAL) FROM orders")
    assert converted == "SELECT CAST(wide AS DECIMAL(10, 0)) FROM orders"
    assert note.startswith("CAST(... AS DECIMAL) is DECIMAL(10,0)") and "wide can hold more than 10 digits" in note
    assert "9999999999" in note and "22003" in note and "CAST(wide AS DECIMAL(38,0))" in note
    # A computed column's own digits are not known.
    assert _mysql("SELECT CAST(x.part AS DECIMAL) FROM (SELECT total / 3 AS part FROM orders) x")[1] == []


@pytest.mark.parametrize(
    "value",
    [
        "wide", "-wide", "MAX(wide)", "SUM(wide)", "AVG(wide)", "wide * 2", "total + wide", "ROUND(wide, 1)",
        "COALESCE(wide, 0)", "IF(qty > 1, wide, 0)", "CASE WHEN qty > 1 THEN total ELSE wide END",
        "(SELECT MAX(wide) FROM orders)",
    ],
)
def test_a_wide_column_that_becomes_the_value_is_reported(value: str) -> None:
    (note,) = _mysql(f"SELECT CAST({value} AS DECIMAL) FROM orders")[1]
    assert "wide can hold more than 10 digits" in note


@pytest.mark.parametrize(
    "value",
    [
        "IF(wide > 5, total, 0)", "CASE WHEN wide > 5 THEN total ELSE 0.5 END", "wide / total * 100",
        "SUM(wide) / SUM(total) * 100", "(SELECT MAX(total) FROM orders WHERE wide > 3)", "NULLIF(total, wide)",
    ],
)
def test_a_wide_column_that_is_only_read_is_not_reported(value: str) -> None:
    converted, notes = _mysql(f"SELECT CAST({value} AS DECIMAL) FROM orders")
    assert converted.endswith("AS DECIMAL(10, 0)) FROM orders") and notes == []


# ---------------------------------------------------------------------------
# A TIME column changed to interval
# ---------------------------------------------------------------------------


def _interval_text(value: str, pattern: str) -> str:
    return (
        f"CASE WHEN {value} < CAST('0' AS INTERVAL) THEN '-' || TO_CHAR(-{value}, '{pattern}') "
        f"ELSE TO_CHAR({value}, '{pattern}') END"
    )


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT CONCAT(at, '') FROM orders", f"SELECT {_interval_text('at', 'HH24:MI:SS.FF3')} || '' FROM orders"),
        ("SELECT CONCAT(MAX(at), '') FROM orders",
         f"SELECT {_interval_text('MAX(at)', 'HH24:MI:SS.FF3')} || '' FROM orders"),
        ("SELECT JSON_ARRAY(dur) FROM orders",
         f"SELECT JSON_BUILD_ARRAY({_interval_text('dur', 'HH24:MI:SS.US')}) FROM orders"),
        ("SELECT CONCAT(x.at, '') FROM (SELECT at FROM orders) x",
         f"SELECT {_interval_text('x.at', 'HH24:MI:SS.FF3')} || '' FROM (SELECT at FROM orders) AS x"),
        ("SELECT CONCAT(x.top, '') FROM (SELECT MAX(at) AS top FROM orders) x",
         f"SELECT {_interval_text('x.top', 'HH24:MI:SS.FF3')} || '' FROM (SELECT MAX(at) AS top FROM orders) AS x"),
        # A value chosen between a TIME and an interval is an interval.
        ("SELECT CONCAT(COALESCE(at, dur), '') FROM orders",
         f"SELECT {_interval_text('COALESCE(at, dur)', 'HH24:MI:SS.FF3')} || '' FROM orders"),
        # Aurora DSQL's own text of an interval of whole seconds is MySQL's.
        ("SELECT CONCAT(dur, '') FROM orders", "SELECT CAST(dur AS TEXT) || '' FROM orders"),
    ],
)
def test_the_text_of_an_interval_keeps_its_hours_and_its_sign(sql: str, expected: str) -> None:
    # On a day of its own, '26:00:00' was '02:00:00'.
    assert _mysql(sql, edits=_INTERVALS) == (expected, [])


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT CONCAT(at, '') FROM orders",
         "SELECT TO_CHAR((CAST('2000-01-01' AS DATE) + at), 'HH24:MI:SS.FF3') || '' FROM orders"),
        ("SELECT JSON_ARRAY(dur) FROM orders",
         "SELECT JSON_BUILD_ARRAY(TO_CHAR((CAST('2000-01-01' AS DATE) + dur), 'HH24:MI:SS.US')) FROM orders"),
    ],
)
def test_the_text_of_a_time_is_written_as_before(sql: str, expected: str) -> None:
    assert _mysql(sql) == (expected, [])


# ---------------------------------------------------------------------------
# A text function over bytes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "call",
    [
        "LEFT(photo, 2)", "RIGHT(photo, 2)", "REPLACE(photo, 'a', 'b')", "REPLACE(coupon, 'a', photo)",
        "UPPER(uid)", "LPAD(uid, 20, '0')", "REVERSE(photo)", "LEFT(COALESCE(photo, ''), 2)",
        "LEFT(SUBSTRING(photo FROM 1 FOR 9), 2)", "LOWER(photo)", "REPEAT(photo, 2)", "TRIM(photo)", "LTRIM(photo)",
        "ASCII(photo)", "REGEXP_SUBSTR(photo, 'a')", "REGEXP_INSTR(photo, 'a')", "REGEXP_SUBSTR(coupon, photo)",
    ],
)
def test_a_text_function_over_bytes_is_reported(call: str) -> None:
    converted, (note,) = _mysql(f"SELECT {call} FROM orders")
    assert converted == f"SELECT {call} FROM orders"
    assert note.startswith(f"{call} reads bytes") and "42883" in note and "SUBSTRING(x FROM 1 FOR n)" in note


@pytest.mark.parametrize(
    ("call", "written"),
    [
        ("REGEXP_REPLACE(photo, 'a', 'b')", "REGEXP_REPLACE(photo, 'a', 'b', 'g')"), ("photo REGEXP 'a'", "photo ~ 'a'"),
        ("coupon REGEXP photo", "coupon ~ photo"), ("REGEXP_LIKE(photo, 'a', 'i')", "photo ~ 'a'"),
    ],
)
def test_a_pattern_over_bytes_is_reported(call: str, written: str) -> None:
    (note,) = _mysql(f"SELECT {call} FROM orders")[1]
    assert note.startswith(f"{written} reads bytes") and "42883" in note


@pytest.mark.parametrize(
    "call",
    [
        "LEFT(coupon, 2)", "SUBSTRING(photo, 1, 2)", "MD5(photo)", "REPLACE(coupon, 'a', 'b')", "LENGTH(photo)",
        # PostgreSQL trims bytes of the ones given.
        "TRIM(LEADING 'a' FROM photo)", "TRIM(coupon)", "ASCII(coupon)", "photo LIKE 'a%'", "coupon REGEXP 'a'",
    ],
)
def test_a_function_aurora_dsql_has_is_not_reported(call: str) -> None:
    assert _mysql(f"SELECT {call} FROM orders")[1] == []


def test_the_text_of_decoded_bytes_is_no_bytes() -> None:
    (note,) = _mysql("SELECT LEFT(CONVERT(photo USING utf8mb4), 2) FROM orders")[1]
    assert "42883" not in note  # the note on bytes that are not valid text


# ---------------------------------------------------------------------------
# Bytes read as a number, and their MIN or MAX
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT SUM(photo) FROM orders", "photo"),
        ("SELECT AVG(DISTINCT photo) FROM orders", "photo"),
        ("SELECT 1 + photo + 2 FROM orders", "photo"),
        ("SELECT -photo, ABS(photo) FROM orders", "photo"),
        ("SELECT CAST(photo AS SIGNED) FROM orders", "photo"),
        ("SELECT CAST((SELECT photo FROM orders) AS SIGNED)", "(SELECT photo FROM orders)"),
        ("SELECT CAST(photo AS UNSIGNED) FROM orders", "photo"),
        ("SELECT CAST(photo AS DECIMAL(10, 2)) FROM orders", "photo"),
        ("SELECT CAST(SUBSTRING(photo, 1, 2) AS SIGNED) FROM orders", "SUBSTRING(photo FROM 1 FOR 2)"),
        ("SELECT id FROM orders WHERE photo = 5", "photo"),
        ("SELECT id FROM orders WHERE qty IN (SELECT photo FROM orders)", "photo"),
        ("UPDATE orders SET qty = photo WHERE id = 1", "photo"),
        ("INSERT INTO orders (id, qty) SELECT id, photo FROM orders", "photo"),
    ],
)
def test_bytes_read_as_a_number_are_reported(sql: str, named: str) -> None:
    (note,) = _mysql(sql)[1]
    assert note.startswith(f"{named} holds bytes") and "42883" in note and "42846" in note
    assert f"CAST(CONVERT_FROM({named}, 'UTF8') AS NUMERIC)" in note


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT MAX(uid) FROM orders", "MAX(uid)"),
        ("SELECT user_id, MIN(uid) FROM orders GROUP BY user_id", "MIN(uid)"),
        ("SELECT MAX(uid) OVER (PARTITION BY user_id) FROM orders", "MAX(uid)"),
        ("SELECT MAX(x.p) FROM (SELECT photo AS p FROM orders UNION ALL SELECT uid FROM orders) x", "MAX(x.p)"),
    ],
)
def test_the_min_or_max_of_bytes_is_reported(sql: str, named: str) -> None:
    (note,) = _mysql(sql)[1]
    assert note.startswith(f"{named} reads bytes") and "42883" in note and f"{named[:3]}(ENCODE(x, 'hex'))" in note


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM orders WHERE photo = '5'",
        "SELECT MAX(coupon), SUM(LENGTH(photo)), COUNT(photo) FROM orders",
        "SELECT MAX(ENCODE(photo, 'hex')) FROM orders",
        "SELECT OCTET_LENGTH(photo) + 1 FROM orders",
    ],
)
def test_bytes_not_read_as_a_number_are_not_reported(sql: str) -> None:
    assert not [note for note in _mysql_notes(sql) if "bytes" in note]


def test_a_view_with_the_max_of_bytes_is_reported() -> None:
    view = ViewDef(name="shop.v", definition="select max(`o`.`uid`) AS `u` from `shop`.`orders` `o`")
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    assert any("MIN or MAX of bytes" in warning.message for warning in converted.warnings)


# ---------------------------------------------------------------------------
# A date read as a number
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT id FROM orders WHERE created > 20240101", "created"),
        ("SELECT id FROM orders WHERE 20240101 <= created", "created"),
        ("SELECT id FROM orders WHERE day IN (20240101, 20240102)", "day"),
        ("SELECT id FROM orders WHERE day BETWEEN 20240101 AND 20240131", "day"),
        ("SELECT CAST(NOW() AS UNSIGNED)", "NOW()"),
        ("SELECT NOW() + 0", "NOW()"),
        ("SELECT UTC_TIMESTAMP + 0", "UTC_TIMESTAMP"),
        ("SELECT SUM(created) FROM orders", "created"),
        ("SELECT CAST(day AS DECIMAL) FROM orders", "day"),
        ("SELECT (created + INTERVAL '1 DAY') + 0 FROM orders", "created + INTERVAL '1 DAY'"),
        ("SELECT created - created FROM orders", "created"),
        ("SELECT MAX(day) * 1 FROM orders", "MAX(day)"),
        ("SELECT at * 1 FROM orders", "at"),
        ("UPDATE orders SET qty = day WHERE id = 1", "day"),
        ("UPDATE orders SET day = 20240101 WHERE id = 1", "day"),
        ("INSERT INTO orders (id, day) VALUES (1, 20240101)", "20240101"),
        ("INSERT INTO orders (id, qty) SELECT id, day FROM orders", "day"),
    ],
)
def test_a_date_read_as_a_number_is_reported(sql: str, named: str) -> None:
    (note,) = [note for note in _mysql_notes(sql) if "used as a number" in note]
    assert note.startswith(f"{named} is a date or a time") and "42883" in note and "42846" in note


def test_the_note_gives_the_number_of_each_kind() -> None:
    def note(value: str) -> str:
        return _mysql(f"SELECT {value} + 0 FROM orders")[1][0]

    assert "CAST(TO_CHAR(created, 'YYYYMMDDHH24MISS') AS NUMERIC)" in note("created")
    assert "CAST(TO_CHAR(day, 'YYYYMMDD') AS NUMERIC)" in note("day") and "'2024-01-31'." in note("day")
    # TO_CHAR reads no time.
    assert "CAST(REPLACE(CAST(at AS TEXT), ':', '') AS NUMERIC)" in note("at")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM orders WHERE created > '2024-01-01' AND day = '20240101'",
        "SELECT created - INTERVAL 1 DAY, INTERVAL 1 DAY + created, DATE_ADD(day, INTERVAL qty DAY) FROM orders",
        "SELECT DATEDIFF(created, day) + 1, TO_DAYS(day) * 2, YEAR(created) + 1, COUNT(day) + 1 FROM orders GROUP BY id",
        "SELECT CONCAT(at, ''), JSON_ARRAY(at), CONCAT(created, '') FROM orders",
        "SELECT CAST(DATE_FORMAT(day, '%Y%m%d') AS UNSIGNED) FROM orders",
        "SELECT id FROM orders WHERE created > day",
        # The zero date has a note of its own.
        "SELECT id FROM orders WHERE created = 0",
        "UPDATE orders SET day = 0 WHERE id = 1",
        "INSERT INTO orders (id, day) VALUES (1, 0)",
    ],
)
def test_a_date_read_as_a_date_is_not_reported(sql: str) -> None:
    assert not [note for note in _mysql_notes(sql) if "used as a number" in note]


def test_a_view_that_compares_a_date_with_a_number_is_reported() -> None:
    view = ViewDef(name="shop.v", definition="select `o`.`id` AS `id` from `shop`.`orders` `o` where (`o`.`created` >= 20240101)")
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    assert any("used as a number" in warning.message for warning in converted.warnings)


# ---------------------------------------------------------------------------
# The text of bytes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("call", "written"),
    [
        ("GROUP_CONCAT(photo)", "STRING_AGG(CONVERT_FROM(photo, 'UTF8'), ',')"),
        ("GROUP_CONCAT(photo ORDER BY id SEPARATOR ';')",
         "STRING_AGG(CONVERT_FROM(photo, 'UTF8'), ';' ORDER BY id NULLS FIRST)"),
        ("GROUP_CONCAT(coupon, ':', photo)",
         "STRING_AGG(CAST(coupon AS TEXT) || ':' || CONVERT_FROM(photo, 'UTF8'), ',')"),
        ("GROUP_CONCAT(DISTINCT uid)", "STRING_AGG(DISTINCT CONVERT_FROM(uid, 'UTF8'), ',')"),
        ("GROUP_CONCAT(DISTINCT uid ORDER BY uid)",
         "ARRAY_TO_STRING(ARRAY_AGG(DISTINCT CONVERT_FROM(uid, 'UTF8') ORDER BY CONVERT_FROM(uid, 'UTF8') NULLS FIRST) "
         "FILTER(WHERE NOT CONVERT_FROM(uid, 'UTF8') IS NULL), ',')"),
        ("GROUP_CONCAT(COALESCE(photo, ''))", "STRING_AGG(CONVERT_FROM(COALESCE(photo, ''), 'UTF8'), ',')"),
        ("GROUP_CONCAT(SUBSTRING(photo, 1, 2))", "STRING_AGG(CONVERT_FROM(SUBSTRING(photo FROM 1 FOR 2), 'UTF8'), ',')"),
        ("CONCAT(MAX(coupon), MAX(SUBSTRING(photo, 1, 2)))",
         "MAX(coupon) || CONVERT_FROM(MAX(SUBSTRING(photo FROM 1 FOR 2)), 'UTF8')"),
    ],
)
def test_bytes_joined_as_text_are_decoded(call: str, written: str) -> None:
    # As text Aurora DSQL writes their hex, '\\x6162'.
    converted, notes = _mysql(f"SELECT {call} FROM orders")
    assert converted == f"SELECT {written} FROM orders"
    assert any("joins bytes" in note and "CONVERT_FROM" in note for note in notes)


def test_a_column_a_union_makes_of_two_byte_columns_is_bytes() -> None:
    union = "(SELECT photo AS p FROM orders UNION ALL SELECT uid FROM orders)"
    converted, (note,) = _mysql(f"SELECT GROUP_CONCAT(x.p) FROM {union} x")
    assert converted == f"SELECT STRING_AGG(CONVERT_FROM(x.p, 'UTF8'), ',') FROM {union} AS x" and "joins bytes" in note
    assert _mysql(f"SELECT LEFT(x.p, 3) FROM {union} x")[1][0].startswith("LEFT(x.p, 3) reads bytes")


def test_a_view_that_groups_bytes_decodes_them() -> None:
    view = ViewDef(name="shop.v", definition="select group_concat(`o`.`photo` separator ',') AS `p` from `shop`.`orders` `o`")
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    assert """STRING_AGG(CONVERT_FROM("o"."photo", 'UTF8'), ',')""" in converted.target_ddl
    assert any("GROUP_CONCAT joins bytes" in warning.message for warning in converted.warnings)


@pytest.mark.parametrize(
    ("call", "written"),
    [
        ("GROUP_CONCAT(coupon)", "STRING_AGG(CAST(coupon AS TEXT), ',')"),
        ("GROUP_CONCAT(coupon, paid)", "STRING_AGG(CAST(coupon AS TEXT) || CAST(CAST(paid AS INT) AS TEXT), ',')"),
        ("MAX(id), MD5(CONCAT(MIN(coupon), 'x'))", "MAX(id), MD5(MIN(coupon) || 'x')"),
    ],
)
def test_text_is_joined_as_it_is(call: str, written: str) -> None:
    assert _mysql(f"SELECT {call} FROM orders") == (f"SELECT {written} FROM orders", [])


def test_bytes_joined_with_bytes_stay_bytes() -> None:
    assert _mysql("SELECT CONCAT(photo, uid) FROM orders") == ("SELECT photo || uid FROM orders", [])
    assert _mysql("SELECT LEFT(CONCAT(photo, uid), 2) FROM orders")[1][0].startswith("LEFT(photo || uid, 2) reads bytes")


# ---------------------------------------------------------------------------
# LOWER(HEX(x))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("call", ["LOWER(HEX(uid))", "HEX(uid)"])
def test_the_hex_of_a_binary_key_is_reported_by_its_name(call: str) -> None:
    result = QueryConverter(source_type=SourceType.MYSQL, column_types=query_column_types(_TABLES, None)).convert(
        f"SELECT {call} FROM orders"
    )
    assert result.converted_sql == f"SELECT {call} FROM orders"
    assert [w.code for w in result.warnings] == ["UNTRANSLATED_CALL"] and "HEX()" in result.warnings[0].message


def test_a_view_with_the_hex_of_a_binary_key_is_written_and_reported() -> None:
    view = ViewDef(name="shop.v", definition="select lower(hex(`o`.`uid`)) AS `u` from `shop`.`orders` `o`")
    converted = SchemaConverter().convert_view(view, tables=_TABLES)
    assert 'LOWER(HEX("o"."uid"))' in converted.target_ddl
    assert any("HEX" in warning.message for warning in converted.warnings)


# ---------------------------------------------------------------------------
# The manual
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lang", LANGS)
def test_9_1_lists_these_statements(lang: str) -> None:
    section = _section_91(lang)
    for fact in (
        "`SELECT id, COUNT(*) FROM orders WHERE id = 5`", "`ANY_VALUE(id)`", "`CAST(x AS DECIMAL)`", "`DECIMAL(10,0)`",
        "`22003`", "`BIGINT`", "`LEFT`", "`RIGHT`", "`REPLACE`", "`REGEXP`", "`42883`", "`SUBSTRING(x FROM 1 FOR n)`",
        "`ORDER BY n IS NULL`", "`GROUP_CONCAT`", "`CONVERT_FROM`", "`MAX(ENCODE(b, 'hex'))`", "`42846`",
    ):
        assert _has(lang, section, fact), (lang, fact)


@pytest.mark.parametrize("lang", LANGS)
def test_9_1_says_what_to_write_for_a_date_used_as_a_number(lang: str) -> None:
    section = _section_91(lang)
    for fact in (
        "`created > 20240101`", "`CAST(day AS UNSIGNED)`", "`created > '2024-01-01'`",
        "`CAST(TO_CHAR(created, 'YYYYMMDDHH24MISS') AS NUMERIC)`",
    ):
        assert _has(lang, section, fact), (lang, fact)
