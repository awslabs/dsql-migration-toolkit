# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.607: MySQL statements graded Automatic that Aurora DSQL refuses.

* A text MySQL reads as a number (``name = 5``, ``meta_value + 1``, ``SUM(amount)``) is
  reported; a CAST of one to a number reads its leading number, as MySQL does.
* A column of a joined table outside the GROUP BY is reported (42803).
* A SELECT DISTINCT sorted by what it does not select is reported (42P10).
* A zero date an INSERT stores is reported (22008), as an UPDATE's was."""

from __future__ import annotations

import re

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.converter import SchemaConverter, table_type_index
from dsql_migrator.core.models import Classification, ColumnDef, SourceInventory, SourceType, TableDef, ViewDef
from dsql_migrator.core.query_converter import QueryConverter
from tests.test_g25_docs import LANGS, _has
from tests.test_v595_manual_query_converter import _section_91


def _table(table: str, **columns: str) -> TableDef:
    return TableDef(
        name=f"shop.{table}",
        columns=[ColumnDef(name=column, mysql_type=declared) for column, declared in columns.items()],
        primary_key=["id"],
    )


_TABLES = [
    _table("users", id="bigint", name="varchar(100)", status="enum('active','blocked')", tags="set('a','b')",
           active="tinyint(1)", points="int", last_login="datetime", birth="date", prefs="json"),
    _table("orders", id="bigint", user_id="bigint", total="decimal(12,2)", coupon="varchar(32)", placed_at="datetime"),
    _table("meta", id="bigint", meta_value="longtext", photo="blob"),
]


def _mysql(sql: str, *, typed: bool = True):
    types = {"column_types": tuple(table_type_index(_TABLES).values())} if typed else {}
    result = QueryConverter(source_type=SourceType.MYSQL, **types).convert(sql)
    return result.converted_sql, [(w.code, w.message) for w in result.warnings]


def _note(sql: str, *, typed: bool = True) -> str:
    """The one note on a statement that needs a review."""
    _, warnings = _mysql(sql, typed=typed)
    assert [code for code, _ in warnings] == ["MYSQL_SEMANTICS"], (sql, warnings)
    return warnings[0][1]


# ---------------------------------------------------------------------------
# A text read as a number
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT id FROM users WHERE name = 5", "name"),
        ("SELECT id FROM users WHERE 5 < name", "name"),
        ("SELECT u.id FROM users u JOIN orders o ON o.coupon = u.id", "o.coupon"),
        ("SELECT id FROM users WHERE name IN (1, 2)", "name"),
        ("SELECT id FROM users WHERE name IN (SELECT user_id FROM orders)", "name"),
        ("SELECT id FROM users WHERE id IN (SELECT coupon FROM orders)", "coupon"),
        ("SELECT id FROM users WHERE name BETWEEN 1 AND 5", "name"),
        ("SELECT NULLIF(name, 0) FROM users", "name"),
        ("SELECT CASE name WHEN 1 THEN 'a' ELSE 'b' END FROM users", "name"),
        ("SELECT name * 2 FROM users", "name"),
        ("SELECT -name FROM users", "name"),
        ("SELECT id FROM meta ORDER BY meta_value + 0", "meta_value"),
        ("SELECT SUM(coupon) FROM orders", "coupon"),
        ("SELECT AVG(DISTINCT coupon) FROM orders", "coupon"),
        ("SELECT ROUND(name) FROM users", "name"),
        ("SELECT LEFT(name, 3) + 1 FROM users", "LEFT(name, 3)"),
        ("UPDATE users SET points = name", "name"),
        ("INSERT INTO users (id, points) SELECT id, coupon FROM orders", "coupon"),
        ("SELECT t.y FROM (SELECT RIGHT(coupon, 4) AS y FROM orders) t WHERE t.y = 2024", "t.y"),
        ("SELECT t.y FROM (SELECT REPLACE(coupon, '-', '') AS y FROM orders) t WHERE t.y > 5", "t.y"),
    ],
)
def test_a_text_read_as_a_number_is_reported_and_left_as_written(sql: str, named: str) -> None:
    note = _note(sql)
    assert note.startswith(f"{named} is text, and MySQL reads it as a number here"), note
    assert "42883" in note and "CAST(" in note
    assert "CAST(" not in _mysql(sql)[0]  # a cast would keep an index from the comparison


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM orders WHERE {} = 2024",
        "UPDATE orders SET user_id = {}",
        "SELECT SUM({}) FROM orders",
        "SELECT MAX({}) + 1 FROM orders",
        "INSERT INTO users (id, points) SELECT id, {} FROM orders",
        "SELECT u.id FROM users u JOIN orders o ON u.id = {}",
        "SELECT t.y FROM (SELECT {} AS y FROM orders) t WHERE t.y = 2024",
    ],
)
def test_the_end_of_a_text_read_as_a_number_is_reported_too(sql: str) -> None:
    # SUBSTRING(coupon, -4) is written as a CASE, which is text as well.
    assert "MySQL reads it as a number here" in _note(sql.format("SUBSTRING(coupon, -4)"))
    assert _mysql("SELECT id FROM orders WHERE SUBSTRING(coupon, -4) = '2024'")[1] == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("COALESCE(LEFT(name, 3), 0)", "COALESCE(LEFT(name, 3), CAST(0 AS TEXT))"),
        ("IF(active, REPLACE(name, 'a', 'b'), points)",
         "CASE WHEN active THEN REPLACE(name, 'a', 'b') ELSE CAST(points AS TEXT) END"),
    ],
)
def test_a_number_beside_a_part_of_a_text_is_text(value: str, expected: str) -> None:
    # Aurora DSQL refuses a COALESCE or a CASE of a text and a number (42804).
    assert _mysql(f"SELECT {value} FROM users") == (f"SELECT {expected} FROM users", [])


def test_the_end_of_a_binary_value_is_not_taken_for_text() -> None:
    # RIGHT(blob, 3): Aurora DSQL has no RIGHT of bytes, so its length is still flagged.
    refused, untyped = [note for _code, note in _mysql("SELECT LENGTH(RIGHT(photo, 3)) FROM meta")[1]]
    assert "42883" in refused and "whose type cannot be told" in untyped


def test_the_note_shows_the_change_with_the_statements_own_column() -> None:
    note = _note("UPDATE meta SET meta_value = meta_value + 1")
    assert "meta_value = '5'" in note and "CAST(meta_value AS NUMERIC)" in note


def test_the_note_reads_a_text_that_is_not_all_numbers_as_mysql_does() -> None:
    # SUM(meta_value) of the values a money column holds: a sign, decimals, a space and NULL
    # are kept, and the rest is the number the text starts with.
    note = _note("SELECT SUM(meta_value) FROM meta")
    advised = _leading("meta_value", _FRACTION, "NUMERIC")
    assert advised in note
    pattern = _FRACTION.strip("'").replace("[[:space:]]", r"\s")
    for text, number in (
        ("12.50", 12.5), ("-5", -5), (" 7", 7), ("+.5", 0.5), ("1,200", 1), ("12abc", 12), ("2e1", 20), ("abc", 0), ("", 0),
    ):
        found = re.match(pattern, text)
        assert float(found.group() if found else 0) == number, text
    # NULL has no branch in the CASE, so it stays NULL: AVG and COUNT leave it out.
    assert "ELSE" not in advised and "WHEN NOT meta_value IS NULL THEN" in advised
    # It is what the converter itself writes for a CAST to a number.
    assert advised.replace("NUMERIC", "DECIMAL") in _mysql("SELECT CAST(meta_value AS DECIMAL(10,2)) FROM meta")[0]


def test_a_formatted_date_compared_with_a_number_is_reported() -> None:
    # On MySQL DATE_FORMAT(d, '%Y') = 2024 is true for 2024; TO_CHAR's text has no = with an integer.
    for typed in (True, False):
        note = _note("SELECT id FROM orders WHERE DATE_FORMAT(placed_at, '%Y') = 2024", typed=typed)
        assert "MySQL reads it as a number" in note


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM users WHERE points = '3'",  # the literal takes the column's type
        "SELECT id FROM users WHERE points IN ('1', '2')",
        "SELECT id FROM users WHERE name = '5'",
        "SELECT id FROM users WHERE name = ?",
        "SELECT MIN(name), MAX(name), COUNT(name) FROM users",
        "SELECT LENGTH(name) + 1 FROM users",
        "UPDATE users SET name = 5",  # an integer stored in a text column is its digits
        "INSERT INTO users (id, name) VALUES (1, 5)",
        "INSERT INTO users (id, points) VALUES (1, '7')",
    ],
)
def test_a_statement_aurora_dsql_runs_is_not_reported(sql: str) -> None:
    assert _mysql(sql)[1] == []


def test_a_column_of_unknown_type_is_not_guessed_at() -> None:
    assert _mysql("SELECT id FROM users WHERE name = 5", typed=False)[1] == []


# ---------------------------------------------------------------------------
# A CAST of a text to a number
# ---------------------------------------------------------------------------

_WHOLE = "'^[[:space:]]*[+-]?[0-9]+'"
_FRACTION = "'^[[:space:]]*[+-]?(?:[0-9]+[.]?[0-9]*|[.][0-9]+)(?:[eE][+-]?[0-9]+)?'"


def _leading(value: str, pattern: str, number: str) -> str:
    return (
        f"CASE WHEN NOT {value} IS NULL THEN COALESCE(CAST(SUBSTRING({value}, {pattern}) AS {number}), 0) END"
    )


@pytest.mark.parametrize(
    ("cast", "expected"),
    [
        ("CAST(name AS SIGNED)", f"CAST({_leading('name', _WHOLE, 'BIGINT')} AS BIGINT)"),
        ("CONVERT(name, SIGNED)", f"CAST({_leading('name', _WHOLE, 'BIGINT')} AS BIGINT)"),
        ("CAST(name AS DECIMAL(10,2))", f"CAST({_leading('name', _FRACTION, 'DECIMAL')} AS DECIMAL(10, 2))"),
        ("CAST(name AS DOUBLE)", f"CAST({_leading('name', _FRACTION, 'DOUBLE PRECISION')} AS DOUBLE PRECISION)"),
        ("CAST('12abc' AS SIGNED)", f"""CAST({_leading("'12abc'", _WHOLE, 'BIGINT')} AS BIGINT)"""),
        # A number as it stands needs no reading.
        ("CAST('12' AS SIGNED)", "CAST('12' AS BIGINT)"),
        ("CAST('-1.5' AS DECIMAL(3,1))", "CAST('-1.5' AS DECIMAL(3, 1))"),
        ("CAST(points AS SIGNED)", "CAST(points AS BIGINT)"),
        ("CAST(DATE_FORMAT(last_login, '%Y%m') AS SIGNED)",
         "CAST(TO_CHAR(CAST(last_login AS TIMESTAMP), 'YYYY\"\"MM') AS BIGINT)"),
    ],
)
def test_a_cast_reads_the_number_the_text_starts_with(cast: str, expected: str) -> None:
    assert _mysql(f"SELECT {cast} FROM users") == (f"SELECT {expected} FROM users", [])


def test_a_value_cast_to_a_number_is_a_number_to_the_rest_of_the_statement() -> None:
    assert _mysql("SELECT SUM(CAST(coupon AS DECIMAL(10,2))) FROM orders WHERE CAST(coupon AS SIGNED) > 5")[1] == []


def test_a_cast_of_a_json_value_keeps_its_own_note() -> None:
    sql, warnings = _mysql("SELECT CAST(prefs->>'$.a' AS SIGNED) FROM users")
    assert sql == "SELECT CAST(JSON_EXTRACT_PATH_TEXT(prefs, 'a') AS BIGINT) FROM users"
    assert [code for code, _ in warnings] == ["MYSQL_SEMANTICS"] and "JSON value" in warnings[0][1]


@pytest.mark.parametrize("column", ["status", "tags"])
@pytest.mark.parametrize("use", ["CAST({} AS SIGNED)", "CAST({} AS UNSIGNED)", "{} + 0", "{} = 1"])
def test_an_enum_or_set_as_a_number_is_reported_as_its_position(column: str, use: str) -> None:
    # MySQL's number is the position in the list, which the text does not hold: its leading
    # number would be 0 for every row, with no error.
    sql = f"SELECT {use.format(column)} FROM users"
    note = _note(sql)
    assert note.startswith(f"{column} is an ENUM or SET column") and "position in the list" in note
    assert "SUBSTRING(" not in _mysql(sql)[0]


# ---------------------------------------------------------------------------
# A column outside the GROUP BY
# ---------------------------------------------------------------------------

_JOIN = "FROM orders o JOIN users u ON u.id = o.user_id"


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        (f"SELECT o.id, u.name, SUM(o.total) {_JOIN} GROUP BY o.id", "u.name"),
        (f"SELECT o.id, UPPER(u.name) {_JOIN} GROUP BY o.id", "u.name"),
        (f"SELECT o.id {_JOIN} GROUP BY o.id HAVING u.points > 5", "u.points"),
        (f"SELECT o.id {_JOIN} GROUP BY o.id ORDER BY u.name", "u.name"),
        (f"SELECT u.*, COUNT(*) {_JOIN} GROUP BY o.id", "u.*"),
        (f"SELECT *, COUNT(*) {_JOIN} GROUP BY o.id", "u.*"),
        (f"SELECT o.id, name {_JOIN} GROUP BY o.id", "name"),
        (f"SELECT o.id, ROW_NUMBER() OVER (ORDER BY u.name) {_JOIN} GROUP BY o.id", "u.name"),
        # A window function's MAX is computed after the GROUP BY: no aggregate of the group.
        (f"SELECT o.id, MAX(u.name) OVER () {_JOIN} GROUP BY o.id", "u.name"),
        ("SELECT o.id, d.n FROM orders o JOIN (SELECT id, COUNT(*) AS n FROM users GROUP BY id) d "
         "ON d.id = o.user_id GROUP BY o.id", "d.n"),
        (f"SELECT x.id FROM (SELECT o.id, u.name {_JOIN} GROUP BY o.id) x", "u.name"),
    ],
)
def test_a_joined_tables_column_outside_the_group_by_is_reported(sql: str, named: str) -> None:
    note = _note(sql)
    assert note.startswith(f"{named} is read outside an aggregate") and "42803" in note
    assert ("ANY_VALUE() of each column" if named.endswith("*") else f"ANY_VALUE({named})") in note


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT o.id, u.name {_JOIN} GROUP BY o.id, u.name",
        f"SELECT o.id, u.name {_JOIN} GROUP BY 1, 2",
        f"SELECT o.id, u.name AS who {_JOIN} GROUP BY o.id, who",
        f"SELECT o.id, MAX(u.name), ANY_VALUE(u.points) {_JOIN} GROUP BY o.id",
        f"SELECT o.id, SUM(o.total) AS spent {_JOIN} GROUP BY o.id ORDER BY spent",
        # A grouped primary key makes its table's other columns readable, as on MySQL.
        "SELECT u.id, u.name, COUNT(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id GROUP BY u.id",
        "SELECT u.name, COUNT(*) FROM users u GROUP BY U.id",
        "SELECT o.id, (SELECT u.name FROM users u WHERE u.id = 1) FROM orders o GROUP BY o.id",
    ],
)
def test_a_query_whose_columns_are_grouped_is_not_reported(sql: str) -> None:
    assert _mysql(sql)[1] == []


def test_a_bare_name_of_unknown_table_is_not_guessed_at() -> None:
    assert _mysql(f"SELECT o.id, name {_JOIN} GROUP BY o.id", typed=False)[1] == []
    assert "u.name is read" in _note(f"SELECT o.id, u.name {_JOIN} GROUP BY o.id", typed=False)


# ---------------------------------------------------------------------------
# SELECT DISTINCT ... ORDER BY
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("typed", [True, False])
@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT DISTINCT name FROM users ORDER BY id", "id"),
        ("SELECT DISTINCT u.name FROM users u ORDER BY u.id DESC", "u.id"),
        ("SELECT DISTINCT name FROM users ORDER BY UPPER(name)", "UPPER(name)"),
        ("SELECT DISTINCT name FROM users ORDER BY RAND()", "RANDOM()"),
    ],
)
def test_a_distinct_sorted_by_what_it_does_not_select_is_reported(sql: str, named: str, typed: bool) -> None:
    note = _note(sql, typed=typed)
    assert note.startswith(f"A SELECT DISTINCT sorts by {named}, which is not in its select list") and "42P10" in note


@pytest.mark.parametrize("typed", [True, False])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT DISTINCT name FROM users ORDER BY name",
        "SELECT DISTINCT u.name FROM users u ORDER BY name",
        "SELECT DISTINCT name FROM users u ORDER BY u.name",
        "SELECT DISTINCT name AS n FROM users ORDER BY n",
        "SELECT DISTINCT name FROM users ORDER BY 1",
        "SELECT DISTINCT * FROM users ORDER BY id",
        "SELECT DISTINCT u.* FROM users u ORDER BY u.id",
        "SELECT DISTINCT LOWER(name) FROM users ORDER BY LOWER(name)",
        "SELECT d.id FROM (SELECT DISTINCT name, id FROM users) d ORDER BY d.id",
        "SELECT name FROM users ORDER BY id",
    ],
)
def test_a_distinct_sorted_by_what_it_selects_is_not_reported(sql: str, typed: bool) -> None:
    assert _mysql(sql, typed=typed)[1] == []


# ---------------------------------------------------------------------------
# A zero date stored
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "stored"),
    [
        ("INSERT INTO users (id, last_login) VALUES (1, '0000-00-00 00:00:00')", "'0000-00-00 00:00:00'"),
        ("INSERT INTO users (id, birth) VALUES (1, '2024-05-01'), (2, '2024-02-30')", "'2024-02-30'"),
        ("INSERT INTO users (id, birth) VALUES (1, 0)", "0, the zero date,"),
        ("INSERT INTO orders VALUES (1, 1, 5, 'x', '0000-00-00')", "'0000-00-00'"),
        ("INSERT INTO users (id, birth) SELECT id, '0000-00-00' FROM orders", "'0000-00-00'"),
        ("UPDATE users SET birth = '0000-00-00'", "'0000-00-00'"),
        ("UPDATE users SET birth = 0 WHERE id = 3", "0, the zero date,"),
    ],
)
def test_a_zero_date_stored_is_reported(sql: str, stored: str) -> None:
    note = _note(sql)
    assert note.startswith(f"The statement stores {stored} in a date column") and "NULL" in note
    assert ("42804" if stored.startswith("0,") else "22008") in note


def test_a_real_date_and_a_zero_date_as_text_are_not_reported() -> None:
    sql = "INSERT INTO users (id, birth, name) VALUES (1, '2024-02-29', '0000-00-00')"
    assert _mysql(sql)[1] == []


def test_a_zero_date_compared_with_keeps_its_note() -> None:
    assert _note("SELECT id FROM users WHERE birth = '0000-00-00'").startswith("A date is compared with")


# ---------------------------------------------------------------------------
# The same in a MySQL view
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "said"),
    [
        ("select `o`.`id` AS `id` from (`shop`.`orders` `o` join `shop`.`users` `u` on((`o`.`coupon` = `u`.`id`)))",
         "is text, and MySQL reads it as a number"),
        ("select `o`.`id` AS `id`,`u`.`name` AS `name` from (`shop`.`orders` `o` join `shop`.`users` `u` "
         "on((`u`.`id` = `o`.`user_id`))) group by `o`.`id`", "is read outside an aggregate"),
        ("select distinct `shop`.`users`.`name` AS `name` from `shop`.`users` order by `shop`.`users`.`id`",
         "A SELECT DISTINCT sorts by"),
    ],
)
def test_a_view_aurora_dsql_refuses_needs_a_review(body: str, said: str) -> None:
    view = ViewDef(name="shop.v", definition=body)
    (warning,) = SchemaConverter().convert_view(view, tables=_TABLES).warnings
    assert said in warning.message
    report = CompatibilityAssessor().assess(SourceInventory(tables=_TABLES, views=[view]))
    items = [item for item in report.items if item.object_name == "shop.v"]
    assert any(item.classification is Classification.MANUAL for item in items), items


# ---------------------------------------------------------------------------
# The manual
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lang", LANGS)
def test_9_1_lists_what_aurora_dsql_refuses(lang: str) -> None:
    section = _section_91(lang)
    for fact in (
        "`42803`", "`ANY_VALUE(...)`", "`42P10`", "`CAST(s AS SIGNED)`", "`'0000-00-00'`", "`22008`",
        "`name = 5`", "`name = '5'`", "`meta_value + 1`", "`SUM(amount)`", "`CAST(amount AS NUMERIC)`",
        "`points = '3'`", "`status = 'paid'`",
    ):
        assert _has(lang, section, fact), (lang, fact)
