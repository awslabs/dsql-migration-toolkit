# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.610: a MySQL GROUP BY is judged by the primary key of the tables it reads.

Aurora DSQL accepts a column outside the GROUP BY and the aggregates only when the whole primary
key of its table is in the GROUP BY (else 42803). A column of a table with any column in the
GROUP BY was not judged, so ``SELECT name, COUNT(*) FROM users GROUP BY country`` was Automatic.

``_ACCEPTED`` and ``_REFUSED`` were run on Aurora DSQL."""

from __future__ import annotations

import sys
import types
from typing import Optional

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.converter import SchemaConverter, primary_key_index, table_type_index
from dsql_migrator.core.models import Classification, ColumnDef, SourceInventory, SourceType, TableDef, ViewDef
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.ui.query_playground import query_primary_keys
from tests.test_g25_docs import LANGS, MANUAL, _flat, _has
from tests.test_v595_manual_query_converter import _section_91


def _table(table: str, key: "list[str]", auto: Optional[str] = None, **columns: str) -> TableDef:
    return TableDef(
        name=table if "." in table else f"shop.{table}",
        columns=[ColumnDef(name=column, mysql_type=declared) for column, declared in columns.items()],
        primary_key=key,
        auto_increment_column=auto,
    )


_TABLES = [
    _table("u", ["id"], id="int", email="varchar(50)", country="varchar(9)", name="varchar(20)", amt="int",
           ts="datetime"),
    _table("o", ["id"], id="int", uid="int", status="varchar(9)", total="int"),
    _table("cp", ["a", "b"], a="int", b="int", c="int"),
    _table("nk", [], x="int", y="int"),
    _table("one", ["id"], id="int"),
    _table("big", ["id"], id="bigint", note="varchar(9)"),
]
_VIEWS = [ViewDef(name="shop.v", definition="select `shop`.`u`.`id` AS `id`,`shop`.`u`.`name` AS `name` from `shop`.`u`")]


def _converter(
    tables: "list[TableDef]" = _TABLES, views: "list[ViewDef]" = _VIEWS, *,
    edits: "Optional[dict[str, str]]" = None, keys: bool = True,
) -> QueryConverter:
    return QueryConverter(
        source_type=SourceType.MYSQL,
        column_types=tuple(table_type_index(tables).values()),
        primary_keys=query_primary_keys(tables, views, edits) if keys else (),
    )


def _grouping(sql: str, converter: "Optional[QueryConverter]" = None) -> "list[str]":
    """The notes that say Aurora DSQL refuses what a statement reads outside an aggregate."""
    result = (converter or _converter()).convert(sql)
    notes = [w.message for w in result.warnings if "read outside an aggregate" in w.message]
    assert not notes or result.classification is Classification.MANUAL
    return notes


# ---------------------------------------------------------------------------
# Measured on Aurora DSQL
# ---------------------------------------------------------------------------

_ACCEPTED = """
SELECT name, COUNT(*) FROM u GROUP BY id
SELECT * FROM u GROUP BY id
SELECT u.* FROM u GROUP BY u.country, u.id
SELECT c FROM cp GROUP BY b, a
SELECT name FROM u GROUP BY (id)
SELECT id, name FROM u GROUP BY 1
SELECT id AS k, name FROM u GROUP BY k
SELECT o.id, o.status, u.name FROM o LEFT JOIN u ON u.id=o.uid GROUP BY o.id, u.id
SELECT country, COUNT(*) FROM u WHERE country='x' GROUP BY country
SELECT id, country, name FROM u GROUP BY GROUPING SETS ((id),(id,country))
SELECT id, name FROM u GROUP BY id, ROLLUP(country)
SELECT id, (SELECT COUNT(*) FROM o WHERE o.total=u.amt) FROM u GROUP BY id
SELECT country, (SELECT COUNT(*) FROM o WHERE o.status=u.country) FROM u GROUP BY country
SELECT country FROM u GROUP BY country ORDER BY MAX(name)
SELECT country, SUM(SUM(amt)) OVER (ORDER BY country) FROM u GROUP BY country
SELECT UPPER(country) FROM u GROUP BY country
SELECT UPPER(country) FROM u GROUP BY UPPER(country)
SELECT UPPER(country) || 'x', COUNT(*) FROM u GROUP BY UPPER(country)
SELECT upper(country) FROM u GROUP BY UPPER(u.country)
SELECT CAST(ts AS DATE) AS d, COUNT(*) FROM u GROUP BY d
SELECT CAST(ts AS DATE) AS d, COUNT(*) FROM u GROUP BY CAST(ts AS DATE)
SELECT TO_CHAR(ts,'YYYY-MM') AS m, COUNT(*) FROM u GROUP BY TO_CHAR(ts,'YYYY-MM')
SELECT TO_CHAR(ts,'YYYY-MM') AS m, COUNT(*) FROM u GROUP BY m ORDER BY TO_CHAR(ts,'YYYY-MM')
SELECT amt+1, COUNT(*) FROM u GROUP BY amt+1
SELECT (amt+1)*2, COUNT(*) FROM u GROUP BY amt+1
SELECT amt+1+2, COUNT(*) FROM u GROUP BY amt+1
SELECT CASE WHEN amt>5 THEN 'a' ELSE 'b' END AS k, COUNT(*) FROM u GROUP BY k
SELECT u.name FROM u JOIN o USING (id) GROUP BY id
SELECT country, ANY_VALUE(name) FROM u GROUP BY country
SELECT country, MAX(name) || country FROM u GROUP BY country
SELECT country, 1, NOW() FROM u GROUP BY country
SELECT country FROM u GROUP BY country HAVING EXISTS (SELECT 1 FROM o WHERE o.status=u.country)
CREATE VIEW w2 AS SELECT name, COUNT(*) AS n FROM u GROUP BY id
SELECT country, (SELECT COUNT(*) FROM o WHERE o.uid=ANY_VALUE(u.id)) FROM u GROUP BY country
SELECT country FROM u GROUP BY country HAVING EXISTS (SELECT 1 FROM o WHERE o.uid=ANY_VALUE(u.id))
SELECT COUNT(*), (SELECT MAX(total) FROM o WHERE o.uid=ANY_VALUE(u.id)) FROM u
SELECT (SELECT status FROM o WHERE o.id=u.amt) AS x, COUNT(*) FROM u GROUP BY x
SELECT (SELECT status FROM o WHERE o.id=u.amt) AS x, COUNT(*) FROM u GROUP BY 1
SELECT (SELECT status FROM o WHERE o.id=u.amt) AS x, COUNT(*) FROM u GROUP BY (SELECT status FROM o WHERE o.id=u.amt)
SELECT COALESCE((SELECT status FROM o WHERE o.id=u.amt),'x') AS x, COUNT(*) FROM u GROUP BY (SELECT status FROM o WHERE o.id=amt)
SELECT u.id FROM u JOIN o USING (id) GROUP BY id
SELECT id FROM u JOIN o USING (id) GROUP BY u.id
SELECT o.status FROM u RIGHT JOIN o USING (id) GROUP BY id
SELECT big.note FROM u JOIN big USING (id) GROUP BY id
SELECT u.name FROM u NATURAL JOIN (SELECT id, total FROM o) o GROUP BY id
SELECT country, (SELECT MAX(u.amt) FROM o) FROM u GROUP BY country
SELECT country, (SELECT ANY_VALUE(u.amt) FROM o) FROM u GROUP BY country
SELECT country, MAX((SELECT total FROM o WHERE o.id=u.id)) FROM u GROUP BY country
SELECT * FROM (SELECT a, b FROM cp) d GROUP BY a, b
SELECT d.*, COUNT(*) FROM (SELECT a, b FROM cp) d GROUP BY d.a, d.b
SELECT * FROM u JOIN one USING (id) GROUP BY u.id
SELECT UPPER(country) FROM u GROUP BY UPPER(country) HAVING UPPER(country)='X' ORDER BY UPPER(country)
SELECT id, ANY_VALUE(name) FROM u GROUP BY ROLLUP(id)
SELECT id, name FROM u GROUP BY ROLLUP(id, name)
SELECT DATE_TRUNC('month', ts), COUNT(*) FROM u GROUP BY DATE_TRUNC('month', ts)
SELECT country FROM u GROUP BY country HAVING (SELECT COUNT(*) FROM o WHERE o.uid=id)>1
SELECT country, (SELECT o.total AS amt FROM o ORDER BY amt LIMIT 1) FROM u GROUP BY country
SELECT country, (SELECT o.total AS amt FROM o UNION ALL SELECT 1 ORDER BY amt LIMIT 1) FROM u GROUP BY country
SELECT CONVERT_TO(country,'UTF8'), COUNT(*) FROM u GROUP BY country
SELECT ROUND(DIV(CAST(amt AS DECIMAL)*1000000000, NULLIF(id,0))*0.000000001,4), COUNT(*) FROM u GROUP BY DIV(CAST(amt AS DECIMAL)*1000000000, NULLIF(id,0))*0.000000001
SELECT u.country, o.status, COUNT(*) FROM u, o WHERE o.uid=u.id GROUP BY u.country, o.id
SELECT country, name FROM u WHERE country='x' GROUP BY country, id
""".strip().splitlines()

_REFUSED = """
SELECT name, COUNT(*) FROM u GROUP BY country
SELECT name, COUNT(*) FROM u GROUP BY email
SELECT * FROM u GROUP BY country
SELECT c FROM cp GROUP BY a
SELECT cp.a, cp.b, c FROM cp GROUP BY a
SELECT y FROM nk GROUP BY x
SELECT name FROM v GROUP BY id
SELECT d.name FROM (SELECT * FROM u) d GROUP BY d.id
SELECT d.name FROM (SELECT id, name FROM u GROUP BY id) d GROUP BY d.id
WITH d AS (SELECT * FROM u) SELECT name FROM d GROUP BY id
SELECT name FROM u GROUP BY id+0
SELECT o.id, o.status, u.name FROM o LEFT JOIN u ON u.id=o.uid GROUP BY o.id
SELECT o.uid, u.name FROM o JOIN u ON u.id=o.uid GROUP BY o.uid
SELECT name, COUNT(*) FROM u WHERE name='x' GROUP BY country
SELECT name, COUNT(*) FROM u WHERE id=1 GROUP BY country
SELECT id, name FROM u GROUP BY ROLLUP(id)
SELECT country, (SELECT COUNT(*) FROM o WHERE o.uid=u.id) FROM u GROUP BY country
SELECT country FROM u GROUP BY country HAVING name='x'
SELECT country FROM u GROUP BY country ORDER BY name
SELECT country, SUM(amt) OVER () FROM u GROUP BY country
SELECT country, ROW_NUMBER() OVER (ORDER BY name) FROM u GROUP BY country
SELECT country FROM u GROUP BY UPPER(country)
SELECT TO_CHAR(ts,'YYYY-MM') AS m, COUNT(*) FROM u GROUP BY TO_CHAR(ts,'YYYY')
SELECT 1+amt, COUNT(*) FROM u GROUP BY amt+1
SELECT CASE WHEN amt>5 THEN 'a' ELSE 'b' END AS k, amt FROM u GROUP BY k
SELECT country AS name, COUNT(*) FROM u GROUP BY name
SELECT u.name, o.name FROM u JOIN (SELECT id, status AS name FROM o) o USING (id) GROUP BY id
SELECT o.status FROM u JOIN o USING (id) GROUP BY id
SELECT o.status FROM u LEFT JOIN o USING (id) GROUP BY id
SELECT u.name FROM u RIGHT JOIN o USING (id) GROUP BY id
SELECT a.name, b.name FROM u a JOIN u b ON a.id=b.id GROUP BY a.id
SELECT DISTINCT name FROM u GROUP BY country
SELECT name FROM u GROUP BY country LIMIT 0
SELECT country FROM u GROUP BY country HAVING COUNT(*)>1 AND country<>name
SELECT x.id, (SELECT name FROM u WHERE u.id=x.id GROUP BY country) FROM o x
SELECT EXISTS(SELECT 1 FROM o WHERE o.uid=u.id) FROM u GROUP BY country
SELECT country FROM u GROUP BY country HAVING EXISTS (SELECT 1 FROM o WHERE o.uid=u.id)
INSERT INTO nk SELECT amt, COUNT(*) FROM u GROUP BY country
CREATE VIEW w1 AS SELECT name, COUNT(*) AS n FROM u GROUP BY country
SELECT UPPER(country), (SELECT COUNT(*) FROM o WHERE o.status=UPPER(u.country)) FROM u GROUP BY UPPER(country)
SELECT COUNT(*), (SELECT MAX(total) FROM o WHERE o.uid=u.id) FROM u
SELECT o.id FROM u JOIN o USING (id) GROUP BY id
SELECT id FROM u JOIN o USING (id) GROUP BY o.id
SELECT o.total FROM u NATURAL JOIN (SELECT id, total FROM o) o GROUP BY id
SELECT u.name FROM u JOIN big USING (id) GROUP BY id
SELECT u.name FROM u LEFT JOIN big USING (id) GROUP BY id
SELECT country, (SELECT SUM(o.total*u.amt) FROM o) FROM u GROUP BY country
SELECT * FROM (SELECT a, b FROM cp) d GROUP BY a
SELECT * FROM u JOIN o USING (id) GROUP BY u.id
SELECT * FROM u JOIN one USING (id) GROUP BY one.id
SELECT country, COUNT(*) OVER w FROM u GROUP BY country WINDOW w AS (PARTITION BY name)
SELECT UPPER(country) FROM u GROUP BY UPPER(country) ORDER BY country
SELECT country, (SELECT x.n FROM (SELECT COUNT(*) AS n FROM o WHERE o.uid=u.id) x) FROM u GROUP BY country
SELECT country, (WITH c AS (SELECT COUNT(*) AS n FROM o WHERE o.uid=u.id) SELECT n FROM c) FROM u GROUP BY country
SELECT name FROM u GROUP BY country, UPPER(name)
SELECT TO_CHAR(ts,'YYYY-MM') AS m, country FROM u GROUP BY m, country HAVING ts IS NOT NULL
""".strip().splitlines()


@pytest.mark.parametrize("sql", _REFUSED)
def test_what_aurora_dsql_refuses_needs_a_review(sql: str) -> None:
    (note,) = _grouping(sql)
    assert "42803" in note and "ANY_VALUE(" in note


@pytest.mark.parametrize("sql", _ACCEPTED)
def test_what_aurora_dsql_accepts_is_not_reported(sql: str) -> None:
    assert _grouping(sql) == []


# ---------------------------------------------------------------------------
# What the note says
# ---------------------------------------------------------------------------


def test_the_note_names_the_primary_key_and_does_not_advise_it() -> None:
    (note,) = _grouping("SELECT name, COUNT(*) FROM u WHERE name = 'secret' GROUP BY country")
    assert note.startswith(
        "name is read outside an aggregate, and neither it nor the whole primary key of its table on Aurora DSQL (id) "
        "is in the GROUP BY. Aurora DSQL refuses it (42803)."
    )
    assert "UNIQUE NOT NULL key in the GROUP BY" in note and "the WHERE clause fixes" in note
    assert "without ONLY_FULL_GROUP_BY" in note
    assert "Add it to the GROUP BY where each group has one value, or write ANY_VALUE(name)" in note
    assert note.endswith("Adding the primary key makes each row of the table a group.")
    assert "secret" not in note
    # A part of the key is in the GROUP BY: the rest of it changes no group where that part is unique.
    (note,) = _grouping("SELECT c FROM cp GROUP BY a")
    assert "the whole primary key of its table on Aurora DSQL (a, b)" in note
    assert note.endswith("If the grouped columns already identify one row of the table, add only b.")


def test_the_note_on_several_columns_and_on_a_star() -> None:
    (note,) = _grouping("SELECT name, email, name FROM u GROUP BY country")
    assert note.startswith("name, email are read outside an aggregate, and neither they nor the whole primary key of their table on Aurora DSQL (id) are")
    (note,) = _grouping("SELECT u.* FROM u GROUP BY country")
    assert note.startswith("u.* is read outside an aggregate")
    assert "Add its columns to the GROUP BY" in note and "ANY_VALUE() of each column you need" in note


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT y FROM nk GROUP BY x",
        "SELECT name FROM v GROUP BY id",
        "SELECT d.name FROM (SELECT * FROM u) d GROUP BY d.id",
        "WITH d AS (SELECT * FROM u) SELECT name FROM d GROUP BY id",
    ],
)
def test_the_note_on_a_source_without_a_primary_key(sql: str) -> None:
    (note,) = _grouping(sql)
    assert "its source (a derived table, a CTE, a view or a table without a primary key) has none" in note
    assert "Adding the primary key" not in note


def test_the_note_on_a_rollup() -> None:
    # MySQL accepts name for a grouped id, also in the subtotals.
    for sql in ("SELECT id, name FROM u GROUP BY id WITH ROLLUP", "SELECT country, name FROM u GROUP BY country WITH ROLLUP"):
        (note,) = _grouping(sql)
        assert "ROLLUP also returns subtotals" in note and "Write ANY_VALUE(name)." in note
        assert "returns more subtotals" in note


def test_the_notes_on_a_rollup_do_not_contradict_each_other() -> None:
    result = _converter().convert("SELECT id, name FROM u GROUP BY id WITH ROLLUP")
    refused, rollup = [warning.message for warning in result.warnings]
    assert "Aurora DSQL refuses it (42803)" in refused
    assert "Aurora DSQL accepts ROLLUP, but" in rollup and "runs it" not in rollup


def test_the_note_after_a_key_change_names_what_to_add() -> None:
    edits = {"shop.u": f"CREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY (country, id));"}
    (note,) = _grouping("SELECT u.*, COUNT(o.id) FROM u JOIN o ON o.uid = u.id GROUP BY u.id", _converter(edits=edits))
    assert "the whole primary key of its table on Aurora DSQL (country, id)" in note
    assert note.endswith("If the grouped columns already identify one row of the table, add only country.")
    assert _grouping("SELECT u.*, COUNT(o.id) FROM u JOIN o ON o.uid = u.id GROUP BY u.id, u.country", _converter(edits=edits)) == []


def test_columns_refused_for_different_reasons_have_a_note_each() -> None:
    notes = _grouping("SELECT u.name, o.status, d.n FROM u, o, (SELECT id, amt AS n FROM u) d GROUP BY u.country, d.id")
    assert [note.split(" ", 1)[0] for note in notes] == ["u.name", "o.status", "d.n"]
    assert "no column of its table is in the GROUP BY" in notes[1]


# ---------------------------------------------------------------------------
# An expression in the GROUP BY, as the converter writes it
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT DATE(ts), COUNT(*) FROM u GROUP BY DATE(ts)",
        "SELECT DATE(ts) AS d, COUNT(*) FROM u GROUP BY d HAVING d > '2024-01-01' ORDER BY d DESC",
        "SELECT YEAR(ts), MONTH(ts), COUNT(*) FROM u GROUP BY YEAR(ts), MONTH(ts)",
        "SELECT YEAR(ts) * 100 + MONTH(ts), COUNT(*) FROM u GROUP BY YEAR(ts), MONTH(ts)",
        "SELECT DATE_FORMAT(ts, '%Y-%m') AS ym, SUM(amt) FROM u GROUP BY DATE_FORMAT(ts, '%Y-%m')",
        "SELECT DATE_FORMAT(ts, '%Y-%m'), SUM(amt) FROM u GROUP BY 1 ORDER BY DATE_FORMAT(ts, '%Y-%m')",
        "SELECT CONCAT(UPPER(country), 'x'), COUNT(*) FROM u GROUP BY UPPER(country)",
        "SELECT IFNULL(country, '-') AS c, COUNT(*) FROM u GROUP BY IFNULL(u.country, '-')",
        "SELECT IF(amt > 5, 'a', 'b') AS k, COUNT(*) FROM u GROUP BY IF(amt > 5, 'a', 'b')",
        "SELECT CAST(amt / 10 AS SIGNED), COUNT(*) FROM u GROUP BY CAST(amt / 10 AS SIGNED)",
        "SELECT amt DIV 10, COUNT(*) FROM u GROUP BY (amt DIV 10)",
        "SELECT LEFT(country, 2) c2, COUNT(*) FROM u GROUP BY c2 WITH ROLLUP",
        # Written GROUP BY country, GROUP BY id: a column of its own.
        "SELECT country, COUNT(*) FROM u GROUP BY BINARY country",
        "SELECT id, name FROM u GROUP BY +id",
    ],
)
def test_an_expression_in_the_group_by_is_read_as_grouped(sql: str) -> None:
    assert _grouping(sql) == []


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT ts, COUNT(*) FROM u GROUP BY DATE(ts)", "ts"),
        ("SELECT YEAR(ts), COUNT(*) FROM u GROUP BY MONTH(ts)", "ts"),
        ("SELECT DATE_FORMAT(ts, '%Y-%m'), COUNT(*) FROM u GROUP BY DATE_FORMAT(ts, '%Y')", "ts"),
        ("SELECT UPPER(name), COUNT(*) FROM u GROUP BY UPPER(country)", "name"),
        ("SELECT name, DATE(ts) FROM u GROUP BY DATE(ts)", "name"),
    ],
)
def test_a_column_beside_another_expression_of_it_is_reported(sql: str, named: str) -> None:
    (note,) = _grouping(sql)
    assert note.startswith(f"{named} is read outside an aggregate")


# ---------------------------------------------------------------------------
# What a query reads, told as Aurora DSQL tells it (each statement was run there)
# ---------------------------------------------------------------------------

_SHOP = [
    _table("orders", ["id"], "id", id="int", customer_id="int", total="decimal(10,2)", status="varchar(9)",
           created_at="datetime", d="datetime", store_id="int", qty="int"),
    _table("customers", ["id"], "id", id="int", name="varchar(20)", first_name="varchar(20)", last_name="varchar(20)",
           status="varchar(9)", created_at="datetime", email="varchar(50)"),
    _table("products", ["id"], "id", id="int", name="varchar(20)", category_id="int", price="decimal(10,2)"),
    _table("order_items", ["id"], "id", id="int", order_id="int", product_id="int", qty="int", price="decimal(10,2)"),
    _table("users", ["id"], "id", id="int", country="varchar(9)", name="varchar(20)", age="int", active="tinyint(1)",
           bal="decimal(10,2)", born="date", ts="datetime"),
    _table("settings", ["id"], id="int", theme="varchar(9)", country="varchar(9)"),
]
_SHOP_VIEWS = [
    ViewDef(name="shop.v_orders", definition=(
        "select `shop`.`orders`.`id` AS `id`,`shop`.`orders`.`customer_id` AS `customer_id`,"
        "`shop`.`orders`.`created_at` AS `created_at`,`shop`.`orders`.`total` AS `total` from `shop`.`orders`"
    )),
]
_OF_ORDERS = "FROM orders o JOIN customers c ON c.id = o.customer_id"
_OF_VIEW = "FROM v_orders v JOIN customers c ON c.id = v.customer_id"
_OF_DERIVED = "FROM orders o JOIN (SELECT id, name FROM customers) c ON c.id = o.customer_id"
_CUSTOMER = "SELECT c.name FROM customers c WHERE c.id = o.customer_id"


def _shop() -> QueryConverter:
    return _converter(_SHOP, _SHOP_VIEWS)


@pytest.mark.parametrize(
    "sql",
    [
        # One value that MySQL spells two ways and the converter one.
        "SELECT CAST(created_at AS DATE), COUNT(*) FROM orders GROUP BY DATE(created_at)",
        "SELECT CONVERT(created_at, DATE), COUNT(*) FROM orders GROUP BY DATE(created_at)",
        "SELECT DATE_ADD(ts, INTERVAL 1 DAY), COUNT(*) FROM users GROUP BY ts + INTERVAL 1 DAY",
        "SELECT IF(age > 5, 'a', 'b'), COUNT(*) FROM users GROUP BY CASE WHEN age > 5 THEN 'a' ELSE 'b' END",
        "SELECT name, COUNT(*) FROM users GROUP BY CONCAT(name)",
        "SELECT CONCAT(name, ' ', country), COUNT(*) FROM users GROUP BY CONCAT(name, ' '), country",
        "SELECT CONCAT('Mr ', CONCAT(name, ' ', country)), COUNT(*) FROM users GROUP BY CONCAT(name, ' ', country)",
        "SELECT 100 * MOD(age, 7), COUNT(*) FROM users GROUP BY MOD(age, 7)",
        # A cast to the type the column has there is the column.
        "SELECT born, COUNT(*) FROM users GROUP BY DATE(born)",
        "SELECT ts, COUNT(*) FROM users GROUP BY CAST(ts AS DATETIME)",
        "SELECT id, name FROM users GROUP BY CAST(id AS SIGNED)",
        # Two parentheses around a subquery.
        f"SELECT (({_CUSTOMER})) AS customer, SUM(o.total) FROM orders o GROUP BY ({_CUSTOMER})",
        f"SELECT ({_CUSTOMER}) AS customer, SUM(o.total) FROM orders o GROUP BY (({_CUSTOMER}))",
        "SELECT active = 1 AND (age > 5 AND bal > 1), COUNT(*) FROM users GROUP BY age > 5 AND bal > 1, active",
        # A name alone in ORDER BY is an output's first: created_at is what CAST(created_at AS date) is called.
        "SELECT DATE(created_at), COUNT(*) FROM orders GROUP BY DATE(created_at) ORDER BY created_at",
        f"SELECT v.id, COUNT(*) {_OF_VIEW} GROUP BY v.id ORDER BY id",
        f"SELECT v.id, COUNT(*) {_OF_VIEW} GROUP BY v.id HAVING id > 3",
        f"SELECT v.created_at, COUNT(*) {_OF_VIEW} GROUP BY v.created_at ORDER BY created_at",
        "SELECT x.id, c.name, COUNT(*) FROM audit_log x JOIN customers c ON c.id = x.customer_id "
        "GROUP BY x.id, c.name ORDER BY id",
        # An alias that two of the tables have as a column.
        f"SELECT CONCAT(c.first_name, ' ', c.last_name) AS `Name`, SUM(i.qty) AS `Qty` {_OF_ORDERS} "
        "JOIN order_items i ON i.order_id = o.id JOIN products p ON p.id = i.product_id GROUP BY `Name`",
        f"SELECT DATE(o.d) AS `Created_At`, COUNT(*) {_OF_ORDERS} GROUP BY `Created_At`",
        "SELECT age AS `Name`, COUNT(*) FROM users GROUP BY `Name`",
        f"SELECT YEAR(o.d) AS y, COUNT(*) {_OF_ORDERS} GROUP BY YEAR(d)",
    ],
)
def test_what_aurora_dsql_reads_as_grouped_is_not_reported(sql: str) -> None:
    assert _grouping(sql, _shop()) == []


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT ts, COUNT(*) FROM users GROUP BY DATE(ts)", "ts"),
        ("SELECT DATE(created_at), COUNT(*) FROM orders GROUP BY DATE(created_at) ORDER BY orders.created_at",
         "orders.created_at"),
        # The left part of a longer AND or OR is no expression of its own.
        ("SELECT age > 5 AND bal > 1 AND active = 1, COUNT(*) FROM users GROUP BY age > 5 AND bal > 1, active", "age, bal"),
        ("SELECT (age > 5 OR bal > 1) OR active = 1, COUNT(*) FROM users GROUP BY (age > 5 OR bal > 1), active", "age, bal"),
        # The columns of a view, which has no primary key.
        ("SELECT * FROM v_orders GROUP BY id", "v_orders.*"),
        ("SELECT v.*, COUNT(*) FROM v_orders v GROUP BY v.id", "v.*"),
        ("SELECT customer_id AS total, COUNT(*) FROM v_orders GROUP BY total", "customer_id"),
        ("SELECT customer_id, (SELECT COUNT(*) FROM order_items WHERE order_items.order_id = total) FROM v_orders "
         "GROUP BY customer_id", "total"),
        # The column of the one table is not the other's, whatever other column has no qualifier.
        (f"SELECT YEAR(o.created_at) AS oy, YEAR(c.created_at) AS cy, SUM(total) {_OF_ORDERS} GROUP BY YEAR(o.created_at)",
         "c.created_at"),
        # MySQL and Aurora DSQL read a GROUP BY name as a column first, but not "Name".
        ("SELECT age AS Name, COUNT(*) FROM users GROUP BY Name", "age"),
        ("SELECT country, (SELECT name) FROM users GROUP BY country", "name"),
    ],
)
def test_what_aurora_dsql_reads_as_ungrouped_is_reported(sql: str, named: str) -> None:
    (note,) = _grouping(sql, _shop())
    assert note.startswith((f"{named} is read outside an aggregate", f"{named} are read outside an aggregate"))


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        (f"SELECT o.id, SUM(o.total) {_OF_DERIVED} GROUP BY o.id ORDER BY id", None),
        (f"SELECT o.id, SUM(o.total) {_OF_DERIVED} GROUP BY o.id HAVING id > 100", None),
        (f"SELECT YEAR(o.created_at) AS oy, YEAR(c.created_at) AS cy, SUM(total) {_OF_ORDERS} GROUP BY YEAR(o.created_at)",
         "c.created_at"),
        # A subtotal has no primary key, whatever key the table has.
        ("SELECT id, name FROM products GROUP BY ROLLUP(id)", "name"),
        ("SELECT id, name FROM products GROUP BY id WITH ROLLUP", "name"),
        ("SELECT id, SUM(price) FROM products GROUP BY ROLLUP(id)", None),
    ],
)
def test_without_an_inventory(sql: str, named: "Optional[str]") -> None:
    notes = _grouping(sql, QueryConverter(source_type=SourceType.MYSQL))
    assert [note.split(" is read", 1)[0] for note in notes] == ([named] if named else [])


@pytest.mark.parametrize(
    ("left", "right", "accepted"),
    [
        # Which table has the one column of JOIN, LEFT JOIN and RIGHT JOIN ... USING: a, b or neither.
        ("int", "int", "aab"),
        ("int", "bigint", "b-b"),
        ("bigint", "int", "aa-"),
        ("int identity", "int", "aa-"),
        ("int identity", "bigint", "aab"),
        ("bigint", "bigint unsigned", "---"),
        ("bigint unsigned", "decimal(20,0)", "aab"),
        ("decimal(10,2)", "double", "b-b"),
        ("varchar(9)", "varchar(9)", "aab"),
        ("varchar(9)", "varchar(20)", "---"),
        ("enum('a')", "varchar(9)", "aa-"),
        ("char(5)", "varchar(9)", "---"),
        ("date", "datetime", "b-b"),
        ("datetime", "timestamp", "b-b"),
    ],
)
def test_the_one_column_of_a_using_join_is_the_measured_ones(left: str, right: str, accepted: str) -> None:
    def key(name: str, declared: str, other: str) -> TableDef:
        columns = {"id": declared.replace(" identity", ""), other: "int"}
        return _table(name, ["id"], "id" if "identity" in declared else None, **columns)

    converter = _converter([key("a", left, "x"), key("b", right, "y")])
    for join, table in zip(("JOIN", "LEFT JOIN", "RIGHT JOIN"), accepted):
        for name, column in (("a", "x"), ("b", "y")):
            notes = _grouping(f"SELECT id, {name}.{column} FROM a {join} b USING (id) GROUP BY id", converter)
            assert bool(notes) is (name != table), (join, name, notes)


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        ("SELECT id, name, theme, COUNT(*) FROM users JOIN settings USING (id) GROUP BY id", "theme"),
        ("SELECT id, u.name, s.theme, COUNT(*) FROM users u JOIN settings s USING (id) GROUP BY u.id", "s.theme"),
        ("SELECT * FROM users JOIN settings USING (id) GROUP BY id", "settings.*"),
        ("SELECT id, name, COUNT(*) FROM settings LEFT JOIN users USING (id) GROUP BY id", "name"),
        ("SELECT id, name, COUNT(*) FROM settings JOIN users USING (id) GROUP BY id", None),
    ],
)
def test_a_join_on_int_keys_is_judged(sql: str, named: "Optional[str]") -> None:
    notes = _grouping(sql, _shop())
    assert [note.split(" is read", 1)[0] for note in notes] == ([named] if named else [])


# ---------------------------------------------------------------------------
# What the converter writes for a call that is an operator on Aurora DSQL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        ("SELECT 100 * MOD(a, 7) FROM t", "SELECT 100 * (a % 7) FROM t"),
        ("SELECT SUM(a * MOD(a, 2)) FROM t", "SELECT SUM(a * (a % 2)) FROM t"),
        ("SELECT -MOD(a, 7) FROM t", "SELECT -(a % 7) FROM t"),
        ("UPDATE t SET a = 100 * MOD(a, 7)", "UPDATE t SET a = 100 * (a % 7)"),
        # Read alike with or without them.
        ("SELECT MOD(a, 7) * 100, 100 - MOD(a, 7), 100 * (a % 7) FROM t", "SELECT a % 7 * 100, 100 - a % 7, 100 * (a % 7) FROM t"),
        ("SELECT CONCAT('a', CONCAT(b, 'c')) FROM t", "SELECT 'a' || (b || 'c') FROM t"),
        ("SELECT CONCAT(CONCAT('a', b), 'c') FROM t", "SELECT 'a' || b || 'c' FROM t"),
    ],
)
def test_a_nested_call_keeps_its_parentheses(sql: str, written: str) -> None:
    tables = [_table("t", ["id"], id="bigint", a="int", b="varchar(9)")]
    assert _converter(tables, []).convert(sql).converted_sql == written


def test_a_nested_call_keeps_its_parentheses_in_a_view() -> None:
    view = ViewDef(name="shop.w", definition="select (100 * mod(`u`.`amt`,7)) AS `k` from `shop`.`u`")
    (converted,) = SchemaConverter().convert(SourceInventory(tables=_TABLES, views=[view])).views
    assert '(100 * ("u"."amt" % 7))' in "".join(converted.target_ddl.split()).replace("*", " * ").replace("%", " % ")


# ---------------------------------------------------------------------------
# Tables of one name in two databases
# ---------------------------------------------------------------------------

_TWO_DATABASES = "SELECT id, name FROM {} GROUP BY id"


@pytest.mark.parametrize(
    ("known", "views", "edits"),
    [
        (_table("shop.u", ["id"], id="binary(16)", country="varchar(9)", name="varchar(20)"), [], None),
        (_table("shop.u", ["id"], id="int", country="varchar(9)", name="varchar(20)"), [],
         {"shop.u": "CREATE TABLE shop.u (id integer, country varchar(9), name varchar(20));\n"
                    "ALTER TABLE shop.u ADD PRIMARY KEY (id);"}),
        (_table("shop.u", ["id"], id="binary(16)", country="varchar(9)", name="varchar(20)"),
         [ViewDef(name="crm.u", definition="select 1 AS `id`,2 AS `name`")], None),
    ],
)
def test_a_key_not_known_is_not_the_one_of_another_database(
    known: TableDef, views: "list[ViewDef]", edits: "Optional[dict[str, str]]"
) -> None:
    other = _table("crm.u", ["code"], code="int", id="int", country="varchar(9)", name="varchar(20)")
    converter = _converter([known] if views else [known, other], views, edits=edits)
    assert _grouping(_TWO_DATABASES.format("u"), converter) == []
    assert _grouping(_TWO_DATABASES.format("shop.u"), converter) == []
    assert len(_grouping(_TWO_DATABASES.format("crm.u"), converter)) == 1


def test_a_key_not_known_is_not_the_one_of_a_name_in_another_case() -> None:
    converter = _converter([
        _table("Users", ["id"], id="binary(16)", name="varchar(20)"), _table("users", ["k"], k="int", id="int", name="varchar(20)"),
    ], [])
    assert _grouping("SELECT id, name FROM shop.`Users` GROUP BY id", converter) == []
    assert len(_grouping("SELECT id, name FROM shop.`users` GROUP BY id", converter)) == 1


def test_a_column_named_with_its_database_is_that_ones() -> None:
    tables = [
        _table(name, ["id"], id="int", status="varchar(9)", qty="int") for name in ("shop.orders", "crm.orders")
    ]
    body = (
        "select `shop`.`orders`.`id` AS `id`,(select `crm`.`orders`.`status` from `crm`.`orders` where "
        "(`crm`.`orders`.`id` = `shop`.`orders`.`id`) group by `crm`.`orders`.`status` having "
        "(count(0) > `shop`.`orders`.`qty`) limit 1) AS `s` from `shop`.`orders`"
    )
    assert _grouping(body, _converter(tables, [])) == []
    (view,) = SchemaConverter().convert(
        SourceInventory(tables=tables, views=[ViewDef(name="shop.w", definition=body)])
    ).views
    assert view.warnings == []


# ---------------------------------------------------------------------------
# What is not known is not judged
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT name, COUNT(*) FROM users GROUP BY country",
        "SELECT x.name, COUNT(*) FROM other.u x GROUP BY x.country",
        "SELECT bio, COUNT(*) FROM u JOIN users USING (id) GROUP BY country",
        "SELECT users.bio, COUNT(*) FROM u JOIN users USING (id) GROUP BY u.country, users.plan",
        # An id whose type is not known: a table can have it as an identity, of another type.
        "SELECT u.name FROM (SELECT id FROM o) x JOIN u USING (id) GROUP BY id",
    ],
)
def test_a_table_or_a_join_it_cannot_tell_is_not_judged(sql: str) -> None:
    assert _grouping(sql) == []


@pytest.mark.parametrize("sql", ["SELECT name, COUNT(*) FROM u GROUP BY country", "SELECT u.name FROM u GROUP BY u.country"])
def test_without_primary_keys_a_grouped_table_is_not_judged(sql: str) -> None:
    assert _grouping(sql, _converter(keys=False)) == []
    assert _grouping(sql, QueryConverter(source_type=SourceType.MYSQL)) == []


def test_one_name_in_two_databases_is_not_guessed_at() -> None:
    other = TableDef(name="crm.u", columns=[ColumnDef(name="name", mysql_type="varchar(9)")], primary_key=["name"])
    converter = _converter([*_TABLES, other])
    assert _grouping("SELECT name, COUNT(*) FROM u GROUP BY country", converter) == []
    assert len(_grouping("SELECT name, COUNT(*) FROM shop.u GROUP BY country", converter)) == 1


def test_a_postgresql_statement_is_not_judged() -> None:
    converter = QueryConverter(
        source_type=SourceType.POSTGRES,
        column_types=tuple(table_type_index(_TABLES).values()),
        primary_keys=tuple(primary_key_index(_TABLES, _VIEWS).values()),
    )
    assert _grouping("SELECT name, COUNT(*) FROM u GROUP BY country", converter) == []


# ---------------------------------------------------------------------------
# The primary key the table has on Aurora DSQL
# ---------------------------------------------------------------------------

_BY_ID = "SELECT id, name FROM u GROUP BY id"
_BY_COUNTRY_ID = "SELECT country, id, name FROM u GROUP BY country, id"
_COLUMNS = "id bigint, email varchar(50), country varchar(9), name varchar(20), amt integer, ts timestamp"


@pytest.mark.parametrize(
    ("edit", "by_id", "by_country_id"),
    [
        (f"CREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY (id));", False, False),
        # The composite key the key picker writes.
        (f'CREATE SCHEMA IF NOT EXISTS shop;\n\nCREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY ("country", "id"));', True, False),
        (f"CREATE TABLE shop.u ({_COLUMNS});", True, True),
        # It cannot be told: not judged.
        ("CREATE TABLE shop.u (", False, False),
        (f"CREATE TABLE shop.u ({_COLUMNS}); ALTER TABLE shop.u ADD PRIMARY KEY (id);", False, False),
    ],
)
def test_the_key_an_edit_gives_the_table_is_the_one(edit: str, by_id: bool, by_country_id: bool) -> None:
    converter = _converter(edits={"shop.u": edit})
    assert bool(_grouping(_BY_ID, converter)) is by_id
    assert bool(_grouping(_BY_COUNTRY_ID, converter)) is by_country_id


def test_the_script_schema_conversion_writes_changes_no_key() -> None:
    edits = {t.name: SchemaConverter().convert_table(t).target_ddl for t in _TABLES}
    assert query_primary_keys(_TABLES, _VIEWS, edits) == query_primary_keys(_TABLES, _VIEWS)


def test_a_key_aurora_dsql_refuses_is_not_known() -> None:
    wide = [f"k{i}" for i in range(9)]
    tables = [
        _table("bin", ["id"], id="binary(16)", name="varchar(9)", kind="int"),
        _table("wide", wide, **dict.fromkeys(wide, "int"), name="varchar(9)"),
    ]
    assert {key.name: key.columns for key in primary_key_index(tables).values()} == {"shop.bin": None, "shop.wide": None}
    converter = _converter(tables)
    assert _grouping("SELECT name FROM bin GROUP BY kind", converter) == []
    assert _grouping("SELECT name FROM wide GROUP BY k1", converter) == []


# ---------------------------------------------------------------------------
# A view: Schema Conversion and Evaluation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "named"),
    [
        ("select `shop`.`u`.`name` AS `name`,count(0) AS `n` from `shop`.`u` group by `shop`.`u`.`country`", "name"),
        ("select `v`.`name` AS `name` from `shop`.`v` group by `v`.`id`", "name"),
        ("select `shop`.`u`.`name` AS `name`,count(0) AS `n` from `shop`.`u` group by `shop`.`u`.`id`", None),
        ("select cast(`shop`.`u`.`ts` as date) AS `d`,count(0) AS `n` from `shop`.`u` "
         "group by cast(`shop`.`u`.`ts` as date)", None),
        ("select year(`shop`.`u`.`ts`) AS `y`,count(0) AS `n` from `shop`.`u` group by `y`", None),
    ],
)
def test_a_view_is_graded_as_a_query_is(body: str, named: "Optional[str]") -> None:
    view = ViewDef(name="shop.w", definition=body)
    inventory = SourceInventory(tables=_TABLES, views=[*_VIEWS, view])
    (converted,) = [v for v in SchemaConverter().convert(inventory).views if v.view == "shop.w"]
    notes = [w.message for w in converted.warnings if "read outside an aggregate" in w.message]
    items = [
        item for item in CompatibilityAssessor().assess(inventory).items
        if item.object_name == "shop.w" and item.classification is Classification.MANUAL
    ]
    if named is None:
        assert notes == [] and items == []
    else:
        assert len(notes) == 1 and named in notes[0].split(" is read")[0] and "42803" in notes[0]
        assert any("read outside an aggregate" in item.risk for item in items)


@pytest.mark.parametrize(
    ("body", "flagged"),
    [
        ("select concat(`c`.`first_name`,' ',`c`.`last_name`) AS `Name`,`p`.`name` AS `Product`,sum(`i`.`qty`) AS `Qty` "
         "from ((`shop`.`customers` `c` join `shop`.`order_items` `i` on((`i`.`order_id` = `c`.`id`))) "
         "join `shop`.`products` `p` on((`p`.`id` = `i`.`product_id`))) group by `Name`,`Product`", False),
        ("select -((select max(`i`.`price`) from `shop`.`order_items` `i` where (`i`.`order_id` = `o`.`store_id`))) AS `x`,"
         "count(0) AS `n` from `shop`.`orders` `o` group by (select max(`i`.`price`) from `shop`.`order_items` `i` "
         "where (`i`.`order_id` = `o`.`store_id`))", False),
        ("select if((`u`.`age` > 5),'a','b') AS `k`,count(0) AS `n` from `shop`.`users` `u` group by "
         "(case when (`u`.`age` > 5) then 'a' else 'b' end)", False),
        ("select `u`.`born` AS `born`,count(0) AS `n` from `shop`.`users` `u` group by cast(`u`.`born` as date)", False),
        ("select ((`u`.`age` > 5) and (`u`.`bal` > 1) and (`u`.`active` = 1)) AS `k`,count(0) AS `n` from "
         "`shop`.`users` `u` group by ((`u`.`age` > 5) and (`u`.`bal` > 1)),`u`.`active`", True),
    ],
)
def test_a_stored_view_is_judged_by_what_the_converter_writes(body: str, flagged: bool) -> None:
    inventory = SourceInventory(tables=_SHOP, views=[ViewDef(name="shop.w", definition=body)])
    (converted,) = SchemaConverter().convert(inventory).views
    assert [w for w in converted.warnings if "read outside an aggregate" in w.message] == converted.warnings
    assert bool(converted.warnings) is flagged


def test_a_view_is_judged_by_the_key_schema_conversion_gives_the_table() -> None:
    from dsql_migrator.ui.conversion_memo import ConversionMemo

    by_id = "select `shop`.`u`.`id` AS `id`,`shop`.`u`.`name` AS `name` from `shop`.`u` group by `shop`.`u`.`id`"
    by_x = "select `shop`.`nk`.`x` AS `x`,`shop`.`nk`.`y` AS `y` from `shop`.`nk` group by `shop`.`nk`.`x`"
    inventory = SourceInventory(
        tables=_TABLES, views=[ViewDef(name="shop.by_id", definition=by_id), ViewDef(name="shop.by_x", definition=by_x)]
    )
    memo, edits = ConversionMemo(), {}

    def flagged() -> "list[str]":
        result = memo.conversion(inventory, SourceType.MYSQL, edits=edits)
        assert [w for view in result.views for w in view.warnings] == [
            w for w in result.warnings if w.object_name.startswith("shop.by_")
        ]
        return [view.view for view in result.views if view.warnings]

    assert flagged() == ["shop.by_x"]
    edits["shop.u"] = f"CREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY (country, id));"
    assert flagged() == ["shop.by_id", "shop.by_x"]
    edits["shop.nk"] = "CREATE TABLE shop.nk (x integer PRIMARY KEY, y integer);"
    assert flagged() == ["shop.by_id"]
    # The conversion itself is the source's: other readers share it.
    assert [view.view for view in memo.conversion(inventory, SourceType.MYSQL).views if view.warnings] == ["shop.by_x"]
    assert memo.conversion(inventory, SourceType.MYSQL, edits=edits) is memo.conversion(inventory, SourceType.MYSQL, edits=dict(edits))
    del edits["shop.u"], edits["shop.nk"]
    assert flagged() == ["shop.by_x"]


def test_the_schema_conversion_screen_reads_the_view_by_the_edited_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_migrator.ui import conversion_memo as cm
    from tests.test_conversion_memo import _Session

    body = "select `shop`.`u`.`id` AS `id`,`shop`.`u`.`name` AS `name` from `shop`.`u` group by `shop`.`u`.`id`"
    session = _Session(monkeypatch, SourceInventory(tables=_TABLES, views=[ViewDef(name="shop.w", definition=body)]))
    session.conv.generated_node_ids = ["view:shop.w"]
    session.conv.edited_target_ddls["shop.u"] = f"CREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY (country, id));"
    read: "list[bool]" = []
    conversion = cm.ConversionMemo.conversion

    def seen(self: object, *args: object, **kwargs: object) -> object:
        result = conversion(self, *args, **kwargs)  # type: ignore[arg-type]
        read.append(any("(country, id)" in warning.message for warning in result.views[0].warnings))
        return result

    monkeypatch.setattr(cm.ConversionMemo, "conversion", seen)
    session.render("schema")
    assert read and all(read)



def test_a_key_edited_in_the_list_is_in_the_notes_of_its_views_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    import nicegui.background_tasks as tasks

    from tests.test_schema_conversion_large_list import _Screen

    monkeypatch.setattr(tasks, "create", lambda coroutine, **_k: coroutine.close())
    table = _table("app.u", ["id"], id="bigint", country="varchar(9)", name="varchar(20)")
    table.columns[1].nullable = False
    body = "select `app`.`u`.`{0}` AS `{0}`,`app`.`u`.`name` AS `name` from `app`.`u` group by `app`.`u`.`{0}`"
    views = [ViewDef(name=f"app.by_{key}", definition=body.format(key)) for key in ("id", "country")]
    screen = _Screen(monkeypatch, inventory=SourceInventory(tables=[table], views=views))

    def noted() -> "list[str]":
        return [name for name, row in screen.rows.items() if "Review needed" in str(row.props.get("caption"))]

    def edit(old: str, new: str) -> None:
        row = screen.rows["app.u"]
        row.set_value(True)
        screen.click("Edit", row)
        (editor,) = [e for e in screen.of("CodeMirror") if old in e.value and e.enabled and "disable" not in e.props]
        editor.set_value(editor.value.replace(old, new))
        screen.click("Done", row)

    assert noted() == ["app.by_country"] and screen.renders == 1
    edit('PRIMARY KEY ("id")', 'PRIMARY KEY ("country")')
    assert noted() == ["app.by_id"] and screen.renders == 2
    assert screen.rows["app.u"].value and screen.button("Edit", screen.rows["app.u"])
    # An edit that changes no view's note draws its own row only.
    edit("VARCHAR(20)", "VARCHAR(40)")
    assert noted() == ["app.by_id"] and screen.renders == 2


def test_the_advice_on_sql_mode_names_the_step_that_flags() -> None:
    inventory = SourceInventory(tables=_TABLES, server_settings={"sql_mode": "STRICT_TRANS_TABLES"})
    (item,) = [i for i in CompatibilityAssessor().assess(inventory).items if "Without ONLY_FULL_GROUP_BY" in i.risk]
    assert "a view Evaluation flags" in item.recommendation
    assert "Query Converter before cut over: it flags the ones Aurora DSQL refuses" in item.recommendation


def test_positions_are_read_in_linear_time() -> None:
    from sqlglot import exp

    def reads(count: int) -> int:
        names = [f"c{i}" for i in range(count)]
        converter = _converter([_table("wide", ["id"], id="int", **dict.fromkeys(names, "int"))], [])
        seen = []
        star = exp.Expression.is_star.fget
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(exp.Expression, "is_star", property(lambda node: seen.append(1) or star(node)))
            sql = f"SELECT {', '.join(names)} FROM wide GROUP BY {', '.join(str(i + 1) for i in range(count))}"
            assert converter.convert(sql).classification is Classification.AUTO
        return len(seen)

    assert reads(200) < 3 * reads(100)


# ---------------------------------------------------------------------------
# The position of a column that a * lists
# ---------------------------------------------------------------------------

_LISTED = [
    _table("users", ["id"], id="bigint", email="varchar(50)", name="varchar(20)"),
    _table("orders", ["id"], id="bigint", user_id="bigint", status="varchar(9)", amount="decimal(10,2)"),
    _table("teams", ["id"], id="int", tname="varchar(9)"),
    _table("events", [], at="datetime", user_id="bigint", kind="varchar(9)"),
    _table("cp", ["a", "b"], a="int", b="int", c="int"),
    _table("info", ["id"], id="bigint", bio="varchar(9)"),
]
_ACTIVE = [ViewDef(name="shop.active", definition="select `shop`.`users`.`id` AS `id`,`shop`.`users`.`name` AS `name` from `shop`.`users`")]
_OF_ORDERS = "FROM orders o JOIN users u ON u.id = o.user_id GROUP BY"

# Run on Aurora DSQL.
_LISTED_ACCEPTED = f"""
SELECT * FROM orders GROUP BY 1
SELECT *, COUNT(*) FROM teams GROUP BY 1
SELECT *, COUNT(*) FROM events GROUP BY 1, 2, 3
SELECT * FROM cp GROUP BY 2, 1
SELECT * FROM active GROUP BY 1, 2
SELECT o.*, u.name {_OF_ORDERS} 1, 5
SELECT o.*, UPPER(u.name) {_OF_ORDERS} 1, 5
SELECT o.*, u.name {_OF_ORDERS} 1, u.id
SELECT o.*, u.name, u.id {_OF_ORDERS} 1, 6
SELECT u.name, o.* {_OF_ORDERS} 1, 2
SELECT * {_OF_ORDERS} 1, 5
SELECT o.*, u.*, o.id {_OF_ORDERS} 8, 5
SELECT o.*, COUNT(u.id) {_OF_ORDERS} 1
SELECT o.* FROM orders o GROUP BY 1 HAVING o.amount > 0
SELECT o.* FROM orders o GROUP BY 1 ORDER BY o.amount
SELECT d.*, users.name FROM (SELECT id, status FROM orders) d JOIN users ON users.id = d.id GROUP BY 1, 2, users.id
SELECT users.*, info.bio FROM users JOIN info USING (id) GROUP BY 1, info.id
""".strip().splitlines()

_LISTED_REFUSED = f"""
SELECT * FROM orders GROUP BY 2
SELECT * FROM orders GROUP BY 5
SELECT *, COUNT(*) FROM events GROUP BY 1
SELECT *, COUNT(*) FROM teams GROUP BY 2
SELECT * FROM cp GROUP BY 1
SELECT * FROM active GROUP BY 1
SELECT o.*, u.name {_OF_ORDERS} 1
SELECT o.*, u.name {_OF_ORDERS} 5
SELECT o.*, UPPER(u.name), u.name {_OF_ORDERS} 1, 5
SELECT o.*, u.id {_OF_ORDERS} 1, 2
SELECT u.name, o.* {_OF_ORDERS} 2
SELECT u.name, o.* {_OF_ORDERS} 1, 3
SELECT * {_OF_ORDERS} 1
SELECT o.*, u.*, o.id {_OF_ORDERS} 1, 6
SELECT o.*, COUNT(u.id) {_OF_ORDERS} 1 HAVING u.name <> ''
SELECT o.* FROM orders o GROUP BY 2 ORDER BY o.amount
SELECT d.*, users.name FROM (SELECT * FROM orders) d JOIN users ON users.id = d.id GROUP BY 1
SELECT * FROM (SELECT o.*, u.name {_OF_ORDERS} 1) d
SELECT * FROM users JOIN info USING (id) GROUP BY 1
SELECT * FROM users RIGHT JOIN info USING (id) GROUP BY 1
SELECT info.*, users.name FROM users JOIN info USING (id) GROUP BY 1
""".strip().splitlines()


@pytest.mark.parametrize(
    ("sql", "refused"), [(sql, False) for sql in _LISTED_ACCEPTED] + [(sql, True) for sql in _LISTED_REFUSED]
)
def test_the_position_of_a_column_a_star_lists(sql: str, refused: bool) -> None:
    assert bool(_grouping(sql, _converter(_LISTED, _ACTIVE))) is refused


@pytest.mark.parametrize(
    ("sql", "named"),
    [
        # The first column of the * is a column of its first table.
        ("SELECT *, COUNT(*) FROM t GROUP BY 1", None),
        ("SELECT o.*, COUNT(*) FROM o GROUP BY 1, 2", None),
        ("SELECT o.*, u.name FROM o JOIN u ON u.id = o.uid GROUP BY 1", "u.name is read"),
        ("SELECT * FROM o JOIN u ON u.id = o.uid GROUP BY 1", "u.* is read"),
        # After it a position may be of any: judged as if the * were one column.
        ("SELECT o.*, u.name FROM o JOIN u ON u.id = o.uid GROUP BY 1, 2", None),
        ("SELECT * FROM o GROUP BY 2", "o.* is read"),
    ],
)
def test_the_position_of_a_column_a_star_lists_of_a_table_not_known(sql: str, named: "Optional[str]") -> None:
    notes = _grouping(sql, QueryConverter(source_type=SourceType.MYSQL))
    assert not notes if named is None else named in " ".join(notes)


def test_what_a_star_lists_of_a_derived_table_with_a_star_of_its_own_is_not_guessed_at() -> None:
    # The join's id is the first column of d, whatever its place in the two tables.
    d = "(SELECT * FROM (SELECT status, id FROM orders) o JOIN info USING (id)) d"
    assert not _grouping(f"SELECT d.*, COUNT(*) FROM {d} GROUP BY 1, 2, 3", _converter(_LISTED, []))


def test_the_order_of_an_ordered_set_aggregate_is_part_of_it() -> None:
    med = "percentile_cont(0.5) WITHIN GROUP (ORDER BY total)"
    assert not _grouping(f"SELECT {med} AS med, status FROM o GROUP BY status")
    assert "uid is read" in " ".join(_grouping(f"SELECT {med} AS med, uid FROM o GROUP BY status"))


# ---------------------------------------------------------------------------
# The Query Converter page
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("edits", "refused"),
    [
        (None, False),
        ({"shop.u": f"CREATE TABLE shop.u ({_COLUMNS}, PRIMARY KEY (country, id));"}, True),
    ],
)
def test_the_page_judges_by_the_evaluated_and_edited_keys(edits: "Optional[dict[str, str]]", refused: bool) -> None:
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    inventory = SourceInventory(tables=_TABLES, views=_VIEWS)
    evaluation = types.SimpleNamespace(result=types.SimpleNamespace(inventory=inventory))
    conversion = types.SimpleNamespace(edited_target_ddls=edits or {})

    def convert(sql: str, *, evaluated: bool = True) -> Classification:
        playground = qp.PlaygroundStore()
        state = playground.get_or_create("s")
        state.sql = sql
        ui = _Ui()
        fake = types.ModuleType("nicegui")
        fake.ui = ui  # type: ignore[attr-defined]
        fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
        with pytest.MonkeyPatch.context() as patch:
            patch.setitem(sys.modules, "nicegui", fake)
            content = qp.build_query_playground_screen(
                SessionStore(), "s", playground_store=playground,
                eval_store=types.SimpleNamespace(get_or_create=lambda _sid: evaluation) if evaluated else None,
                conversion_store=types.SimpleNamespace(get=lambda _sid: conversion),
            )
            content(lambda: None)
            ui.find_button("Convert").click()
        assert state.result is not None
        return state.result.classification

    assert convert("SELECT name, COUNT(*) FROM u GROUP BY country") is Classification.MANUAL
    assert convert("SELECT name, COUNT(*) FROM u GROUP BY country", evaluated=False) is Classification.AUTO
    assert convert(_BY_ID) is (Classification.MANUAL if refused else Classification.AUTO)


# ---------------------------------------------------------------------------
# The manual
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_says_when_a_grouped_query_is_flagged(lang: str) -> None:
    section = _section_91(lang)
    for fact in ("`SELECT name, COUNT(*) FROM users GROUP BY country`", "`ANY_VALUE(name)`"):
        assert _has(lang, section, fact), (lang, fact)
    for fact in {
        "en": ("A derived table, a CTE, or a view has no primary key.",
               "Write a column that is outside the `GROUP BY` as `ANY_VALUE(...)`."),
        "ko": ("파생 테이블, CTE, 뷰에는 기본 키가 없습니다.", "`GROUP BY`에 없는 컬럼은 `ANY_VALUE(...)`로 쓰세요."),
        "ja": ("派生テーブル、CTE、ビューには主キーがありません。", "`GROUP BY` に含まれない列には `ANY_VALUE(...)` を使います。"),
    }[lang]:
        assert _has(lang, section, fact), (lang, fact)
    (row,) = [
        line for line in (MANUAL / lang / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8").splitlines()
        if line.startswith("|") and "`ONLY_FULL_GROUP_BY`" in line and "`SQL_MODE`" in line
    ]
    for fact in ("`42803`", "Evaluation", "Query Converter"):
        assert _has(lang, _flat(lang, row), fact), (lang, fact)
