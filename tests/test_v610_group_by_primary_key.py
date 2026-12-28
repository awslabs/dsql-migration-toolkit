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


def _table(table: str, key: "list[str]", **columns: str) -> TableDef:
    return TableDef(
        name=f"shop.{table}",
        columns=[ColumnDef(name=column, mysql_type=declared) for column, declared in columns.items()],
        primary_key=key,
    )


_TABLES = [
    _table("u", ["id"], id="bigint", email="varchar(50)", country="varchar(9)", name="varchar(20)", amt="int",
           ts="datetime"),
    _table("o", ["id"], id="bigint", uid="bigint", status="varchar(9)", total="int"),
    _table("cp", ["a", "b"], a="int", b="int", c="int"),
    _table("nk", [], x="int", y="int"),
    _table("one", ["id"], id="bigint"),
    # Wider than the id of the others, on Aurora DSQL: numeric(20,0).
    _table("big", ["id"], id="bigint unsigned", note="varchar(9)"),
]
_VIEWS = [ViewDef(name="shop.v", definition="select `shop`.`u`.`id` AS `id`,`shop`.`u`.`name` AS `name` from `shop`.`u`")]


def _converter(
    tables: "list[TableDef]" = _TABLES, *, edits: "Optional[dict[str, str]]" = None, keys: bool = True
) -> QueryConverter:
    return QueryConverter(
        source_type=SourceType.MYSQL,
        column_types=tuple(table_type_index(tables).values()),
        primary_keys=query_primary_keys(tables, _VIEWS, edits) if keys else (),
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
        "name is read outside an aggregate, and neither it nor the whole primary key of its table (id) is in "
        "the GROUP BY. Aurora DSQL refuses it (42803)."
    )
    assert "UNIQUE NOT NULL key in the GROUP BY" in note and "the WHERE clause fixes" in note
    assert "without ONLY_FULL_GROUP_BY" in note
    assert "Add it to the GROUP BY where each group has one value, or write ANY_VALUE(name)" in note
    assert note.endswith("Adding the primary key makes each row of the table a group.")
    assert "secret" not in note
    (note,) = _grouping("SELECT c FROM cp GROUP BY a")
    assert "the whole primary key of its table (a, b)" in note


def test_the_note_on_several_columns_and_on_a_star() -> None:
    (note,) = _grouping("SELECT name, email, name FROM u GROUP BY country")
    assert note.startswith("name, email are read outside an aggregate, and neither they nor the whole primary key of their table (id) are")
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
# What is not known is not judged
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT name, COUNT(*) FROM users GROUP BY country",
        "SELECT x.name, COUNT(*) FROM other.u x GROUP BY x.country",
        "SELECT bio, COUNT(*) FROM u JOIN users USING (id) GROUP BY country",
        "SELECT users.bio, COUNT(*) FROM u JOIN users USING (id) GROUP BY u.country, users.plan",
        # One column of two types: Aurora DSQL reads it from the wider one, big's, so u's key is not in it.
        "SELECT u.name FROM u JOIN big USING (id) GROUP BY id",
        "SELECT big.note FROM u JOIN big USING (id) GROUP BY id",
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
    assert primary_key_index(tables) == {}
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
    (row,) = [
        line for line in (MANUAL / lang / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8").splitlines()
        if line.startswith("|") and "`ONLY_FULL_GROUP_BY`" in line and "`SQL_MODE`" in line
    ]
    for fact in ("`42803`", "Evaluation", "Query Converter"):
        assert _has(lang, _flat(lang, row), fact), (lang, fact)
