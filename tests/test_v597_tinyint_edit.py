# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 7: the Query Converter reads a TINYINT(1) Schema Conversion changed to another
type as that type.

A MySQL ``TINYINT(1)`` is a boolean on Aurora DSQL, and the Query Converter typed it from
Evaluation's source type only. Once Schema Conversion changed it to ``smallint`` (the advice
for a column that holds other numbers), ``WHERE flag`` stayed a bare condition, ``SET flag =
2`` became ``SET flag = TRUE`` and ``VALUES (1, 5)`` became ``VALUES (1, TRUE)``: Automatic
statements Aurora DSQL refuses (42804 -- the argument of WHERE must be boolean, the column is
smallint but the expression is boolean), and Test on target never sends an INSERT or UPDATE.
The edit's type is read now. (Any other column the edit gives another kind of type is too:
tests/test_v607_edited_column_types.py.)
"""

from __future__ import annotations

import inspect
import re
import sys
import types
from typing import Optional

from dsql_migrator.core.converter import table_type_index
from dsql_migrator.core.models import Classification, ColumnDef, TableDef
from dsql_migrator.core.query_converter import QueryConverter, table_column_names
from dsql_migrator.ui.query_playground import PlaygroundStore, query_column_types

AUTO = Classification.AUTO

_TABLES = [
    TableDef(
        name="shop.t",
        columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="flag", mysql_type="tinyint(1)"),
                 ColumnDef(name="b", mysql_type="tinyint(1)")],
        primary_key=["id"],
    ),
    TableDef(
        name="shop.u",
        columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="Flag", mysql_type="tinyint(1)")],
        primary_key=["id"],
    ),
]

# The script Schema Conversion keeps for an edited table: its CREATE SCHEMA, CREATE TABLE and
# CREATE INDEX statements (render_target_ddl), with flag changed to smallint.
_SMALLINT_EDIT = (
    "CREATE SCHEMA IF NOT EXISTS shop;\n\n"
    "CREATE TABLE shop.t (\n  id integer NOT NULL,\n  flag smallint,\n  b boolean,\n"
    "  PRIMARY KEY (id)\n);\n\n"
    "CREATE INDEX ASYNC t_flag ON shop.t (flag);"
)


def _convert(sql: str, edits: "Optional[dict]" = None, tables=_TABLES):
    converter = QueryConverter(
        column_types=query_column_types(tables, edits),
        column_names=table_column_names(tables),
    )
    return converter.convert(sql)


def _sql(sql: str, edits: "Optional[dict]" = None) -> Optional[str]:
    return _convert(sql, edits).converted_sql


# What a TINYINT(1) changed to smallint converts to, and what it converted to before (and
# still does without the edit): the statement as the boolean column takes it.
_CASES = (
    ("SELECT id FROM t WHERE flag", "SELECT id FROM t WHERE flag <> 0", "SELECT id FROM t WHERE flag"),
    ("UPDATE t SET flag = 2 WHERE id = 1", "UPDATE t SET flag = 2 WHERE id = 1",
     "UPDATE t SET flag = TRUE WHERE id = 1"),
    ("INSERT INTO t (id, flag) VALUES (1, 5)", "INSERT INTO t (id, flag) VALUES (1, 5)",
     "INSERT INTO t (id, flag) VALUES (1, TRUE)"),
    ("SELECT IF(flag, 1, 0) FROM t", "SELECT CASE WHEN flag <> 0 THEN 1 ELSE 0 END FROM t",
     "SELECT CASE WHEN flag THEN 1 ELSE 0 END FROM t"),
)


def test_a_tinyint_1_changed_to_smallint_is_read_as_a_number() -> None:
    edits = {"shop.t": _SMALLINT_EDIT}
    for sql, changed, boolean in _CASES:
        result = _convert(sql, edits)
        assert (result.converted_sql, result.classification) == (changed, AUTO), sql
        # Evaluation's source type alone (before the fix, with the edit too) reads a boolean.
        before = QueryConverter(
            column_types=tuple(table_type_index(_TABLES).values()),
            column_names=table_column_names(_TABLES),
        ).convert(sql)
        assert before.converted_sql == boolean, sql
    # The table's other TINYINT(1), kept boolean by the same edit, is still a boolean.
    assert _sql("SELECT id FROM t WHERE b", edits) == "SELECT id FROM t WHERE b"
    assert _sql("UPDATE t SET b = 1 WHERE id = 1", edits) == "UPDATE t SET b = TRUE WHERE id = 1"


def test_a_quoted_mixed_case_column_in_the_edit_matches_the_inventory() -> None:
    # The edit keeps the source's spelling, quoted ("Flag"); the inventory's column is Flag.
    edits = {"shop.u": 'CREATE TABLE shop.u (id integer NOT NULL, "Flag" smallint, PRIMARY KEY (id));'}
    tables = [_TABLES[1]]
    changed = _convert("SELECT id FROM u WHERE `Flag`", edits, tables)
    assert (changed.converted_sql, changed.classification) == ('SELECT id FROM u WHERE "Flag" <> 0', AUTO)
    written = _convert("UPDATE u SET `Flag` = 2 WHERE id = 1", edits, tables)
    assert written.converted_sql == 'UPDATE u SET "Flag" = 2 WHERE id = 1'
    kept = _convert("SELECT id FROM u WHERE `Flag`", None, tables)
    assert kept.converted_sql == 'SELECT id FROM u WHERE "Flag"'


def test_no_edit_or_an_edit_keeping_boolean_reads_a_boolean_as_before() -> None:
    kept_boolean = _SMALLINT_EDIT.replace("flag smallint", "flag boolean")
    for edits in (None, {}, {"shop.t": kept_boolean}, {"shop.other": _SMALLINT_EDIT}):
        for sql, _changed, boolean in _CASES:
            assert _sql(sql, edits) == boolean, (edits, sql)
    assert query_column_types(_TABLES, None) == tuple(table_type_index(_TABLES).values())


def test_an_edit_that_does_not_parse_changes_nothing() -> None:
    for broken in ("CREATE TABLE shop.t (id integer, flag smallint", "not sql at all", ";"):
        assert query_column_types(_TABLES, {"shop.t": broken}) == tuple(
            table_type_index(_TABLES).values()
        ), broken
        assert _sql("SELECT id FROM t WHERE flag", {"shop.t": broken}) == "SELECT id FROM t WHERE flag"


def _playground_convert(sql: str, conversion_store: "Optional[object]") -> Optional[str]:
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    inventory = SourceInventory(tables=_TABLES)
    evaluation = types.SimpleNamespace(result=types.SimpleNamespace(inventory=inventory))
    eval_store = types.SimpleNamespace(get_or_create=lambda _sid: evaluation)
    playground = PlaygroundStore()
    state = playground.get_or_create("s")
    state.sql = sql
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        kwargs = {} if conversion_store is None else {"conversion_store": conversion_store}
        content = qp.build_query_playground_screen(
            SessionStore(), "s", playground_store=playground, eval_store=eval_store, **kwargs,
        )
        content(lambda: None)
        ui.find_button("Convert").click()
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    assert state.result is not None and state.result.converted_sql is not None
    # The screen converts with pretty=True: one line, for the comparison.
    return " ".join(state.result.converted_sql.split())


def test_the_query_converter_screen_reads_schema_conversion_s_edit() -> None:
    conversion = types.SimpleNamespace(edited_target_ddls={"shop.t": _SMALLINT_EDIT})
    store = types.SimpleNamespace(get=lambda sid: conversion if sid == "s" else None)
    assert _playground_convert("SELECT id FROM t WHERE flag", store) == "SELECT id FROM t WHERE flag <> 0"
    # No conversion store, or no Schema Conversion state for the session: as before.
    assert _playground_convert("SELECT id FROM t WHERE flag", None) == "SELECT id FROM t WHERE flag"
    empty = types.SimpleNamespace(get=lambda _sid: None)
    assert _playground_convert("SELECT id FROM t WHERE flag", empty) == "SELECT id FROM t WHERE flag"


def test_the_app_gives_the_query_converter_the_schema_conversion_store() -> None:
    from dsql_migrator.ui import app

    source = inspect.getsource(app)
    (call,) = re.findall(r"build_query_playground_screen\((.*?)\n    \)", source, re.S)
    assert "conversion_store=SCHEMA_CONVERSION_STORE" in call


# A boolean INSERTed into a column that is a number on Aurora DSQL -- the TINYINT(1) changed to
# smallint, or any integer or decimal column -- is cast to an integer, as an UPDATE's SET
# writes it: Aurora DSQL has no assignment cast from boolean (42804, "column flag is of type
# smallint but expression is of type boolean"), and MySQL stores TRUE / a comparison as 1 / 0.
_BOOLEAN_INTO_NUMBER = (
    ("INSERT INTO t (id, flag) VALUES (1, TRUE)", "INSERT INTO t (id, flag) VALUES (1, CAST(TRUE AS INT))"),
    ("INSERT INTO t (id, flag) VALUES (1, FALSE), (2, 2 > 3)",
     "INSERT INTO t (id, flag) VALUES (1, CAST(FALSE AS INT)), (2, CAST(2 > 3 AS INT))"),
    ("INSERT INTO t (id, flag) VALUES (1, 1 = 1)", "INSERT INTO t (id, flag) VALUES (1, CAST(1 = 1 AS INT))"),
    ("INSERT INTO t (id, flag) SELECT 1, TRUE", "INSERT INTO t (id, flag) SELECT 1, CAST(TRUE AS INT)"),
    ("INSERT INTO t (id, flag) SELECT id, b FROM t", "INSERT INTO t (id, flag) SELECT id, CAST(b AS INT) FROM t"),
    # The table's own column order: id, flag (now smallint), b (still boolean).
    ("INSERT INTO t VALUES (1, TRUE, TRUE)", "INSERT INTO t VALUES (1, CAST(TRUE AS INT), TRUE)"),
)


def test_a_boolean_inserted_into_the_changed_column_is_written_as_an_integer() -> None:
    edits = {"shop.t": _SMALLINT_EDIT}
    for sql, written in _BOOLEAN_INTO_NUMBER:
        result = _convert(sql, edits)
        assert (result.converted_sql, result.classification) == (written, AUTO), sql
    # The UPDATE's SET wrote it so already.
    assert _sql("UPDATE t SET flag = TRUE", edits) == "UPDATE t SET flag = CAST(TRUE AS INT)"
    # Guard: without the edit the column is a boolean, and TRUE stays TRUE.
    assert _sql("INSERT INTO t (id, flag) VALUES (1, TRUE)") == "INSERT INTO t (id, flag) VALUES (1, TRUE)"
    assert _sql("INSERT INTO t (id, flag) SELECT id, b FROM t") == "INSERT INTO t (id, flag) SELECT id, b FROM t"


def test_a_boolean_inserted_into_any_number_column_is_written_as_an_integer() -> None:
    tables = [
        TableDef(
            name="shop.v",
            columns=[ColumnDef(name="id", mysql_type="int"), ColumnDef(name="n", mysql_type="int"),
                     ColumnDef(name="u", mysql_type="tinyint(1) unsigned"),
                     ColumnDef(name="d", mysql_type="decimal(10,2)")],
            primary_key=["id"],
        )
    ]
    assert _convert("INSERT INTO v (id, n, u, d) VALUES (1, TRUE, FALSE, 2 > 1)", tables=tables).converted_sql == (
        "INSERT INTO v (id, n, u, d) VALUES (1, CAST(TRUE AS INT), CAST(FALSE AS INT), CAST(2 > 1 AS INT))"
    )
    # Guard: a number into it is written as it is.
    assert _convert("INSERT INTO v (id, n, d) VALUES (1, 5, 2.5)", tables=tables).converted_sql == (
        "INSERT INTO v (id, n, d) VALUES (1, 5, 2.5)"
    )
