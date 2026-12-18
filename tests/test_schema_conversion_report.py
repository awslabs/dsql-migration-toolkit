# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""ui.schema_conversion_report: the Schema Conversion report a download holds.

The report must describe the DDL the tool applies, so the agreement tests (T1-T6) build it
the way the screen will -- the screen's conversion, the generated scope, the stored
scripts -- over the converter corpora of both engines (``_MYSQL_CORPUS`` / ``_PG_CORPUS``
and the regression corpus), with the foreign-key toggle on and off, with no edit, with
every applicable primary-key pick and with one hand edit, and compare every table with the
chain Full Load runs and with the six DDL readers. Then the objects not migrated (F8), the
digest after an edit (F11), the apply states, existence, the column exclusions, helper
views, and a scale run. No database, no AWS: existence is the browsed catalog, Apply a fake.
"""

from __future__ import annotations

import functools
import gc
import json
import re
import sys
import time
import tracemalloc
import weakref
from collections import Counter
from types import SimpleNamespace

import pytest

from dsql_migrator.core import conversion_report as cr
from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.assessor_postgres import with_pg_catalog_facts
from dsql_migrator.core.catalog_postgres import (
    PgCatalogFacts,
    RowSecurityFacts,
    RowSecurityPolicy,
    RowSecurityTable,
    SourceLogin,
)
from dsql_migrator.core.converter import (
    PrimaryKeyStrategy,
    SchemaConversionResult,
    SchemaConverter,
    SchemaConvertOptions,
    default_primary_key_strategy,
    identity_strategy_applies,
    is_composite_key_placeholder,
    loss_severity,
    parse_target_column_constraints,
    parse_target_column_default_texts,
    parse_target_column_names,
    parse_target_column_texts,
    parse_target_column_types,
    parse_target_generated_columns,
    parse_target_identity_columns,
    parse_target_primary_key,
)
from dsql_migrator.core.models import (
    AssessmentReport,
    Classification,
    ColumnDef,
    ConversionNoteKind,
    ForeignKeyDef,
    IndexDef,
    ObjectRef,
    ObjectType,
    SourceInventory,
    SourceType,
    TableDef,
    TargetInventory,
    ViewDef,
)
from dsql_migrator.core.overlay_ledger import ddl_digest
from dsql_migrator.ui.data_migration._foreign_keys import _stored_index_name
from dsql_migrator.ui.data_migration._models import (
    effective_target_ddls,
    session_applied_conversions,
)
from dsql_migrator.ui.data_migration._state import DataMigrationState
from dsql_migrator.ui.evaluation import EvaluationResult, classification_label
from dsql_migrator.ui.schema_conversion import (
    VIEW_PREFIX,
    SchemaConversionState,
    _object_header_summary,
    generate_previews,
    render_target_ddl,
)
from dsql_migrator.ui.schema_conversion_apply import (
    ApplyMode,
    ApplyOutcome,
    ObjectApplyResult,
    ObjectApplyStatus,
    _table_manual_reason,
    applied_view_ddls,
    build_apply_objects,
    build_composite_conversion,
    build_identity_conversion,
    build_keep_conversion,
    default_composite_leading,
    override_apply_objects,
    run_schema_apply,
)
from dsql_migrator.ui.schema_conversion_report import (
    REPORT_FILENAME_PREFIX,
    ConversionReportInputs,
    conversion_report_download,
)
from tests.test_ddl_readers import _type_kind
from tests.test_evaluation_conversion_parity import _MYSQL_CORPUS, _PG_CORPUS
from tests.test_regression_corpus import _load_inventory

MYSQL, POSTGRES = SourceType.MYSQL, SourceType.POSTGRES
EXPORTED = "2026-11-30 09:12:03 UTC"
LABEL = {
    MYSQL: "MySQL 8.0.36 at db.example.com:3306/shop",
    POSTGRES: "PostgreSQL 16.4 at db.example.com:5432/app",
}


# ---------------------------------------------------------------------------------------
# Building the report the way the screen will
# ---------------------------------------------------------------------------------------


def _evaluation(inventory, engine, *, assessment="empty", **kwargs) -> EvaluationResult:
    return EvaluationResult(
        inventory=inventory,
        assessment=AssessmentReport.from_items([]) if assessment == "empty" else assessment,
        target_inventory=TargetInventory(),
        target_conflicts=[],
        source_type=engine,
        source_label=LABEL[engine],
        **kwargs,
    )


def _convert(inventory, engine, preserve_foreign_keys=True) -> SchemaConversionResult:
    # As the screen's memo converts: the session's engine, the FK toggle as an option.
    return SchemaConverter(source_type=engine).convert(
        inventory, SchemaConvertOptions(preserve_foreign_keys=preserve_foreign_keys)
    )


def _all_nodes(inventory) -> list[str]:
    return [f"table:{t.name}" for t in inventory.tables] + [
        f"{VIEW_PREFIX}{v.name}" for v in inventory.views
    ]


def _inputs(inventory, engine, *, preserve_foreign_keys=True, conversion=None,
            evaluation=None, scope=None, **kwargs) -> ConversionReportInputs:
    return ConversionReportInputs(
        evaluation or _evaluation(inventory, engine),
        conversion or _convert(inventory, engine, preserve_foreign_keys),
        engine,
        EXPORTED,
        generated_node_ids=_all_nodes(inventory) if scope is None else scope,
        preserve_foreign_keys=preserve_foreign_keys,
        **kwargs,
    )


def _json(inputs) -> dict:
    return json.loads(conversion_report_download(inputs, "json").content)


def _html(inputs) -> str:
    return conversion_report_download(inputs, "html").content


def _table(report: dict, name: str) -> dict:
    return next(t for t in report["tables"] if t["source_name"] == name)


def _column(table: dict, name: str) -> dict:
    return next(c for c in table["columns"] if c["name"] == name)


def _pk(name="id", mysql_type="bigint") -> ColumnDef:
    return ColumnDef(name=name, mysql_type=mysql_type, nullable=False)


# ---------------------------------------------------------------------------------------
# The agreement corpus: the converter corpora plus what the matrix needs
# ---------------------------------------------------------------------------------------


def _extras(engine: SourceType) -> list[TableDef]:
    """What the corpora lack for the matrix: a key each pick applies to, a table to edit by
    hand (BOOLEAN, an index, a foreign key), and names whose case must survive."""
    my = engine is MYSQL
    key = (
        TableDef(
            name="app.unsigned_key",  # a MySQL key the identity is not the default for
            columns=[_pk(mysql_type="bigint unsigned"), _pk("k", "int")],
            primary_key=["id"], auto_increment_column="id",
        )
        if my
        else TableDef(
            name="app.serial_key",  # a PostgreSQL serial: identity by default, Keep stored
            columns=[
                ColumnDef(name="id", mysql_type="integer", nullable=False,
                          default="nextval('app.serial_key_id_seq'::regclass)"),
                _pk("k", "integer"),
            ],
            primary_key=["id"], auto_increment_column="id",
        )
    )
    hand = TableDef(
        name="app.hand",
        columns=[
            _pk(),
            ColumnDef(name="flag", mysql_type="tinyint(1)" if my else "boolean", nullable=False),
            ColumnDef(name="note", mysql_type="varchar(40)" if my else "character varying(40)"),
            ColumnDef(name="ref", mysql_type="bigint"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_hand_ref", columns=["ref"])],
        foreign_keys=[ForeignKeyDef(name="fk_hand_ref", columns=["ref"],
                                    referenced_table="app.clean", referenced_columns=["id"])],
    )
    mixed = TableDef(
        name="app.MixedCase",
        columns=[
            _pk("Id"),
            ColumnDef(name="UserName", mysql_type="varchar(10)" if my
                      else "character varying(10)"),
            ColumnDef(name="Qty", mysql_type="int" if my else "integer", default="0"),
            *(() if my else (  # what the PostgreSQL corpus lacks: a STORED column, an enum
                ColumnDef(name="Total", mysql_type="integer", generated=True,
                          generated_kind="STORED", generated_expression='("Qty" * 2)'),
                ColumnDef(name="Mood", mysql_type="mood", type_kind="enum",
                          enum_labels=("happy", "sad")),
            )),
        ],
        primary_key=["Id"],
        indexes=[IndexDef(name="IX_MixedCase_User", columns=["UserName"])],
        foreign_keys=[ForeignKeyDef(name="FK_MixedCase_Id", columns=["Id"],
                                    referenced_table="app.clean", referenced_columns=["id"])],
    )
    return [key, hand, mixed]


@functools.lru_cache(maxsize=None)
def _corpus(engine: SourceType) -> SourceInventory:
    if engine is MYSQL:
        regression = _load_inventory()
        return SourceInventory(
            tables=[*_MYSQL_CORPUS, *regression.tables, *_extras(MYSQL)],
            views=[ViewDef(name="app.v_clean",
                           definition="select `id` AS `id` from `app`.`clean`")],
            triggers=regression.triggers,
            routines=regression.routines,
        )
    return SourceInventory(
        tables=[*_PG_CORPUS, *_extras(POSTGRES)],
        views=[ViewDef(name="app.v_clean", definition=" SELECT clean.id\n   FROM app.clean;")],
    )


def _hand_edit(conversion: SchemaConversionResult) -> str:
    """The hand edit of app.hand: BOOLEAN -> SMALLINT, its index and foreign key removed, a
    CHECK added, one column removed and one added."""
    table = next(t for t in conversion.tables if t.table == "app.hand")
    create = table.target_ddl
    for old, new in (
        ('"flag" BOOLEAN NOT NULL', '"flag" SMALLINT NOT NULL'),
        ('  "note" VARCHAR(40),\n', ""),
        ("  PRIMARY KEY", '  "added" TEXT DEFAULT \'x\',\n  CONSTRAINT "ck_hand_ref" '
                         'CHECK ("ref" > 0),\n  PRIMARY KEY'),
    ):
        assert old in create, (old, create)
        create = create.replace(old, new)
    return "\n\n".join(f"{s};" for s in (*table.schema_ddls, create))


_PICKS = ("none", "identity", "keep", "composite", "hand")


def _pick_edits(inventory, conversion, engine, pick) -> dict[str, str]:
    """The stored scripts of ``pick``: every table the primary-key picker offers it for,
    stored as the picker stores it (``render_target_ddl`` of the strategy's conversion)."""
    if pick == "none":
        return {}
    if pick == "hand":
        return {"app.hand": _hand_edit(conversion)}
    is_postgres = engine is POSTGRES
    converter = SchemaConverter(source_type=engine)
    edits: dict[str, str] = {}
    for table in inventory.tables:
        if not table.primary_key:
            continue
        names = conversion.index_renames.get(table.name)
        identity_default = (
            default_primary_key_strategy(table, is_postgres=is_postgres)
            is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
        )
        picked = None
        if pick == "identity" and identity_strategy_applies(table) and not identity_default:
            picked = build_identity_conversion(converter, table, index_names=names)
        elif pick == "keep" and identity_default:
            picked = build_keep_conversion(converter, table, index_names=names)
        elif pick == "composite":
            leading = default_composite_leading(table, is_postgres=is_postgres)
            if leading is not None:
                picked = build_composite_conversion(converter, table, leading, index_names=names)
                if is_composite_key_placeholder(picked.target_ddl):
                    picked = None
        if picked is not None:
            edits[table.name] = render_target_ddl(picked)
    assert edits, f"{pick} applies to no {engine.value} table: the matrix would be vacuous"
    return edits


_SCENARIOS = [
    pytest.param(engine, pfk, pick, id=f"{engine.value}-{'fk' if pfk else 'nofk'}-{pick}")
    for engine in (MYSQL, POSTGRES)
    for pfk in (True, False)
    for pick in _PICKS
    # A PostgreSQL identity is the default wherever it applies, so picking it stores
    # nothing (the picker clears the script): there is no such cell to test.
    if not (engine is POSTGRES and pick == "identity")
]


@functools.lru_cache(maxsize=None)
def _scenario(engine: SourceType, pfk: bool, pick: str):
    """``(inventory, conversion, edits, report)`` for one cell of the matrix."""
    inventory = _corpus(engine)
    conversion = _convert(inventory, engine, pfk)
    edits = _pick_edits(inventory, conversion, engine, pick)
    report = _json(_inputs(
        inventory, engine, preserve_foreign_keys=pfk, conversion=conversion,
        edited_target_ddls=edits,
    ))
    return inventory, conversion, edits, report


def _full_load_chain(inventory, engine, pfk, edits):
    """What Full Load applies: ``effective_target_ddls`` and ``session_applied_conversions``
    with the same edits and toggle (the deterministic conversion, the toggle after)."""
    conv_state = SchemaConversionState()
    conv_state.edited_target_ddls = dict(edits)
    conv_state.preserve_foreign_keys = pfk
    session = SimpleNamespace(source_config=SimpleNamespace(source_type=engine))
    _conversion, applied = session_applied_conversions(session, inventory, conv_state)
    return effective_target_ddls(inventory, conv_state, engine), applied


def _converted(report):
    return [t for t in report["tables"] if t["status"] == "CONVERTED"]


# ---------------------------------------------------------------------------------------
# T1-T6: the report against the DDL
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(("engine", "pfk", "pick"), _SCENARIOS)
def test_t1_every_table_shows_the_ddl_full_load_applies(engine, pfk, pick) -> None:
    inventory, conversion, edits, report = _scenario(engine, pfk, pick)
    create, applied = _full_load_chain(inventory, engine, pfk, edits)
    assert [t["source_name"] for t in report["tables"]] == [t.name for t in inventory.tables]
    assert _converted(report)
    for table in report["tables"]:
        name = table["source_name"]
        if table["status"] == "NOT_CREATED":
            # Full Load skips it for the same reason.
            assert table["reason"] == _table_manual_reason(applied[name])
            assert "ddl" not in table
            continue
        ddl = table["ddl"]
        assert ddl["create_table"] == create[name], name  # byte-identical
        assert ddl.get("schema", []) == applied[name].schema_ddls, name
        assert ddl.get("indexes", []) == applied[name].index_ddls, name
        assert ddl.get("foreign_keys", []) == applied[name].foreign_key_ddls, name
        assert table["create_table_sha256"] == ddl_digest(create[name])
        if not pfk:
            assert "foreign_keys" not in ddl
    views = applied_view_ddls(_convert(inventory, engine), edits)
    for view in report["views"]:
        assert view["status"] == "CONVERTED"
        assert view["ddl"] == views[view["source_name"]]


def _t2_check(report) -> Counter:
    """T2 over one report; returns what it saw, for the coverage check."""
    seen = Counter()
    for table in _converted(report):
        ddl = table["ddl"]["create_table"]
        assert table["facts"] == "READ", table["source_name"]
        text = {c.name: c for c in parse_target_column_texts(ddl).columns}
        types = parse_target_column_types(ddl)
        constraints = parse_target_column_constraints(ddl)
        defaults = parse_target_column_default_texts(ddl)
        identity = parse_target_identity_columns(ddl)
        generated = parse_target_generated_columns(ddl, folded=True)
        key = parse_target_primary_key(ddl, for_exclusion=True)
        assert table.get("primary_key", {}).get("target", []) == key
        targets = [(c["name"], c["target"]) for c in table["columns"] if "target" in c]
        targets += [(a["name"], a["target"]) for a in table.get("added_columns", ())]
        assert {name for name, _ in targets} == parse_target_column_names(ddl)
        for name, target in targets:
            assert target["type"] == text[name].type
            written = next(k for k in types if k == name or k.lower() == name)
            assert _type_kind(target["type"]) == types[written], (ddl, name)
            not_null, default_sql = constraints[name]
            rejects = not_null or name in identity or name in key
            assert (not target.get("nullable", False)) == rejects, (ddl, name)
            assert target.get("default") == defaults.get(name), (ddl, name)
            assert (default_sql is not None) == ("default" in target), (ddl, name)
            assert ("identity" in target) == (name in identity), (ddl, name)
            assert ("generated" in target) == (name in generated), (ddl, name)
            seen["identity"] += "identity" in target
            seen["generated"] += "generated" in target
            seen["default"] += "default" in target
            seen["checks"] += bool(target.get("checks"))
            seen["key_member_without_not_null"] += name in key and not not_null
            seen["type_changed"] += any(
                c.get("type_changed") for c in table["columns"] if c["name"] == name
            )
    return seen


@pytest.mark.parametrize(("engine", "pfk", "pick"), _SCENARIOS)
def test_t2_every_target_fact_is_what_the_ddl_readers_read(engine, pfk, pick) -> None:
    seen = _t2_check(_scenario(engine, pfk, pick)[3])
    assert seen["type_changed"] and seen["default"], seen


@pytest.mark.parametrize("engine", [MYSQL, POSTGRES])
def test_t2_is_not_vacuous_over_the_matrix(engine) -> None:
    seen = Counter()
    for param in _SCENARIOS:
        if param.values[0] is engine:
            seen += _t2_check(_scenario(*param.values)[3])
    assert all(seen[fact] for fact in ("identity", "default", "checks", "type_changed")), seen
    if engine is POSTGRES:
        assert seen["generated"], seen


@pytest.mark.parametrize("pfk", [True, False])
@pytest.mark.parametrize("engine", [MYSQL, POSTGRES])
def test_t3_the_hand_edit_is_what_the_report_shows(engine, pfk) -> None:
    _inventory, _conversion, _edits, report = _scenario(engine, pfk, "hand")
    hand = _table(report, "app.hand")
    assert hand["ddl_source"] == "STORED_SCRIPT"
    flag = _column(hand, "flag")
    assert flag["target"]["type"] == "SMALLINT"  # the edit, not the conversion's BOOLEAN
    assert flag["type_changed"] is True
    assert "target" not in _column(hand, "note")
    assert [a["name"] for a in hand["added_columns"]] == ["added"]
    assert hand["added_columns"][0]["target"]["default"] == "'x'"
    (index,) = hand["indexes"]
    assert index["status"] == "NOT_CREATED" and index["skip"] == "NOT_IN_STORED_SCRIPT"
    (fk,) = hand["foreign_keys"]
    assert fk["status"] == ("NOT_IN_STORED_SCRIPT" if pfk else "STRIPPED")
    added = [c for c in hand["check_constraints"] if c["origin"] == "TARGET"]
    assert [(c["name"], c["expression"]) for c in added] == [("ck_hand_ref", 'CHECK ("ref" > 0)')]
    # Every other table is untouched by it.
    assert sum(t.get("ddl_source") == "STORED_SCRIPT" for t in report["tables"]) == 1


@pytest.mark.parametrize(("engine", "pfk", "pick"), _SCENARIOS)
def test_t4_every_source_column_index_and_key_appears_once_with_a_status(
    engine, pfk, pick
) -> None:
    inventory, _conversion, _edits, report = _scenario(engine, pfk, pick)
    sources = {t.name: t for t in inventory.tables}
    checked = Counter()
    for table in report["tables"]:
        source = sources[table["source_name"]]
        assert [c["name"] for c in table["columns"]] == [c.name for c in source.columns]
        assert "status" in table and "status" in table["apply"]
        if table["status"] == "NOT_CREATED":
            assert table["reason"]
            continue
        assert Counter(i["source_name"] for i in table.get("indexes", ())) == Counter(
            i.name for i in source.indexes
        )
        listed = [f["name"] for f in table.get("foreign_keys", ())
                  if f["status"] != "ADDED_BY_STORED_SCRIPT"]
        assert listed == [fk.name for fk in source.foreign_keys]
        for column in table["columns"]:
            assert "status" in column["default"]
            if column["default"]["status"] == "DROPPED":
                assert column["default"].get("reason"), (table["source_name"], column["name"])
                checked["dropped"] += 1
        for index in table.get("indexes", ()):
            assert index["status"] in ("CREATED_ASYNC", "NOT_CREATED")
            if index["status"] == "NOT_CREATED":
                assert index.get("skip"), (table["source_name"], index["source_name"])
                checked["not_created_index"] += 1
        for fk in table.get("foreign_keys", ()):
            assert fk["status"]
            checked["fk"] += 1
    assert checked["not_created_index"] and checked["fk"], checked
    if engine is POSTGRES:
        assert checked["dropped"], checked


@pytest.mark.parametrize(("engine", "pfk", "pick"), _SCENARIOS)
def test_t5_the_notes_and_severity_are_the_screens(engine, pfk, pick) -> None:
    inventory, conversion, edits, report = _scenario(engine, pfk, pick)
    previews = {
        p.object_name: p
        for p in generate_previews(
            _all_nodes(inventory), inventory, conversion, source_type=engine,
            stored_ddl_of=edits.get,
        )
    }

    def key(classification, kind, message):
        return (classification, kind, message)

    for table in report["tables"]:
        preview = previews[table["source_name"]]
        on_screen = Counter(
            key(w.classification.value, (w.kind or ConversionNoteKind.LOSS).value, w.message)
            for w in preview.warnings
        )
        notes = [*table.get("notes", ()),
                 *(n for c in table["columns"] for n in c.get("notes", ()))]
        listed = Counter(key(n["classification"], n["kind"], n["message"]) for n in notes)
        assert listed == on_screen
        severity = loss_severity(preview.warnings)
        assert table["severity"] == severity.value
        caption = _object_header_summary(preview, edited=False, applied=None)
        if severity is not Classification.AUTO:
            assert classification_label(severity.value) in caption
    for view in report["views"]:
        preview = previews[view["source_name"]]
        messages = [n["message"] for n in view.get("notes", ())]
        assert messages == [w.message for w in preview.warnings]


@pytest.mark.parametrize(("engine", "pfk", "pick"), _SCENARIOS)
def test_t6_names_are_folded_and_quoted_the_same_way_on_both_sides(engine, pfk, pick) -> None:
    inventory, conversion, _edits, report = _scenario(engine, pfk, pick)
    hand_removed = {("app.hand", "note")} if pick == "hand" else set()
    for table in _converted(report):
        name = table["source_name"]
        # Every source column is matched to the target column of its name...
        for column in table["columns"]:
            assert ("target" in column) != ((name, column["name"]) in hand_removed), (name, column)
        # ...and the only target column no source column accounts for is the hand edit's.
        added = [a["name"] for a in table.get("added_columns", ())]
        assert added == (["added"] if pick == "hand" and name == "app.hand" else [])
        for index in table.get("indexes", ()):
            if index["status"] == "CREATED_ASYNC":
                assert index["target_name"] == _stored_index_name(index["statement"])
            elif not (pick == "hand" and name == "app.hand"):
                assert index["skip"] != "NOT_IN_STORED_SCRIPT", (name, index)
        for extra in table.get("added_indexes", ()):
            assert extra["origin"] == "COMPOSITE_KEY_UNIQUENESS", (name, extra)
        for fk in table.get("foreign_keys", ()):
            assert fk["status"] not in ("ADDED_BY_STORED_SCRIPT",), (name, fk)
            if fk["status"] == "ADDED_AFTER_LOAD":
                assert f'"{fk["name"]}"' in fk["statement"]
    mixed = _table(report, "app.MixedCase")
    assert mixed["target_name"] == "app.MixedCase"
    types = [c["target"]["type"] for c in mixed["columns"]]
    assert types[:3] == ["BIGINT", "VARCHAR(10)", "INT"]
    assert _column(mixed, "Qty")["target"]["default"] == "0"
    (index,) = mixed["indexes"]
    assert index["status"] == "CREATED_ASYNC"
    if pfk:
        (fk,) = mixed["foreign_keys"]
        assert fk["status"] == "ADDED_AFTER_LOAD" and fk["columns"] == ["Id"]
        assert fk["references"] == "app.clean"


# ---------------------------------------------------------------------------------------
# The download
# ---------------------------------------------------------------------------------------


def _small() -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(name="shop.t", columns=[_pk(), ColumnDef(name="n", mysql_type="int")],
                     primary_key=["id"]),
            TableDef(name="shop.u", columns=[_pk()], primary_key=["id"]),
        ],
        views=[ViewDef(name="shop.v", definition="select `id` AS `id` from `shop`.`t`")],
    )


def test_both_formats_their_media_types_and_the_filename() -> None:
    inputs = _inputs(_small(), MYSQL)
    html_download = conversion_report_download(inputs, "HTML")
    json_download = conversion_report_download(inputs, "json")
    assert html_download.media_type == "text/html"
    assert json_download.media_type == "application/json"
    stem = f"{REPORT_FILENAME_PREFIX}_shop_20261130-091203"
    assert html_download.filename == f"{stem}.html"
    assert json_download.filename == f"{stem}.json"
    assert html_download.content.startswith("<!DOCTYPE html>")
    assert "MySQL to Aurora DSQL Schema Conversion Report" in html_download.content
    data = json.loads(json_download.content)
    assert data["format"] == cr.REPORT_FORMAT
    assert data["metadata"]["exported"] == EXPORTED
    assert data["metadata"]["source"] == LABEL[MYSQL]
    # No text form: the report is offered as HTML and JSON only.
    with pytest.raises(ValueError, match="'html' or 'json'"):
        conversion_report_download(inputs, "text")


def test_the_inputs_are_a_snapshot_of_what_the_ui_thread_changes() -> None:
    inventory = _small()
    edits = {"shop.t": "CREATE TABLE x (id int)"}
    node_ids = ["table:shop.t"]
    results = [ObjectApplyResult("shop.t", ObjectApplyStatus.CREATED)]
    inputs = _inputs(inventory, MYSQL, scope=node_ids, edited_target_ddls=edits,
                     apply_results=results)
    edits["shop.u"] = "CREATE TABLE y (id int)"
    edits["shop.t"] = "changed"
    node_ids.append("table:shop.u")
    results.clear()
    assert dict(inputs.edited_target_ddls) == {"shop.t": "CREATE TABLE x (id int)"}
    assert inputs.generated_node_ids == ("table:shop.t",)
    assert len(inputs.apply_results) == 1
    with pytest.raises(TypeError):
        inputs.edited_target_ddls["shop.t"] = "x"  # read-only, so the worker cannot drift


def test_the_scope_is_the_generated_selection_in_its_order() -> None:
    inventory = _small()
    scope = ["schema:shop", "table:shop.u", "view:shop.v", "table:shop.t", "table:shop.u",
             "trigger:shop.trg", "table:shop.gone"]
    report = _json(_inputs(inventory, MYSQL, scope=scope))
    assert [t["source_name"] for t in report["tables"]] == ["shop.u", "shop.t"]
    assert [v["source_name"] for v in report["views"]] == ["shop.v"]
    assert report["scope"] == {"tables": 2, "source_tables": 2, "views": 1, "source_views": 1}
    only_u = _json(_inputs(inventory, MYSQL, scope=["table:shop.u"]))
    assert [t["source_name"] for t in only_u["tables"]] == ["shop.u"]
    assert "views" not in only_u


def test_only_the_scopes_stored_scripts_are_parsed(monkeypatch) -> None:
    # Edits are restricted to the scope before the applied chain: nobody else's script is
    # parsed (or can break the build), and the chain runs in the worker, not before it.
    import dsql_migrator.ui.schema_conversion_report as glue

    seen = []
    real_tables, real_views = glue.applied_table_conversions, glue.applied_view_ddls
    monkeypatch.setattr(
        glue, "applied_table_conversions",
        lambda c, edits, **kw: seen.append(dict(edits)) or real_tables(c, edits, **kw),
    )
    monkeypatch.setattr(glue, "applied_view_ddls",
                        lambda c, edits: seen.append(dict(edits)) or real_views(c, edits))
    inventory = _small()
    edits = {"shop.t": render_target_ddl(_convert(inventory, MYSQL).tables[0]),
             "shop.u": "CREATE TABLE (((", "shop.v": 'CREATE VIEW "shop"."v" AS SELECT 1'}
    inputs = _inputs(inventory, MYSQL, scope=["table:shop.t"], edited_target_ddls=edits)
    assert seen == []  # taking the inputs does no work
    report = _json(inputs)
    assert seen == [{"shop.t": edits["shop.t"]}] * 2
    assert _table(report, "shop.t")["ddl_source"] == "STORED_SCRIPT"


def test_mysql_source_defaults_and_the_source_time_zone_reach_each_column() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="shop.o", primary_key=["id"], columns=[
            _pk(),
            ColumnDef(name="status", mysql_type="varchar(16)", default="pending"),
            ColumnDef(name="created", mysql_type="datetime", default="CURRENT_TIMESTAMP",
                      default_is_expression=True),
        ])],
        server_settings={"time_zone": "Asia/Seoul"},
    )
    o = _table(_json(_inputs(inventory, MYSQL)), "shop.o")
    status = _column(o, "status")
    # The screen's renderer: information_schema stores the literal unquoted.
    assert status["source"]["default"] == "'pending'"
    assert status["default"]["status"] == "CARRIED"
    # The zone the conversion writes the clock default in (resolved from the settings).
    assert _column(o, "created")["default"]["status"] == "SOURCE_TIME_ZONE"


# ---------------------------------------------------------------------------------------
# F8: the objects not migrated
# ---------------------------------------------------------------------------------------


def _rls_assessment(inventory: SourceInventory) -> AssessmentReport:
    report = CompatibilityAssessor(source_type=POSTGRES).assess(inventory)
    facts = PgCatalogFacts(
        row_security=RowSecurityFacts(
            login=SourceLogin(name="migrator", superuser=False, bypass_rls=False),
            tables=(RowSecurityTable(
                table="app.orders", owner="app_owner", login_owns=False, forced=False,
                policies=(RowSecurityPolicy(
                    name="tenant_isolation", command="ALL", permissive=True,
                    roles=("app_user",), using="(tenant_id = 1)",
                ),),
            ),),
        ),
        sequences=(),
    )
    return with_pg_catalog_facts(report, facts)


def test_f8_postgres_lists_an_extension_once_and_row_level_security_from_its_concern() -> None:
    inventory = SourceInventory(
        # A BYTEA key heads the table's item, so its RLS finding is only a CONCERN on it.
        tables=[TableDef(name="app.orders", columns=[_pk(mysql_type="bytea")],
                         primary_key=["id"])],
        extensions=["pgcrypto"],
    )
    assessment = _rls_assessment(inventory)
    orders = next(i for i in assessment.items if i.object_name == "app.orders")
    assert orders.rule_id != "PG_ROW_LEVEL_SECURITY"
    assert "PG_ROW_LEVEL_SECURITY" in [c.rule_id for c in orders.concerns]
    report = _json(_inputs(
        inventory, POSTGRES, evaluation=_evaluation(inventory, POSTGRES, assessment=assessment)
    ))
    kinds = Counter(item["kind"] for item in report["not_migrated"])
    # Once each: the extension is read from its Evaluation item, never ALSO from
    # inventory.extensions; RLS is a concern on the table's item, not an item of its own.
    assert kinds == {"EXTENSION": 1, "ROW_LEVEL_SECURITY": 1}
    extension, rls = sorted(report["not_migrated"], key=lambda item: item["kind"])
    assert extension["name"] == "pgcrypto" and extension["from"] == "EVALUATION"
    assert "pgcrypto" in extension["reason"] and extension["action"]
    assert rls["name"] == "app.orders" and "row-level security" in rls["reason"]
    assert rls["action"]
    # Each carries Evaluation's grade: the extension is Review needed there, row-level
    # security Unsupported -- so the report's Needs attention list blocks on the latter.
    assert (extension["classification"], rls["classification"]) == ("MANUAL", "UNSUPPORTED")
    assert report["summary"]["not_migrated"]["EXTENSION"] == 1
    assert report["summary"]["not_migrated"]["ROW_LEVEL_SECURITY"] == 1


def test_postgres_sequences_and_the_database_collation_come_from_evaluation() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="app.t", columns=[_pk()], primary_key=["id"])],
        database_collation="en_US.UTF-8",
    )
    assessment = CompatibilityAssessor(source_type=POSTGRES).assess(inventory)
    report = _json(_inputs(
        inventory, POSTGRES, evaluation=_evaluation(inventory, POSTGRES, assessment=assessment)
    ))
    (collation,) = report["not_migrated"]
    assert collation["kind"] == "DATABASE_COLLATION" and collation["name"] == "en_US.UTF-8"
    assert report["source"]["database_collation"] == "en_US.UTF-8"
    # Without Evaluation's findings the section says what it cannot list.
    no_assessment = _inputs(
        inventory, POSTGRES, evaluation=_evaluation(inventory, POSTGRES, assessment=None)
    )
    assert "not_migrated" not in _json(no_assessment)
    assert "findings were not available" in _html(no_assessment)


def test_triggers_routines_and_events_cover_the_whole_source() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])],
        triggers=[ObjectRef(name="shop.trg", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="shop.sp", object_type=ObjectType.ROUTINE)],
        events=[ObjectRef(name="shop.ev", object_type=ObjectType.EVENT)],
        extensions=["ignored_for_mysql"],
    )
    # Not in the generated scope, still listed: the banner covers the whole source too.
    report = _json(_inputs(inventory, MYSQL, scope=[]))
    assert [(i["kind"], i["name"], i["from"]) for i in report["not_migrated"]] == [
        ("TRIGGER", "shop.trg", "CONVERSION"),
        ("ROUTINE", "shop.sp", "CONVERSION"),
        ("EVENT", "shop.ev", "CONVERSION"),
    ]
    # Why, and what to do, in columns of their own: the "What to do" column was empty.
    # Evaluation's words for each, the event's included (its CALL option was missing here).
    from dsql_migrator.core.assessor import (
        event_finding_texts,
        routine_finding_texts,
        trigger_finding_texts,
    )

    trigger, routine, event = report["not_migrated"]
    assert (trigger["reason"], trigger["action"]) == trigger_finding_texts(is_postgres=False)
    assert (routine["reason"], routine["action"]) == routine_finding_texts(
        "routine", is_postgres=False
    )
    assert (event["reason"], event["action"]) == event_finding_texts()
    assert "EventBridge Scheduler" in event["action"]
    assert "CALLs a PL/pgSQL procedure" in event["action"]
    # Evaluation's grades: a trigger or routine is Review needed, an event Unsupported.
    assert [i["classification"] for i in report["not_migrated"]] == [
        "MANUAL", "MANUAL", "UNSUPPORTED",
    ]
    # The HTML report shows the action too.
    html = _html(_inputs(inventory, MYSQL, scope=[]))
    assert "Rewrite its body as a PL/pgSQL function that RETURNS trigger" in html


def test_triggers_and_routines_alone_are_to_review_not_blocking() -> None:
    """A trigger or routine the tool does not migrate is Review needed in Evaluation (it is
    re-created by hand on Aurora DSQL), so the report's Needs attention tile is amber and
    its list puts them with what to review. Every object not migrated used to count as
    blocking: 5 triggers on a source Evaluation scored "Ready" gave a red tile. One event
    (no Aurora DSQL form) still blocks."""
    triggers = [ObjectRef(name=f"shop.trg{i}", object_type=ObjectType.TRIGGER) for i in range(5)]
    table = TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])
    html = _html(_inputs(
        SourceInventory(
            tables=[table],
            triggers=triggers,
            routines=[ObjectRef(name="shop.sp", object_type=ObjectType.PROCEDURE)],
        ),
        MYSQL,
    ))
    (tile,) = re.findall(r'<div class="tile tile-(\w+)"><b>([\d,]+)</b>objects needing attention',
                         html)
    assert tile == ("warn", "6")
    assert "6 objects not migrated" in html
    blocking = _html(_inputs(
        SourceInventory(
            tables=[table],
            triggers=triggers,
            events=[ObjectRef(name="shop.ev", object_type=ObjectType.EVENT)],
        ),
        MYSQL,
    ))
    (tile,) = re.findall(r'<div class="tile tile-(\w+)"><b>([\d,]+)</b>objects needing attention',
                         blocking)
    assert tile == ("bad", "6")


def test_postgres_triggers_and_routines_are_worded_for_postgres() -> None:
    from dsql_migrator.core.assessor import (
        routine_finding_texts,
        trigger_finding_texts,
        unsupported_routine_finding_texts,
    )

    inventory = SourceInventory(
        tables=[TableDef(name="app.t", columns=[_pk()], primary_key=["id"])],
        triggers=[ObjectRef(name="app.t.audit", object_type=ObjectType.TRIGGER)],
        routines=[
            ObjectRef(name="app.audit_fn()", object_type=ObjectType.FUNCTION),
            ObjectRef(
                name="app.median(numeric)",
                object_type=ObjectType.FUNCTION,
                unsupported_kind="aggregate",
            ),
        ],
    )
    report = _json(_inputs(inventory, POSTGRES, scope=[]))
    by_name = {i["name"]: i for i in report["not_migrated"]}
    trigger, function = by_name["app.t.audit"], by_name["app.audit_fn()"]
    assert (trigger["reason"], trigger["action"]) == trigger_finding_texts(is_postgres=True)
    assert (function["reason"], function["action"]) == routine_finding_texts(
        "function", is_postgres=True
    )
    assert (trigger["classification"], function["classification"]) == ("MANUAL", "MANUAL")
    # An aggregate has no Aurora DSQL form: Unsupported, and never sent to
    # pg_get_functiondef(), which refuses one.
    aggregate = by_name["app.median(numeric)"]
    assert aggregate["classification"] == "UNSUPPORTED"
    assert (aggregate["reason"], aggregate["action"]) == unsupported_routine_finding_texts(
        "aggregate"
    )


# ---------------------------------------------------------------------------------------
# F11 and the apply states
# ---------------------------------------------------------------------------------------


class _FakeApplier:
    def __init__(self, outcome=ApplyOutcome.CREATED) -> None:
        self.outcome = outcome

    def apply_object(self, object_name, ddls, on_conflict):
        return self.outcome


def _apply(conversion, edits, names, outcome=ApplyOutcome.CREATED) -> list[ObjectApplyResult]:
    units = override_apply_objects(build_apply_objects(conversion), edits, conversion=conversion)
    return run_schema_apply(
        [u for u in units if u.object_name in names], applier=_FakeApplier(outcome),
        mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False,
    )


def test_f11_an_edit_after_apply_is_changed_since_apply_until_applied_again() -> None:
    inventory = _small()
    conversion = _convert(inventory, MYSQL)
    results = _apply(conversion, {}, {"shop.t", "shop.u", "shop.v"})
    assert all(r.ddl_digest for r in results)
    report = _json(_inputs(inventory, MYSQL, conversion=conversion, apply_results=results))
    assert report["apply"]["state"] == "APPLIED"
    assert report["apply"]["counts"]["CHANGED_SINCE_APPLY"] == 0
    assert "changed_since_apply" not in _table(report, "shop.t")["apply"]

    script = render_target_ddl(next(t for t in conversion.tables if t.table == "shop.t"))
    edits = {"shop.t": script.replace('"n" INT', '"n" BIGINT')}
    report = _json(_inputs(inventory, MYSQL, conversion=conversion, apply_results=results,
                           edited_target_ddls=edits))
    t = _table(report, "shop.t")
    assert t["apply"] == {"status": "CREATED", "detail": results[0].detail,
                          "changed_since_apply": True}
    assert "changed_since_apply" not in _table(report, "shop.u")["apply"]
    assert report["apply"]["counts"]["CHANGED_SINCE_APPLY"] == 1
    assert "1 changed since applied" in _html(_inputs(
        inventory, MYSQL, conversion=conversion, apply_results=results, edited_target_ddls=edits
    ))

    reapplied = {r.object_name: r for r in results}
    reapplied.update({r.object_name: r for r in _apply(conversion, edits, {"shop.t"})})
    report = _json(_inputs(inventory, MYSQL, conversion=conversion,
                           apply_results=list(reapplied.values()), edited_target_ddls=edits))
    assert "changed_since_apply" not in _table(report, "shop.t")["apply"]
    assert report["apply"]["counts"]["CHANGED_SINCE_APPLY"] == 0


def test_a_skipped_placeholder_given_a_stored_script_is_changed_since_apply() -> None:
    """A table the converter cannot parse is a placeholder Apply skips (no statements). A
    CREATE TABLE stored for it afterwards (a hand edit, the AI DBA's "Use as target DDL")
    makes it creatable, so its SKIPPED result -- whose reason no longer holds -- is changed
    since applied. Before, a unit with no statements recorded the digest "", which reads as
    "no digest", so the change went unnoticed."""
    inventory = SourceInventory(tables=[TableDef(
        name="shop.bad", columns=[_pk("id", "int"), ColumnDef(name="x", mysql_type="int(((")],
        primary_key=["id"],
    )])
    conversion = _convert(inventory, MYSQL)
    (unit,) = build_apply_objects(conversion)
    assert unit.ddls == () and unit.skip_reason
    results = _apply(conversion, {}, {"shop.bad"})
    assert [r.status for r in results] == [ObjectApplyStatus.SKIPPED]
    assert results[0].ddl_digest
    report = _json(_inputs(inventory, MYSQL, conversion=conversion, apply_results=results))
    assert "changed_since_apply" not in _table(report, "shop.bad")["apply"]

    script = 'CREATE TABLE "shop"."bad" ("id" INT NOT NULL, "x" INT, PRIMARY KEY ("id"));'
    report = _json(_inputs(inventory, MYSQL, conversion=conversion, apply_results=results,
                           edited_target_ddls={"shop.bad": script}))
    bad = _table(report, "shop.bad")
    assert bad["status"] == "CONVERTED" and bad["ddl_source"] == "STORED_SCRIPT"
    assert bad["apply"]["status"] == "SKIPPED"
    assert bad["apply"]["changed_since_apply"] is True
    assert report["apply"]["counts"]["CHANGED_SINCE_APPLY"] == 1


def test_a_result_without_a_digest_is_never_changed_since_apply() -> None:
    # A result recorded before the digest existed (run_schema_apply stamps every result).
    inventory = _small()
    results = [ObjectApplyResult("shop.t", ObjectApplyStatus.CREATED, "made")]
    report = _json(_inputs(inventory, MYSQL, apply_results=results,
                           edited_target_ddls={"shop.t": "CREATE TABLE \"shop\".\"t\" (id int)"}))
    assert _table(report, "shop.t")["apply"] == {"status": "CREATED", "detail": "made"}


@pytest.mark.parametrize(
    ("kwargs", "state", "line"),
    [
        ({}, "NOT_APPLIED", "Not applied yet: this is the DDL Apply will run"),
        ({"apply_results": [ObjectApplyResult("shop.t", ObjectApplyStatus.CREATED)]},
         "APPLIED", "Applied in this session: 1 created, 0 skipped, 0 failed, 2 not applied"),
        ({"step_done": True}, "APPLIED_BEFORE_RESTART",
         "Applied before the app restarted: per-object results are not kept"),
        # A skip is the step's latest word (an apply clears it), whatever came before.
        ({"step_done": True, "schema_conversion_skipped": True,
          "apply_results": [ObjectApplyResult("shop.t", ObjectApplyStatus.CREATED)]},
         "STEP_SKIPPED", "Schema Conversion was skipped"),
    ],
)
def test_the_four_apply_states(kwargs, state, line) -> None:
    inputs = _inputs(_small(), MYSQL, **kwargs)
    report = _json(inputs)
    assert report["apply"]["state"] == state
    assert report["options"].get("schema_conversion_skipped", False) is (state == "STEP_SKIPPED")
    assert line in _html(inputs)


def test_a_skipped_result_is_printed_verbatim_and_skip_mode_is_explained() -> None:
    inventory = _small()
    detail = "shop.t already exists on the target; left as it is (Skip if exists)."
    skipped = [ObjectApplyResult("shop.t", ObjectApplyStatus.SKIPPED, detail)]
    report = _json(_inputs(inventory, MYSQL, apply_results=skipped))
    assert _table(report, "shop.t")["apply"] == {"status": "SKIPPED", "detail": detail}
    assert report["apply"]["counts"]["SKIPPED"] == 1

    class Exists:
        def object_exists(self, name):
            return name == "shop.u"

    report = _json(_inputs(inventory, MYSQL, existence_checker=Exists()))
    u = _table(report, "shop.u")
    assert u["exists_on_target"] is True
    assert u["apply"] == {"status": "NOT_APPLIED", "detail": cr.SKIP_MODE_EXISTING_NOTE}
    assert _table(report, "shop.t")["exists_on_target"] is False
    replace_mode = _json(_inputs(inventory, MYSQL, existence_checker=Exists(),
                                 apply_mode=ApplyMode.REPLACE))
    assert _table(replace_mode, "shop.u")["apply"] == {"status": "NOT_APPLIED"}
    assert replace_mode["options"]["apply_mode"] == "REPLACE"


def test_existence_is_unknown_without_a_current_catalog() -> None:
    inventory = _small()

    class Exists:
        def object_exists(self, name):
            return True

    stale = _inputs(inventory, MYSQL, existence_checker=Exists(), target_inventory_stale=True,
                    connected_endpoint="abc.dsql.us-east-1.on.aws")
    report = _json(stale)
    assert all("exists_on_target" not in t for t in report["tables"])
    assert report["target"] == {"collation": "C", "connected": "abc.dsql.us-east-1.on.aws"}
    assert "existence on target unknown" in _html(stale)

    class Broken:
        def object_exists(self, name):
            raise RuntimeError("catalog gone")

    # A failing checker is unknown, never a guessed "absent".
    report = _json(_inputs(inventory, MYSQL, existence_checker=Broken()))
    assert all("exists_on_target" not in t for t in report["tables"])
    current = _json(_inputs(inventory, MYSQL, existence_checker=Exists()))
    assert current["target"]["catalog_is_current"] is True


# ---------------------------------------------------------------------------------------
# The column exclusions
# ---------------------------------------------------------------------------------------


def _exclusion_inventory() -> SourceInventory:
    return SourceInventory(tables=[
        TableDef(
            name="shop.docs",
            columns=[
                _pk(),
                ColumnDef(name="body", mysql_type="varchar(64)", nullable=False, default="x"),
                ColumnDef(name="memo", mysql_type="longtext"),
                ColumnDef(name="calc", mysql_type="int", generated=True,
                          generated_kind="STORED", mysql_generated_expression="(`id` + 1)"),
            ],
            primary_key=["id"],
        ),
        TableDef(name="shop.other", columns=[_pk(), ColumnDef(name="blob", mysql_type="blob")],
                 primary_key=["id"]),
    ])


def _state(*entries) -> DataMigrationState:
    state = DataMigrationState()
    for table, column in entries:
        state.set_lob_exclusion(table, column, True)
    return state


def test_exclusions_set_with_what_the_overlay_drops_for_each_column() -> None:
    inventory = _exclusion_inventory()
    state = _state(("shop.docs", "body"), ("shop.docs", "memo"), ("shop.docs", "id"),
                   ("shop.other", "blob"))
    report = _json(_inputs(inventory, MYSQL, data_migration_state=state,
                           scope=["table:shop.docs"]))
    exclusions = report["column_exclusions"]
    assert exclusions["state"] == "SET"
    # The key column is never excluded (effective_lob_exclusions drops it); a table outside
    # the scope is not this report's.
    assert exclusions["tables"] == [
        {"table": "shop.docs", "column": "body", "overlay": ["DROP NOT NULL", "DROP DEFAULT"]},
        {"table": "shop.docs", "column": "memo", "overlay": []},
    ]
    # ... but it is counted, so the report never reads as "Data Migration has no others".
    assert exclusions["outside_scope"] == 1
    docs = _table(report, "shop.docs")
    assert _column(docs, "body")["excluded"] == {"overlay": ["DROP NOT NULL", "DROP DEFAULT"]}
    assert _column(docs, "memo")["excluded"] == {"overlay": []}
    assert "excluded" not in _column(docs, "id")
    assert report["summary"]["columns"]["excluded"] == 2


def test_exclusions_only_outside_the_scope_are_not_none_set() -> None:
    """Data Migration's picker also offers tables already on the target, so a session can
    hold exclusions only on tables outside the generated scope. The report then says none
    are on its tables and counts the others; before, it said "None set" in the header, the
    section and the JSON (state NONE and nothing else)."""
    inventory = _exclusion_inventory()
    inputs = _inputs(inventory, MYSQL, data_migration_state=_state(("shop.other", "blob")),
                     scope=["table:shop.docs"])
    assert _json(inputs)["column_exclusions"] == {"state": "NONE", "outside_scope": 1}
    html_text = _html(inputs)
    assert "None set" not in html_text
    assert "None on the generated tables; 1 column on other tables (as of this export" in (
        html_text
    )


def test_the_exclusions_never_run_the_data_migration_screens_live_resolver() -> None:
    """The report's worker reads the state's lock-guarded copies only. The Data Migration
    screen registers a resolver of its LIVE exclusion inputs (it reads the Schema Conversion
    state as it is now and may convert the whole inventory); effective_lob_exclusions asked
    it on every build, in the worker, for a result the report then discarded. The set is
    the one effective_lob_exclusions gives for the same applied conversions."""
    from dsql_migrator.ui.data_migration._exclusion_models import effective_lob_exclusions
    from dsql_migrator.ui.schema_conversion_apply import applied_table_conversions

    inventory = _exclusion_inventory()
    state = _state(("shop.docs", "body"), ("shop.docs", "id"), ("shop.other", "blob"))
    calls: list[str] = []

    def _resolver():
        calls.append("resolved")
        raise AssertionError("the report must not resolve the live exclusion inputs")

    conversion = _convert(inventory, MYSQL)
    applied = applied_table_conversions(conversion, {}, preserve_foreign_keys=True)
    expected = effective_lob_exclusions(
        state, inventory, applied_conversions=applied, preserve_foreign_keys=True
    )
    assert expected == {"shop.docs": frozenset({"body"}), "shop.other": frozenset({"blob"})}
    state.set_exclusion_inputs_resolver(_resolver)
    for fmt in ("json", "html"):
        conversion_report_download(
            _inputs(inventory, MYSQL, conversion=conversion, data_migration_state=state), fmt
        )
    assert calls == []
    report = _json(_inputs(inventory, MYSQL, conversion=conversion, data_migration_state=state))
    assert [(e["table"], e["column"]) for e in report["column_exclusions"]["tables"]] == [
        (table, column) for table in sorted(expected) for column in sorted(expected[table])
    ]
    assert calls == []


def test_an_omit_only_or_computed_exclusion_has_no_overlay() -> None:
    inventory = _exclusion_inventory()
    state = _state(("shop.docs", "body"), ("shop.docs", "calc"))
    state.legacy_exclusions = lambda: {"shop.docs": frozenset({"body"})}  # omit-only entry
    report = _json(_inputs(inventory, MYSQL, data_migration_state=state,
                           scope=["table:shop.docs"]))
    assert report["column_exclusions"]["tables"] == [
        {"table": "shop.docs", "column": "body", "overlay": []},
        {"table": "shop.docs", "column": "calc", "overlay": []},
    ]


def test_exclusions_none_unreadable_and_not_given() -> None:
    inventory = _exclusion_inventory()
    none = _inputs(inventory, MYSQL, data_migration_state=_state())
    assert _json(none)["column_exclusions"] == {"state": "NONE"}
    assert "None set" in _html(none)

    class Raising:
        def lob_exclusions(self):
            raise RuntimeError("store unavailable")

    unreadable = _inputs(inventory, MYSQL, data_migration_state=Raising())
    report = _json(unreadable)
    # Could not be read: never reported as "none".
    assert report["column_exclusions"] == {"state": "UNREADABLE"}
    assert all("excluded" not in c for t in report["tables"] for c in t["columns"])
    assert "The column exclusions could not be read." in _html(unreadable)
    # No migration state given: the section is left out.
    assert "column_exclusions" not in _json(_inputs(inventory, MYSQL))
    assert "Column exclusions" not in _html(_inputs(inventory, MYSQL))


# ---------------------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------------------


def test_helper_views_of_an_in_scope_view_edit_are_listed() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])],
        views=[ViewDef(name="shop.v", definition="select `id` AS `id` from `shop`.`t`"),
               ViewDef(name="shop.w", definition="select `id` AS `id` from `shop`.`t`"),
               ViewDef(name="shop.missing", definition="")],
    )
    helper = 'CREATE VIEW "shop"."helper" AS SELECT "id" FROM "shop"."t"'
    own = 'CREATE VIEW "shop"."v" AS SELECT "id" FROM "shop"."helper"'
    w_helper = 'CREATE VIEW "shop"."w_helper" AS SELECT "id" FROM "shop"."t"'
    edits = {
        "shop.v": f"{helper};\n{own};",
        "shop.w": f'{w_helper};\nCREATE VIEW "shop"."w" AS SELECT "id" FROM "shop"."w_helper";',
        "shop.missing": 'CREATE VIEW "shop"."missing" AS SELECT 1',  # never applied
    }
    scope = ["table:shop.t", "view:shop.v", "view:shop.missing"]
    report = _json(_inputs(inventory, MYSQL, scope=scope, edited_target_ddls=edits))
    v = next(x for x in report["views"] if x["source_name"] == "shop.v")
    assert v["status"] == "CONVERTED" and v["ddl_source"] == "STORED_SCRIPT"
    assert v["ddl"] == own
    # Only the in-scope view's helper: shop.w is outside the scope.
    assert report["additional_views"] == [{"name": "shop.helper", "ddl": helper}]
    missing = next(x for x in report["views"] if x["source_name"] == "shop.missing")
    assert missing["status"] == "NOT_CREATED"
    assert missing["ddl_source"] == "GENERATED"  # a stored edit of it is never applied
    assert "ddl" not in missing


# ---------------------------------------------------------------------------------------
# Header and security
# ---------------------------------------------------------------------------------------

_SENTINEL = "s3nt1nel-P@ssw0rd"


def test_only_the_two_named_server_settings_and_no_secret_reach_the_report() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])],
        server_settings={
            "character_set_server": "utf8mb4",
            "collation_server": "utf8mb4_0900_ai_ci",
            "time_zone": "Asia/Seoul",
            "sql_mode": f"STRICT_TRANS_TABLES,{_SENTINEL}",
            "init_connect": f"SET @secret='{_SENTINEL}'",
        },
    )
    inputs = _inputs(inventory, MYSQL, connected_endpoint="abc.dsql.us-east-1.on.aws")
    report = _json(inputs)
    assert report["source"] == {
        "engine": "mysql",
        "time_zone": {"kind": "named", "zone": "Asia/Seoul", "setting": "time_zone 'Asia/Seoul'"},
        "character_set_server": "utf8mb4",
        "collation_server": "utf8mb4_0900_ai_ci",
    }
    for text in (json.dumps(report), _html(inputs)):
        assert _SENTINEL not in text
        assert "sql_mode" not in text and "init_connect" not in text
    # Nothing a credential could ride in on: the inputs name an endpoint, never a config.
    names = {f for f in ConversionReportInputs.__dataclass_fields__}
    assert not {n for n in names if re.search(r"password|secret|profile|config|token", n)}


# ---------------------------------------------------------------------------------------
# Scale
# ---------------------------------------------------------------------------------------

_SCALE_TYPES = ("int", "varchar(64)", "decimal(10,2)", "datetime", "tinyint(1)", "text",
                "bigint unsigned")


@functools.lru_cache(maxsize=None)
def _synthetic(count: int):
    """``count`` tables of 21 columns, two indexes and a foreign key, cloned from ONE
    converted table by renaming its DDL (no full convert): ``(inventory, conversion)``."""
    base = TableDef(
        name="app.t00000",
        columns=[_pk()] + [
            ColumnDef(name=f"c{i:02d}", mysql_type=_SCALE_TYPES[i % len(_SCALE_TYPES)],
                      default="0" if i % len(_SCALE_TYPES) == 0 else None)
            for i in range(20)
        ],
        primary_key=["id"],
        auto_increment_column="id",
        indexes=[IndexDef(name="ix_t00000_c00", columns=["c00"]),
                 IndexDef(name="ux_t00000_c01", columns=["c01"], unique=True)],
        foreign_keys=[ForeignKeyDef(name="fk_t00000_c00", columns=["c00"],
                                    referenced_table="app.t00000", referenced_columns=["id"])],
    )
    converted = SchemaConverter().convert_table(base)
    tables, conversions = [], []
    for position in range(count):
        new = f"t{position:05d}"

        def renamed(text: str, new: str = new) -> str:
            return text.replace("t00000", new)

        tables.append(TableDef.model_validate_json(renamed(base.model_dump_json())))
        conversions.append(converted.model_copy(update={
            "table": f"app.{new}",
            "target_ddl": renamed(converted.target_ddl),
            "index_ddls": [renamed(d) for d in converted.index_ddls],
            "foreign_key_ddls": [renamed(d) for d in converted.foreign_key_ddls],
        }))
    return SourceInventory(tables=tables), SchemaConversionResult.from_tables(conversions)


def _scale_inputs(count: int) -> ConversionReportInputs:
    inventory, conversion = _synthetic(count)
    return _inputs(inventory, MYSQL, conversion=conversion)


def test_scale_thousands_of_tables_one_pass_each_within_a_time_bound(monkeypatch) -> None:
    count = 2000
    inputs = _scale_inputs(count)
    calls = Counter()
    alive: "weakref.WeakSet" = weakref.WeakSet()
    most_alive = [0]

    def counted(name, fn):
        def wrapper(*args, **kwargs):
            calls[name] += 1
            return fn(*args, **kwargs)
        return wrapper

    def tracked_record(*args, **kwargs):
        record = real_record(*args, **kwargs)
        alive.add(record)
        most_alive[0] = max(most_alive[0], len(alive))
        return record

    def forbidden(name):
        def fail(*_args, **_kwargs):
            raise AssertionError(f"{name} is quadratic over a scope and must not be called")
        return fail

    real_record = cr.table_record
    monkeypatch.setattr(cr, "parse_target_column_texts",
                        counted("reader", cr.parse_target_column_texts))
    monkeypatch.setattr(cr, "parse_target_primary_key",
                        counted("primary_key", cr.parse_target_primary_key))
    monkeypatch.setattr(cr, "table_record", tracked_record)
    import dsql_migrator.ui.schema_conversion as screen

    for name in ("_find_table", "_find_conversion", "_find_view_conversion",
                 "generate_previews", "preview_for_selection"):
        monkeypatch.setattr(screen, name, forbidden(name))
    monkeypatch.setattr(SchemaConversionState, "get_apply_result", forbidden("get_apply_result"))

    started = time.perf_counter()
    download = conversion_report_download(inputs, "html")
    elapsed = time.perf_counter() - started
    assert calls == {"reader": count, "primary_key": count}
    # Records stream through the renderer one at a time: never every record at once.
    gc.collect()
    assert most_alive[0] <= 2, most_alive[0]
    assert download.content.count('<details class="obj" id="t') == count
    per_table = len(download.content.encode("utf-8")) / count
    assert per_table < 10_000, per_table  # ~8.2 KB measured for 21 columns
    # One generous bound (about 5 s measured locally): a quadratic step would blow it.
    assert elapsed < 60, elapsed


def test_scale_json_size_per_table() -> None:
    count = 500
    content = conversion_report_download(_scale_inputs(count), "json").content
    data = json.loads(content)
    assert len(data["tables"]) == count
    assert data["summary"]["tables"]["in_scope"] == count
    assert len(content.encode("utf-8")) / count < 10_000  # ~7.8 KB measured


def test_scale_peak_memory_is_about_twice_the_output() -> None:
    # The design's bound: the record chunks plus the one joined string (~2.1x measured).
    # Measured on a warm run (the DDL readers' caches filled by the first), so the peak is
    # the build's own. Handing the renderer every record at once measured 3.35x.
    inputs = _scale_inputs(100)
    conversion_report_download(inputs, "html")
    gc.collect()
    tracemalloc.start()
    try:
        content = conversion_report_download(inputs, "html").content
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    output = sys.getsizeof(content)
    assert peak < 2.75 * output, (peak, output)
