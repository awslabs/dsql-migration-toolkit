# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Sink plugin v61: a value is written by its Aurora DSQL column's type.

A source text column changed to uuid, jsonb, date or numeric in Schema Conversion loaded, and
then every change of the table was dead-lettered (42804): the sink sent text as varchar. A key
changed to text failed each delete (42883). v61 writes both; the Java tests cover that. Here:

- the bump, its history note, and what a stack on an older plugin is told;
- the warning that names the columns such a stack cannot write, on the Full Load card before the
  load, and in Start CDC's section and dialog after it. Never a hold;
- the schema-change banner, which blamed the source for a type chosen in Schema Conversion.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
)
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration._models import cdc_edited_type_columns
from tests.test_g128_deploy_review import _state
from tests.test_g12_table_set_after_load import _Jobs
from tests.test_sink_plugin_v60 import _advisories

_HEADER = cdc.CDC_EDITED_TYPE_HEADER
_NAMES = ["shop.users", "shop.slots", "shop.plain"]
_USER_ENTRY = '"shop"."users" (column "uid", uuid)'
_SLOT_ENTRY = '"shop"."slots" (key column "starts", text)'


# ---------------------------------------------------------------------------
# 1. The bump
# ---------------------------------------------------------------------------


@pytest.fixture
def _bundled_v61(monkeypatch):
    """This tool as it bundled v61 (v62: tests/test_sink_plugin_v62.py)."""
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v61")
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", cdc.SINK_PLUGIN_BUMPS[:4])
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", "v61")


def test_the_v61_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v61 (", 1)[1].split("\n# v62 (", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("is bound untyped", "42804 on every insert and update", "42883",
                 "VALUE_DOES_NOT_FIT", "a TIMESTAMP or a BIT(1) held as text",
                 "hexadecimal EWKB", "in upper case", "uuid[]", "hstore",
                 "sslmode=verify-full", "No config key, template property or Start CDC change",
                 "needs Delete + Deploy CDC infrastructure", "restarts the stream"):
        assert fact in note, fact


def test_an_older_plugin_does_not_write_as_v61_does(_bundled_v61) -> None:
    assert cdc.SINK_PLUGIN_BUMPS[-1] == ("v61", None)
    assert cdc.BUNDLED_WRITES_MIN_PLUGIN_VERSION == "v61"
    for deployed in ("v58", "v60", None, "", "latest"):
        assert not cdc.plugin_writes_by_column_type(deployed), deployed
        assert not cdc.plugin_writes_as_bundled(deployed), deployed
    assert cdc.plugin_writes_by_column_type("v61") and cdc.plugin_writes_as_bundled("v61")
    assert cdc.dead_letter_changes_since("v60", "v61") is None


@pytest.mark.parametrize("deployed", ["v58", "v59", "v60"])
def test_a_mysql_stack_is_told_when_the_redeploy_matters(
    monkeypatch, _bundled_v61, deployed
) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.MYSQL)
    assert hit["tone"] == "warning"
    body = hit["body"]
    assert "registers v61" in body
    assert "a text column whose type you changed in Schema Conversion" in body
    assert "a key of another type changed to text" in body
    assert "a TIMESTAMP or BIT(1) column stored as text" in body
    assert "every other change the same way" in body
    assert "verifies the certificate of the Aurora DSQL endpoint" in body
    for other_engine in ("inet", "geometry", "hstore"):
        assert other_engine not in body


@pytest.mark.parametrize("deployed, inet", [("v59", True), ("v60", False)])
def test_a_postgresql_stack_is_told_its_own_cases(
    monkeypatch, _bundled_v61, deployed, inet
) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.POSTGRES)
    assert hit["tone"] == "warning"
    for case in ("whose type you changed in Schema Conversion", "geometry or geography",
                 "an array or hstore value too large"):
        assert case in hit["body"], case
    assert ("1.2.3.4/32" in hit["body"]) is inet
    assert "TIMESTAMP" not in hit["body"]  # PostgreSQL's keeps its offset on both paths
    assert _advisories(monkeypatch, "v61", SourceType.POSTGRES) == []


# ---------------------------------------------------------------------------
# 2. Which columns an older plugin cannot write
# ---------------------------------------------------------------------------


def _inventory() -> SourceInventory:
    """shop.users with a CHAR(36), shop.slots keyed on an int and a TIME, shop.plain."""
    return SourceInventory(tables=[
        TableDef(name="shop.users", primary_key=["id"], columns=[
            ColumnDef(name="id", mysql_type="int(10) unsigned"),
            ColumnDef(name="uid", mysql_type="char(36)"),
            ColumnDef(name="note", mysql_type="varchar(20)"),
        ]),
        TableDef(name="shop.slots", primary_key=["room", "starts"], columns=[
            ColumnDef(name="room", mysql_type="int"),
            ColumnDef(name="starts", mysql_type="time(6)"),
            ColumnDef(name="ends", mysql_type="time(6)"),
        ]),
        TableDef(name="shop.plain", primary_key=["id"],
                 columns=[ColumnDef(name="id", mysql_type="bigint")]),
    ])


def _ddl(table: str, columns: str) -> SimpleNamespace:
    return SimpleNamespace(target_ddl=f'CREATE TABLE "shop"."{table}" ({columns})')


def _applied(uid: str = "uuid", starts: str = "text") -> dict:
    return {
        "shop.users": _ddl("users", f'"id" bigint PRIMARY KEY, "uid" {uid}, "note" varchar(20)'),
        "shop.slots": _ddl("slots", f'"room" int, "starts" {starts}, "ends" text, '
                                    'PRIMARY KEY ("room", "starts")'),
        "shop.plain": _ddl("plain", '"id" bigint PRIMARY KEY'),
    }


def _catalog(uid: str = "uuid", starts: str = "text") -> dict:
    return {
        "shop.users": {"id": "bigint", "uid": uid, "note": "character varying"},
        "shop.slots": {"room": "integer", "starts": starts, "ends": "text"},
        "shop.plain": {"id": "bigint"},
    }


_BOTH = [("shop.users", "uid", "uuid", False), ("shop.slots", "starts", "text", True)]


def test_an_edited_text_column_and_a_key_changed_to_text_are_found() -> None:
    # "ends" is text too, and is no key: Aurora DSQL casts a time it is sent on an insert.
    for known in ({"applied": _applied()}, {"live_column_types": _catalog()},
                  {"applied": _applied(), "live_column_types": _catalog()}):
        assert cdc_edited_type_columns(_NAMES, inventory=_inventory(), **known) == _BOTH, known
    assert cdc_edited_type_columns(_NAMES, inventory=None, applied=_applied()) == []
    assert cdc_edited_type_columns(_NAMES, inventory=_inventory()) == []
    # A column CDC does not send is never written.
    assert cdc_edited_type_columns(
        _NAMES, inventory=_inventory(), applied=_applied(), uncaptured={"shop.users": ["uid"]},
    ) == _BOTH[1:]


def test_a_catalog_that_disagrees_with_the_ddl_counts_only_before_a_load() -> None:
    known = {"applied": _applied("uuid"), "live_column_types": _catalog("character")}
    assert cdc_edited_type_columns(_NAMES, inventory=_inventory(), **known) == _BOTH[1:]
    assert cdc_edited_type_columns(
        _NAMES, inventory=_inventory(), either=True, **known) == _BOTH


@pytest.mark.parametrize("source, spelled, found", [
    ("text", "numeric(10,2)", True), ("longtext", "jsonb", True), ("enum('a')", "integer", True),
    ("character varying(36)", "uuid", True), ("citext", "date", True), ("xml", "json", True),
    ("text", "varchar(10)", False), ("text", "inet", False),  # its own check
    ("json", "json", False), ("bigint", "numeric(20,0)", False), ("uuid", "text", False),
])
def test_the_source_type_decides(source, spelled, found) -> None:
    inventory = SourceInventory(tables=[TableDef(name="shop.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint"), ColumnDef(name="v", mysql_type=source)])])
    applied = {"shop.t": _ddl("t", f'"id" bigint PRIMARY KEY, "v" {spelled}')}
    got = cdc_edited_type_columns(["shop.t"], inventory=inventory, applied=applied)
    assert bool(got) is found, got


@pytest.mark.parametrize("engine, types", [
    (SourceType.MYSQL, ["tinyint(1)", "int(10) unsigned", "decimal(10,2)", "double", "bit(1)",
                        "bit(8)", "date", "time(6)", "datetime(6)", "timestamp", "year",
                        "char(36)", "varchar(36)", "longtext", "enum('a','b')", "set('a','b')",
                        "binary(16)", "json"]),
    (SourceType.POSTGRES, ["integer", "numeric(10,2)", "real", "boolean", "date",
                           "time without time zone", "timestamp(3) with time zone", "uuid",
                           "bytea", "text", "character varying(36)", "character(3)", "xml",
                           "money", "interval", "bit(8)", "inet", "jsonb"]),
])
def test_a_type_schema_conversion_gives_by_itself_is_never_counted(engine, types) -> None:
    from dsql_migrator.core.converter import SchemaConverter

    for source in types:
        for key in ("id", "v"):
            table = TableDef(name="shop.t", primary_key=[key], columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="v", mysql_type=source, nullable=False)])
            applied = {"shop.t": SchemaConverter(source_type=engine).convert_table(table)}
            assert cdc_edited_type_columns(
                ["shop.t"], inventory=SourceInventory(tables=[table]), applied=applied,
            ) == [], (source, key)


def test_the_warning_names_the_columns_and_both_ways_out() -> None:
    header, body = cdc.edited_type_warning(_BOTH, sink_plugin="v60")
    assert header == _HEADER
    assert body.startswith(f"{_USER_ENTRY}: the source column holds text")
    assert f"{_SLOT_ENTRY}: the key is stored as text" in body
    assert "every insert and update of the table would go to the dead-letter queue" in body
    assert "every delete would go to the dead-letter queue" in body
    assert "This CDC infrastructure was deployed with sink plugin v60." in body
    assert "Before you start CDC: Delete CDC infrastructure and deploy it again" in body
    assert "set the column back to its converted type in Schema Conversion" in body
    assert body.endswith("reload the table on the Full Load step with Drop & reload.")
    before = cdc.edited_type_warning(_BOTH, sink_plugin="v60", before_load=True)[1]
    assert "Before you load, Delete CDC infrastructure" in before
    assert "Drop & reload" not in before
    only = cdc.edited_type_warning(_BOTH, sink_plugin="v60", cdc_only=True)[1]
    assert "Full Load step" not in only and only.endswith("and load the table again.")
    assert cdc.edited_type_warning(_BOTH, sink_plugin="v61") is None
    assert cdc.edited_type_warning([], sink_plugin="v60") is None
    many = [(f"shop.t{i}", "uid", "uuid", False) for i in range(7)]
    assert "and 2 more: the source column" in cdc.edited_type_warning(many)[1]


# ---------------------------------------------------------------------------
# 3. Where the Data Migration step says it
# ---------------------------------------------------------------------------


def _session(engine=SourceType.MYSQL):
    return SimpleNamespace(
        source_config=SimpleNamespace(source_type=engine, database="shop"))


def _edited_state(mtype=MigrationType.FULL_LOAD_AND_CDC, *, plugin="v60", live=None,
                  applied=None, loaded=True, phase="infra"):
    from dsql_migrator.ui.data_migration._models import ExclusionInputs

    state = _state(_NAMES, mtype, phase=phase)
    state.set_exclusion_inputs_resolver(lambda: ExclusionInputs(
        selected=list(_NAMES), applied=_applied() if applied is None else applied,
        preserve_foreign_keys=True, live_column_types=_catalog() if live is None else live))
    if plugin is not None:
        state.set_cdc_deployed_plugin_version(plugin)
    if loaded:
        state.job_id = "job-1"
    return state


def _start_section(monkeypatch, state):
    from dsql_migrator.ui.data_migration import _cdc_ui
    from tests.test_cdc_topic_names import _counts
    from tests.test_g131_table_list_warning import _loaded
    from tests.test_ui_data_migration import _RecordingUi

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw))
    state.set_prereq_gated_mode(MigrationMode.CDC)
    ui = _RecordingUi()
    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))} if state.job_id else {})
    _cdc_ui._render_cdc_start_button(
        ui, state, jobs, lambda: None, inventory=_inventory(), session=_session())
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    return [(n["tone"], n["body"]) for n in notices if n.get("header") == _HEADER], start


@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY])
def test_start_cdc_warns_and_stays_offered(monkeypatch, mtype) -> None:
    ((tone, body),), start = _start_section(monkeypatch, _edited_state(mtype))
    assert tone == "warning"
    assert _USER_ENTRY in body and _SLOT_ENTRY in body
    assert "disable" not in start.props_seen


@pytest.mark.parametrize("kwargs", [
    {"plugin": "v61"}, {"loaded": False},
    {"applied": _applied("char(36)", "time"), "live": _catalog("character", "time")},
    {"applied": _applied("char(36)", "time")},  # they disagree: the dialog reads the target
], ids=["v61", "before the load", "nothing edited", "disagree"])
def test_start_cdc_says_nothing_otherwise(monkeypatch, kwargs) -> None:
    hits, _start = _start_section(monkeypatch, _edited_state(**kwargs))
    assert hits == []


def _dialog(monkeypatch, state, found):
    """The Start CDC dialog, with the target's column types ``found`` (or raised)."""
    import nicegui

    from dsql_migrator.core import target_introspector
    from dsql_migrator.core.models import Watermark
    from dsql_migrator.ui.data_migration import _cdc_ui
    from tests.test_cdc_topic_names import _counts
    from tests.test_g25_pg import AT_START, CAPTURED
    from tests.test_ui_data_migration import _DialogUi

    ui, notices, reads = _DialogUi(), [], []

    def _notice(_ui, *, tone="info", icon=None, header="", body=""):
        ui.notices.append((tone, header))
        notices.append((tone, header, body))

    def _read(columns, *, connection_factory):
        reads.append({name: list(cols) for name, cols in columns.items()})
        if isinstance(found, Exception):
            raise found
        return found

    class _Run:
        @staticmethod
        async def io_bound(fn, *a, **k):
            return fn(*a, **k)

    watermark = Watermark(slot_name="slot", publication_name="pub", wal_lsn=AT_START,
                          snapshot_timestamp=CAPTURED, table_row_counts=_counts(_NAMES))
    fl_job = SimpleNamespace(job_id="job-1", watermark=watermark, status="DONE")
    monkeypatch.setattr(target_introspector, "target_column_types", _read)
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: "connect")
    monkeypatch.setattr(_cdc_ui, "_read_target_triggers", lambda *_a, **_k: {})
    monkeypatch.setattr(_cdc_ui, "_render_notice", _notice)
    for name in ("cdc_deploy_connection_blocker", "_probe_binlog_resume_gap",
                 "_probe_cdc_blocking_foreign_keys", "_pg_objects_gate_block",
                 "_live_network_type_context", "_table_lock", "_log_cdc_event"):
        monkeypatch.setattr(_cdc_ui, name, lambda *_a, **_k: None)
    monkeypatch.setattr(
        _cdc_ui, "_current_job", lambda _jm, job_id: fl_job if job_id == "job-1" else None)
    monkeypatch.setattr(nicegui, "run", _Run, raising=False)
    asyncio.run(_cdc_ui._open_cdc_start_dialog(
        ui, state, lambda: None, session=_session(SourceType.POSTGRES), job_manager=object(),
        inventory=_inventory(),
    ))
    return ui, [(tone, body) for tone, header, body in notices if header == _HEADER], reads


def test_the_start_dialog_judges_the_columns_by_the_target_now(monkeypatch) -> None:
    # The catalog read has char(36); a Drop & reload since then created the uuid column.
    state = _edited_state(live=_catalog("character", "time"))
    ui, hits, reads = _dialog(monkeypatch, state, {
        "shop.users": {"uid": "uuid"}, "shop.slots": {"starts": "time without time zone"}})
    assert reads == [{"shop.users": ["uid"], "shop.slots": ["starts"]}]  # only the candidates
    ((tone, body),) = hits
    assert tone == "warning" and _USER_ENTRY in body and '"starts"' not in body
    assert ui.buttons["Start CDC"].enabled is not False


def test_the_start_dialog_reads_and_says_nothing_without_a_candidate(monkeypatch) -> None:
    unreadable = _dialog(monkeypatch, _edited_state(), OSError("unreachable"))
    assert unreadable[1] == [] and unreadable[0].buttons["Start CDC"].enabled is not False
    plain = _edited_state(applied=_applied("char(36)", "time"), live=_catalog("character", "time"))
    for state in (_edited_state(plugin="v61"), plain):
        _ui, hits, reads = _dialog(monkeypatch, state, {})
        assert (hits, reads) == ([], [])


def test_the_full_load_card_says_it_before_the_load(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import (
        data_migration_exclusion_block,
        pre_load_edited_type_warning,
    )

    def _warning(state):
        return pre_load_edited_type_warning(state, _Jobs({}), _session(), _inventory())

    state = _edited_state(loaded=False)
    header, body = _warning(state)
    assert header == _HEADER and _USER_ENTRY in body and "Before you load" in body
    # Never a hold.
    assert data_migration_exclusion_block(state, _Jobs({}), _session(), _inventory()) is None
    # A new deploy registers this version's plugin; a Full load only has no CDC.
    for other in (_edited_state(loaded=False, phase="absent", plugin=None),
                  _edited_state(loaded=False, plugin="v61"), _edited_state(),
                  _edited_state(MigrationType.FULL_LOAD_ONLY, loaded=False)):
        assert _warning(other) is None


def test_the_full_load_card_leaves_an_excluded_edited_column_out() -> None:
    from dsql_migrator.ui.data_migration import pre_load_edited_type_warning

    state = _edited_state(
        loaded=False, applied=_applied(starts="time"), live=_catalog(starts="time"))
    state.set_lob_exclusion("shop.users", "uid", True)
    assert pre_load_edited_type_warning(state, _Jobs({}), _session(), _inventory()) is None
    state.set_lob_exclusion("shop.users", "uid", False)
    _header, body = pre_load_edited_type_warning(state, _Jobs({}), _session(), _inventory())
    assert _USER_ENTRY in body


def test_the_full_load_card_renders_it(monkeypatch) -> None:
    from dsql_migrator.ui import data_migration as dm
    from dsql_migrator.ui.data_migration import _full_load_ui as fl
    from tests.test_g12_table_set_after_load import _VerifiedSession
    from tests.test_ui_data_migration import _ConfirmDialogUi

    notices: list = []
    real = fl.render_notice
    monkeypatch.setattr(
        fl, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw))
    noop = lambda *_a, **_k: None  # noqa: E731
    dm._render_full_load_step(
        _ConfirmDialogUi(), _edited_state(loaded=False), _Jobs({}), _VerifiedSession(),
        job=None, status=StepStatus.NOT_STARTED, selected_names=_NAMES, guard_reason=None,
        pre_load_edited_type_warning=(_HEADER, "BODY"),
        start_full_load=noop, retry_failed_load=noop, reload_table=noop,
        accept_quarantine_and_continue=noop, stop_full_load=noop, refresh=noop,
        retry_tables=noop, schema_recreate_candidates=lambda: [],
    )
    (hit,) = [n for n in notices if n["header"] == _HEADER]
    assert (hit["tone"], hit["body"]) == ("warning", "BODY")
    source = Path(dm.__file__).read_text("utf-8")
    assert "pre_load_edited_type_warning=_edited_type_warning," in source


# ---------------------------------------------------------------------------
# 4. The banner for 42804 / 42883
# ---------------------------------------------------------------------------


def _banner(plugin, mtype=MigrationType.FULL_LOAD_AND_CDC, findings=None) -> str:
    from tests.test_cdc_dlq import _render_drift

    state = SimpleNamespace(
        cdc_deployed_plugin_version=plugin, cdc_catalog_drift_findings=findings or {})
    group = {"table": "shop.users", "kind": "type-change", "count": 2, "codes": ["42804"]}
    return _render_drift([group], mtype, migration_state=state)[0]


@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY])
def test_the_banner_names_a_type_chosen_in_schema_conversion(mtype) -> None:
    text = _banner("v60", mtype)
    assert "a column's type does not accept the value" in text
    assert "column type changed at the source" not in text
    assert "the type was changed in Schema Conversion" in text
    assert "set it back there to the type the conversion gave it (varchar or text" in text
    assert "older than v61 cannot write text into a uuid, JSON, date or number column" in text
    assert "Delete CDC infrastructure and deploy it again" in text
    # From v61 on, a redeploy changes nothing.
    newer = _banner("v61", mtype)
    assert "set it back there to the type the conversion gave it" in newer
    assert "Delete CDC infrastructure" not in newer


def test_the_banner_still_blames_the_source_when_the_re_check_saw_the_change() -> None:
    finding = SimpleNamespace(
        resolved_at=None, changes=[SimpleNamespace(kind="type-change", column="uid", after="int")])
    text = _banner("v60", findings={"shop.users": finding})
    assert "shop.users: column type changed at the source" in text


def test_the_assistant_knows_both_causes() -> None:
    import inspect

    from dsql_migrator.core import ai_prompts
    from dsql_migrator.ui import ai_tools

    for module in (ai_prompts, ai_tools):
        text = " ".join(inspect.getsource(module).replace('"', "").split())
        assert "chosen in Schema Conversion" in text
        assert "sink plugin is older than v61" in text


# ---------------------------------------------------------------------------
# 5. The plugin's own README
# ---------------------------------------------------------------------------


def test_the_sink_readme_describes_the_binding_and_the_verified_connection() -> None:
    root = Path(__file__).resolve().parents[1]
    readme = " ".join(
        (root / "connectors" / "dsql-sink" / "README.md").read_text("utf-8").split())
    for fact in ("plugin v61", "sslmode=verify-full", "upper-case hex"):
        assert fact in readme, fact


@pytest.mark.parametrize(
    "lang, section",
    [
        ("en", "Columns whose type you changed"),
        ("ko", "타입을 바꾼 컬럼"),
        ("ja", "型を変更した列"),
    ],
)
def test_the_manual_says_which_columns_an_older_plugin_cannot_write(lang, section) -> None:
    manual = Path(__file__).resolve().parents[1] / "docs" / "manual" / lang
    chapter = (manual / "04-cdc-and-dsql-constraints.md").read_text("utf-8")
    body = chapter.split(f"\n#### {section}\n", 1)[1].split("\n#", 1)[0]
    # The notice's own header, which the reader searches for.
    assert _HEADER in " ".join(body.split())
    assert "v61" in body and "Delete CDC infrastructure" in body
    limits = (manual / "06-limitations.md").read_text("utf-8")
    anchor = "#" + section.lower().replace(" ", "-")
    assert f"04-cdc-and-dsql-constraints.md{anchor}" in limits
