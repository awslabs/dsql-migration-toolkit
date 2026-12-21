# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.596 changelog entries (en, ko, ja) say what the code does.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the code fails here rather than leaving the entry wrong.

* The entry is the top one, its version is pyproject's, and it has its four headings in
  order (no Fixed section).
* Changed: the Full Load, Change & reload, Start CDC and Replace dialogs give the
  ``DISABLE TRIGGER`` of each enabled trigger the writes fire (the load only inserts; CDC
  upserts and deletes) and the ``CREATE TRIGGER`` of each one a drop takes (the Full Load
  dialog and Schema Conversion's screen are run for real); the page header's Start
  migration / Re-run migration (through the Full Load job) and Retry CDC (the CDC job) log
  the warning, naming the triggers only (no statement, no ``CREATE TRIGGER``); Cut over lists the triggers and routines, and its read-only
  Check Aurora DSQL gives the ``ENABLE TRIGGER`` of each disabled one; the session time
  zone block writes a fixed offset as an INTERVAL, and for a zone Evaluation could not tell
  says what to run and, for MySQL, how to change a clock default written in UTC.
* Known issues: each new one still holds (a view's trigger is never read for a Replace or a
  Drop & reload, the job's line is decided before the load's lazy recreate -- fixed in
  v0.1.597, where it names such a table's trigger as dropped --, no check without a checked group,
  name-only matching, the PostgreSQL collector reads no trigger state, Validation reads no
  trigger -- fixed in v0.1.597, where it names the triggers on a table whose CHECKSUM
  differs --), and the carried ones are one line.
* Documentation: each manual section the bullet names holds its change.
* Upgrade notes: a single EC2 host clones its code at first boot only, so it runs the
  release only when launched from it; an Evaluation saved without the time-zone item gives
  no block.
"""

from __future__ import annotations

import inspect
import re
import tomllib
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from dsql_migrator.core.models import (
    Classification,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TargetConnectionConfig,
)
from dsql_migrator.core.query_converter import QueryConverter
from dsql_migrator.core.source_time_zone import resolve_source_zone
from dsql_migrator.core.target_introspector import (
    TARGET_ROUTINES_QUERY,
    TARGET_TRIGGERS_QUERY,
    TargetTrigger,
)
from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.cutover_objects import (
    STATUS_DISABLED,
    STATUS_ENABLED,
    STATUS_FOUND,
    STATUS_MISSING,
    classify_target_objects,
    read_cutover_objects_check,
)
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod
from dsql_migrator.ui.data_migration._full_load_engine import (
    FULL_LOAD_TRIGGERS_ACTION,
    DataMigrationInputs,
    _log_full_load_triggers,
)
from dsql_migrator.ui.trigger_notices import (
    alter_trigger_statement,
    definitions_text,
    disable_statements,
    dropped_notice,
    firing_notice,
    firing_triggers,
)
from dsql_migrator.ui.workflow import WorkflowStep, step_run_label

from tests import test_v596_full_load_trigger_notice as _load_dialog
from tests import test_v596_replace_trigger_disclosure as _replace_dialog
from tests.test_cutover_objects import _Catalog, _aggregate_group, _group, _routine, _t
from tests.test_cutover_objects_ui import _NO_FORM_HEADER
from tests.test_cutover_objects_ui import _screen as _cutover_screen
from tests.test_cutover_time_zone import (
    _MYSQL_SYSTEM,
    _PG_POSIX_RULE,
    _block,
    _resolved,
)
from tests.test_cutover_time_zone import _section as _time_zone_section

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Changed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("변경", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("変更", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_CHANGED, _KNOWN, _DOCS, _UPGRADE = range(4)

# pg_trigger.tgtype event bits: ROW 1, INSERT 4, DELETE 8, UPDATE 16.
_INSERT, _DELETE, _UPDATE = 1 | 4, 1 | 8, 1 | 16


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.596\n", 1)[1].split("## v0.1.595\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


def _trigger(table: str = "app.orders", name: str = "audit", enabled: str = "O",
             tgtype: int = _INSERT | _UPDATE) -> TargetTrigger:
    schema, _dot, relname = table.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled, tgtype=tgtype,
        definition=(
            f"CREATE TRIGGER {name} AFTER INSERT OR UPDATE ON {table} FOR EACH ROW "
            "EXECUTE FUNCTION app.audit_fn()"
        ),
    )


# -- 0. The entry ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_is_the_top_one_with_its_sections_in_order(language: str) -> None:
    text = _text(language)
    (first,) = re.findall(r"^## (v\d+\.\d+\.\d+)$", text, re.MULTILINE)[:1]
    assert first == "v0.1.596", language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_the_version_pyproject_ships() -> None:
    project = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert project["project"]["version"] == "0.1.596"


# -- 1. Changed: the dialogs name the target's triggers ------------------------------------


def test_the_load_fires_only_insert_triggers_and_cdc_every_change() -> None:
    insert, update, delete = (
        _trigger(name="ins", tgtype=_INSERT),
        _trigger(name="upd", tgtype=_UPDATE),
        _trigger(name="del", tgtype=_DELETE),
    )
    found = (insert, update, delete)
    assert [t.name for t in firing_triggers(found, writer="load")] == ["ins"]
    assert [t.name for t in firing_triggers(found, writer="cdc")] == ["del", "ins", "upd"]
    # Only an enabled ('O') or always ('A') trigger fires; a disabled or replica-only one
    # does not, on either writer.
    states = [_trigger(name=s.lower(), enabled=s, tgtype=_INSERT) for s in "OADR"]
    for writer in ("load", "cdc"):
        assert [t.name for t in firing_triggers(states, writer=writer)] == ["a", "o"]


def test_each_dialog_gives_the_disable_statement_and_the_create_trigger() -> None:
    audit = _trigger()
    assert alter_trigger_statement(audit, "DISABLE") == (
        "ALTER TABLE app.orders DISABLE TRIGGER audit;"
    )
    # Quoted where PostgreSQL needs it.
    mixed = _trigger("app.Orders", "Audit Row")
    assert alter_trigger_statement(mixed, "DISABLE") == (
        'ALTER TABLE app."Orders" DISABLE TRIGGER "Audit Row";'
    )
    # Full Load and Start CDC: the enabled trigger the writes fire, with its DISABLE.
    for writer in ("load", "cdc"):
        _header, _body, statements = firing_notice([audit], writer=writer, cdc_migration=True)
        assert statements == disable_statements([audit]) == (
            "ALTER TABLE app.orders DISABLE TRIGGER audit;"
        )
    # A Drop & reload (the Full Load dialog, Change & reload): every trigger it drops, with
    # its CREATE TRIGGER.
    _header, _body, definitions = dropped_notice(
        [audit, _trigger(name="off", enabled="D")], cdc_migration=False
    )
    assert definitions == definitions_text([audit, _trigger(name="off", enabled="D")])
    assert definitions.splitlines() == [
        f"{_trigger(name='audit').definition};", f"{_trigger(name='off').definition};"
    ]


def test_start_cdc_s_dialog_warns_with_the_disable_statement(monkeypatch) -> None:
    audit = _trigger()
    monkeypatch.setattr(
        _cdc_ui, "_read_target_triggers",
        lambda _session, names: {"app.orders": (audit, _trigger(name="off", enabled="D"))},
    )
    header, _body, statements = _cdc_ui._live_trigger_notice(object(), ["app.orders"])
    assert header == "1 enabled trigger on a table CDC writes"
    assert statements == "ALTER TABLE app.orders DISABLE TRIGGER audit;"


def test_change_and_reload_lists_the_triggers_its_drop_takes(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    notices: list = []
    monkeypatch.setattr(
        fl, "render_notice",
        lambda ui, *, tone, header, body="", **_k: notices.append((tone, header, body)),
    )
    codes: list = []

    class _Ui:
        def code(self, content, language=None):
            codes.append((language, content))
            return SimpleNamespace(classes=lambda *_a, **_k: None)

    ctx = SimpleNamespace(
        migration_state=SimpleNamespace(migration_type=MigrationType.FULL_LOAD_ONLY)
    )
    dlg._render_dropped_triggers(_Ui(), ctx, {"app.orders": (_trigger(),)}, ["app.orders"])
    assert [(tone, header) for tone, header, _body in notices] == [
        ("warning", "1 trigger is dropped with its table")
    ]
    assert codes == [("sql", f"{_trigger().definition};")]


def test_full_load_s_dialog_warns_with_the_disable_and_lists_a_drop_s_create_trigger(
    monkeypatch,
) -> None:
    # The real Start dialog, over a faked catalog read: an enabled trigger on a table the
    # load appends to, then the same table under Drop & reload.
    ctx = _load_dialog._open(monkeypatch, triggers=[_load_dialog._trigger()], rows=("app.a",))
    assert _load_dialog._WARN_ONE in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", "ALTER TABLE app.a DISABLE TRIGGER audit;")]
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert _load_dialog._DROPPED_ONE in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", f"{_load_dialog._trigger().definition};")]


def test_schema_conversion_s_replace_names_the_triggers_with_their_create_trigger(
    monkeypatch,
) -> None:
    # The real Schema Conversion screen: Apply all in REPLACE mode reads the target's
    # triggers through its reader seam, then opens the confirmation.
    audit = _replace_dialog._trigger()
    s = _replace_dialog._screen(monkeypatch, triggers={"shop.orders": (audit,)})
    s.runner()
    s.ui.run_timers()
    assert "It also drops the triggers on these tables: orders_audit on shop.orders." in (
        _replace_dialog._detail(s.ui)
    )
    assert s.ui.codes == [("sql", f"{audit.definition};")]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_dialogs_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "`ALTER TABLE … DISABLE TRIGGER …`")
    for marker in ("Full Load", "Change & reload", "Start CDC", "Schema Conversion",
                   "Replace", "Drop & reload", "`CREATE TRIGGER`"):
        assert marker in bullet, (language, marker)


# -- 2. Changed: with no dialog, the warning goes to the activity log ----------------------


def test_the_page_header_button_is_start_migration_then_re_run_migration() -> None:
    for step in (WorkflowStep.DATA_MIGRATION, WorkflowStep.FULL_LOAD):
        assert step_run_label(step, StepStatus.NOT_STARTED) == "Start migration"
        assert step_run_label(step, StepStatus.DONE) == "Re-run migration"


def _inputs(**kw) -> DataMigrationInputs:
    return DataMigrationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=None,
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                             region="us-east-1"),
        inventory=SourceInventory(tables=[]),
        **kw,
    )


def _full_load_line(monkeypatch, inputs, found, reads=None) -> list:
    """What the Full Load job logs (the header's run starts it with no dialog), over a faked
    catalog read (the names it is asked go to ``reads``)."""
    events: list = []
    monkeypatch.setattr(engine_mod, "log_activity",
                        lambda _category, action, **kw: events.append((action, kw)))

    def _read(names, *, connection_factory):
        if reads is not None:
            reads.append(list(names))
        return {t.qualified_table: (t,) for t in found if t.qualified_table in names}

    monkeypatch.setattr(engine_mod, "target_triggers", _read)
    _log_full_load_triggers(inputs, SimpleNamespace(), ["app.orders", "app.items"])
    return events


def test_the_full_load_job_logs_the_warning(monkeypatch) -> None:
    # The job's read sits in run_full_load itself, so a run the header starts logs it.
    assert "_log_full_load_triggers(inputs, migrator, table_names)" in inspect.getsource(
        engine_mod.run_full_load
    )
    events = _full_load_line(
        monkeypatch, _inputs(replace_tables=frozenset({"app.items"})),
        [_trigger(), _trigger("app.items", "items_audit")],
    )
    ((action, logged),) = events
    assert action == FULL_LOAD_TRIGGERS_ACTION == "triggers on tables the load writes"
    assert logged["status"].name == "WARNING"
    detail = logged["detail"]
    assert detail.startswith(
        "1 enabled trigger on a table this load writes fires as the load writes each row: "
        "audit on app.orders."
    )
    # Names only: a dropped table's trigger without its CREATE TRIGGER, and no statement
    # for the firing one (the DISABLE is the generic form).
    assert "items_audit on app.items" in detail and "CREATE TRIGGER" not in detail
    assert "ALTER TABLE … DISABLE TRIGGER …" in detail and "ALTER TABLE app." not in detail


def test_the_cdc_job_logs_the_warning_for_retry_cdc(monkeypatch) -> None:
    assert "_log_cdc_triggers(session, [t.name for t in tables_for_config])" in (
        inspect.getsource(_cdc_ui._start_cdc_deploy)
    )
    events: list = []
    monkeypatch.setattr(_cdc_ui, "_read_target_triggers",
                        lambda _session, names: {"app.orders": (_trigger(),)})
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event",
                        lambda action, **kw: events.append((action, kw)))
    _cdc_ui._log_cdc_triggers(object(), ["app.orders"])
    ((action, logged),) = events
    assert action == _cdc_ui.CDC_TRIGGERS_ACTION
    assert logged["status"].name == "WARNING"
    assert "audit on app.orders" in logged["detail"]
    # Names only, as the Full Load job's line.
    assert "CREATE TRIGGER" not in logged["detail"]
    assert "ALTER TABLE app." not in logged["detail"]


_NAMES_ONLY = {"en": "naming the triggers only", "ko": "트리거는 이름만", "ja": "トリガーの名前だけ"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_activity_log_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "Retry CDC")
    assert "Start migration" in bullet and "Re-run migration" in bullet, language
    assert _NAMES_ONLY[language] in bullet, language


# -- 3. Changed: Cut over lists the triggers and routines; Check Aurora DSQL ----------------


def test_check_aurora_dsql_reads_only_and_gives_the_enable_of_each_disabled_trigger() -> None:
    catalog = _Catalog(
        triggers=[_t("shop", "orders", "trg_bi", "D")], routines=[("shop", "recalc")]
    )
    check = read_cutover_objects_check(
        [_group("TRIGGER", "shop.trg_bi"), _group("PROCEDURE", "shop.recalc", "shop.gone")],
        connection_factory=catalog,
        is_postgres=False,
        inventory_tables=["shop.orders"],
    )
    # Two catalog SELECTs, nothing else.
    assert [statement for statement, _params in catalog.executed] == [
        TARGET_TRIGGERS_QUERY, TARGET_ROUTINES_QUERY,
    ]
    assert all(s.startswith("SELECT ") for s, _p in catalog.executed)
    assert check.status == {
        ("TRIGGER", "shop.trg_bi"): STATUS_DISABLED,
        ("PROCEDURE", "shop.recalc"): STATUS_FOUND,
        ("PROCEDURE", "shop.gone"): STATUS_MISSING,
    }
    assert check.enable_statements == ("ALTER TABLE shop.orders ENABLE TRIGGER trg_bi;",)


def test_the_screen_lists_the_objects_and_offers_the_check(monkeypatch) -> None:
    render, _runner, _state = _cutover_screen(monkeypatch)
    ui = render()
    assert "Before you repoint: re-create triggers and routines" in ui.texts
    assert "shop.trg_orders_bi" in ui.texts and "shop.fmt_total" in ui.texts
    assert ui.buttons("Check Aurora DSQL")


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_cut_over_objects_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "**Check Aurora DSQL**")
    assert "`ENABLE TRIGGER`" in bullet and "Evaluation" in bullet, language


# -- 4. Changed: the session time zone -----------------------------------------------------


def test_a_fixed_offset_is_set_as_an_interval() -> None:
    zone = resolve_source_zone({"time_zone": "+09:00"}, SourceType.MYSQL)
    assert zone.set_statement() == "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE"
    assert resolve_source_zone({"time_zone": "Asia/Seoul"}, SourceType.MYSQL).set_statement() == (
        "SET TIME ZONE 'Asia/Seoul'"
    )


def test_an_unknown_zone_says_what_to_run_and_for_mysql_how_to_change_a_utc_default() -> None:
    mysql = _block(_time_zone_section(_resolved(_MYSQL_SYSTEM)))
    assert uic._TIME_ZONE_ADVISORY in mysql
    assert "SET TIME ZONE 'Area/City'" in uic._TIME_ZONE_ADVISORY
    assert mysql[-1] == uic._TIME_ZONE_MYSQL_DEFAULTS
    assert "ALTER TABLE ... ALTER COLUMN ... SET DEFAULT" in uic._TIME_ZONE_MYSQL_DEFAULTS
    postgres = _block(_time_zone_section(
        _resolved(_PG_POSIX_RULE, SourceType.POSTGRES), source_engine="PostgreSQL"
    ))
    assert postgres[-1] == uic._TIME_ZONE_ADVISORY
    assert uic._TIME_ZONE_MYSQL_DEFAULTS not in postgres


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_session_time_zone_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _CHANGED), "`INTERVAL '+09:00' HOUR TO MINUTE`")
    for marker in ("`SET TIME ZONE`", "`SOURCE_TIME_ZONE`", "MySQL", "UTC"):
        assert marker in bullet, (language, marker)


# -- 5. Known issues --------------------------------------------------------------------------

# Each new known issue, by a phrase only its line holds.
_VIEW_TRIGGER = {"en": "A trigger on a view", "ko": "뷰의 트리거", "ja": "ビューのトリガー"}
_LOG_WARNING = {
    "en": "activity-log warning", "ko": "활동 로그 경고", "ja": "アクティビティログの警告",
}
_REPLICA_ONLY = {"en": "replica-only", "ko": "replica 전용", "ja": "replica 専用"}


def _view_trigger(view: str) -> TargetTrigger:
    """An INSTEAD OF INSERT row trigger on ``view`` (Aurora DSQL accepts one)."""
    schema, _dot, relname = view.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name="view_ii", enabled="O", tgtype=1 | 4 | 64,
        definition=(
            f"CREATE TRIGGER view_ii INSTEAD OF INSERT ON {view} FOR EACH ROW "
            "EXECUTE FUNCTION app.view_fn()"
        ),
    )


def test_a_replace_reads_no_trigger_of_a_view(monkeypatch) -> None:
    from dsql_migrator.ui.schema_conversion_apply import ApplyObject, replace_table_names

    view = ApplyObject("app.v", ("CREATE VIEW app.v AS SELECT id FROM app.t",))
    table = ApplyObject("app.t", ("CREATE TABLE app.t (id int PRIMARY KEY)",))
    # The tables whose triggers a REPLACE reads: never a view.
    assert replace_table_names([view]) == []
    assert replace_table_names([view, table]) == ["app.t"]
    # The real screen: a REPLACE of the tables and their view reads the tables only, so
    # the view's trigger, which the REPLACE drops with the view, is not named.
    audit, on_view = _replace_dialog._trigger(), _view_trigger(_replace_dialog._VIEW)
    s = _replace_dialog._screen(
        monkeypatch, triggers={"shop.orders": (audit,), _replace_dialog._VIEW: (on_view,)},
        exists=_replace_dialog._TABLES + (_replace_dialog._VIEW,),
    )
    s.runner()
    s.ui.run_timers()
    assert s.reads == [list(_replace_dialog._TABLES)]
    assert "shop.v_orders" in _replace_dialog._detail(s.ui)  # the view is dropped
    assert "view_ii" not in _replace_dialog._detail(s.ui)
    assert s.ui.codes == [("sql", f"{audit.definition};")]


def test_a_drop_and_reload_reads_no_trigger_of_a_view(monkeypatch) -> None:
    # The Full Load dialog's probe reads the load tables only...
    ctx = _load_dialog._open(
        monkeypatch, triggers=[_load_dialog._trigger(), _view_trigger("app.v_a")],
        rows=("app.a",),
    )
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert [names for names, _factory in ctx.reads] == [["app.a"]]
    assert "view_ii" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", f"{_load_dialog._trigger().definition};")]
    # ... and so does the job's read (run_full_load passes the selected tables), though
    # the run re-creates the dependent view.
    assert "table_names = [table.name for table in tables]" in inspect.getsource(
        engine_mod.run_full_load
    )
    reads: list = []
    events = _full_load_line(
        monkeypatch,
        _inputs(
            replace_tables=frozenset({"app.orders"}),
            dependent_view_ddls={"app.v_orders": "CREATE VIEW app.v_orders AS SELECT 1"},
        ),
        [_trigger(), _view_trigger("app.v_orders")],
        reads,
    )
    assert reads == [["app.orders", "app.items"]]
    ((_action, logged),) = events
    assert "audit on app.orders" in logged["detail"] and "view_ii" not in logged["detail"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_view_trigger_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), _VIEW_TRIGGER[language])
    assert "Replace" in line and "Drop & reload" in line, language


def test_the_job_line_counts_as_dropped_a_table_the_load_recreates_for_its_key(
    monkeypatch,
) -> None:
    # The known issue below held until v0.1.597 step 4: an empty table whose applied key
    # differs is still recreated later, per table (_needs_empty_target_promotion), but the
    # job's line now reads its rows and live key first and names its trigger as dropped, as
    # the Start dialog does (tests/test_v597_full_load_trigger_key_recreate.py).
    import dataclasses

    from dsql_migrator.core.converter import TableConversion
    from dsql_migrator.core.models import ColumnDef, TableDef

    from tests.test_v597_full_load_trigger_key_recreate import _fake_probes

    assert callable(engine_mod._needs_empty_target_promotion)
    orders = TableDef(name="app.orders", primary_key=["id"], columns=[
        ColumnDef(name="tenant_id", mysql_type="bigint"), ColumnDef(name="id", mysql_type="bigint"),
    ])
    inputs = dataclasses.replace(
        _inputs(table_conversions={"app.orders": TableConversion(
            table="app.orders",
            target_ddl=("CREATE TABLE app.orders (tenant_id bigint NOT NULL, id bigint NOT "
                        "NULL, PRIMARY KEY (tenant_id, id))"),
        )}),
        inventory=SourceInventory(tables=[orders]),
    )
    _fake_probes(monkeypatch)  # empty, and still keyed (id)
    ((_action, logged),) = _full_load_line(monkeypatch, inputs, [_trigger()])
    assert logged["detail"].startswith(
        "1 trigger on a table this load drops and recreates is dropped with it, and nothing "
        "re-creates it: audit on app.orders."
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_job_line_known_issue(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), _LOG_WARNING[language])
    assert line.startswith("- **Full Load"), language


def test_no_check_without_a_group_it_can_look_up(monkeypatch) -> None:
    # An aggregate or a window function has no Aurora DSQL form: not checked, no read.
    aggregate = _aggregate_group("app.agg(integer)")
    assert not aggregate.checked
    assert _group("FUNCTION", "app.plpy()", classification=Classification.UNSUPPORTED).checked
    assert _group("TRIGGER", "app.orders.t").checked

    def _never():
        raise AssertionError("no connection may be opened")

    check = read_cutover_objects_check(
        [aggregate], connection_factory=_never, is_postgres=True, inventory_tables=["app.t"]
    )
    assert (check.status, check.enable_statements, check.also_disabled) == ({}, (), ())
    # The screen shows no button then.
    only_aggregates = dict(
        is_postgres=True, tables=["app.orders"],
        routines=[_routine("app.agg(integer)", unsupported_kind="aggregate")],
    )
    render, _runner, _state = _cutover_screen(
        monkeypatch, postgres=True, groups_of=only_aggregates
    )
    ui = render()
    assert _NO_FORM_HEADER in ui.texts and not ui.buttons("Check Aurora DSQL")


# "the triggers you disabled": the operator disabled them; the read-only check does not.
_YOU_DISABLED = {
    "en": "the triggers you disabled",
    "ko": "직접 비활성화한 트리거",
    "ja": "自分で無効にしたトリガー",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_no_check_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "Check Aurora DSQL")
    assert "§10.3" in line and _YOU_DISABLED[language] in line, language
    # Check Aurora DSQL is the line's topic, not who disabled the triggers.
    assert line.startswith({"en": "- **Check Aurora DSQL lists ",
                            "ko": "- **Check Aurora DSQL은 ",
                            "ja": "- **Check Aurora DSQL は、"}[language]), language


def test_the_check_matches_by_name_only() -> None:
    # A MySQL trigger by schema and name, whatever its table, ignoring case.
    check = classify_target_objects(
        [_group("TRIGGER", "shop.trg_bi", "shop.renamed")],
        [_t("shop", "another_table", "TRG_BI")],
        [],
        is_postgres=False,
        now=datetime(2026, 12, 21, tzinfo=timezone.utc),
    )
    assert check.status == {
        ("TRIGGER", "shop.trg_bi"): STATUS_ENABLED,
        ("TRIGGER", "shop.renamed"): STATUS_MISSING,
    }
    assert uic._OBJECT_STATUS_SUFFIX[STATUS_MISSING] == "not found under this name"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_name_only_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), '"not found under this name"')
    assert "MySQL" in line, language


def test_the_postgresql_collector_reads_no_trigger_state() -> None:
    from dsql_migrator.core.models import ObjectRef
    from dsql_migrator.core.source_dialect.postgres import _pg_collect_triggers

    asked: list = []

    class _Rows:
        def mappings(self):
            return [{"name": "orders.audit", "on_truncate": False}]

    class _Connection:
        def execute(self, statement, params):
            asked.append(str(statement))
            return _Rows()

    (ref,) = _pg_collect_triggers(_Connection(), "app")
    assert ref.name == "orders.audit"
    (sql,) = asked
    assert "tgenabled" not in sql
    assert not any("enabled" in field for field in ObjectRef.model_fields)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_source_trigger_state_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), _REPLICA_ONLY[language])
    assert "PostgreSQL" in line, language


def test_validation_names_the_triggers_on_a_checksum_mismatch() -> None:
    # The known issue below held until v0.1.597 step 5: Validation read no trigger. It now
    # reads them once after a run or a re-check, over the tables whose CHECKSUM differs
    # only, and names them in that table's block with what to do
    # (tests/test_v597_validation_checksum_triggers.py). The comparison itself still reads
    # none.
    from dsql_migrator.ui import validation

    source = inspect.getsource(validation.build_validation_screen)
    assert "target_triggers(" in source and "checksum_match is False" in source
    for path in sorted((_ROOT / "src" / "dsql_migrator" / "core").glob("valid*.py")):
        text = path.read_text(encoding="utf-8")
        for name in ("target_triggers", "target_user_triggers", "TARGET_TRIGGERS_QUERY",
                     "pg_trigger", "trigger_notices"):
            assert name not in text, (path.name, name)
    # The manual's 5.4 says what to do.
    chapter = (_ROOT / "docs" / "manual" / "en" / "05-validation.md").read_text(encoding="utf-8")
    assert "A CHECKSUM difference on a table that has a trigger on Aurora DSQL" in (
        chapter.split("## 5.4", 1)[1].split("\n## ", 1)[0]
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_validation_line(language: str) -> None:
    line = _bullet(_section(language, _KNOWN), "CHECKSUM")
    assert "Validation" in line and "§5.4" in line, language


# The carried known issues: one line.
_CARRIED = {
    "en": "- **Still: every known issue v0.1.595 lists;** none is fixed here.",
    "ko": "- **여전히: v0.1.595에 나온 알려진 문제가 모두 남아 있으며,** 이 릴리스에서 고친 "
          "것은 없습니다.",
    "ja": "- **引き続き: v0.1.595 に挙げた既知の問題はすべて残っており、** このリリースで修正"
          "したものはありません。",
}


def _convert(sql: str, source: SourceType = SourceType.MYSQL):
    return QueryConverter(source_type=source).convert(sql)


def test_v0_1_595_s_known_issues_still_hold() -> None:
    # A sample across them (tests/test_v595_changelog.py pins each one).
    # (MySQL's ! keeping NOT's precedence is fixed in v0.1.597.)
    pg_set = _convert("SET session_replication_role = replica", SourceType.POSTGRES)
    assert pg_set.classification is Classification.AUTO
    # An E'' string continued with \' is still a parse error (the B'' continuation is
    # fixed in v0.1.597: tests/test_v597_continued_strings.py).
    escaped = _convert("SELECT E'a'\n'it\\'s'", SourceType.POSTGRES)
    assert [w.code for w in escaped.warnings] == ["PARSE_ERROR"]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_carried_known_issues_are_one_line(language: str) -> None:
    known = _section(language, _KNOWN)
    assert _CARRIED[language] in known.splitlines(), language
    assert _bullet(known, "v0.1.595") == _CARRIED[language], language
    # The last line of the section, after the new ones.
    lines = [line for line in known.splitlines() if line.startswith("- ")]
    assert lines[-1] == _CARRIED[language] and len(lines) == 7, language


# -- 6. Documentation -------------------------------------------------------------------------

_CHAPTER_2 = {"en": "chapter 2", "ko": "2장", "ja": "第 2 章"}
_SECTIONS = ("§3.4", "§3.5", "§4.4", "§5.4", "§10.3", "§13.6")


def _manual(name: str) -> str:
    return (_ROOT / "docs" / "manual" / "en" / name).read_text(encoding="utf-8")


def _manual_section(name: str, number: str) -> str:
    return _manual(name).split(f"\n## {number} ", 1)[1].split("\n## ", 1)[0]


def test_each_section_the_bullet_names_holds_its_change() -> None:
    assert "also name the triggers each dropped table loses" in _manual(
        "02-evaluation-and-schema-conversion.md"
    )
    assert "**Triggers on the target tables.**" in _manual_section("03-full-load.md", "3.4")
    assert "the page header's **Re-run migration** starts nothing" in _manual_section(
        "03-full-load.md", "3.5"
    )
    assert "Start CDC's dialog warns about each enabled trigger" in _manual_section(
        "04-cdc-and-dsql-constraints.md", "4.4"
    )
    assert "A CHECKSUM difference on a table that has a trigger" in _manual_section(
        "05-validation.md", "5.4"
    )
    assert "**Check Aurora DSQL**" in _manual_section("10-conclusion.md", "10.3")
    assert "The page header's **Start migration** / **Re-run migration** also goes" in (
        _manual_section("13-excluding-tables-and-columns.md", "13.6")
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_bullet_names_the_sections(language: str) -> None:
    bullet = _bullet(_section(language, _DOCS), "§13.6")
    for marker in (_CHAPTER_2[language], *_SECTIONS):
        assert marker in bullet, (language, marker)


# -- 7. Upgrade notes -------------------------------------------------------------------------

_EC2_HOST = {
    "en": "a single EC2 host runs it only when launched from it",
    "ko": "단일 EC2 호스트는 이 릴리스로 시작했을 때만 이 릴리스를 실행합니다",
    "ja": "単一 EC2 ホストでこのリリースが動くのは、このリリースで起動したときだけです",
}


def test_an_ec2_host_clones_its_code_at_first_boot_only() -> None:
    # The clone is in the instance's user data, which runs at first boot only
    # (tests/test_docs_links_and_deploy_reference.py pins the guide's callout).
    template = yaml.safe_load(
        (_ROOT / "deploy" / "cloudformation-ec2.yaml").read_text(encoding="utf-8")
    )
    host = template["Resources"]["AppHost"]["Properties"]
    assert "git clone --depth 1 --branch ${SourceRepoRef}" in (
        host["UserData"]["Fn::Base64"]["Fn::Sub"]
    )
    guide = (_ROOT / "deploy" / "DEPLOYMENT.md").read_text(encoding="utf-8")
    assert "So a host runs the version it first booted with." in guide


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_app_stack_note_says_an_ec2_host_runs_it_only_when_launched_from_it(
    language: str,
) -> None:
    note = _bullet(_section(language, _UPGRADE), "IAM")
    assert _EC2_HOST[language] in note and "CDC" in note, language


_NO_BLOCK = {"en": "no time-zone block", "ko": "시간대 블록", "ja": "タイムゾーンのブロック"}


def test_an_evaluation_without_the_time_zone_item_gives_no_block() -> None:
    assert _resolved({"time_zone": "Asia/Seoul"}) is not None
    assert _resolved({"time_zone": "Asia/Seoul"}, before_g149=True) is None


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_time_zone_upgrade_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), _NO_BLOCK[language])
    assert "Evaluation" in note and "Cut over" in note, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rollback_note_names_v0_1_595(language: str) -> None:
    assert "v0.1.595" in _bullet(_section(language, _UPGRADE), "v0.1.595"), language
