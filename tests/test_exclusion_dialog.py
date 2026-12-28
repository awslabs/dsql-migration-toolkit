"""P3-C14: the exclusion popup (normal mode) and its button row, driven by a NiceGUI double."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.ui.data_migration import DataMigrationState
from dsql_migrator.ui.data_migration._exclusion_dialog import (
    BUTTON_LABEL,
    ExclusionDialogContext,
    open_exclusion_dialog,
    render_exclusion_button_row,
)
from dsql_migrator.ui.data_migration._models import ExclusionInputs


class _El:
    def __init__(self, ui, kind="el", text=""):
        self._ui = ui
        self.kind = kind
        self.text = text
        self.props_seen: list[str] = []
        self.enabled = True
        self.value = None
        self.id = len(ui.elements) + 1
        self.tooltips: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def props(self, value=""):
        self.props_seen.append(value)
        return self

    def classes(self, *_a, **_k):
        return self

    def style(self, *_a, **_k):
        return self

    def tooltip(self, text="", *_a, **_k):
        self.tooltips.append(str(text))
        return self

    def open(self):
        self._ui.opened += 1
        return self

    def close(self):
        self._ui.closed += 1
        return self

    def set_enabled(self, value):
        self.enabled = bool(value)

    def set_visibility(self, value):
        self.visible = bool(value)

    def set_value(self, value):
        self.value = value
        self._ui.set_values.append(value)

    def cancel(self):
        return None


class _Ui:
    """Records what the popup draws and captures handlers so a test can click."""

    def __init__(self):
        self.texts: list[str] = []
        self.buttons: dict[str, list] = {}
        self.elements: list[_El] = []
        self.opened = 0
        self.closed = 0
        self.notified: list[str] = []
        self.timers: list = []
        self.set_values: list[str] = []
        self.editors: list[_El] = []
        self.tooltip_els: list[_El] = []
        self.refreshes = 0
        self.dialogs: list[_El] = []
        self.expansions: dict = {}
        self.selects: list = []
        self.tables: list = []

    def _el(self, kind="el", text=""):
        el = _El(self, kind, text)
        self.elements.append(el)
        return el

    def label(self, text="", *_a, **_k):
        self.texts.append(str(text))
        return self._el("label", text)

    def button(self, text="", *_a, on_click=None, **_k):
        el = self._el("button", text)
        self.buttons.setdefault(str(text), []).append((on_click, el))
        return el

    def tooltip(self, text="", *_a, **_k):
        el = self._el("tooltip", text)
        self.tooltip_els.append(el)
        return el

    def codemirror(self, value="", *_a, on_change=None, **_k):
        el = self._el("codemirror", value)
        el.value = value
        el.on_change = on_change
        self.editors.append(el)
        return el

    def dialog(self, *_a, **_k):
        el = self._el("dialog")
        self.dialogs.append(el)
        return el

    def refreshable(self, fn):
        ui = self

        def _w(*a, **k):
            return fn(*a, **k)

        def _refresh(*_a, **_k):
            ui.refreshes += 1
            return fn()

        _w.refresh = _refresh
        return _w

    def notify(self, text="", *_a, **_k):
        self.notified.append(str(text))

    def timer(self, _interval, callback=None, *_a, once=False, **_k):
        self.timers.append(callback)
        if once and callable(callback) and getattr(callback, "__name__", "") == "open":
            callback()
        return self._el("timer")

    def expansion(self, text="", *_a, value=False, on_value_change=None, **_k):
        el = self._el("expansion", text)
        el.value = value
        self.expansions[str(text)] = (on_value_change, el)
        return el

    def select(self, options=None, *_a, value=None, on_change=None, **_k):
        el = self._el("select")
        el.value = value
        self.selects.append((list(options or []), on_change, el))
        return el

    def table(self, *_a, columns=None, rows=None, **_k):
        el = self._el("table")
        self.tables.append(list(rows or []))
        return el

    def checkbox(self, text="", *_a, value=False, on_change=None, **_k):
        el = self._el("checkbox", text)
        el.value = value
        el.on_change = on_change
        self.texts.append(str(text))
        return el

    def __getattr__(self, _name):
        return lambda *_a, **_k: self._el(_name)

    def expand(self, prefix):
        title = next(t for t in self.expansions if t.startswith(prefix))
        handler, _el = self.expansions[title]
        handler(SimpleNamespace(value=True))

    def click(self, label, index=-1):
        handler, _el = self.buttons[label][index]
        result = handler()
        return asyncio.run(result) if asyncio.iscoroutine(result) else result

    def type_text(self, value):
        editor = self.editors[-1]
        editor.value = value
        editor.on_change(SimpleNamespace(value=value))
        # the debounce: fire the latest one-shot preview
        self.timers[-1]()


def _t(name, **cols):
    return TableDef(name=name, primary_key=["id"], columns=[ColumnDef(name="id", mysql_type="bigint")]
                    + [ColumnDef(name=c, mysql_type=t) for c, t in cols.items()])


INV = SimpleNamespace(tables=[_t("shop.t", a="longtext", b="text"), _t("shop.u", note="text"),
                              _t("shop.audit_1", x="text")])
NAMES = [t.name for t in INV.tables]


def _ctx(state=None, *, refresh=None, job_manager=None, lock_reason=None):
    state = state or DataMigrationState()
    state._session = SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.MYSQL))
    inputs = ExclusionInputs(selected=list(NAMES), applied={}, preserve_foreign_keys=True,
                             migratable=list(NAMES), signature=("s",))
    calls = {"refresh": 0}

    def _refresh():
        calls["refresh"] += 1

    ctx = ExclusionDialogContext(
        migration_state=state, job_manager=job_manager or SimpleNamespace(get_status=_none),
        session=state._session, inventory_fn=lambda: INV, inputs_fn=lambda: inputs,
        refresh=refresh or _refresh, lock_reason_fn=lambda: lock_reason,
    )
    return ctx, calls


def _none(job_id):
    from dsql_migrator.core.job_manager import JobNotFoundError

    raise JobNotFoundError(job_id)


def test_the_row_shows_the_button_and_summary_and_refreshes_locally():
    ui = _Ui()
    ctx, calls = _ctx()
    row = render_exclusion_button_row(ui, ctx)
    assert BUTTON_LABEL in ui.buttons and "Nothing excluded" in ui.texts
    row.refresh()
    assert ui.refreshes == 1 and calls["refresh"] == 0  # never refresh_all


def test_the_tree_handlers_refresh_the_row_not_the_page():
    import inspect

    import dsql_migrator.ui.data_migration as dm

    source = inspect.getsource(dm._render_table_selection)
    assert source.count("on_selection_change(") >= 3  # tick, Select all, Unselect all
    screen = inspect.getsource(dm.build_data_migration_screen)
    assert "note_tree_retick(chosen)" in screen and "row.refresh()" in screen


def test_the_blocking_summary_is_an_error_notice_with_review():
    ui = _Ui()
    state = DataMigrationState()
    state.restore_lob_exclusion("shop.t", "id")  # a primary key: no longer applies
    ctx, _calls = _ctx(state)
    render_exclusion_button_row(ui, ctx)
    assert "Review" in ui.buttons
    assert "1 saved exclusion no longer applies. Starting is blocked until you review them." in ui.texts


def test_the_dialog_is_persistent_opens_next_tick_and_cancel_writes_nothing():
    ui = _Ui()
    state = DataMigrationState()
    state.restore_lob_exclusion("shop.t", "a")
    state.add_pending_rule("exclude shop.u.note  # from the Full Load quarantine")
    ctx, calls = _ctx(state)
    before = (state.lob_exclusions(), state.exclusion_rules_text(), state.rule_excluded_tables(),
              state.pending_rules())
    open_exclusion_dialog(ui, ctx)
    assert ui.opened == 1 and "persistent" in ui.dialogs[0].props_seen
    assert ui.editors[0].value.splitlines() == [
        "exclude shop.t.a", "exclude shop.u.note  # from the Full Load quarantine"]
    ui.type_text("exclude shop.t.b")
    ui.click("Cancel")
    after = (state.lob_exclusions(), state.exclusion_rules_text(), state.rule_excluded_tables(),
             state.pending_rules())
    assert after == before and calls["refresh"] == 0
    # a reopen shows the saved rules plus the pending line again
    ui2 = _Ui()
    open_exclusion_dialog(ui2, ctx)
    assert ui2.editors[0].value == ui.editors[0].text


def test_errors_disable_save_and_a_suggestion_rewrites_only_that_line():
    ui = _Ui()
    ctx, _calls = _ctx()
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.u.note\nexclude shop.t.A")
    save = ui.buttons["Save"][-1][1]
    assert save.enabled is False
    assert "1 line needs fixing. Save is disabled." in ui.texts  # singular (P3 LIVE 8)
    label = next(k for k in ui.buttons if k.startswith('Use "exclude shop.t.'))
    ui.click(label)
    assert ui.set_values[-1] == "exclude shop.u.note\nexclude shop.t.a"
    assert ui.buttons["Save"][-1][1].enabled is True


def test_a_keystroke_never_refreshes_the_page_and_save_refreshes_once():
    ui = _Ui()
    state = DataMigrationState()
    ctx, calls = _ctx(state)
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.t.a")
    ui.type_text("exclude shop.t.a\nexclude table shop.audit_*")
    assert calls["refresh"] == 0
    ui.click("Save")
    assert calls["refresh"] == 1 and ui.closed == 1
    assert state.lob_exclusions() == {"shop.t": {"a"}}
    assert state.rule_excluded_tables() == {"shop.audit_1"}
    assert state.exclusion_rules_text() == "exclude shop.t.a\nexclude table shop.audit_*"


def test_a_lock_that_appears_after_open_refuses_the_save_and_keeps_the_dialog():
    ui = _Ui()
    state = DataMigrationState()
    ctx, calls = _ctx(state)
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.t.a")
    # meanwhile an attached stack is adopted
    state.cdc_stack_name = "dsql-cdc-x"
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    assert state.adopt_deployed_exclusions({"shop.u": ["note"]}, expect_stack="dsql-cdc-x")
    ui.click("Save")
    assert ui.notified and ui.closed == 0 and calls["refresh"] == 0
    assert state.lob_exclusions() == {"shop.u": {"note"}}
    assert ui.editors[0].value == "exclude shop.t.a"


# --- P3-C15: the sections -------------------------------------------------------------

from dsql_migrator.ui.data_migration._exclusion_dialog import REVIEW_FILTERS, lob_rows  # noqa: E402


def _open(ctx, text):
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.type_text(text)
    return ui


def test_the_result_counts_warnings_that_review_all_lists():
    """Each warning shows once in the editor (Review all, Status: Warning), not again as
    a Result line; Change & reload keeps them in its pre-DROP Result (no Review all)."""
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    applied = {"shop.t": SimpleNamespace(
        target_ddl=('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT NOT NULL '
                    "DEFAULT 'x', \"b\" TEXT, PRIMARY KEY (\"id\"))"),
        foreign_key_ddls=[], preserved_foreign_keys=[], index_ddls=[])}
    ctx.inventory_fn = lambda: SimpleNamespace(tables=[_t("shop.t", a="longtext", b="longtext")])
    ctx.inputs_fn = lambda: ExclusionInputs(selected=["shop.t"], applied=applied,
                                            preserve_foreign_keys=True, migratable=["shop.t"],
                                            signature=("s",))
    ui = _open(ctx, "exclude shop.t.a\nexclude shop.t.b")
    assert not any(t.startswith("(!) shop.t.a") for t in ui.texts)
    assert "(!) 1 of 2 excluded columns has a warning: see Review all 2 items (Status: Warning)." in ui.texts
    ui.expand("Review all")
    (row,) = [r for r in ui.tables[-1] if r["item"] == "shop.t.a"]
    assert row["status"].endswith("(!)") and "NOT NULL will be dropped" in row["why"]


def test_review_all_filters_and_paging_survive_a_rerender():
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ui = _open(ctx, "exclude shop.t.a\nexclude shop.t.id\ninclude shop.t.a\nexclude shop.u.note\n"
                    "exclude table shop.audit_*")
    ui.expand("Review all")
    options, on_change, _el = ui.selects[-1]
    assert tuple(options) == REVIEW_FILTERS == ("All", "Excluded", "Blocked", "Warning")
    statuses = {r["status"].split(" ")[0] for r in ui.tables[-1]}
    assert statuses == {"Unselected", "Excluded", "Kept", "Blocked"}  # id: primary key
    on_change(SimpleNamespace(value="Excluded"))
    assert {r["status"].split(" ")[0] for r in ui.tables[-1]} == {"Excluded"}
    ui.type_text("exclude shop.t.a\nexclude shop.u.note")  # a re-render keeps the filter
    assert {r["status"].split(" ")[0] for r in ui.tables[-1]} == {"Excluded"}
    # the view is the dialog's own: another tab's popup starts fresh and never resets it
    other = _Ui()
    open_exclusion_dialog(other, ctx)
    other.click("Cancel")
    ui.type_text("exclude shop.t.a\nexclude shop.u.note\nexclude shop.t.b")
    assert {r["status"].split(" ")[0] for r in ui.tables[-1]} == {"Excluded"}


def test_lob_rows_are_the_open_candidates_and_add_rule_quotes_the_name():
    tables = [_t("shop.t", a="longtext", b="mediumtext"), _t("my s.t2", c="longblob")]
    inv = SimpleNamespace(tables=tables)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.inventory_fn = lambda: inv
    names = [t.name for t in tables]
    inputs = ExclusionInputs(selected=names, applied={}, preserve_foreign_keys=True,
                             migratable=names, signature=("s",))
    ctx.inputs_fn = lambda: inputs
    ui = _open(ctx, "exclude shop.t.a")
    ui.expand("Oversized-LOB candidates")
    rows = [(r["table"], r["column"]) for r in lob_rows(ctx, inv, inputs, ctx.migration_state._exclusion_resolution_memo["editor"][2])]
    assert rows == [("my s.t2", "c"), ("shop.t", "b")]  # a is excluded; id (PK) never offered
    ui.click("+ add rule", index=0)
    assert ui.set_values[-1].splitlines()[-1] == 'exclude "my s".t2.c'


def test_a_mysql_json_candidate_states_its_ceiling_limit_and_compression():
    # G13: a MySQL JSON column is listed like LONGTEXT -- its source ceiling (bounded only by
    # max_allowed_packet), the DSQL json limit, and that the limit applies to the compressed
    # size. JSON is always utf8mb4, so there is no charset caveat.
    from dsql_migrator.ui.data_migration._exclusion_dialog import lob_rows
    from dsql_migrator.ui.data_migration._models import popup_resolution

    inv = SimpleNamespace(tables=[_t("shop.d", meta="json")])
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.inventory_fn = lambda: inv
    inputs = ExclusionInputs(selected=["shop.d"], applied={}, preserve_foreign_keys=True,
                             migratable=["shop.d"], signature=("s",))
    resolution = popup_resolution(state, inv, "", inputs=inputs, source_type=SourceType.MYSQL)
    (row,) = lob_rows(ctx, inv, inputs, resolution)
    assert (row["column"], row["source"], row["allows"], row["limit"], row["compressed"],
            row["charset"]) == ("meta", "json", "1 GiB (max_allowed_packet)", "1 MiB", True, None)


def test_the_popup_no_longer_calls_mysql_json_unflagged():
    # G13: MySQL JSON IS highlighted now, so neither the footer nor the outcome-C hint may
    # name it among the types this tool does not flag (outcome C was already wrong for a
    # PostgreSQL json column).
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog
    from dsql_migrator.ui.data_migration._models import QuarantineSuggestion

    assert "JSON" not in dialog.HONESTY_FOOTER
    assert "MySQL spatial columns" in dialog.HONESTY_FOOTER
    _tone, text = dialog._route_hint(QuarantineSuggestion("C"), "shop.t", "", True, "x")[:2]
    assert text.startswith("Every column of shop.t whose type this tool flags")
    assert "JSON" not in text and "spatial" in text


def test_an_include_kept_candidate_offers_go_to_its_line():
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ui = _open(ctx, "exclude shop.t.*\ninclude shop.t.a")
    ui.expand("Oversized-LOB candidates")
    assert "Go to L2" in ui.buttons


def test_the_capture_section_is_for_cdc_types_only_and_equals_what_is_sent():
    from dsql_migrator.ui.data_migration._models import cdc_capture_exclusions

    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ui = _open(ctx, "exclude shop.t.a")
    assert not any(t.startswith("CDC capture list") for t in ui.expansions)
    ctx.capture_tables_fn = lambda selected: [t for t in INV.tables if t.name in set(selected)]
    ui = _open(ctx, "exclude shop.t.a")
    assert any(t.startswith("CDC capture list") for t in ui.expansions)
    ui.click("Save")
    sent = cdc_capture_exclusions(state, INV, INV.tables).sent
    preview = ctx.migration_state._exclusion_resolution_memo["editor"][2]
    assert preview.cdc_value == sent


def test_target_changes_render_defaults_verbatim_and_summarize():
    ddl = ('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT NOT NULL DEFAULT \'\', '
           '"b" TEXT DEFAULT \'\\x00\'::bytea, "c" TIMESTAMP DEFAULT (CURRENT_TIMESTAMP + '
           'INTERVAL \'1 day\'), PRIMARY KEY ("id"))')
    tables = [_t("shop.t", a="longtext", b="text", c="timestamp")]
    inv = SimpleNamespace(tables=tables)
    applied = {"shop.t": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[],
                                         preserved_foreign_keys=[], index_ddls=[])}
    inputs = ExclusionInputs(selected=["shop.t"], applied=applied, preserve_foreign_keys=True,
                             migratable=["shop.t"], signature=("s",))
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.inventory_fn = lambda: inv
    ctx.inputs_fn = lambda: inputs
    ui = _open(ctx, "exclude shop.t.a\nexclude shop.t.b\nexclude shop.t.c")
    ui.expand("Changes to Aurora DSQL")
    assert "1 x DROP NOT NULL (one-way), 3 x DROP DEFAULT (restored at Cut over)" in ui.texts
    assert 'ALTER TABLE "shop"."t" ALTER COLUMN "a" DROP NOT NULL' in ui.texts
    assert "Cut over restores 3 DEFAULTs (new rows only)." in ui.texts


# --- P3-C16: Check sizes ----------------------------------------------------------------

import asyncio  # noqa: E402

import pytest  # noqa: E402

from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg  # noqa: E402


class _Engine:
    def __init__(self, log, reachable=True):
        self.log = log
        self.reachable = reachable

    def connect(self):
        import contextlib

        if not self.reachable:
            raise OSError("unreachable")
        return contextlib.nullcontext()

    def dispose(self):
        self.log.append("dispose")


def _patch_probe(monkeypatch, *, answers, log, fail=False, on_call=None):
    import nicegui.run as nrun

    import dsql_migrator.ui.connect as connect
    import dsql_migrator.ui.prerequisite_probes as probes

    async def io_bound(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(nrun, "io_bound", io_bound)

    def factory_maker(_password, **_k):
        def factory(_config):
            log.append("engine")
            return _Engine(log)
        return factory

    monkeypatch.setattr(connect, "make_source_engine_factory", factory_maker)

    class _Probe:
        def __init__(self, *_a, **_k):
            pass

        def oversized_values(self, table, columns, *, engine, should_cancel, **_k):
            assert isinstance(engine, _Engine)
            log.append(("probe", table, tuple(columns)))
            if on_call:
                on_call()
            if fail:
                raise RuntimeError("boom")
            out = {}
            for column in columns:
                if should_cancel():
                    break
                out[column] = answers.get((table, column), False)
            return out

    monkeypatch.setattr(probes, "SessionSourceProbe", _Probe)


def _rows(*pairs):
    return [{"table": t, "column": c, "source": "longtext", "target": "text"} for t, c in pairs]


def test_check_sizes_measures_the_page_once_and_disposes_the_engine(monkeypatch):
    log = []
    _patch_probe(monkeypatch, answers={("shop.t", "a"): True}, log=log)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a"), ("shop.t", "b"), ("shop.u", "note")),
                                 lambda: None))
    assert log.count("engine") == 1 and log[-1] == "dispose"
    assert [e for e in log if isinstance(e, tuple)] == [
        ("probe", "shop.t", ("a", "b")), ("probe", "shop.u", ("note",))]
    sizes = state.value_sizes()
    assert sizes[("shop.t", "a")][0] == "over" and sizes[("shop.t", "b")][0] == "ok"
    assert not state.size_check_running()


def test_a_second_click_while_running_starts_nothing(monkeypatch):
    log = []
    _patch_probe(monkeypatch, answers={}, log=log)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    assert state.begin_size_check()
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a")), lambda: None))
    assert log == []


def test_cancel_stops_after_the_current_column_and_the_rest_read_not_determined(monkeypatch):
    log = []
    state = DataMigrationState()
    _patch_probe(monkeypatch, answers={}, log=log, on_call=state.cancel_size_check)
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a"), ("shop.t", "b"), ("shop.u", "note")),
                                 lambda: None))
    sizes = state.value_sizes()
    assert sizes[("shop.t", "a")][0] == "unknown" and ("shop.u", "note") not in sizes
    assert dlg._size_label(sizes[("shop.t", "a")], None)[0].startswith("Not determined")


def test_the_engine_is_disposed_even_when_the_probe_fails(monkeypatch):
    log = []
    _patch_probe(monkeypatch, answers={}, log=log, fail=True)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    with pytest.raises(RuntimeError):
        asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a")), lambda: None))
    assert log[-1] == "dispose" and not state.size_check_running()


def test_size_labels():
    from datetime import datetime, timezone

    at = datetime(2026, 10, 1, 5, 2, tzinfo=timezone.utc)
    over, tone = dlg._size_label(("over", at), None)
    assert over.startswith("Over the limit found · ") and "quarantined" in over and tone == "warning"
    ok, tone = dlg._size_label(("ok", at), "latin1")
    assert ok.startswith("No value over the limit · ") and "measured in latin1" in ok
    assert dlg._size_label(None, None) == ("Not checked", "neutral")


def test_check_sizes_is_disabled_with_the_reconnect_hint_when_not_ready():
    from dsql_migrator.ui.data_migration._cdc_monitoring import RECONNECT_REASON

    ui = _Ui()
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: False
    dlg._render_check_sizes(ui, ctx, _rows(("shop.t", "a")), lambda: None)
    _handler, button = ui.buttons["Check sizes"][-1]
    assert "disable" in " ".join(button.props_seen)
    assert any(t.startswith("Reads the source: one bounded query per column for the 1 column")
               for t in ui.texts)
    assert button.tooltips == [RECONNECT_REASON]
    # Reconnected: enabled, no reconnect hint.
    ui = _Ui()
    ctx.session.connection_ready = lambda: True
    dlg._render_check_sizes(ui, ctx, _rows(("shop.t", "a")), lambda: None)
    _handler, button = ui.buttons["Check sizes"][-1]
    assert "disable" not in " ".join(button.props_seen) and RECONNECT_REASON not in button.tooltips


# --- P3-C17: read-only modes ------------------------------------------------------------

from tests.test_ui_data_migration import _StubJob, _StubJobManager  # noqa: E402

from dsql_migrator.ui.data_migration import MigrationType  # noqa: E402


def _locked_ctx(*, mtype, job_id=None, phase="infra", deleting=False, type_lock=None):
    state = DataMigrationState()
    state.migration_type = mtype
    state.job_id = job_id
    jobs = {"job-1": _StubJob("DONE")}
    if phase:
        state.set_cdc_stack_phase(phase, status="CREATE_COMPLETE")
    if deleting:
        state.set_cdc_deploy_job_id("del-1", kind="delete")
        jobs["del-1"] = _StubJob("RUNNING")
    state.add_pending_rule("exclude shop.t.b  # from the CDC dead-letter queue")
    ctx, _calls = _ctx(state, job_manager=_StubJobManager(jobs))
    ctx.type_lock_reason_fn = lambda: type_lock
    return ctx, state


def test_every_read_only_variant_lists_the_pending_lines_and_keeps_them():
    for kw in (dict(mtype=MigrationType.FULL_LOAD_AND_CDC, deleting=True, phase="running"),
               dict(mtype=MigrationType.FULL_LOAD_AND_CDC, job_id="job-1"),
               dict(mtype=MigrationType.CDC_ONLY),
               dict(mtype=MigrationType.FULL_LOAD_ONLY),
               dict(mtype=MigrationType.CDC_ONLY, job_id="job-1", phase=None)):
        ctx, state = _locked_ctx(**kw)
        ui = _Ui()
        open_exclusion_dialog(ui, ctx)
        assert any(t.startswith('Pending: "exclude shop.t.b" (from the CDC dead-letter queue)')
                   for t in ui.texts), kw
        assert "disable" in " ".join(ui.editors[0].props_seen)
        assert state.pending_rules() == ["exclude shop.t.b  # from the CDC dead-letter queue"]


def test_the_delete_wait_offers_only_close():
    ctx, _state2 = _locked_ctx(mtype=MigrationType.FULL_LOAD_ONLY, deleting=True, phase="running")
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert "Close" in ui.buttons and "Change migration type" not in ui.buttons


def test_change_migration_type_closes_first_then_scrolls_with_the_shared_script(monkeypatch):
    import inspect

    import dsql_migrator.ui.data_migration as dm
    from dsql_migrator.ui.data_migration._models import SCROLL_TO_MIGRATION_TYPE_JS

    ctx, _state2 = _locked_ctx(mtype=MigrationType.FULL_LOAD_ONLY)
    ui = _Ui()
    events = []
    ui.run_javascript = lambda js: events.append(("js", js))
    real_close = _El.close

    def _close(self):
        if self.kind == "dialog":
            events.append("close")
        return real_close(self)

    # Recorded from the close the button really calls (it binds dialog.close at build).
    monkeypatch.setattr(_El, "close", _close)
    open_exclusion_dialog(ui, ctx)
    handler, _button = ui.buttons["Change migration type"][-1]
    timers = len(ui.timers)
    handler()
    assert events == ["close"]  # closed, nothing scrolled yet
    assert len(ui.timers) == timers + 1  # the scroll waits for its own next-tick timer
    ui.timers[-1]()
    assert events == ["close", ("js", SCROLL_TO_MIGRATION_TYPE_JS)]
    assert "SCROLL_TO_MIGRATION_TYPE_JS" in inspect.getsource(dm._scroll_to_migration_type_button)


def test_change_migration_type_is_disabled_with_the_type_lock_reason():
    ctx, _state2 = _locked_ctx(mtype=MigrationType.CDC_ONLY, job_id="job-1", phase=None,
                               type_lock="Locked: CDC is running.")
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    _handler, button = ui.buttons["Change migration type"][-1]
    assert "disable" in " ".join(button.props_seen)


# --- P3-C18: Change & reload --------------------------------------------------------------


def _reload_ctx(status="DONE", *, ready=True):
    state = DataMigrationState()
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.job_id = "job-1"
    state.restore_lob_exclusion("shop.t", "a")
    state.restore_exclusion_rules("exclude shop.t.a", ())
    jobs = {"job-1": _StubJob(status)}
    jm = _StubJobManager(jobs)
    ctx, calls = _ctx(state, job_manager=jm)
    ctx.session.connection_ready = lambda: ready
    submitted = []

    def run_retry_for(tables):
        submitted.append((list(tables), state.take_run_choice()))

    ctx.extra["run_retry_for"] = run_retry_for
    return ctx, state, jobs, submitted


def test_a_running_first_load_disables_change_and_reload_and_a_click_does_not_switch():
    ctx, state, _jobs, submitted = _reload_ctx("RUNNING")
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    handler, button = ui.buttons["Change & reload"][-1]
    assert "disable" in " ".join(button.props_seen)
    assert any(t.startswith("A Full Load is running") for t in ui.texts)
    dialogs = len(ui.dialogs)
    handler()
    assert len(ui.dialogs) == dialogs and ui.notified  # no mode switch


def test_a_successful_change_and_reload_forces_exactly_the_diffed_tables():
    ctx, state, _jobs, submitted = _reload_ctx()
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    assert ui.texts.count("Change exclusions & reload") == 1
    ui.type_text("exclude shop.t.a\nexclude shop.u.note")
    assert "Drop & reload shop.u" in ui.buttons
    ui.click("Drop & reload shop.u")
    (tables, (replace, pin)), = submitted
    assert tables == ["shop.u"] and replace == frozenset({"shop.u"}) and pin is None
    assert state.reload_mode == "append"  # the run-wide choice is untouched
    assert state.lob_exclusions() == {"shop.t": {"a"}, "shop.u": {"note"}}
    assert state.exclusion_forced_replace == {}


def test_change_and_reload_shows_the_warnings_and_alters_before_its_drop():
    # Final check: no Start dialog follows the confirm, so the reload's W1-W6 warnings
    # (here W5: a kept NOT NULL generated column over the excluded one) and the ALTERs
    # its recreated table gets must show before [Drop & reload].
    ctx, state, _jobs, submitted = _reload_ctx()
    applied = {"shop.t": SimpleNamespace(
        target_ddl=('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT NOT NULL '
                    "DEFAULT 'x', \"b\" TEXT, \"g\" TEXT NOT NULL GENERATED ALWAYS AS "
                    '(upper(a)) STORED, PRIMARY KEY ("id"))'),
        foreign_key_ddls=[], preserved_foreign_keys=[], index_ddls=[])}
    tables = [_t("shop.t", a="longtext", b="longtext", g="longtext")]
    ctx.inventory_fn = lambda: SimpleNamespace(tables=tables)
    ctx.inputs_fn = lambda: ExclusionInputs(selected=["shop.t"], applied=applied,
                                            preserve_foreign_keys=True, migratable=["shop.t"],
                                            signature=("s",))
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    ui = _Ui()
    open_exclusion_dialog(ui, ctx, mode="change_and_reload")
    ui.type_text("exclude shop.t.a")
    assert "Drop & reload shop.t" in ui.buttons
    assert any(t.startswith("(!) shop.t.a") and "23502" in t for t in ui.texts)
    (title,) = [t for t in ui.expansions if t.startswith("Changes to Aurora DSQL")]
    assert title.endswith("run when the reload starts)")
    ui.expand("Changes to Aurora DSQL")
    assert any(t.endswith('ALTER COLUMN "a" DROP NOT NULL') for t in ui.texts)
    assert submitted == []


def test_a_ticked_omit_only_table_shows_the_overlay_it_reloads_with():
    # Regression check: ticking the conversion makes the reload overlay the column, so
    # the pre-DROP disclosure shows its ALTERs and W1-W6 warnings, not "no target change".
    ctx, state, _jobs, submitted = _reload_ctx()
    applied = {"shop.t": SimpleNamespace(
        target_ddl=('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT NOT NULL '
                    "DEFAULT 'x', \"b\" TEXT, \"g\" TEXT NOT NULL GENERATED ALWAYS AS "
                    '(upper(a)) STORED, PRIMARY KEY ("id"))'),
        foreign_key_ddls=[], preserved_foreign_keys=[], index_ddls=[])}
    tables = [_t("shop.t", a="longtext", b="longtext", g="longtext")]
    ctx.inventory_fn = lambda: SimpleNamespace(tables=tables)
    ctx.inputs_fn = lambda: ExclusionInputs(selected=["shop.t"], applied=applied,
                                            preserve_foreign_keys=True, migratable=["shop.t"],
                                            signature=("s",))
    state.restore_legacy_exclusions(["shop.t:a"])
    ui = _Ui()
    open_exclusion_dialog(ui, ctx, mode="change_and_reload")
    checkbox = [e for e in ui.elements if e.kind == "checkbox"][-1]
    checkbox.on_change(SimpleNamespace(value=True))
    assert "Drop & reload shop.t" in ui.buttons
    assert any(t.startswith("(!) shop.t.a") and "23502" in t for t in ui.texts)
    assert not any("no target change" in t for t in ui.texts)
    ui.expand("Changes to Aurora DSQL")
    assert any(t.endswith('ALTER COLUMN "a" DROP NOT NULL') for t in ui.texts)
    assert submitted == []


def test_a_text_only_change_saves_the_text_and_reloads_nothing():
    ctx, state, _jobs, submitted = _reload_ctx()
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    ui.type_text("exclude shop.t.a  # why")
    ui.click("Save")
    assert submitted == [] and state.exclusion_rules_text() == "exclude shop.t.a  # why"


@pytest.mark.parametrize("later", ["RUNNING", "gone"])
def test_the_save_race_writes_nothing_and_keeps_the_text(later):
    ctx, state, jobs, submitted = _reload_ctx()
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    ui.type_text("exclude shop.t.a\nexclude shop.u.note")
    if later == "RUNNING":
        jobs["job-1"] = _StubJob("RUNNING")
    else:
        jobs.clear()
    before = (state.job_id, state.lob_exclusions(), state.exclusion_rules_text(),
              state.rule_excluded_tables(), state.exclusion_forced_replace, state.pending_rules(),
              state.fk_apply_result)
    ui.click("Drop & reload shop.u")
    after = (state.job_id, state.lob_exclusions(), state.exclusion_rules_text(),
             state.rule_excluded_tables(), state.exclusion_forced_replace, state.pending_rules(),
             state.fk_apply_result)
    assert submitted == [] and after == before and ui.notified
    assert ui.editors[-1].value == "exclude shop.t.a\nexclude shop.u.note"
    ui.click("Cancel")
    assert state.exclusion_rules_text() == "exclude shop.t.a"


def test_table_lines_are_e3_in_change_and_reload():
    ctx, state, _jobs, _submitted = _reload_ctx()
    ctx.lock_reason_fn = lambda: ("Locked — a Full Load has already run for this table set. "
                                  "Use 'Start over' to migrate a different set of tables.")
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    ui.type_text("exclude shop.t.a\nexclude table shop.audit_*")
    assert any("Start over" in t for t in ui.texts)
    action = [el for el in ui.elements if el.kind == "button"
              and (el.text == "Save" or str(el.text).startswith("Drop & reload"))][-1]
    assert action.enabled is False


def test_an_adopted_omit_only_entry_is_never_called_excluded_before_v0_1_562():
    # Final check: the rule line and Validation say "adopted"; the popup must too.
    ctx, state, _jobs, _submitted = _reload_ctx()
    state.restore_exclusion_rules("exclude shop.t.a  # adopted from dsql-cdc-x, omit-only", ())
    state.restore_legacy_exclusions(["shop.t:a"])
    ui = _Ui()
    open_exclusion_dialog(ui, ctx, mode="change_and_reload")
    texts = " ".join(ui.texts)
    assert "before v0.1.562" not in texts
    checkbox = [e for e in ui.elements if e.kind == "checkbox"][-1]
    assert checkbox.text.startswith("Reload shop.t so its omit-only columns (a) are NULL")
    edit_ui = _Ui()
    ctx2, _calls = _ctx(state)
    # NOT NULL with no DEFAULT on the target: the omit-only note is a warning, listed in
    # Review all, so its origin wording is visible (and a revert of the adopted label is
    # caught). The Result only counts it.
    ddl = ('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT NOT NULL, "b" TEXT, '
           'PRIMARY KEY ("id"))')
    applied = {"shop.t": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[],
                                         preserved_foreign_keys=[], index_ddls=[])}
    inputs = ExclusionInputs(selected=list(NAMES), applied=applied, preserve_foreign_keys=True,
                             migratable=list(NAMES), signature=("s",))
    ctx2.inputs_fn = lambda: inputs
    state.job_id = None
    open_exclusion_dialog(edit_ui, ctx2, mode="edit")
    assert any("1 more omit-only (1 adopted from the attached CDC stack; no target change)" in t
               for t in edit_ui.texts)
    assert not any(t.startswith("(!) shop.t.a") for t in edit_ui.texts)
    assert any(t.startswith("(!) 1 of ") and "(Status: Warning)" in t for t in edit_ui.texts)
    edit_ui.expand("Review all")
    (row,) = [r for r in edit_ui.tables[-1] if r["item"] == "shop.t.a"]
    assert "Omit-only (adopted from the attached CDC stack)" in row["why"]
    assert not any("before v0.1.562" in t for t in edit_ui.texts)
    assert "before v0.1.562" not in row["why"]


def test_a_ticked_legacy_table_joins_the_reload_and_becomes_overlay():
    ctx, state, _jobs, submitted = _reload_ctx()
    state.restore_legacy_exclusions(["shop.t:a"])
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    ui.type_text("exclude shop.t.a")
    checkbox = [e for e in ui.elements if e.kind == "checkbox"][-1]
    assert "excluded before v0.1.562 (a)" in checkbox.text and checkbox.value is False
    checkbox.on_change(SimpleNamespace(value=True))
    ui.click("Drop & reload shop.t")
    (tables, (replace, _pin)), = submitted
    assert tables == ["shop.t"] and replace == frozenset({"shop.t"})
    assert state.legacy_exclusions() == {}  # now an overlay entry: NULL after the reload


# --- P3-C19: the quarantine route ----------------------------------------------------------

from dsql_migrator.ui.data_migration._exclusion_dialog import (  # noqa: E402
    open_exclusion_route,
    quarantine_route_block,
)

_TEXT_REASON = "datatype limit greater than 1048576 bytes not supported for text"
_CANDS = lambda _t: (("a", "longtext"), ("b", "text"))  # noqa: E731


def test_outcome_a_inserts_exactly_one_line_and_reloads_in_two_clicks():
    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    ui = _Ui()
    # a text reason narrows the two candidates to the longtext one
    open_exclusion_route(ui, ctx, "shop.t", _TEXT_REASON, lob_candidates_for=_CANDS)
    assert ui.texts.count("Change exclusions & reload") == 1
    assert ui.editors[-1].value == "exclude shop.t.a  # from the Full Load quarantine"
    ui.click("Drop & reload shop.t")  # the second click
    (tables, (replace, _pin)), = submitted
    assert tables == ["shop.t"] and state.lob_exclusions() == {"shop.t": {"a"}}


def test_outcome_b_filters_the_lob_section_and_c_shows_the_type_a_rule_hint():
    ctx, state, _jobs, _submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", "... not supported for jsonb", lob_candidates_for=_CANDS)
    assert any(t.startswith("The database did not name the column") for t in ui.texts)
    lob = next(el for t, (_h, el) in ui.expansions.items() if t.startswith("Oversized-LOB"))
    assert lob.value is True  # opened, filtered to the table
    assert any(t.startswith("shop.t.") for t in ui.texts) and not any(
        t.startswith("shop.u.") for t in ui.texts)
    # C: the saved rules already exclude every flagged column
    ctx2, state2, _j, _s = _reload_ctx()
    ui2 = _Ui()
    open_exclusion_route(ui2, ctx2, "shop.t", "... not supported for jsonb",
                         lob_candidates_for=lambda _t: (("a", "longtext"),))
    assert any(t.startswith("Every column of shop.t whose type this tool flags") for t in ui2.texts)
    assert "disable" not in " ".join(ui2.editors[-1].props_seen)  # still editable


def test_outcome_b_bulk_add_covers_only_the_filtered_table():
    # Review #4: a hidden table's over-limit row must not be queued for a drop and reload.
    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    state.record_value_sizes("shop.t", {"a": True}, asked=["a"], limits={"a": 1024 * 1024})
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.u", "... not supported for jsonb",
                         lob_candidates_for=lambda _t: (("note", "longtext"),))
    lob = next(el for t, (_h, el) in ui.expansions.items() if t.startswith("Oversized-LOB"))
    assert lob.value is True  # opened, filtered to shop.u
    assert not any(str(b).startswith("+ add rules for the") for b in ui.buttons)
    assert "Drop & reload shop.t" not in ui.buttons
    # Unfiltered, the same verdict is offered.
    ui = _Ui()
    open_exclusion_dialog(ui, ctx, mode="change_and_reload")
    ui.expand("Oversized-LOB candidates")
    assert "+ add rules for the 1 over the limit" in ui.buttons


def test_read_only_outcome_b_names_the_open_candidates_not_a_missing_button():
    ctx, state, _jobs, _submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", "... not supported for jsonb", lob_candidates_for=_CANDS)
    (hint,) = [t for t in ui.texts if t.startswith("The database did not name the column")]
    assert "[+ add rule]" not in hint
    assert "Columns of shop.t that can hold it: a (longtext), b (text)." in hint
    assert hint.endswith("After the Delete, pick it in Change & reload.")


_RESTORED_REASON = ("the target rejected a value in this row (the reason is no longer in "
                    "this session's error log)")


@pytest.mark.parametrize("reason", ["maximum row size exceeded",
                                    "maximum column size exceeded", _RESTORED_REASON])
@pytest.mark.parametrize("editable", [True, False])
def test_a_typeless_quarantine_reason_is_never_called_a_type(reason, editable):
    # G13 review: outcome B said "The database reported a type, not a column" for reasons
    # that name no type at all -- DSQL's 54000 "maximum column size exceeded" (the error
    # the manual documents for an oversized value of any type), a row-size reason, and the
    # restored-session fallback. G13 newly offers "Exclude column & reload" on a MySQL
    # JSON-only table, which is exactly where such a reason lands.
    from dsql_migrator.ui.data_migration._models import quarantine_rule_suggestion

    cands = (("metadata", "json"),)
    s = quarantine_rule_suggestion("ecommerce.users", reason, cands,
                                   open_excluded=set(), saved_excluded=set())
    assert (s.outcome, s.filter_table) == ("B", True)
    _tone, text = dlg._route_hint(s, "ecommerce.users", "", editable, "after the Delete",
                                  cands)[:2]
    assert text.startswith("The database did not name the column, so no rule was added")
    assert "reported a type" not in text


def test_an_include_kept_quarantine_column_gets_go_to_its_line():
    ctx, state, _jobs, _submitted = _reload_ctx()
    state.restore_exclusion_rules("exclude shop.t.*\ninclude shop.t.a", ())
    js = []
    ui = _Ui()
    ui.run_javascript = lambda code: js.append(code)
    open_exclusion_route(ui, ctx, "shop.t", _TEXT_REASON, lob_candidates_for=_CANDS)
    assert any(t.startswith("shop.t.a is kept by the include on L2") for t in ui.texts)
    ui.click("Go to L2")
    assert js and "Math.min(2," in js[-1]


def test_not_saved_names_the_line_and_save():
    ctx, state, _jobs, _submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    state.add_pending_rule("exclude shop.t.a  # from the CDC dead-letter queue")
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", _TEXT_REASON,
                         lob_candidates_for=lambda _t: (("a", "longtext"),))
    assert any(t.startswith("Already excluded by L1 (not saved yet)") for t in ui.texts)


def test_with_a_stack_the_route_records_a_pending_line_once_and_submits_nothing():
    ctx, state, _jobs, submitted = _reload_ctx()
    state._excluded_lob_columns.clear()
    state.restore_exclusion_rules("", ())
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    for _ in range(2):
        ui = _Ui()
        open_exclusion_route(ui, ctx, "shop.t", _TEXT_REASON,
                             lob_candidates_for=lambda _t: (("a", "longtext"),))
        assert any("(read only)" in t for t in ui.texts)
    assert state.pending_rules() == ["exclude shop.t.a  # from the Full Load quarantine"]
    assert state.lob_exclusions() == {} and submitted == []
    # B and C record nothing
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.u", "... not supported for jsonb",
                         lob_candidates_for=lambda _t: (("note", "longtext"),))
    assert state.pending_rules() == ["exclude shop.t.a  # from the Full Load quarantine"]


def test_a_blocked_gate_disables_the_action_and_a_stale_click_does_nothing():
    ctx, state, jobs, submitted = _reload_ctx()
    state.cutover_restore_in_flight = lambda: True
    assert quarantine_route_block(ctx).startswith("Cut over is restoring")
    refreshed = []
    ctx.refresh = lambda: refreshed.append(True)
    ui = _Ui()
    open_exclusion_route(ui, ctx, "shop.t", _TEXT_REASON, lob_candidates_for=_CANDS)
    assert ui.dialogs == [] and ui.notified and refreshed and submitted == []
    state.cutover_restore_in_flight = None
    ctx.session.connection_ready = lambda: False
    assert quarantine_route_block(ctx).startswith("Reconnect first")


# --- P3-C20: the dead-letter route -------------------------------------------------------

from dsql_migrator.ui.data_migration._exclusion_dialog import open_dlq_route  # noqa: E402


def test_the_dlq_route_persists_a_pending_line_once_and_applies_it_at_the_next_editable_open():
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    for _ in range(2):
        open_dlq_route(_Ui(), ctx, "shop.t", ["b"])
    assert state.pending_rules() == ["exclude shop.t.b  # from the CDC dead-letter queue"]
    from dsql_migrator.ui.data_migration._models import effective_lob_exclusions

    assert effective_lob_exclusions(state, INV) == {}
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert "exclude shop.t.b  # from the CDC dead-letter queue" in ui.editors[-1].value


def test_a_record_naming_no_column_records_nothing_and_filters_the_lob_section():
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ui = _Ui()
    open_dlq_route(ui, ctx, "shop.t", [])
    assert state.pending_rules() == []
    lob = next(el for t, (_h, el) in ui.expansions.items() if t.startswith("Oversized-LOB"))
    assert lob.value is True
    assert any(t.startswith("shop.t.") for t in ui.texts) and not any(
        t.startswith("shop.u.") for t in ui.texts)


def test_a_named_column_beside_a_record_naming_none_records_it_and_still_filters_the_lob_section():
    """T1 review follow-up: when another dead letter of the table names no column, the named
    column's pending line is recorded, but the popup still opens the LOB section filtered to
    the table so the operator picks the column the database did not name."""
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ui = _Ui()
    open_dlq_route(ui, ctx, "shop.t", ["b"], column_unknown=True)
    assert state.pending_rules() == ["exclude shop.t.b  # from the CDC dead-letter queue"]
    lob = next(el for t, (_h, el) in ui.expansions.items() if t.startswith("Oversized-LOB"))
    assert lob.value is True
    assert any(t.startswith("shop.t.") for t in ui.texts) and not any(
        t.startswith("shop.u.") for t in ui.texts)
    # Every record named its column: the section is not forced open on the table.
    ui = _Ui()
    open_dlq_route(ui, ctx, "shop.t", ["b"])
    lob = next(el for t, (_h, el) in ui.expansions.items() if t.startswith("Oversized-LOB"))
    assert lob.value is not True


# --- review #3 fixes (C12-C18) ---------------------------------------------------------


def _change_without_preview(ui, value):
    editor = ui.editors[-1]
    editor.value = value
    editor.on_change(SimpleNamespace(value=value))  # the debounced preview has NOT run


def test_a_drop_confirm_never_acts_on_a_text_it_has_not_shown():
    ctx, state, _jobs, submitted = _reload_ctx()
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.click("Change & reload")
    assert "Save" in ui.buttons  # nothing to drop yet
    _change_without_preview(ui, "exclude shop.t.a\nexclude shop.u.note")
    ui.click("Save")  # the stale button
    assert submitted == [] and state.lob_exclusions() == {"shop.t": {"a"}}
    assert ui.notified and "Drop & reload shop.u" in ui.buttons  # refreshed: now it shows
    # a retarget inside the window: the shown confirm never drops another table
    _change_without_preview(ui, "exclude shop.t.a\nexclude shop.audit_1.x")
    ui.click("Drop & reload shop.u")
    assert submitted == []
    ui.click("Drop & reload shop.audit_1")
    assert [t for t, _choice in submitted] == [["shop.audit_1"]]


def test_a_normal_save_never_stores_a_text_it_has_not_checked():
    state = DataMigrationState()
    ctx, calls = _ctx(state)
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.t.a")
    _change_without_preview(ui, "exclude shop.t.a\nexclude shop.u.note")
    ui.click("Save")
    assert state.lob_exclusions() == {} and calls["refresh"] == 0 and ui.notified


def test_a_fix_shown_for_a_line_that_moved_rewrites_nothing():
    ctx, _calls = _ctx()
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.t.A")
    label = next(k for k in ui.buttons if k.startswith('Use "exclude shop.t.'))
    _change_without_preview(ui, "exclude shop.u.note\nexclude shop.t.A")
    ui.click(label)
    assert ui.editors[-1].value == "exclude shop.u.note\nexclude shop.t.A"  # untouched
    assert ui.notified


def test_blocked_lob_candidates_offer_no_rule_and_add_rule_never_duplicates():
    applied = {"shop.t": SimpleNamespace(
        target_ddl=('CREATE TABLE "shop"."t" ("id" BIGINT NOT NULL, "a" TEXT, "b" TEXT, '
                    '"g" TEXT GENERATED ALWAYS AS (upper(a)) STORED, PRIMARY KEY ("id"))'),
        foreign_key_ddls=[], preserved_foreign_keys=[], index_ddls=[])}
    tables = [_t("shop.t", a="longtext", b="longtext", g="longtext")]
    inv = SimpleNamespace(tables=tables)
    inputs = ExclusionInputs(selected=["shop.t"], applied=applied, preserve_foreign_keys=True,
                             migratable=["shop.t"], signature=("s",))
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.inventory_fn = lambda: inv
    ctx.inputs_fn = lambda: inputs
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.type_text("")
    ui.expand("Oversized-LOB candidates")
    assert any(t.startswith("Cannot be excluded: Computed by Aurora DSQL") for t in ui.texts)
    assert len(ui.buttons.get("+ add rule", [])) == 2  # a and b, not g
    ui.click("+ add rule", index=0)
    ui.click("+ add rule", index=0)
    assert ui.set_values[-1].splitlines().count("exclude shop.t.a") == 1


def test_one_popup_per_tab():
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dlgmod

    ctx, _calls = _ctx()

    class _Client:
        id = "tab-1"

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    ui = _Ui()
    ui.context = SimpleNamespace(client=_Client())
    dlgmod._OPEN_DIALOGS.pop("tab-1", None)
    open_exclusion_dialog(ui, ctx)
    open_exclusion_dialog(ui, ctx)  # a double-click
    assert len(ui.dialogs) == 1
    dlgmod._release(ui.context.client)  # the hide handler
    open_exclusion_dialog(ui, ctx)
    assert len(ui.dialogs) == 2
    dlgmod._OPEN_DIALOGS.pop("tab-1", None)


def test_a_pass_refreshes_the_popup_on_screen_and_keeps_earlier_verdicts(monkeypatch):
    from datetime import datetime, timezone

    log = []
    _patch_probe(monkeypatch, answers={}, log=log, on_call=None)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    t0 = datetime(2026, 10, 1, 5, 2, tzinfo=timezone.utc)
    mib = 1024 * 1024  # text's limit, the one this pass measures against
    state._value_size_cache[("shop.t", "b")] = ("over", t0, mib)
    seen = []
    state.add_size_check_listener(lambda: seen.append("current"))
    state.cancel_size_check  # noqa: B018
    _patch_probe(monkeypatch, answers={}, log=log, on_call=state.cancel_size_check)
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a"), ("shop.t", "b")), lambda: seen.append("starter")))
    assert "current" in seen and "starter" not in seen
    sizes = state.value_sizes()
    assert sizes[("shop.t", "b")] == ("over", t0, mib)  # an unfinished pass never undoes a result
    assert sizes[("shop.t", "a")][0] == "unknown"


def test_a_pass_refreshes_every_open_popup_and_drops_a_dead_one(monkeypatch):
    # Review #4: two tabs share one state; the popup that started the pass is refreshed
    # too, and a listener whose tab is gone is dropped instead of failing the pass.
    log = []
    _patch_probe(monkeypatch, answers={("shop.t", "a"): True}, log=log)
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    seen = []

    def _dead():
        raise RuntimeError("client deleted")

    for listener in (lambda: seen.append("A"), lambda: seen.append("B"), _dead):
        state.add_size_check_listener(listener)
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a")), lambda: seen.append("starter")))
    assert "A" in seen and "B" in seen and "starter" not in seen
    assert len(state.size_check_listeners()) == 2
    assert state.value_sizes()[("shop.t", "a")][0] == "over"


def test_an_unreachable_source_measures_nothing_and_says_so(monkeypatch):
    import nicegui.run as nrun

    import dsql_migrator.ui.connect as connect

    async def io_bound(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(nrun, "io_bound", io_bound)
    log = []
    monkeypatch.setattr(connect, "make_source_engine_factory",
                        lambda _p, **_k: (lambda _c: _Engine(log, reachable=False)))
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config = object()
    ctx.session.source_password = None
    said = []
    asyncio.run(dlg._check_sizes(ctx, _rows(("shop.t", "a")), lambda: None,
                                 notify=lambda text, **_k: said.append(text)))
    assert state.value_sizes() == {} and said and "reconnect" in said[0]
    assert log == ["dispose"]


def test_size_labels_are_in_utc_and_the_unknown_label_says_what_happened():
    from datetime import datetime, timedelta, timezone

    at = datetime(2026, 10, 1, 14, 2, tzinfo=timezone(timedelta(hours=9)))
    assert "· 05:02 UTC" in dlg._size_label(("over", at), None)[0]
    assert dlg._size_label(("unknown", at), None)[0] == (
        "Not determined: the read failed, took longer than 15 s, or was cancelled")


def test_go_to_line_selects_the_include_line():
    ctx, _calls = _ctx()
    ui = _Ui()
    js = []
    ui.run_javascript = lambda code: js.append(code)
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude shop.t.*\ninclude shop.t.a")
    ui.expand("Oversized-LOB candidates")
    ui.click("Go to L2")
    assert js and "Math.min(2," in js[-1] and "scrollIntoView" in js[-1]


def test_include_kept_candidates_are_measured_too():
    ctx, _calls = _ctx()
    ctx.session.connection_ready = lambda: True
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.type_text("exclude type:longtext\ninclude shop.t.a")
    ui.expand("Oversized-LOB candidates")
    assert "Check sizes" in ui.buttons
    assert any(t.startswith("Reads the source: one bounded query per column for the 1 column")
               for t in ui.texts)


def test_a_verdict_holds_only_for_the_limit_it_was_measured_against():
    # Review #4: text (1 MiB) measured "ok", then the target type edited to varchar(100000)
    # (65,535 B): the row reads Not checked, and an unfinished pass for the new limit does
    # not keep the old "ok".
    from dsql_migrator.core.models import TableSelection

    mib = 1024 * 1024
    state = DataMigrationState()
    state.set_selection(TableSelection(selected_tables=[t.name for t in INV.tables]))
    state.record_value_sizes("shop.t", {"a": False}, asked=["a"], limits={"a": mib})
    assert state.value_sizes()[("shop.t", "a")][::2] == ("ok", mib)
    state.record_value_sizes("shop.t", {}, asked=["a"], limits={"a": 65535})
    assert state.value_sizes()[("shop.t", "a")][::2] == ("unknown", 65535)
    state.record_value_sizes("shop.t", {}, asked=["a"], limits={"a": 65535})
    assert state.value_sizes()[("shop.t", "a")][0] == "unknown"
    # Same limit: an unfinished pass keeps the earlier result.
    state.record_value_sizes("shop.t", {"a": True}, asked=["a"], limits={"a": 65535})
    state.record_value_sizes("shop.t", {}, asked=["a"], limits={"a": 65535})
    assert state.value_sizes()[("shop.t", "a")][0] == "over"


def test_lob_rows_show_a_verdict_for_another_limit_as_not_checked():
    from datetime import datetime, timezone

    ctx, _calls = _ctx()
    state = ctx.migration_state
    at = datetime(2026, 10, 1, tzinfo=timezone.utc)
    state._value_size_cache[("shop.t", "a")] = ("ok", at, 65535)  # not longtext's 1 MiB
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.expand("Oversized-LOB candidates")
    assert not any("No value over the limit" in t for t in ui.texts)
    state._value_size_cache[("shop.t", "a")] = ("ok", at, 1024 * 1024)
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    ui.expand("Oversized-LOB candidates")
    assert any("No value over the limit" in t for t in ui.texts)


def test_the_row_and_the_title_ignore_an_over_verdict_for_another_limit():
    # Final check: lob_rows shows a verdict for another limit as Not checked, so the row
    # under the tree and the section title must not count it either.
    from datetime import datetime, timezone

    ctx, _calls = _ctx()
    state = ctx.migration_state
    at = datetime(2026, 10, 1, tzinfo=timezone.utc)
    state._value_size_cache[("shop.t", "a")] = ("over", at, 65535)  # longtext -> 1 MiB now
    row_ui = _Ui()
    render_exclusion_button_row(row_ui, ctx)
    assert not any("holds a value over" in t for t in row_ui.texts)
    assert any("can exceed Aurora DSQL's value limit (type-based)" in t for t in row_ui.texts)
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert not any("over the limit found" in t for t in ui.expansions)
    # For the current limit, both count it.
    state._value_size_cache[("shop.t", "a")] = ("over", at, 1024 * 1024)
    row_ui = _Ui()
    render_exclusion_button_row(row_ui, ctx)
    assert any("holds a value over Aurora DSQL's limit (measured): each such row is "
               "quarantined at load." in t for t in row_ui.texts)
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert any("1 over the limit found" in t for t in ui.expansions)


def test_the_measured_offender_line_says_dead_lettered_for_cdc_only():
    from dsql_migrator.ui.data_migration._models import LobExclusionCandidate, exclusion_row_summary

    state = DataMigrationState()
    state.migration_type = MigrationType.CDC_ONLY
    s = exclusion_row_summary(state, locked=False, drift=None, block_reason=None,
                              lob_candidates=[LobExclusionCandidate("shop.t", ("a",))],
                              measured_over={("shop.t", "a")})
    assert "dead-lettered by CDC" in s.lob_text and "quarantined at load" not in s.lob_text


def test_dotted_names_keep_their_own_size_verdict():
    from datetime import datetime, timezone

    state = DataMigrationState()
    state.record_value_sizes("shop.a.b", {"c": True}, asked=["c"])
    state.record_value_sizes("shop.a", {"b.c": False}, asked=["b.c"])
    sizes = state.value_sizes()
    assert sizes[("shop.a.b", "c")][0] == "over" and sizes[("shop.a", "b.c")][0] == "ok"
    assert isinstance(sizes[("shop.a", "b.c")][1], datetime)
    assert timezone.utc  # noqa: B018


def test_the_delete_wait_popup_shows_no_remedy_for_a_differing_stack_set():
    ctx, state = _locked_ctx(mtype=MigrationType.CDC_ONLY, deleting=True, phase="running")
    state.restore_lob_exclusion("shop.t", "a")
    state.set_cdc_deployed_column_exclude_list("shop.t.b")
    ctx.capture_tables_fn = lambda selected: [t for t in INV.tables if t.name in set(selected)]
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert not any("Delete the CDC infrastructure" in t or "Start over" in t for t in ui.texts)


# --- P3-C22: the old cards are gone ---------------------------------------------------------


def test_no_surface_renders_the_old_card_name():
    import pathlib

    import dsql_migrator.ui.data_migration as dm

    root = pathlib.Path(dm.__file__).parent
    for path in root.glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "'Oversized LOB columns'" not in text and '"Oversized LOB columns' not in text, path.name
        # Review #4: the copy sweep's two stragglers.
        assert "(oversized LOB)" not in text and "at capture (the panel below)" not in text, path.name


def test_the_cdc_limits_fact_points_at_the_popup():
    from dsql_migrator.ui.data_migration._models import cdc_handling_facts

    (fact,) = [f for f in cdc_handling_facts() if f.title.startswith("Very large values")]
    assert "Exclude tables & columns (under the table list)" in fact.detail


def test_the_cdc_step_summary_shows_what_cdc_receives_as_deployed():
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration._cdc_ui import _render_cdc_exclusion_summary

    state = DataMigrationState()
    state.restore_lob_exclusion("shop.t", "a")
    state.set_cdc_deployed_column_exclude_list("shop.t.a")
    ui = _Ui()
    _render_cdc_exclusion_summary(ui, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert any(t.startswith("Excluded: 1 column (change them in Exclude tables & columns")
               for t in ui.texts)
    assert any(t.startswith("What CDC receives (") and t.endswith("as deployed)")
               for t in ui.expansions)
    assert "shop.t.a" in ui.texts


def test_the_cdc_step_summary_shows_what_start_sends_when_it_differs_from_the_stack():
    # Review #4: an attached infra-only stack carries nothing; Start CDC sends the
    # session's own set, so the summary must not show the deployed "" as what CDC receives.
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration._cdc_ui import _render_cdc_exclusion_summary

    from dsql_migrator.core.models import TableSelection

    state = DataMigrationState()
    state.set_selection(TableSelection(selected_tables=[t.name for t in INV.tables]))
    state.restore_lob_exclusion("shop.t", "a")
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_column_exclude_list("")
    ui = _Ui()
    _render_cdc_exclusion_summary(ui, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert any(t.startswith("What CDC receives (") and t.endswith("Start CDC sends)")
               for t in ui.expansions)
    assert "shop.t.a" in ui.texts
    assert any(t.startswith("As deployed: (nothing excluded at capture).") for t in ui.texts)
    # Review #4: the open state survives the CDC step's 5 s re-render.
    (title,) = [t for t in ui.expansions if t.startswith("What CDC receives (")]
    handler, element = ui.expansions[title]
    assert element.value is False
    handler(SimpleNamespace(value=True))
    again = _Ui()
    _render_cdc_exclusion_summary(again, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert again.expansions[title][1].value is True


def test_a_streamed_stack_with_another_set_keeps_the_deployed_value_as_what_cdc_receives():
    # Final check: the live connector uses the deployed set; the session's set is shown
    # beside it with Start CDC's refusal, never as the headline.
    from dsql_migrator.core.models import SourceInventory, TableSelection
    from dsql_migrator.ui.data_migration._cdc_ui import _render_cdc_exclusion_summary

    state = DataMigrationState()
    state.set_selection(TableSelection(selected_tables=[t.name for t in INV.tables]))
    state.restore_lob_exclusion("shop.t", "a")
    state.cdc_stack_name = "dsql-cdc-x"
    state.set_cdc_stack_phase("running", status="UPDATE_COMPLETE")
    state.cdc_has_committed_offset = True
    state.set_cdc_deployed_column_exclude_list("shop.t.b")
    ui = _Ui()
    _render_cdc_exclusion_summary(ui, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert any(t.startswith("What CDC receives (") and t.endswith("as deployed)")
               for t in ui.expansions)
    assert "shop.t.b" in ui.texts
    assert any(t.startswith("This session would exclude shop.t.a; Start CDC refuses to send it.")
               for t in ui.texts)
    assert not any("Start CDC sends the value above" in t for t in ui.texts)


def _summary_state(phase, *, offset, deployed):
    from dsql_migrator.core.models import TableSelection

    state = DataMigrationState()
    state.set_selection(TableSelection(selected_tables=[t.name for t in INV.tables]))
    state.restore_lob_exclusion("shop.t", "a")
    state.cdc_stack_name = "dsql-cdc-x"
    state.set_cdc_stack_phase(phase, status="UPDATE_COMPLETE")
    state.cdc_has_committed_offset = offset
    state.set_cdc_deployed_column_exclude_list(deployed)
    return state


def test_a_stopped_streamed_stack_with_a_refused_set_heads_with_the_deployed_value():
    # The mismatch branch alone (no live connectors): never "Start CDC sends <refused>".
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration._cdc_ui import _render_cdc_exclusion_summary

    state = _summary_state("infra", offset=True, deployed="shop.t.b")
    ui = _Ui()
    _render_cdc_exclusion_summary(ui, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert any(t.endswith("as deployed)") for t in ui.expansions if t.startswith("What CDC"))
    assert any("Start CDC refuses to send it" in t for t in ui.texts)


def test_running_connectors_head_with_the_deployed_value_even_without_a_refusal(monkeypatch):
    # The live branch alone: the running connector uses the deployed value.
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui.data_migration import _cdc_ui
    from dsql_migrator.ui.data_migration._cdc_ui import _render_cdc_exclusion_summary

    monkeypatch.setattr(_cdc_ui, "capture_exclusion_mismatch", lambda *a, **k: None)
    state = _summary_state("running", offset=False, deployed="shop.t.b")
    ui = _Ui()
    _render_cdc_exclusion_summary(ui, state, SimpleNamespace(get_status=_none),
                                  SourceInventory(tables=list(INV.tables)))
    assert any(t.endswith("as deployed)") for t in ui.expansions if t.startswith("What CDC"))
    assert "shop.t.b" in ui.texts
    assert any(t.startswith("The next Start CDC sends: shop.t.a") for t in ui.texts)


def test_the_row_still_drifts_for_a_stored_entry_whose_table_left_the_inventory():
    # The row passes migratable=: an unticked table is not drift, a vanished one is.
    state = DataMigrationState()
    state.restore_lob_exclusion("shop.t", "a")
    state.restore_exclusion_rules("exclude shop.t.a", ())
    ctx, _calls = _ctx(state)
    gone = [n for n in NAMES if n != "shop.t"]
    ctx.inputs_fn = lambda: ExclusionInputs(selected=gone, applied={}, preserve_foreign_keys=True,
                                            migratable=gone, signature=("s",))
    row_ui = _Ui()
    render_exclusion_button_row(row_ui, ctx)
    assert state.exclusion_drift_text() is not None
    unticked = _Ui()
    ctx.inputs_fn = lambda: ExclusionInputs(selected=gone, applied={}, preserve_foreign_keys=True,
                                            migratable=list(NAMES), signature=("s2",))
    render_exclusion_button_row(unticked, ctx)
    assert state.exclusion_drift_text() is None


def test_saved_entry_notes_stay_visible_after_the_lock():
    ctx, state = _locked_ctx(mtype=MigrationType.FULL_LOAD_AND_CDC, job_id="job-1")
    state.restore_lob_exclusion("shop.t", "id")  # a primary key: still migrated
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert any("shop.t.id is still migrated" in t for t in ui.texts)
    row_ui = _Ui()
    render_exclusion_button_row(row_ui, ctx)
    assert any(t.endswith("need attention: open Exclude tables & columns.") for t in row_ui.texts)



# --- the help tooltip and the editor example ---------------------------------------


def test_the_help_tooltip_wraps_inside_the_dialog_and_keeps_its_line_breaks():
    from dsql_migrator.ui.data_migration._exclusion_dialog import HELP_TOOLTIP

    ui = _Ui()
    ctx, _calls = _ctx()
    open_exclusion_dialog(ui, ctx)
    (tip,) = [el for el in ui.tooltip_els if el.text == HELP_TOOLTIP]
    props = " ".join(tip.props_seen)
    assert 'max-width="min(36rem, 80vw)"' in props
    assert 'anchor="bottom left" self="top left"' in props


def test_an_empty_editor_shows_the_two_table_example_until_there_is_text():
    from dsql_migrator.ui.data_migration._exclusion_dialog import EDITOR_EXAMPLE

    assert EDITOR_EXAMPLE.count("exclude table ") == 2
    ui = _Ui()
    ctx, _calls = _ctx()
    open_exclusion_dialog(ui, ctx)
    (example,) = [el for el in ui.elements if el.kind == "label" and el.text == EDITOR_EXAMPLE]
    assert example.visible is True
    ui.type_text("exclude shop.t.a")
    assert example.visible is False
    ui.type_text("   ")
    assert example.visible is True
    # Saved rules open with text: no example over them.
    state = DataMigrationState()
    state.restore_exclusion_rules("exclude shop.t.a", ())
    ui2 = _Ui()
    ctx2, _calls2 = _ctx(state)
    open_exclusion_dialog(ui2, ctx2)
    (example2,) = [el for el in ui2.elements if el.kind == "label" and el.text == EDITOR_EXAMPLE]
    assert example2.visible is False


def test_the_example_hides_on_focus_and_lets_clicks_through():
    from dsql_migrator.ui.data_migration._exclusion_dialog import _EDITOR_CSS

    assert ".exclusion-editor-wrap:focus-within .exclusion-editor-example{display:none}" in _EDITOR_CSS
    assert "pointer-events:none" in _EDITOR_CSS


def test_a_run_checks_size_answer_shows_in_the_popup_and_the_row_credits_no_click():
    # G13 review: the prerequisite run's SOURCE_VALUE_SIZE answer fills the popup's size
    # cache (DataMigrationState.set_prereq_report), so a column it measured shows its verdict
    # in the popup and turns the row line warning -- with Check sizes never clicked. The row
    # used to credit that result to "(Check sizes)"; it must not name a click never made.
    from dsql_migrator.core.models import MigrationMode, PrerequisiteReport
    from dsql_migrator.core.prerequisites import check_source_value_size

    users = _t("shop.users", metadata="json")
    inv = SimpleNamespace(tables=[users])
    state = DataMigrationState()
    ctx, _calls = _ctx(state)
    ctx.inventory_fn = lambda: inv
    inputs = ExclusionInputs(selected=["shop.users"], applied={}, preserve_foreign_keys=True,
                             migratable=["shop.users"], signature=("s",))
    ctx.inputs_fn = lambda: inputs
    result = check_source_value_size(users, ["metadata"], {"metadata": True})
    state.set_prereq_report(MigrationMode.FULL_LOAD,
                            PrerequisiteReport.build(MigrationMode.FULL_LOAD, [result]))
    assert not state.size_check_running()
    row_ui = _Ui()
    render_exclusion_button_row(row_ui, ctx)
    (line,) = [t for t in row_ui.texts if "holds a value over" in t]
    assert "(measured)" in line and "Check sizes" not in line
    ui = _Ui()
    open_exclusion_dialog(ui, ctx)
    assert "Oversized-LOB candidates (1) - 1 over the limit found" in ui.expansions
