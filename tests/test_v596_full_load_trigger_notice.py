# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 3: Full Load names the target's triggers before it writes or drops them.

Aurora DSQL runs triggers. An enabled trigger on a table the load appends to fires again on
every row it copies (the rows already hold what the source's triggers did), and a table the
load drops and recreates loses its triggers with nothing to re-create them.

* The Start dialog (Start, Re-run, Retry unfinished tables, Reload) reads the triggers on the
  load tables in its pre-dialog probe, in a try of its own. It warns about the enabled ones
  on a table it appends to, with the ``ALTER TABLE … DISABLE TRIGGER …`` of each, and lists
  every trigger on a table it drops (forced, recreated for its key, or the Drop & reload
  choice) with its ``CREATE TRIGGER``. The notices are drawn whether or not the Append / Drop
  & reload choice is (an empty table appends with no choice), follow the choice and the
  ticks, and are not drawn while CDC is live. The line under the choice is unchanged unless
  the read failed.
* The page header's Run opened no dialog when no column exclusion was in play (and repeated
  a Drop & reload the last dialog chose), so the Full Load job itself logs one WARNING naming
  the enabled triggers on the tables it appends to and the triggers on the tables it drops,
  after its gate and its pre-load steps, before any table loads (so before any DROP).
  (v0.1.597: the header opens the Start dialog, and its Drop & reload counts only for the run
  that dialog confirmed; the job still logs the line, for every run.)

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import asyncio
import dataclasses
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TargetConnectionConfig,
)
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui import data_migration as dm
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod
from dsql_migrator.ui.data_migration._full_load_engine import (
    FULL_LOAD_TRIGGERS_ACTION,
    DataMigrationInputs,
    _log_full_load_triggers,
)
from dsql_migrator.ui.data_migration._full_load_ui import _DROP_TRIGGERS_UNREAD
from dsql_migrator.ui.trigger_notices import trigger_log_detail

from tests.test_g12_table_set_after_load import _c, _flo, _job, _Jobs
from tests.test_g16_full_load_and_cdc_narrowing import _fc
from tests.test_g17_full_load_and_cdc_additions import _three
from tests.test_g27_repair_copy import _RECREATES
from tests.test_start_dialog_overlay import _DialogUi

A, B, C = "app.a", "app.b", "app.c"
# pg_trigger.tgtype of a row-level AFTER INSERT OR UPDATE trigger: ROW 1 | INSERT 4 | UPDATE 16.
_AFTER_INSERT_OR_UPDATE = 1 | 4 | 16
_FLC = MigrationType.FULL_LOAD_AND_CDC


def _trigger(table=A, name="audit", enabled="O", tgtype=_AFTER_INSERT_OR_UPDATE):
    schema, _dot, relname = table.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled, tgtype=tgtype,
        definition=(
            f"CREATE TRIGGER {name} AFTER INSERT OR UPDATE ON {table} FOR EACH ROW "
            "EXECUTE FUNCTION app.audit_fn()"
        ),
    )


def _disable(table=A, name="audit"):
    return f"ALTER TABLE {table} DISABLE TRIGGER {name};"


def _create(table=A, name="audit"):
    return f"{_trigger(table, name).definition};"


_WARN_ONE = "1 enabled trigger on a table this load writes"
_DROPPED_ONE = "1 trigger is dropped with its table"


class _Ui(_DialogUi):
    """The Start dialog double, plus NiceGUI's refresh semantics -- a refresh REPLACES what its
    region drew, so what is visible after a choice or a tick can be read back -- and each
    ``ui.code`` block, recorded in the region it is drawn in. (The shared ``_DialogUi``'s
    refresh is a no-op, so no test through it sees a region re-render.)"""

    def __init__(self):
        super().__init__()
        self._sink = None
        self.segments: list = []

    def _record(self, text):
        if text:
            item = text if isinstance(text, tuple) else str(text)
            (self._sink if self._sink is not None else self.texts).append(item)
        return self._El(self)

    def code(self, content="", *_a, language=None, **_k):
        self._record(("code", language, str(content)))
        return self._El(self)

    def refreshable(self, fn):
        segment: list = []
        self.segments.append(segment)

        def _render(*a, **k):
            previous, self._sink = self._sink, segment
            segment.clear()
            try:
                return fn(*a, **k)
            finally:
                self._sink = previous

        _render.refresh = _render
        return _render

    def timer(self, _interval, callback=None, *_a, once=False, **_k):
        if once and callable(callback):
            callback()
        return self._El(self)

    def _visible(self) -> list:
        return list(self.texts) + [item for segment in self.segments for item in segment]

    def visible(self) -> str:
        return " ".join(item for item in self._visible() if isinstance(item, str))

    def visible_codes(self) -> list:
        """``(language, text)`` of every ``ui.code`` block on screen now."""
        return [(item[1], item[2]) for item in self._visible() if isinstance(item, tuple)]


class _Session:
    """A connected MySQL session with a target, so the pre-dialog probe runs."""

    target_config = object()
    aws_profile = "migration-profile"
    source_verified = True
    target_verified = True
    source_config = SimpleNamespace(source_type=SourceType.MYSQL)

    def connection_ready(self):
        return True


def _open(monkeypatch, *, triggers=(), rows=(), tables=(A,), state=None, job=None,
          status=StepStatus.NOT_STARTED, click="Start", recreate=(), cdc=False):
    """Render the real Full Load step and open ``click``'s Start dialog. The probe's reads are
    faked: ``rows`` hold rows on the target, every table exists with key ``id``, and the
    trigger read returns ``triggers`` on the tables asked for (or raises ``triggers``, an
    exception). ``recreate`` are the empty tables recreated for their key; ``cdc`` that CDC
    is streaming."""
    import nicegui.context as ctxobj
    import nicegui.run as nrun

    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    class _Client:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(type(ctxobj), "client", property(lambda _self: _Client()),
                        raising=False)

    async def _io_bound(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(nrun, "io_bound", _io_bound)
    connectors: list = []

    class _Connector:
        def __init__(self, config, *, aws_profile=None):
            self.config, self.aws_profile = config, aws_profile
            connectors.append(self)

        def connect(self):  # pragma: no cover - every read is faked
            raise AssertionError("the probe's reads must be faked")

    monkeypatch.setattr(fl, "DsqlConnector", _Connector)
    monkeypatch.setattr(fl, "tables_with_rows", lambda names, **_k: [n for n in names if n in rows])
    monkeypatch.setattr(fl, "target_primary_keys", lambda names, **_k: {n: ["id"] for n in names})
    monkeypatch.setattr(fl, "tables_present", lambda names, **_k: list(names))
    monkeypatch.setattr(fl, "cdc_streaming_started", lambda *a, **k: cdc)
    reads: list = []

    def _read(names, *, connection_factory):
        reads.append((list(names), connection_factory))
        if isinstance(triggers, Exception):
            raise triggers
        found: dict = {}
        for trigger in triggers:
            if trigger.qualified_table in names:
                found.setdefault(trigger.qualified_table, []).append(trigger)
        return {name: tuple(listed) for name, listed in found.items()}

    monkeypatch.setattr(fl, "target_triggers", _read)
    notices: list = []
    real_notice = fl.render_notice

    def _notice(ui, *, tone, header, body="", **kw):
        notices.append((tone, header))
        return real_notice(ui, tone=tone, header=header, body=body, **kw)

    monkeypatch.setattr(fl, "render_notice", _notice)
    ui = _Ui()
    state = state if state is not None else DataMigrationState()
    picked: list = []
    dm._render_full_load_step(
        ui, state, _Jobs({"job-1": job} if job is not None else {}), _Session(), job=job,
        status=status, selected_names=list(tables),
        retry_tables=lambda names: picked.append(list(names)), guard_reason=None,
        start_full_load=lambda: picked.append("start"), retry_failed_load=lambda *a: None,
        reload_table=lambda *a: None, accept_quarantine_and_continue=lambda *a: None,
        stop_full_load=lambda *a: None, refresh=lambda *a: None,
        schema_recreate_candidates=lambda: list(recreate),
    )
    handlers = [h for (label, h) in ui.handlers if label.startswith(click)]
    assert handlers, f"no {click!r} button; buttons={ui.buttons}"
    asyncio.run(handlers[0]())
    assert ui.opened == 1, f"the {click!r} dialog did not open"
    return SimpleNamespace(ui=ui, state=state, reads=reads, connectors=connectors,
                           notices=notices)


def _tone(ctx, header) -> "list[str]":
    return [tone for tone, shown in ctx.notices if shown == header]


# ---------------------------------------------------------------------------
# 1. An enabled trigger on a table the load appends to
# ---------------------------------------------------------------------------


def test_an_enabled_trigger_on_an_empty_table_warns_with_its_disable_statement(monkeypatch):
    # FAILS WITHOUT THE FIX: the most common case -- the tables right after Schema
    # Conversion's Apply are empty, so no Append / Drop & reload choice is drawn and the load
    # appends with no question asked -- said nothing about the trigger that then fired on
    # every copied row.
    ctx = _open(monkeypatch, triggers=[_trigger()])
    assert ctx.ui.radios == []  # an empty table: no choice to make
    assert _WARN_ONE in ctx.ui.visible() and set(_tone(ctx, _WARN_ONE)) == {"warning"}
    assert "audit on app.a fires as the load writes each row." in ctx.ui.visible()
    assert "Enable it again after the load" in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _disable())]
    assert _DROPPED_ONE not in ctx.ui.visible()
    assert ctx.ui.start().text == "Confirm and start"  # a warning, never a hold
    assert ctx.ui.start().enabled is not False


def test_the_warning_names_every_firing_trigger_and_gives_every_statement(monkeypatch):
    triggers = [_trigger(A, "audit"), _trigger(A, "stamp"), _trigger(B, "audit")]
    ctx = _open(monkeypatch, triggers=triggers, tables=(A, B))
    assert "3 enabled triggers on tables this load writes" in ctx.ui.visible()
    ((language, statements),) = ctx.ui.visible_codes()
    assert language == "sql"
    assert statements.splitlines() == [_disable(A, "audit"), _disable(A, "stamp"),
                                       _disable(B, "audit")]


@pytest.mark.parametrize("enabled", ["D", "R"], ids=["disabled", "replica-only"])
def test_a_trigger_that_does_not_fire_on_an_appended_table_draws_no_notice(monkeypatch, enabled):
    # 'D' is disabled; 'R' (ENABLE REPLICA) never fires on Aurora DSQL (verified live).
    ctx = _open(monkeypatch, triggers=[_trigger(enabled=enabled)], rows=(A,))
    assert "enabled trigger" not in ctx.ui.visible()
    assert "dropped with" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == []


def test_in_full_load_and_cdc_the_re_enable_waits_for_cut_over(monkeypatch):
    ctx = _open(monkeypatch, triggers=[_trigger()], state=_fc([A], job_id=None))
    assert _WARN_ONE in ctx.ui.visible()
    assert ("Enable it again at cut over, after CDC's final drain: CDC's writes fire it too."
            in ctx.ui.visible())
    assert "Enable it again after the load" not in ctx.ui.visible()


# ---------------------------------------------------------------------------
# 2. A table the load drops loses its triggers
# ---------------------------------------------------------------------------


def test_drop_and_reload_turns_the_warning_into_the_dropped_trigger_notice(monkeypatch):
    # FAILS WITHOUT THE FIX: a Drop & reload dropped the table's triggers with nothing to
    # re-create them, and nothing said so.
    ctx = _open(monkeypatch, triggers=[_trigger()], rows=(A,))
    (radio,) = ctx.ui.radios
    assert _WARN_ONE in ctx.ui.visible() and ctx.ui.visible_codes() == [("sql", _disable())]
    radio.pick("drop")
    assert _WARN_ONE not in ctx.ui.visible()
    assert _DROPPED_ONE in ctx.ui.visible() and set(_tone(ctx, _DROPPED_ONE)) == {"warning"}
    assert "Copy its definition below and run it on Aurora DSQL after the load." in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _create())]
    radio.pick("append")
    assert _WARN_ONE in ctx.ui.visible() and _DROPPED_ONE not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _disable())]


def test_a_dropped_table_lists_its_disabled_triggers_too(monkeypatch):
    ctx = _open(monkeypatch, triggers=[_trigger(enabled="D")], rows=(A,))
    (radio,) = ctx.ui.radios
    assert "trigger" not in " ".join(h for _t, h in ctx.notices)
    radio.pick("drop")
    assert _DROPPED_ONE in ctx.ui.visible()
    assert "audit on app.a (disabled)" in ctx.ui.visible()
    assert "created enabled from its definition" in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _create())]


def test_an_empty_table_recreated_for_its_key_lists_its_triggers_as_dropped_in_append(
    monkeypatch,
):
    # FAILS WITHOUT THE FIX: the load drops and recreates an empty table whose key the
    # applied DDL changed, with no choice offered -- and its triggers with it.
    ctx = _open(monkeypatch, triggers=[_trigger(A), _trigger(B)], tables=(A, B), recreate=(A,))
    assert ctx.ui.radios == [] and ctx.state.reload_mode == "append"
    assert _DROPPED_ONE in ctx.ui.visible() and "audit on app.a is dropped" in ctx.ui.visible()
    assert _WARN_ONE in ctx.ui.visible() and "audit on app.b fires" in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _disable(B)), ("sql", _create(A))]


def test_a_forced_addition_lists_its_triggers_as_dropped_whatever_the_choice(monkeypatch):
    # FAILS WITHOUT THE FIX: a G17 addition holding rows is dropped and reloaded whatever the
    # Append / Drop & reload choice says -- and its triggers with it.
    ctx = _open(monkeypatch, triggers=[_trigger(C)], rows=(C,), tables=(A, B, C),
                state=_fc([A, B, C]), job=_three("DONE"), status=StepStatus.FAILED,
                click="Retry unfinished")
    assert ctx.state.exclusion_forced_replace.keys() == {C} and ctx.ui.radios == []
    assert _DROPPED_ONE in ctx.ui.visible() and "audit on app.c is dropped" in ctx.ui.visible()
    assert "at cut over, after CDC's final drain" in ctx.ui.visible()
    assert "enabled trigger" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _create(C))]


# ---------------------------------------------------------------------------
# 3. The notices follow the Retry checklist
# ---------------------------------------------------------------------------


def test_unticking_a_table_takes_its_triggers_out_of_both_notices(monkeypatch):
    job = _job("FAILED", [_c(A, "FAILED"), _c(B, "FAILED")], counts={A: 1, B: 1})
    ctx = _open(monkeypatch, triggers=[_trigger(A), _trigger(B)], rows=(A,), tables=(A, B),
                state=_flo([A, B]), job=job, status=StepStatus.FAILED,
                click="Retry unfinished")
    tick_a, tick_b = ctx.ui.checkbox_handlers[-2:]
    (radio,) = ctx.ui.radios
    assert "2 enabled triggers on tables this load writes" in ctx.ui.visible()
    tick_b(SimpleNamespace(value=False))
    assert _WARN_ONE in ctx.ui.visible() and "audit on app.b" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _disable(A))]
    radio.pick("drop")
    assert _DROPPED_ONE in ctx.ui.visible() and "enabled trigger" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _create(A))]
    tick_a(SimpleNamespace(value=False))
    assert "trigger" not in ctx.ui.visible().replace("Retry unfinished", "")
    assert ctx.ui.visible_codes() == []
    tick_b(SimpleNamespace(value=True))
    assert _WARN_ONE in ctx.ui.visible() and "audit on app.b fires" in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _disable(B))]


# ---------------------------------------------------------------------------
# 4. A failed read, CDC live, and the line under the choice
# ---------------------------------------------------------------------------


def test_a_failed_trigger_read_keeps_the_probe_and_draws_no_trigger_notice(monkeypatch):
    # The read has a try of its own: the rows the probe found still offer the choice.
    ctx = _open(monkeypatch, triggers=RuntimeError("could not connect"), rows=(A,))
    assert ctx.state.tables_with_data == frozenset({A})
    assert ctx.state.target_tables_present == frozenset({A})
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert "enabled trigger" not in ctx.ui.visible() and "dropped with" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == []
    assert _RECREATES + _DROP_TRIGGERS_UNREAD in ctx.ui.texts


@pytest.mark.parametrize("found", [(), (_trigger(),)], ids=["no trigger", "a trigger"])
def test_the_line_under_drop_and_reload_is_unchanged_when_the_triggers_were_read(
    monkeypatch, found
):
    ctx = _open(monkeypatch, triggers=list(found), rows=(A,))
    lines = [t for t in ctx.ui.texts if isinstance(t, str) and t.startswith(_RECREATES[:40])]
    assert lines == [_RECREATES]


def test_the_line_added_when_the_read_failed_also_names_a_view_dropped_with_a_table():
    # v0.1.601: a Drop & reload drops and re-creates the views that read a table it drops,
    # and DROP VIEW takes their triggers too, so the line no longer names only tables.
    assert _DROP_TRIGGERS_UNREAD == (
        " A table it drops loses its triggers too, as does a view it drops with the table, "
        "and nothing re-creates them."
    )


def test_nothing_about_triggers_is_drawn_while_cdc_is_live(monkeypatch):
    ctx = _open(monkeypatch, triggers=[_trigger()], rows=(A,), cdc=True,
                state=_fc([A], job_id=None))
    assert "CDC is currently streaming" in ctx.ui.visible()
    assert "trigger" not in " ".join(h for _t, h in ctx.notices)
    assert ctx.ui.visible_codes() == []


def test_the_probe_reads_the_triggers_of_the_load_tables_over_its_connector(monkeypatch):
    ctx = _open(monkeypatch, triggers=[], tables=(A, B))
    (connector,) = ctx.connectors  # the probe's one connector, every read over it
    assert connector.config is _Session.target_config
    assert connector.aws_profile == "migration-profile"
    ((names, factory),) = ctx.reads
    assert names == [A, B] and factory == connector.connect


def test_a_dialog_with_no_target_reads_no_trigger(monkeypatch):
    monkeypatch.setattr(_Session, "target_config", None)
    ctx = _open(monkeypatch, triggers=[_trigger()])
    assert ctx.reads == [] and ctx.connectors == []
    assert "enabled trigger" not in ctx.ui.visible() and ctx.ui.visible_codes() == []


# ---------------------------------------------------------------------------
# 5. The Full Load job's activity-log warning (every run logs it)
# ---------------------------------------------------------------------------


@pytest.fixture
def header_run(monkeypatch):
    """Run the page header's Run of a session over app.a and app.b on the REAL engine and
    JobManager with a fake migrator -- v0.1.597: the click opens the Full Load step's Start
    dialog (``rows`` hold rows on the target, ``choose`` is picked on its Append / Drop &
    reload choice) and its Confirm is the run -- wait for the job, and return what it logged
    and what the engine's trigger read (``target_triggers``) was asked. ``read`` is what that
    read returns (or raises); ``mtype`` the migration type; ``on_screen`` sees the screen
    before the Run."""
    from dsql_migrator.core.job_manager import JobManager

    from tests.test_g25_wire_r6b import _confirm_dialog, _open_header_dialog, _screen
    from tests.test_ui_data_migration import _FakeMigrator
    from tests.test_ui_validation import _no_identity_columns

    # The completed run's identity-sequence sync: none of these tables has an identity.
    monkeypatch.setattr("dsql_migrator.core.target_introspector.sync_identity_sequences",
                        _no_identity_columns)

    def _run(*, read, manager=None, migrator=None, mtype=MigrationType.FULL_LOAD_ONLY,
             on_screen=None, rows=(), choose=None):
        events: list = []
        monkeypatch.setattr(engine_mod, "log_activity",
                            lambda category, action, **kw: events.append((action, kw)))
        reads: list = []

        def _target_triggers(names, *, connection_factory):
            reads.append((list(names), connection_factory))
            if isinstance(read, Exception):
                raise read
            return {t.qualified_table: (t,) for t in read if t.qualified_table in names}

        monkeypatch.setattr(engine_mod, "target_triggers", _target_triggers)
        manager = manager or JobManager()
        migrator = migrator or _FakeMigrator(rows_by_table={A: 1, B: 1})
        s = _screen(monkeypatch, SourceType.MYSQL, stack="absent", jobs=manager,
                    migrator=migrator)
        s.state.migration_type = mtype
        if on_screen is not None:
            on_screen(s)
        s.header_run()
        dialog = _open_header_dialog(monkeypatch, s, rows=rows)
        assert dialog.opened == 1, dialog.notified
        if choose is not None:
            (radio,) = dialog.radios
            radio.pick(choose)
        _confirm_dialog(dialog)
        job_id = s.state.job_id
        assert job_id is not None, (s.ui.notified, dialog.notified)
        # A real JobManager: the job ends before the test does.
        assert manager.wait(job_id, timeout=10.0)
        return SimpleNamespace(events=events, reads=reads, job=manager.get_status(job_id),
                               migrator=migrator, s=s,
                               actions=[action for action, _kw in events])

    return _run


def test_the_page_header_run_logs_the_enabled_triggers_before_any_table_loads(header_run):
    # FAILS WITHOUT THE FIX: the page header's Run starts the load with no dialog, so an
    # enabled trigger fired on every copied row and nothing said so.
    run = header_run(read=[_trigger(A), _trigger(B, enabled="D")])
    assert run.job.status == "DONE" and run.migrator.migrated == [A, B]
    (line,) = [kw for action, kw in run.events if action == FULL_LOAD_TRIGGERS_ACTION]
    assert line["status"] == "warning"
    assert line["detail"] == trigger_log_detail([_trigger(A)], writer="load",
                                                cdc_migration=False)
    assert "audit on app.a" in line["detail"] and "app.b" not in line["detail"]
    at = run.actions.index(FULL_LOAD_TRIGGERS_ACTION)
    assert run.actions.index("run started") < at
    assert run.actions.index("watermark captured") < at
    # Before every per-table line: the warning precedes the rows it is about.
    first_table = min(i for i, (_a, kw) in enumerate(run.events) if kw.get("target") in (A, B))
    assert at < first_table
    # One read, over the run's tables, through a connector to the session's target.
    ((names, factory),) = run.reads
    assert names == [A, B]
    assert isinstance(factory.__self__, DsqlConnector)
    assert factory.__self__._config == run.s.session.target_config


def test_a_header_run_with_no_firing_trigger_logs_no_warning(header_run):
    run = header_run(read=[_trigger(A, enabled="R")])
    assert run.job.status == "DONE" and len(run.reads) == 1
    assert FULL_LOAD_TRIGGERS_ACTION not in run.actions


def test_a_failed_trigger_read_logs_nothing_and_the_tables_still_load(header_run):
    run = header_run(read=RuntimeError("could not connect"))
    assert len(run.reads) == 1
    assert FULL_LOAD_TRIGGERS_ACTION not in run.actions
    assert run.job.status == "DONE" and run.migrator.migrated == [A, B]


def test_a_refused_run_reads_no_trigger(header_run, monkeypatch):
    # A Full load + CDC stack that streamed after the click: the engine's G25 gate refuses
    # before anything is read -- no trigger read, no line.
    from dsql_migrator.core.job_manager import JobManager

    from tests.test_g25_fl_r6 import STREAMED, _probe

    holder: dict = {}

    class _StreamedMeanwhile(JobManager):
        def submit(self, work, **kw):
            _probe(monkeypatch, holder["state"], STREAMED["stopped"])
            return super().submit(work, **kw)

    run = header_run(read=[_trigger(A)], manager=_StreamedMeanwhile(), mtype=_FLC,
                     on_screen=lambda s: holder.update(state=s.state))
    assert run.job.status == "FAILED" and run.actions == ["run refused"]
    assert run.reads == [] and run.migrator.migrated == []


def test_a_header_run_after_an_earlier_drop_and_reload_appends(header_run):
    # DELIBERATE v0.1.597 REWRITE (FAILS WITHOUT THE FIX): the header's direct Run repeated an
    # earlier dialog's Drop & reload of app.a, and the job's line named its trigger as dropped.
    # The click now opens the Start dialog, on Append, and an earlier dialog's choice does not
    # carry over: the run appends, and the line names the trigger as one the load fires.
    def _last_dialog_chose_drop(s):
        s.state.set_tables_with_data(frozenset({A}))
        s.state.set_reload_mode("drop")

    run = header_run(read=[_trigger(A)], on_screen=_last_dialog_chose_drop, rows=(A,))
    assert run.job.status == "DONE" and run.migrator.migrated == [A, B]
    assert run.s.state.reload_mode == "append"
    (line,) = [kw for action, kw in run.events if action == FULL_LOAD_TRIGGERS_ACTION]
    assert line["detail"] == trigger_log_detail([_trigger(A)], writer="load",
                                                cdc_migration=False)


def test_a_header_run_whose_dialog_confirmed_drop_and_reload_names_the_triggers_it_drops(
    header_run,
):
    # The dialog's Drop & reload of app.a drops app.a and its trigger; the job's line (v0.1.596)
    # reads every table before the table loop and names that trigger as dropped.
    run = header_run(read=[_trigger(A)], rows=(A,), choose="drop")
    assert run.job.status == "DONE" and run.migrator.migrated == [A, B]
    # Read once, over every table, before the table loop drops app.a.
    assert [names for names, _f in run.reads] == [[A, B]]
    (line,) = [kw for action, kw in run.events if action == FULL_LOAD_TRIGGERS_ACTION]
    assert line["status"] == "warning"
    assert line["detail"] == trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[_trigger(A)]
    )
    assert line["detail"].startswith(
        "1 trigger on a table this load drops and recreates is dropped with it, and nothing "
        "re-creates it: audit on app.a."
    )
    first_table = min(i for i, (_a, kw) in enumerate(run.events) if kw.get("target") in (A, B))
    assert run.actions.index(FULL_LOAD_TRIGGERS_ACTION) < first_table


def test_a_run_that_fails_before_its_table_loop_reads_no_trigger(header_run):
    from tests.test_ui_data_migration import _FakeMigrator

    run = header_run(read=[_trigger(A)],
                     migrator=_FakeMigrator(watermark_error=RuntimeError("no binlog")))
    assert run.job.status == "FAILED" and run.reads == []
    assert FULL_LOAD_TRIGGERS_ACTION not in run.actions and "run failed" in run.actions


# ---------------------------------------------------------------------------
# 6. The job's read: which tables, which inputs
# ---------------------------------------------------------------------------


def _inputs(**kw):
    return DataMigrationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=None,
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                             region="us-east-1"),
        inventory=SourceInventory(tables=[]),
        aws_profile="migration-profile",
        **kw,
    )


def _seam(monkeypatch, inputs, *, migrator=None, names=(A, B), found=()):
    events: list = []
    reads: list = []
    monkeypatch.setattr(engine_mod, "log_activity",
                        lambda category, action, **kw: events.append((action, kw)))

    def _target_triggers(asked, *, connection_factory):
        reads.append((list(asked), connection_factory))
        return {t.qualified_table: (t,) for t in found if t.qualified_table in asked}

    monkeypatch.setattr(engine_mod, "target_triggers", _target_triggers)
    _log_full_load_triggers(inputs, migrator if migrator is not None else SimpleNamespace(),
                            list(names))
    return events, reads


def test_a_replaced_table_s_trigger_is_named_as_dropped_not_as_firing(monkeypatch):
    # The table is dropped, so its trigger never fires on the load: it is lost instead, and
    # named so (whatever its state), in the same one line.
    events, reads = _seam(monkeypatch, _inputs(replace_tables=frozenset({A})),
                          found=[_trigger(A, enabled="D"), _trigger(B)])
    ((asked, factory),) = reads
    assert asked == [A, B]
    assert factory.__self__._config.cluster_endpoint == "c.dsql.example"
    ((_action, kw),) = events
    assert kw["detail"] == trigger_log_detail(
        [_trigger(B)], writer="load", cdc_migration=False, dropped=[_trigger(A, enabled="D")]
    )
    fires, lost = kw["detail"].split(" 1 trigger on a table this load drops and recreates ")
    assert "audit on app.b" in fires and "app.a" not in fires
    assert "audit on app.a (disabled)" in lost and "app.b" not in lost


def test_the_inputs_the_migrator_is_bound_to_decide_what_is_appended(monkeypatch):
    # The ledger step takes a table out of replace_tables and binds the narrowed inputs to
    # the migrator: that table is appended to, so its trigger fires and is named so.
    inputs = _inputs(replace_tables=frozenset({A, B}))
    bound = SimpleNamespace(_inputs=dataclasses.replace(inputs, replace_tables=frozenset({B})))
    events, reads = _seam(monkeypatch, inputs, migrator=bound, found=[_trigger(A), _trigger(B)])
    assert [asked for asked, _f in reads] == [[A, B]]
    ((_action, kw),) = events
    assert kw["detail"] == trigger_log_detail(
        [_trigger(A)], writer="load", cdc_migration=False, dropped=[_trigger(B)]
    )


def test_a_run_that_recreates_every_table_still_reads_and_names_their_triggers(monkeypatch):
    events, reads = _seam(monkeypatch, _inputs(replace_tables=frozenset({A, B})),
                          found=[_trigger(A), _trigger(B)])
    assert [asked for asked, _f in reads] == [[A, B]]
    ((_action, kw),) = events
    assert kw["detail"].startswith("2 triggers on tables this load drops and recreates are "
                                   "dropped with them")
    # With no trigger on them, no line.
    assert _seam(monkeypatch, _inputs(replace_tables=frozenset({A, B})))[0] == []


def test_a_run_with_no_target_or_no_table_reads_nothing(monkeypatch):
    assert _seam(monkeypatch, None) == ([], [])
    assert _seam(monkeypatch, SimpleNamespace(target_config=None)) == ([], [])
    assert _seam(monkeypatch, _inputs(), names=()) == ([], [])


def test_a_cdc_coexisting_run_appends_to_every_table(monkeypatch):
    # Nothing is dropped while CDC streams into the target (replaces() is False).
    events, reads = _seam(monkeypatch, _inputs(replace_tables=frozenset({A}), cdc_coexisting=True),
                          found=[_trigger(A)])
    assert [asked for asked, _f in reads] == [[A, B]] and len(events) == 1


def test_in_full_load_and_cdc_the_line_moves_the_re_enable_to_cut_over(monkeypatch):
    events, _reads = _seam(monkeypatch, _inputs(is_cdc_migration=True), found=[_trigger(A)])
    ((action, kw),) = events
    assert action == FULL_LOAD_TRIGGERS_ACTION
    assert kw["detail"] == trigger_log_detail([_trigger(A)], writer="load", cdc_migration=True)
    assert "at cut over, after CDC's final drain" in kw["detail"]


def test_the_action_text():
    # It names both what the line can say: the triggers the load fires, and the ones it drops.
    assert FULL_LOAD_TRIGGERS_ACTION == "triggers on tables the load writes"
