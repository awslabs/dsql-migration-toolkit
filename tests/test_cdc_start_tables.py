# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC does not start over a table that another job writes to, or that a Replace or an
unfinished load of any browser session emptied."""

from __future__ import annotations

import asyncio
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.job_manager import JobManager, RunningWrites
from dsql_migrator.core.models import (
    ChunkState,
    MigrationJob,
    MigrationMode,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    Watermark,
)
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.data_migration._cdc_auto_start import HELD_HEADER, try_start
from dsql_migrator.ui.data_migration._live_loads import target_writes
from dsql_migrator.ui.validation import ValidationState
from dsql_migrator.ui.workflow import WorkflowState, WorkflowStep, with_status
from tests.test_cdc_auto_start import _page, _World
from tests.test_ui_data_migration import _StartButtonUi

LOADED = datetime(2026, 10, 1, 12, tzinfo=timezone.utc)
AFTER, BEFORE = LOADED + timedelta(minutes=5), LOADED - timedelta(minutes=5)
RELOAD = "Reload the re-created tables first"
CHECK = "Check that these tables are loaded"
TABLES = ("shop.orders", "shop.items")


class _Ui(_StartButtonUi):
    """Also keeps the click handlers and the timers."""

    def __init__(self) -> None:
        super().__init__()
        self.clicks, self.timers = {}, []

    def button(self, text="", *_a, on_click=None, **_k):
        self.clicks[text] = on_click
        return super().button(text)

    def timer(self, _seconds, callback, **_k) -> None:
        self.timers.append(callback)


class _Jobs:
    """This session's load, and the writing jobs of the app (``app``: a real job manager)."""

    def __init__(self, job) -> None:
        self.job, self.app = job, JobManager(stall_timeout_seconds=None)
        self.running_writes = self.app.running_writes
        self.last_rewrites = self.app.last_rewrites

    def get_status(self, _job_id):
        return self.job

    def submit(self, *_a, **_k):
        raise AssertionError("CDC must not start")


class _Migration:
    """A complete load of two tables, with the CDC infrastructure deployed."""

    def __init__(self, migration_type=MigrationType.FULL_LOAD_AND_CDC, *, postgres=False):
        self.state = state = DataMigrationState()
        state.set_migration_type(migration_type)
        state.job_id = "load"
        state.set_prereq_gated_mode(MigrationMode.CDC)
        state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
        state.set_resolved_selection(list(TABLES))
        self.replaced = ValidationState()
        state.validation_state_provider = lambda: self.replaced
        self.jobs = _Jobs(MigrationJob(
            job_id="load", status="DONE",
            chunks=[ChunkState(chunk_id=n, status="DONE", finished_at=LOADED) for n in TABLES],
            watermark=Watermark(
                snapshot_timestamp=LOADED, table_row_counts=dict.fromkeys(TABLES, 1),
                **({"wal_lsn": "0/16B3748", "slot_name": "slot"} if postgres
                   else {"binlog_file": "bin.000007", "binlog_position": 4}),
            ),
        ))
        self.session = SimpleNamespace(
            target_config=SimpleNamespace(
                region="us-east-1", cluster_endpoint="abc.dsql.us-east-1.on.aws"),
            target_verified=True, aws_profile=None,
            source_config=SimpleNamespace(
                source_type=SourceType.POSTGRES if postgres else SourceType.MYSQL),
            workflow=with_status(
                WorkflowState(), WorkflowStep.FULL_LOAD, StepStatus.DONE),
        )
        self.inventory = SourceInventory(tables=[
            TableDef(name=name, columns=[], primary_key=["id"]) for name in TABLES])
        self.redrawn = 0

    def hold(self):
        return _cdc_ui._start_tables_hold(
            self.state, self.jobs, session=self.session, inventory=self.inventory)

    def automatic(self, monkeypatch):
        """What holds the automatic start, when the checks of the dialog find nothing."""
        async def no_checks(*_a, **_k):
            return _cdc_ui._CdcStartChecks()

        monkeypatch.setattr(_cdc_ui, "_cdc_start_checks", no_checks)
        return asyncio.run(_cdc_ui.cdc_start_hold(
            self.state, self.jobs, session=self.session, inventory=self.inventory))

    def _refresh(self) -> None:
        self.redrawn += 1

    def card(self):
        ui = _Ui()
        _cdc_ui._render_cdc_start_button(
            ui, self.state, self.jobs, self._refresh,
            inventory=self.inventory, session=self.session)
        return ui

    def click(self):
        refused = []
        started = _cdc_ui._start_cdc_deploy(
            None, self.state, self.jobs, self._refresh, inventory=self.inventory,
            session=self.session, on_refused=lambda header, body: refused.append((header, body)))
        assert not started
        return refused[0]

    def write(self, table="shop.orders", *, replaces=False):
        """Another browser's load of ``table``, or Schema Conversion's Replace; returns its end."""
        done = threading.Event()
        job_id = self.jobs.app.submit(
            lambda _handle: done.wait(5),
            writes=target_writes(self.session, [table], replaces=replaces))

        def end() -> None:
            done.set()
            assert self.jobs.app.wait(job_id, timeout=5)

        return end

    def other_load(self, *, drops, loads):
        """A load of ``shop.orders`` in another browser, from its start to its end."""
        def work(handle) -> None:
            if drops:
                handle.mark_dropped(["shop.orders"])
            if loads:
                handle.update(lambda job: job.chunks.append(ChunkState(
                    chunk_id="shop.orders", status="DONE",
                    finished_at=datetime.now(timezone.utc))))

        app = self.jobs.app
        assert app.wait(app.submit(
            work, writes=target_writes(self.session, ["shop.orders"], replaces=False)), timeout=5)


@pytest.mark.parametrize(
    ("replaces", "header"),
    [(False, "Another browser session is loading these tables now"),
     (True, "Schema Conversion is replacing these tables now")],
)
def test_cdc_waits_for_a_job_that_writes_to_its_tables(monkeypatch, replaces, header) -> None:
    m = _Migration()
    assert m.hold() is None and m.automatic(monkeypatch) is None
    end = m.write(replaces=replaces)
    hold = m.hold()
    assert hold.header == header and hold.blocks and hold.tone == "info"  # it ends by itself
    assert "shop.orders" in hold.body and "shop.items" not in hold.body
    # Not "then try again", nor a stop: what the job leaves can need another load.
    assert "Wait until" in hold.body and "before" in hold.body
    assert "try again" not in hold.body and "Stop Full Load" not in hold.body
    assert m.automatic(monkeypatch) == (hold.header, hold.body) == m.click()
    end()
    hold = m.hold()
    if replaces:
        # The Replace has left the table empty, whichever session ran it.
        assert (hold.tone, hold.header, hold.blocks) == ("error", RELOAD, True)
        assert "shop.orders" in hold.body and "shop.items" not in hold.body
        m.other_load(drops=False, loads=True)
    assert m.hold() is None and m.automatic(monkeypatch) is None


@pytest.mark.parametrize("kind", ["own", "stopping", "another"])
def test_start_cdc_is_not_told_to_stop_a_load_or_to_try_again(kind) -> None:
    """A load that is stopped leaves its tables empty or half loaded."""
    m = _Migration()
    running = RunningWrites(
        "load" if kind == "own" else "other", target_writes(m.session, ["shop.orders"]), LOADED,
        stopping=kind == "stopping")
    m.jobs.running_writes = lambda *_a: [running]
    body = m.hold().body
    assert body.endswith("Wait until that load ends. A table that it does not finish must be "
                         "loaded again before CDC starts.")
    assert "again in a minute" not in body and "Stop Full Load" not in body


@pytest.mark.parametrize(
    ("drops", "loads", "holds"),
    [(True, False, True), (True, True, False), (False, False, False)],
    ids=["dropped, then stopped", "dropped and loaded", "added rows, then stopped"],
)
def test_a_table_that_another_browsers_load_left_unfinished_is_loaded_first(
    drops, loads, holds
) -> None:
    m = _Migration()
    m.other_load(drops=drops, loads=loads)
    hold = m.hold()
    assert (hold.header if hold else None) == (RELOAD if holds else None)
    # This session's own load of the table clears it.
    m.jobs.job.chunks[0].finished_at = datetime.now(timezone.utc)
    assert m.hold() is None


def test_a_job_on_another_cluster_does_not_hold_cdc() -> None:
    m = _Migration()
    cluster, m.session.target_config.cluster_endpoint = (
        m.session.target_config.cluster_endpoint, "xyz.dsql.us-east-1.on.aws")
    m.write(replaces=True)()
    assert m.hold().header == RELOAD
    m.session.target_config.cluster_endpoint = cluster
    assert m.hold() is None


def test_a_job_on_other_tables_does_not_hold_cdc() -> None:
    m = _Migration()
    end = m.write("shop.other")
    assert m.hold() is None
    end()


def test_the_page_follows_a_load_of_another_browser() -> None:
    m = _Migration()
    end = m.write()
    ui = m.card()
    assert ui.start_disabled
    assert any("Another browser session is loading" in text for text in ui.texts)
    assert not any("Ready to start CDC" in text for text in ui.texts)
    [look_again] = ui.timers
    look_again()
    assert m.redrawn == 0
    end()
    look_again()
    assert m.redrawn == 1
    ui = m.card()
    assert ui.start_disabled is False and ui.timers == []


def test_a_click_on_a_page_from_before_that_load_opens_no_dialog(monkeypatch) -> None:
    m = _Migration()
    ui = m.card()

    async def dialog(*_a, **_k):
        raise AssertionError("no dialog")

    monkeypatch.setattr(_cdc_ui, "_open_cdc_start_dialog", dialog)
    end = m.write()
    asyncio.run(ui.clicks["Start CDC"]())
    assert m.redrawn == 1  # the page now says why
    end()


def test_a_table_replaced_after_its_load_is_loaded_first(monkeypatch) -> None:
    m = _Migration()
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    hold = m.hold()
    assert (hold.tone, hold.header, hold.blocks) == ("error", RELOAD, True)
    assert "shop.orders" in hold.body and "shop.items" not in hold.body
    assert "Reload it on the Full Load step, then start CDC." in hold.body
    assert m.automatic(monkeypatch) == (hold.header, hold.body) == m.click()
    ui = m.card()
    assert ui.start_disabled and any(RELOAD in text for text in ui.texts)
    # The load of the table clears it: only its own, and only a complete one.
    m.jobs.job.chunks[1].finished_at = AFTER + timedelta(minutes=5)
    assert m.hold() == hold
    chunk = m.jobs.job.chunks[0]
    chunk.status, chunk.finished_at = "FAILED", AFTER + timedelta(minutes=5)
    assert m.hold() == hold
    chunk.status = "DONE"
    assert m.hold() is None and m.automatic(monkeypatch) is None


def test_a_replace_before_the_load_or_of_another_table_holds_nothing() -> None:
    m = _Migration()
    m.replaced.note_tables_recreated(["shop.orders"], at=BEFORE)
    m.replaced.note_tables_recreated(["shop.other"], at=AFTER)
    assert m.hold() is None


def test_a_table_replaced_while_cdc_was_stopped_is_loaded_first() -> None:
    m = _Migration()
    m.state.set_cdc_has_committed_offset(True)
    assert m.hold() is None
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    assert m.hold().header == RELOAD


@pytest.mark.parametrize("lost", ["cdc only", "cdc only, no load", "the record"])
def test_what_only_the_operator_can_know_is_a_warning(monkeypatch, lost) -> None:
    """The tables can have been loaded by other means: no dead end, and no silent start."""
    m = _Migration(
        MigrationType.FULL_LOAD_AND_CDC if lost == "the record" else MigrationType.CDC_ONLY)
    if lost != "cdc only":
        m.jobs.job.chunks = []
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    hold = m.hold()
    assert (hold.tone, hold.header, hold.blocks) == ("warning", CHECK, False)
    assert "Start CDC only if you have loaded this table since." in hold.body
    assert m.automatic(monkeypatch) == (hold.header, hold.body)
    # The page leaves the decision to the dialog, which says it and keeps Start.
    ui = m.card()
    assert ui.start_disabled is False and not any(CHECK in text for text in ui.texts)
    dialog = _Ui()
    asyncio.run(_cdc_ui._open_cdc_start_dialog(
        dialog, m.state, lambda: None, session=m.session, job_manager=m.jobs,
        inventory=m.inventory))
    assert any(CHECK in text for text in dialog.texts)
    assert dialog.start_disabled is False


def test_cdc_only_asks_about_a_table_that_its_own_load_did_not_finish() -> None:
    """Full load + CDC does not get here with such a table; CDC only asks nothing else."""
    m = _Migration(MigrationType.CDC_ONLY)
    chunk = m.jobs.job.chunks[0]
    chunk.status, chunk.finished_at = "FAILED", AFTER
    hold = m.hold()
    assert (hold.header, hold.blocks) == (CHECK, False)
    assert "shop.orders" in hold.body and "shop.items" not in hold.body
    assert "To load it with this tool, run Full load + CDC instead." in hold.body
    chunk.status, chunk.finished_at = "PENDING", None  # stopped before its turn
    assert m.hold() == hold


@pytest.mark.parametrize("postgres", [False, True], ids=["mysql", "postgresql"])
def test_cdc_only_asks_once_about_a_table(monkeypatch, postgres) -> None:
    """The start fills an empty table, or the operator said that it was loaded."""
    m = _Migration(MigrationType.CDC_ONLY, postgres=postgres)
    # Later than the start point that the start takes, the one of the load.
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    assert m.hold().header == CHECK
    monkeypatch.setattr(m.jobs, "submit", lambda *_a, **_k: "start-1")
    assert _cdc_ui._start_cdc_deploy(
        SimpleNamespace(notify=lambda *_a, **_k: None), m.state, m.jobs, m._refresh,
        inventory=m.inventory, session=m.session)
    assert m.state.cdc_ops_window_start == LOADED
    m.state.set_cdc_has_committed_offset(True)
    assert m.hold() is None
    m.replaced.note_tables_recreated(["shop.orders"])
    assert m.hold().header == CHECK
    # An attached pipeline was not started here.
    assert m.state.adopt_cdc_stack("dsql-cdc-other") and m.state.cdc_last_start_at is None


def test_a_postgresql_start_that_copies_every_table_again_needs_no_load() -> None:
    m = _Migration(postgres=True)
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    assert m.hold().header == RELOAD  # it continues from the load's slot
    m.state.set_cdc_start_mode("manual")
    assert m.hold() is None
    # A stack that was started before continues from its slot, whatever this start sends.
    m.state.set_cdc_has_committed_offset(True)
    assert m.hold().header == RELOAD


def test_the_page_says_why_cdc_did_not_start_by_itself(monkeypatch) -> None:
    hold = _cdc_ui.cdc_start_hold
    world = _World(monkeypatch)
    monkeypatch.setattr(_cdc_ui, "cdc_start_hold", hold)
    m = _Migration()
    m.replaced.note_tables_recreated(["shop.orders"], at=AFTER)
    world.state, world.jobs, world.session = m.state, m.jobs, m.session
    world.state.cdc_auto_start.arm()
    asyncio.run(try_start(m.state, m.jobs, session=m.session, inventory=m.inventory))
    text = " ".join(_page(world).texts)
    assert world.starts == 0
    assert HELD_HEADER in text and RELOAD in text and "shop.orders" in text
