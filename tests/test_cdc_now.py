# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What Validation and Cut over say about CDC: the note on a comparison, and the live box."""

from __future__ import annotations

import asyncio
import sys
import time
import types
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import CdcConnectorError, cdc_expected_connector_names
from dsql_migrator.core.models import StepStatus, TableValidationResult
from dsql_migrator.core.msk_connect_controller import (
    DlqReadState,
    LagPoint,
    MskConnectController,
)
from dsql_migrator.ui import cdc_now
from dsql_migrator.ui.data_migration import MigrationType, _cdc_monitoring, _cdc_status
from dsql_migrator.ui.data_migration._cdc_state import CdcShown
from dsql_migrator.ui.workflow import WorkflowStep, with_status
from tests.test_cdc_shown_state import (
    SESSION,
    SINK,
    _Account,
    _after_a_restart,
    _Jobs,
    _poll_reads,
    _state,
    _streaming,
)
from tests.test_g12_table_set_after_load import _cutover
from tests.test_ui_validation import _g1_screen
from tests.test_validation_recovery_card import _Fixed
from tests.test_validation_verdict_shown import _report, _table, _Tree

CDC_ONLY, LOAD_ONLY, BOTH_PHASES = (
    MigrationType.CDC_ONLY, MigrationType.FULL_LOAD_ONLY, MigrationType.FULL_LOAD_AND_CDC
)
LOAD_CHANGES = "Changes made after the Full Load started are not copied."


# ---------------------------------------------------------------------------
# The note
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("shown", list(CdcShown))
def test_every_state_of_cdc_has_a_note_with_the_right_weight(shown) -> None:
    tone, header, body = cdc_now.cdc_state_note(BOTH_PHASES, shown)
    not_copying = {
        CdcShown.NOT_STARTED: "CDC is not running",
        CdcShown.NAME_IN_USE: "CDC is not running",
        CdcShown.DID_NOT_START_BY_ITSELF: "CDC is not running",
        CdcShown.START_FAILED: "CDC is not running",
        CdcShown.BROKEN: "CDC is stopped",
        CdcShown.STACK_FAILED: "CDC infrastructure failed",
    }
    assert tone == ("warning" if shown in not_copying else "info")
    if shown in not_copying:  # and where to put it right
        assert header == not_copying[shown] and "on the Data Migration step" in body
    assert ("may be lag, not loss" in header) is (shown is CdcShown.STREAMING)
    # Only a connector that stopped copied everything until then.
    assert ("since it stopped" in body) is (shown is CdcShown.BROKEN)
    # Nothing was to be copied in a migration without CDC.
    alone = cdc_now.cdc_state_note(LOAD_ONLY, shown)
    assert (alone is not None) is (shown is CdcShown.STREAMING)


@pytest.mark.parametrize("prepare", [
    lambda s: s.cdc_auto_start.arm(restarts=True),
    lambda s: (s.cdc_auto_start.arm(restarts=True), s.cdc_auto_start.hold(("Why", "x"))),
    lambda s: (s.cdc_auto_start.arm(), setattr(s, "cdc_has_committed_offset", True)),
])
def test_cdc_that_ran_before_has_copied_the_changes_until_it_stopped(
    monkeypatch, prepare
) -> None:
    """Update CDC plugins stops CDC and starts it again."""
    def stopped(state) -> None:
        _stopped(state)
        prepare(state)

    body = _validation_page(monkeypatch, stopped)
    assert "Changes made since CDC stopped are not copied." in body
    assert LOAD_CHANGES not in body


def _validation_page(monkeypatch, prepare, *, cdc=True, mtype=None, orders=None) -> str:
    ui = _Tree()
    s = _g1_screen(monkeypatch,
                   _Fixed(_report(orders or _table("orders"), _table("customers"))),
                   ledger_tables=(), ui=ui, cdc=cdc)
    if mtype is not None:
        s.session.set_migration_type(mtype)
    prepare(s.mstate)
    s.run()
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    s.content(lambda: None)
    return " ".join(ui.texts)


def _runs(state, tasks=None) -> None:
    """``state`` as the CDC step leaves it: both connectors listed, their tasks read."""
    names = list(cdc_expected_connector_names(state.cdc_stack_name))
    state.set_cdc_stack_phase("running", status="UPDATE_COMPLETE")
    state.set_cdc_connector_names(names)
    state.set_cdc_controller(object())
    state.set_cdc_connector_running_names(names)
    _poll_reads(state, dict(zip(names, tasks or ("RUNNING", "RUNNING"))))


def test_validation_says_that_cdc_was_never_started(monkeypatch) -> None:
    body = _validation_page(monkeypatch, lambda _state: None)
    assert f"CDC is not running {LOAD_CHANGES} Start CDC on the Data Migration step" in body
    assert "still streaming" not in body


def test_validation_says_that_a_connector_stopped(monkeypatch) -> None:
    body = _validation_page(monkeypatch, lambda s: _runs(s, ("RUNNING", "FAILED")))
    assert "CDC is stopped Changes made since it stopped are not copied." in body
    assert "still streaming" not in body


def test_validation_keeps_its_note_while_cdc_streams(monkeypatch) -> None:
    body = _validation_page(monkeypatch, _runs)
    assert "CDC is still streaming — differences may be lag, not loss" in body
    assert "CDC is not running" not in body and "CDC is stopped" not in body


def _stopped(state) -> None:
    state.set_cdc_deploy_job_id("stop-job", kind="stop")
    state.set_cdc_stack_phase("infra", status="UPDATE_COMPLETE")
    state.set_cdc_connector_names([])
    state.set_cdc_controller(object())
    state.set_cdc_connector_running_names([])


def _starts_by_itself(state) -> None:
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.cdc_auto_start.arm()


def _unread(state) -> None:
    state.set_cdc_ops_window_start(datetime(2026, 12, 1, tzinfo=timezone.utc))


@pytest.mark.parametrize("prepare, shown, header", [
    (_runs, CdcShown.STREAMING, "expected with CDC"),
    (_stopped, CdcShown.STOPPED, "not replicated now"),
    (_starts_by_itself, CdcShown.STARTS_BY_ITSELF, "not replicated now"),
    (lambda _state: None, CdcShown.NOT_STARTED, "not replicated now"),
    (_unread, CdcShown.UNREAD, "Source has advanced since the snapshot"),
])
def test_new_source_writes_are_expected_only_while_cdc_copies_them(
    monkeypatch, prepare, shown, header
) -> None:
    """The section on the source's changes must not say the opposite of the note."""
    from dsql_migrator.ui import validation
    from tests.test_ui_validation import _drifted_display

    monkeypatch.setattr(validation, "format_drift", lambda *_a, **_k: _drifted_display())
    body = _validation_page(monkeypatch, prepare)
    assert cdc_now.cdc_state_note(BOTH_PHASES, shown)[1] in body
    assert header in body
    assert ("CDC is replicating them" in body) is (shown is CdcShown.STREAMING)
    # Without CDC in the migration nothing else will copy them.
    body = _validation_page(monkeypatch, lambda _state: None, cdc=False)
    assert "this migration has no CDC stream" in body


@pytest.mark.parametrize("mtype", [BOTH_PHASES, CDC_ONLY])
def test_while_cdc_streams_the_page_says_how_to_do_the_final_check_once(
    monkeypatch, mtype
) -> None:
    """The note, the recovery card and the section on the source's changes each said it, and
    on CDC only the notice about the live source too."""
    from dsql_migrator.ui import validation
    from tests.test_ui_validation import _drifted_display

    monkeypatch.setattr(validation, "format_drift", lambda *_a, **_k: _drifted_display())
    differs = TableValidationResult(table="orders", source_row_count=3, target_row_count=2,
                                    row_count_match=False, matched=False)
    body = _validation_page(monkeypatch, _runs, mtype=mtype, orders=differs)
    for header in ("CDC is still streaming — let it catch up, then Re-check",
                   "Source has advanced since the snapshot — expected with CDC"):
        assert header in body
    assert ("Comparing against the live source" in body) is (mtype is CDC_ONLY)
    assert body.count("CDC drain") == 1 and body.count("source writes") == 1
    assert "For a final cut-over check, stop source writes (let CDC drain)" in body


def test_cdc_only_says_how_to_do_the_final_check_while_cdc_does_not_stream(
    monkeypatch,
) -> None:
    body = _validation_page(monkeypatch, _stopped, mtype=CDC_ONLY)
    assert "For the final check, stop source writes and let CDC drain." in body


# ---------------------------------------------------------------------------
# The box on Cut over
# ---------------------------------------------------------------------------


class _Box:
    """The box against an account, with the session's real state and the real poll."""

    def __init__(self, monkeypatch, state=None, *, open_step=None) -> None:
        self.account = _Account(monkeypatch)
        self.state = state or _streaming()
        if state is None:
            self.state.set_cdc_controller(self.account.controller(), ("us-east-1", None))
        self.threads: list = []
        # The sink's lag datapoints, and the logs that only the page's own check may read.
        self.lags: "dict | None" = {}
        self.log_reads: list = []
        for name in ("dlq_errors", "value_conversion_failures"):
            monkeypatch.setattr(
                MskConnectController, name,
                lambda _self, *_a, _name=name, **_k: self.log_reads.append(_name) or [],
            )
        monkeypatch.setattr(
            MskConnectController, "replication_lag_by_table", lambda *_a, **_k: self.lags
        )
        monkeypatch.setattr(
            _cdc_status, "_migration_status_tables", lambda *_a: ["shop.orders", "shop.items"]
        )

        async def io_bound(fn, *args):
            self.threads.append(fn.__name__)
            return fn(*args)

        nicegui = types.ModuleType("nicegui")
        nicegui.run = SimpleNamespace(io_bound=io_bound)
        monkeypatch.setitem(sys.modules, "nicegui", nicegui)
        self.draw(open_step)

    def draw(self, open_step=None) -> None:
        """The box of a page that is drawn, and drawn again."""
        self.ui = _Tree()
        cdc_now.render_cdc_now(
            self.ui, SimpleNamespace(**{**vars(SESSION), "migration_type": BOTH_PHASES}),
            self.state, _Jobs("DONE"), open_step=open_step,
        )

    def poll(self, *, stack_read_at=None) -> None:
        # Nothing read the stack just before: the throttle is as long as the interval.
        self.state._cdc_discovery_monotonic = stack_read_at
        (timer,) = self.ui.nodes("timer")
        timer.parent.children.remove(timer)  # it runs once
        asyncio.run(timer.on_click())

    @property
    def body(self) -> str:
        return " ".join(self.ui.texts)


def _ago(**span) -> LagPoint:
    return LagPoint(ms=2500, at=datetime.now(timezone.utc) - timedelta(**span))


def test_the_box_shows_the_connectors_the_lag_and_the_last_change(monkeypatch) -> None:
    box = _Box(monkeypatch)
    assert "Reading the state of CDC" in box.ui.texts  # nothing was read for this page yet
    assert "CDC is streaming" not in box.ui.texts
    box.lags = {"shop.orders": _ago(seconds=30), "shop.items": _ago(minutes=14)}
    box.poll()
    texts = box.ui.texts
    assert "CDC is streaming" in texts and texts.count("Running") == 2
    assert "Source (→ Kafka)" in texts and "Sink (Kafka → Aurora DSQL)" in texts
    assert "Stream lag now: 2.5s" in texts
    assert "Last change applied: under 1 min ago" in texts
    assert f"Read at {box.state.cdc_status_read_at:%H:%M:%S} UTC" in texts
    # Off the page's own thread, and without the log that its dead-letter check counts.
    assert box.threads == ["_fetch_cdc_status"] and box.log_reads == []


def test_an_idle_sink_is_not_called_drained(monkeypatch) -> None:
    box = _Box(monkeypatch)
    box.lags = {"shop.orders": _ago(minutes=9)}
    box.poll()
    assert "this does not show that every change arrived" in box.body
    assert "Last change applied: 8 min ago" in box.ui.texts
    for word in ("drained", "caught up", "Stream lag now: 2.5s"):
        assert word not in box.body


@pytest.mark.parametrize("call", ["ListConnectors", "GetMetricData"])
def test_a_reading_that_fails_leaves_the_last_good_one_for_a_minute(monkeypatch, call) -> None:
    """Also of the tasks alone: MSK lists a connector as running whose task has stopped."""
    box = _Box(monkeypatch)
    box.lags = {"shop.orders": _ago(seconds=30)}
    box.poll()
    texts, read_at = box.ui.texts, box.state.cdc_status_read_at
    assert "CDC is streaming" in texts and "Stream lag now: 2.5s" in texts
    assert f"Read at {read_at:%H:%M:%S} UTC" in texts
    box.account.denied, box.lags = {call}, None
    for _ in range(3):
        box.poll()  # and each of them asks for the next one
        assert box.ui.texts == texts
    assert box.state.cdc_status_read_error and box.state.cdc_status_read_at == read_at
    # A page that is drawn again now shows that reading too.
    box.draw()
    assert "CDC is streaming" in box.ui.texts and box.ui.texts.count("Running") == 2
    assert f"Read at {read_at:%H:%M:%S} UTC" in box.ui.texts
    # Then it is no longer the state of now.
    read_at -= timedelta(minutes=1)
    box.state.cdc_status_read_at = read_at
    box.poll()
    assert "The state of CDC could not be read" in box.ui.texts
    assert f"ThrottlingException. Last read at {read_at:%H:%M:%S} UTC." in box.body
    assert "CDC is streaming" not in box.ui.texts and "Running" not in box.ui.texts
    # It goes on trying, and a good reading ends the notice.
    box.account.denied, box.lags = set(), {}
    box.poll()
    assert "CDC is streaming" in box.ui.texts
    assert "could not be read" not in box.body


def test_a_lag_that_cannot_be_read_leaves_the_state_of_the_connectors(monkeypatch) -> None:
    box = _Box(monkeypatch)
    box.lags = None
    box.poll()
    assert "Stream lag could not be read" in box.ui.texts
    assert "CDC is streaming" in box.ui.texts and box.ui.texts.count("Running") == 2


@pytest.mark.parametrize("sink, header", [
    ("FAILED", "CDC is stopped"), ("CREATING", "CDC is not copying changes yet"),
])
def test_a_reading_that_fails_does_not_hide_what_is_known(monkeypatch, sink, header) -> None:
    box = _Box(monkeypatch)
    box.account.listed[SINK] = sink
    box.account.denied = {"GetMetricData"}
    box.poll()
    assert header in box.ui.texts and "could not be read" not in box.body
    box.poll()
    assert header in box.ui.texts and "The state of CDC could not be read" in box.ui.texts


def test_a_connector_that_stops_is_seen_although_its_tasks_cannot_be_read(monkeypatch) -> None:
    box = _Box(monkeypatch)
    box.poll()
    assert "CDC is streaming" in box.ui.texts
    box.account.listed[SINK] = "FAILED"
    box.account.denied = {"GetMetricData"}
    box.poll()
    assert "CDC is stopped" in box.ui.texts and "CDC is streaming" not in box.ui.texts


@pytest.mark.parametrize("call", ["ListConnectors", "GetMetricData"])
def test_after_a_restart_the_box_reads_cdc_itself(monkeypatch, call) -> None:
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    assert "Reading the state of CDC" in box.ui.texts and "Running" not in box.ui.texts
    box.account.denied = {call}
    box.poll()  # one that fails is not news yet, and nothing is shown as healthy
    assert "Reading the state of CDC" in box.ui.texts and "Running" not in box.ui.texts
    assert "could not be read" not in box.body
    box.poll()
    assert "The state of CDC could not be read" in box.ui.texts
    assert "ThrottlingException" in box.body and "Running" not in box.ui.texts
    box.account.denied = set()
    box.poll()
    assert "CDC is streaming" in box.ui.texts and box.ui.texts.count("Running") == 2


NOT_READ = "The state of CDC could not be read"


def _nothing_readable(monkeypatch, *, names: bool) -> _Box:
    """After a restart, without the permission to list the connectors. A session that was
    saved before they were created knows no ``names`` of them."""
    state = _after_a_restart(_streaming())
    if not names:
        state.cdc_connector_names = []
    box = _Box(monkeypatch, state)
    box.account.denied = {"ListConnectors"}
    return box


@pytest.mark.parametrize("names", [True, False])
def test_the_notice_stays_while_the_page_is_drawn_again(monkeypatch, names) -> None:
    """Each job of the page draws it again every second or two, and the box with it: the
    notice came and went, or never came. What failed before counts for the new box too."""
    box = _nothing_readable(monkeypatch, names=names)
    box.poll()
    for _ in range(3):
        box.draw()  # which is not one more reading
        assert NOT_READ not in box.ui.texts and "Reading the state of CDC" in box.ui.texts
    box.poll()
    assert NOT_READ in box.ui.texts
    for _ in range(2):
        box.draw()
        assert NOT_READ in box.ui.texts and "ThrottlingException." in box.body
    # A good reading ends the row: one that fails much later is the first again.
    box.account.denied = set()
    box.poll()
    box.draw()
    assert "CDC is streaming" in box.ui.texts
    box.state.cdc_status_read_at -= timedelta(minutes=2)
    box.account.denied = {"ListConnectors"}
    box.poll()
    assert NOT_READ not in box.ui.texts and "Reading the state of CDC" in box.ui.texts


def test_one_failed_reading_of_the_stack_is_counted_once(monkeypatch) -> None:
    """The box of a page that is drawn again asks at once, and is given what the box before
    it read a second ago."""
    box = _nothing_readable(monkeypatch, names=False)
    box.poll()
    for _ in range(3):
        box.draw()
        box.poll(stack_read_at=time.monotonic())
    assert NOT_READ not in box.ui.texts and box.account.stack_reads == 1
    box.poll()
    assert NOT_READ in box.ui.texts


@pytest.mark.parametrize("names", [True, False])
def test_a_reading_that_fails_after_its_box_is_gone_is_counted(monkeypatch, names) -> None:
    """One that takes longer than the page stays as it is: no box would see two of them."""
    box = _nothing_readable(monkeypatch, names=names)
    if names:  # the stack was read, the connectors are asked
        box.state.set_cdc_controller(box.account.controller(), ("us-east-1", None))

    async def _drawn_again_during_the_read() -> None:
        asked, answer = asyncio.Event(), asyncio.Event()
        slow = "_fetch_cdc_status" if names else "_ensure_cdc_controller"

        async def io_bound(fn, *args):
            if fn.__name__ == slow:
                asked.set()
                await answer.wait()
            return fn(*args)

        monkeypatch.setattr(sys.modules["nicegui"].run, "io_bound", io_bound)
        for _ in range(2):
            asked.clear()
            answer.clear()
            box.state._cdc_discovery_monotonic = None
            (timer,) = box.ui.nodes("timer")
            poll = asyncio.create_task(timer.on_click())
            await asked.wait()
            poll.cancel()
            box.draw()
            answer.set()
            await asyncio.wait(asyncio.all_tasks() - {asyncio.current_task()})

    asyncio.run(_drawn_again_during_the_read())
    box.draw()
    assert NOT_READ in box.ui.texts


def test_a_reading_that_breaks_is_one_that_failed(monkeypatch) -> None:
    box = _Box(monkeypatch)

    def _fetch_cdc_status(*_a):
        raise TypeError("unexpected answer")

    monkeypatch.setattr(_cdc_monitoring, "_fetch_cdc_status", _fetch_cdc_status)
    box.poll()
    box.poll()
    assert NOT_READ in box.ui.texts and "The connectors could not be read." in box.body


def test_the_stack_is_not_read_while_the_dead_letter_check_runs(monkeypatch) -> None:
    """The reader that the discovery builds starts at the stored position in the log: while a
    check is on its way, that position is behind, and the records would be counted twice."""
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    assert box.state.begin_cdc_dlq_check()
    box.poll()
    assert "_ensure_cdc_controller" not in box.threads
    # Nothing was tried, so nothing failed.
    assert "Reading the state of CDC" in box.ui.texts and "could not be read" not in box.body
    box.state.finish_cdc_dlq_check()
    box.poll()
    assert "_ensure_cdc_controller" in box.threads and "CDC is streaming" in box.ui.texts


def test_the_stack_read_of_the_box_before_this_one_is_waited_for(monkeypatch) -> None:
    """The page's own checks redraw it while the box reads the stack. The new box does not
    read it again so soon, and has nothing to show yet."""
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    box.poll(stack_read_at=time.monotonic())
    assert box.account.stack_reads == 0
    assert "Reading the state of CDC" in box.ui.texts and "could not be read" not in box.body
    box.poll()
    assert "CDC is streaming" in box.ui.texts


def test_a_poll_ends_when_its_box_is_gone(monkeypatch) -> None:
    """NiceGUI cancels the poll of a box that is redrawn or left, and its ``io_bound`` then
    returns as if it had finished. Going on, the poll would start a timer that nothing ends."""
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    (timer,) = box.ui.nodes("timer")

    async def _leave_during_the_stack_read() -> None:
        reads = asyncio.Event()

        async def io_bound(_fn, *_args):
            reads.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return None

        monkeypatch.setattr(sys.modules["nicegui"].run, "io_bound", io_bound)
        poll = asyncio.create_task(timer.on_click())
        await reads.wait()
        drawn = list(box.ui.nodes())
        poll.cancel()
        with pytest.raises(asyncio.CancelledError):
            await poll
        assert list(box.ui.nodes()) == drawn

    asyncio.run(_leave_during_the_stack_read())


def test_a_connector_that_stops_is_seen_without_a_redraw_of_the_page(monkeypatch) -> None:
    opened: list = []
    box = _Box(monkeypatch, open_step=opened.append)
    (button,) = box.ui.nodes("button")
    box.lags = {"shop.orders": _ago(seconds=70)}
    box.poll()
    assert "Stream lag now: 2.5s" in box.ui.texts
    box.account.stopped_tasks = {SINK}
    box.poll()
    texts = box.ui.texts
    assert "CDC is stopped" in texts and "CDC is streaming" not in texts
    assert "Failed" in texts and texts.count("Running") == 1
    # A sink that applies nothing has no lag of now, however fresh its last one is.
    assert "Stream lag now" not in box.body
    assert "Last change applied: under 1 min ago" in texts
    # The button was not drawn again under the operator's click.
    assert list(box.ui.nodes("button")) == [button]
    box.ui.click("Open the CDC step")
    assert opened == [WorkflowStep.FULL_LOAD]
    assert box.state.active_substep == "cdc" and not box.state.prereq_review_open


def test_a_sink_that_applies_nothing_is_shown(monkeypatch) -> None:
    box = _Box(monkeypatch)
    box.poll()
    monkeypatch.setattr(_cdc_status, "sink_not_applying", lambda _state: True)
    box.poll()
    assert "The sink applies no changes although the source has some." in box.body
    assert "Stream lag now" not in box.body


def test_an_old_reading_is_not_shown_as_the_state_of_now(monkeypatch) -> None:
    state = _streaming()
    state.note_cdc_status_read(datetime.now(timezone.utc) - timedelta(minutes=10))
    box = _Box(monkeypatch, state)
    assert "Reading the state of CDC" in box.ui.texts
    assert "CDC is streaming" not in box.ui.texts


@pytest.mark.parametrize("facts, header", [
    ({}, "CDC is not running"),
    ({"kind": "stop", "phase": "infra", "running": []}, "CDC is stopped"),
])
def test_a_cdc_that_does_not_exist_is_not_polled(monkeypatch, facts, header) -> None:
    box = _Box(monkeypatch, _state(**facts))
    assert header in box.ui.texts and list(box.ui.nodes("timer")) == []


def test_the_box_is_on_cut_over_only_while_cdc_is_part_of_the_migration(monkeypatch) -> None:
    from dsql_migrator.ui import cutover

    for cdc in (True, False):
        page = _cutover(monkeypatch, selected=["a"], report_tables=["a"],
                        mtype=BOTH_PHASES if cdc else LOAD_ONLY)
        monkeypatch.setattr(cutover, "_cdc_in_use", lambda _s, cdc=cdc: cdc)
        page.sessions.get_or_create("s1").set_migration_type(BOTH_PHASES if cdc else LOAD_ONLY)
        page.content(lambda: None)
        assert ("CDC status" in page.ui.texts) is cdc
        if cdc:
            assert page.ui.texts[0] == "CDC status"


# ---------------------------------------------------------------------------
# The reading
# ---------------------------------------------------------------------------


def test_the_cdc_step_still_reads_the_logs(monkeypatch) -> None:
    box = _Box(monkeypatch)
    _cdc_status._fetch_cdc_status(box.state, ["shop.orders"])
    assert box.log_reads == ["dlq_errors", "value_conversion_failures"]


def test_a_poll_without_the_logs_does_not_publish_the_dead_letter_read_of_another(
    monkeypatch,
) -> None:
    """The poll of the CDC step that was left is still between its two log reads when the
    box's poll lands: the dead letters it found are not counted yet."""
    box = _Box(monkeypatch)
    seen: list = []
    dead = CdcConnectorError(table="shop.orders", message="DLQ offset=1: boom", error_code="42804")
    monkeypatch.setattr(MskConnectController, "dlq_errors", lambda *_a, **_k: [dead])
    monkeypatch.setattr(
        MskConnectController, "dlq_read_state", lambda *_a: DlqReadState(ok=True)
    )

    def _box_polls(_self, *_a, **_k):
        box.poll()
        seen.append((box.state.cdc_dlq_last_read, dict(box.state.cdc_dlq_ledger)))
        return []

    monkeypatch.setattr(MskConnectController, "value_conversion_failures", _box_polls)
    fetched = _cdc_status._fetch_cdc_status(box.state, ["shop.orders"])
    assert seen == [(None, {})]
    _cdc_status._apply_cdc_status(box.state, fetched)
    assert box.state.cdc_dlq_last_read.ok and "shop.orders" in box.state.cdc_dlq_ledger


def test_an_operation_on_cdc_forgets_the_last_reading() -> None:
    for forget in (
        lambda s: s.set_cdc_deploy_job_id("job", kind="stop"),
        lambda s: s.adopt_cdc_stack("dsql-cdc-other"),
    ):
        state = _streaming()
        state.note_cdc_status_read(datetime.now(timezone.utc), None)
        state.note_cdc_status_read(datetime.now(timezone.utc), "denied")
        assert state.cdc_status_read_at is not None and state.cdc_status_read_error == "denied"
        assert state.cdc_status_read_failures == 1
        forget(state)
        assert state.cdc_status_read_at is None and state.cdc_status_read_error is None
        assert state.cdc_status_read_failures == 0
