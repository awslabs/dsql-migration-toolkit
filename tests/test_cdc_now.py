# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What Validation and Cut over say about CDC: the note on a comparison, and the live box."""

from __future__ import annotations

import asyncio
import sys
import types
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.models import StepStatus
from dsql_migrator.core.msk_connect_controller import LagPoint, MskConnectController
from dsql_migrator.ui import cdc_now
from dsql_migrator.ui.data_migration import MigrationType, _cdc_status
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
        CdcShown.DID_NOT_START_BY_ITSELF: "CDC is not running",
        CdcShown.START_FAILED: "CDC is not running",
        CdcShown.BROKEN: "CDC is stopped",
        CdcShown.STACK_FAILED: "CDC is stopped",
    }
    assert tone == ("warning" if shown in not_copying else "info")
    if shown in not_copying:  # and where to put it right
        assert header == not_copying[shown] and "on the Data Migration step" in body
    assert ("may be lag, not loss" in header) is (shown is CdcShown.STREAMING)
    # Nothing was to be copied in a migration without CDC.
    alone = cdc_now.cdc_state_note(LOAD_ONLY, shown)
    assert (alone is not None) is (shown is CdcShown.STREAMING)


def _validation_page(monkeypatch, prepare) -> str:
    ui = _Tree()
    s = _g1_screen(monkeypatch, _Fixed(_report(_table("orders"), _table("customers"))),
                   ledger_tables=(), ui=ui, cdc=True)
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


@pytest.mark.parametrize("streams", [True, False])
def test_new_source_writes_are_expected_only_while_cdc_copies_them(monkeypatch, streams) -> None:
    """The section on the source's changes must not say the opposite of the note."""
    from dsql_migrator.ui import validation

    seen = []
    monkeypatch.setattr(
        validation, "_render_drift", lambda _ui, _drift, *, cdc_in_use: seen.append(cdc_in_use)
    )
    _validation_page(monkeypatch, _runs if streams else lambda _state: None)
    assert seen == [streams]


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
        self.ui = _Tree()
        cdc_now.render_cdc_now(
            self.ui, SimpleNamespace(**{**vars(SESSION), "migration_type": BOTH_PHASES}),
            self.state, _Jobs("DONE"), open_step=open_step,
        )

    def poll(self) -> None:
        self.state._cdc_discovery_monotonic = None  # its throttle is as long as the interval
        (timer,) = self.ui.nodes("timer")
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
def test_a_reading_that_fails_is_said_with_its_reason(monkeypatch, call) -> None:
    box = _Box(monkeypatch)
    box.poll()
    assert "CDC is streaming" in box.ui.texts
    read_at = box.state.cdc_status_read_at
    box.account.denied = {call}
    if call == "GetMetricData":
        box.lags = None
    box.poll()
    if call == "ListConnectors":
        assert "The state of CDC could not be read" in box.ui.texts
        assert f"ThrottlingException. Last read at {read_at:%H:%M:%S} UTC." in box.body
        assert "CDC is streaming" not in box.ui.texts and "Running" not in box.ui.texts
    else:
        assert "Stream lag could not be read" in box.ui.texts
    # It goes on trying, and a good reading ends the notice.
    box.account.denied, box.lags = set(), {}
    box.poll()
    assert "CDC is streaming" in box.ui.texts
    assert "could not be read" not in box.body


def test_after_a_restart_the_box_reads_cdc_itself(monkeypatch) -> None:
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    assert "Reading the state of CDC" in box.ui.texts and "Running" not in box.ui.texts
    box.account.denied = {"ListConnectors"}
    box.poll()
    assert "The state of CDC could not be read" in box.ui.texts
    assert "ThrottlingException" in box.body and "Running" not in box.ui.texts
    box.account.denied = set()
    box.poll()
    assert "CDC is streaming" in box.ui.texts and box.ui.texts.count("Running") == 2


def test_the_stack_is_not_read_while_the_dead_letter_check_runs(monkeypatch) -> None:
    """The reader that the discovery builds starts at the stored position in the log: while a
    check is on its way, that position is behind, and the records would be counted twice."""
    box = _Box(monkeypatch, _after_a_restart(_streaming()))
    assert box.state.begin_cdc_dlq_check()
    box.poll()
    assert "_ensure_cdc_controller" not in box.threads
    box.state.finish_cdc_dlq_check()
    box.poll()
    assert "_ensure_cdc_controller" in box.threads


def test_a_connector_that_stops_is_seen_without_a_redraw_of_the_page(monkeypatch) -> None:
    opened: list = []
    box = _Box(monkeypatch, open_step=opened.append)
    (button,) = box.ui.nodes("button")
    box.poll()
    box.account.stopped_tasks = {SINK}
    box.poll()
    texts = box.ui.texts
    assert "CDC is stopped" in texts and "CDC is streaming" not in texts
    assert "Failed" in texts and texts.count("Running") == 1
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


def test_an_operation_on_cdc_forgets_the_last_reading() -> None:
    for forget in (
        lambda s: s.set_cdc_deploy_job_id("job", kind="stop"),
        lambda s: s.adopt_cdc_stack("dsql-cdc-other"),
    ):
        state = _streaming()
        state.note_cdc_status_read(datetime.now(timezone.utc), None)
        state.note_cdc_status_read(datetime.now(timezone.utc), "denied")
        assert state.cdc_status_read_at is not None and state.cdc_status_read_error == "denied"
        forget(state)
        assert state.cdc_status_read_at is None and state.cdc_status_read_error is None
