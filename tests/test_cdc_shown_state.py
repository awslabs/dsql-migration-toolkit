# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the screens say about CDC: in the step's header, its status box and the sidebar."""

from __future__ import annotations

import asyncio
import sys
import types
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.models import LoadKind, LoadStatusView, SourceType, StepStatus
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _cdc_monitoring, _cdc_status
from dsql_migrator.ui.data_migration._cdc_auto_start import _NOT_READY_HEADER
from dsql_migrator.ui.data_migration._cdc_state import CdcShown, cdc_shown_state
from dsql_migrator.ui.data_migration._step_view import cdc_step_view
from dsql_migrator.ui.design import STATE_TONES
from dsql_migrator.ui.validation import cdc_active_connector_names
from dsql_migrator.ui.workflow import WorkflowState, WorkflowStep, with_status

STACK = "dsql-cdc-app"
SOURCE, SINK = cdc_expected_connector_names(STACK)
BOTH = [SOURCE, SINK]
CDC_ONLY, LOAD_ONLY, BOTH_PHASES = (
    MigrationType.CDC_ONLY, MigrationType.FULL_LOAD_ONLY, MigrationType.FULL_LOAD_AND_CDC
)


class _Jobs:
    """The CDC operation of this session, when it has one."""

    def __init__(self, status=None) -> None:
        self.status = status

    def get_status(self, _job_id):
        return None if self.status is None else SimpleNamespace(status=self.status)


def _state(
    *, kind=None, phase=None, status=None, names=(), running=None, tasks=None, started=False,
    committed=False,
) -> DataMigrationState:
    """A session: its last CDC operation, then what it read of the account since."""
    state = DataMigrationState()
    state.set_cdc_stack_name(STACK)
    if started or kind in ("start", "stop"):
        state.set_cdc_ops_window_start(datetime(2026, 12, 1, tzinfo=timezone.utc))
    if kind is not None:
        state.set_cdc_deploy_job_id("cdc-job", kind=kind)
    if phase is not None:
        state.set_cdc_stack_phase(phase, status=status)
        state.set_cdc_has_committed_offset(committed)
    state.set_cdc_connector_names(list(names))  # a restored session has these alone
    if running is not None:
        state.set_cdc_controller(object())
        state.set_cdc_connector_running_names(running)
    if tasks is not None:
        _poll_reads(state, tasks)
    return state


def _poll_reads(state, tasks) -> None:
    state.cdc_status_view = LoadStatusView(kind=LoadKind.CDC, connector_states=dict(tasks))


def _streaming() -> DataMigrationState:
    return _state(
        kind="start", phase="running", status="UPDATE_COMPLETE", names=BOTH, running=BOTH,
        tasks={SOURCE: "RUNNING", SINK: "RUNNING"},
    )


# ---------------------------------------------------------------------------
# The state
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "facts, job, shown",
    [
        # Before the first start. A deploy of the infrastructure starts nothing.
        ({}, None, CdcShown.NOT_STARTED),
        ({"phase": "absent"}, None, CdcShown.NOT_STARTED),
        ({"phase": "infra", "running": []}, None, CdcShown.NOT_STARTED),
        ({"kind": "infra", "phase": "absent"}, "RUNNING", CdcShown.NOT_STARTED),
        ({"phase": "unstable", "status": "CREATE_IN_PROGRESS"}, None, CdcShown.NOT_STARTED),
        # A start.
        ({"kind": "start", "phase": "infra", "running": []}, "RUNNING", CdcShown.STARTING),
        ({"kind": "start", "phase": "running", "names": BOTH, "running": [SOURCE]}, "DONE",
         CdcShown.STARTING),
        ({"kind": "start", "phase": "unstable", "status": "UPDATE_IN_PROGRESS",
          "names": [SOURCE], "running": [SOURCE]}, "FAILED", CdcShown.STARTING),
        ({"kind": "start", "phase": "unstable", "status": "UPDATE_IN_PROGRESS",
          "running": []}, "FAILED", CdcShown.STARTING),
        ({"kind": "start", "phase": "infra", "status": "UPDATE_ROLLBACK_COMPLETE",
          "running": []}, "FAILED", CdcShown.START_FAILED),
        # It runs, or should.
        ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH}, "DONE",
         CdcShown.STREAMING),
        ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH,
          "tasks": {SOURCE: "RUNNING", SINK: "FAILED"}}, "DONE", CdcShown.BROKEN),
        ({"kind": "start", "phase": "running", "names": [SOURCE], "running": [SOURCE]}, "DONE",
         CdcShown.BROKEN),
        ({"kind": "start", "phase": "running", "running": []}, "DONE", CdcShown.BROKEN),
        # The operator's own end of it.
        ({"kind": "stop", "phase": "running", "names": BOTH, "running": BOTH}, "RUNNING",
         CdcShown.STOPPING),
        ({"kind": "stop", "phase": "unstable", "status": "UPDATE_IN_PROGRESS", "names": BOTH,
          "running": BOTH}, "FAILED", CdcShown.STOPPING),
        ({"kind": "stop", "phase": "infra", "running": []}, "DONE", CdcShown.STOPPED),
        ({"phase": "infra", "running": [], "committed": True}, None, CdcShown.STOPPED),
        ({"kind": "delete", "phase": "running", "names": BOTH, "running": BOTH}, "RUNNING",
         CdcShown.DELETING),
        ({"phase": "unstable", "status": "DELETE_IN_PROGRESS", "names": BOTH, "running": BOTH},
         None, CdcShown.DELETING),
        ({"kind": "delete", "phase": "absent", "running": [], "started": True}, "DONE",
         CdcShown.DELETED),
        # The stack itself.
        ({"phase": "unstable", "status": "ROLLBACK_COMPLETE"}, None, CdcShown.STACK_FAILED),
        ({"phase": "unstable", "status": "UPDATE_ROLLBACK_IN_PROGRESS", "started": True}, None,
         CdcShown.STACK_BUSY),
    ],
)
def test_the_state_of_cdc(facts, job, shown) -> None:
    assert cdc_shown_state(_state(**facts), _Jobs(job)) is shown


@pytest.mark.parametrize(
    "facts",
    [
        # After a restart: the connectors are remembered, or only that CDC was started.
        {"names": BOTH},
        {"started": True},
        {"kind": "start", "names": BOTH},
        {"kind": "stop"},
        # The stack was read, its connectors were not.
        {"started": True, "phase": "running"},
        {"started": True, "phase": "running", "names": BOTH},
        {"started": True, "phase": "infra"},
    ],
)
def test_what_was_not_read_is_never_shown_as_healthy(facts) -> None:
    shown = cdc_shown_state(_state(**facts), _Jobs("DONE" if "kind" in facts else None))
    assert shown is CdcShown.UNREAD and shown.tone == "neutral"


def test_the_connectors_are_read_again_after_each_operation() -> None:
    state, jobs = _streaming(), _Jobs("DONE")
    assert cdc_shown_state(state, jobs) is CdcShown.STREAMING
    state.set_cdc_deploy_job_id("stop-job", kind="stop")  # done; nothing was read since
    assert cdc_shown_state(state, jobs) is CdcShown.UNREAD


def test_the_automatic_start_is_said_before_the_first_start() -> None:
    state, jobs = _state(phase="infra", running=[]), _Jobs()
    state.cdc_auto_start.arm()
    assert cdc_shown_state(state, jobs) is CdcShown.STARTS_BY_ITSELF
    state.cdc_auto_start.hold(("Foreign keys block CDC", "Drop them."))
    assert cdc_shown_state(state, jobs) is CdcShown.DID_NOT_START_BY_ITSELF
    # Its notice goes away with the failed infrastructure, and so does this.
    state.cdc_auto_start.hold((_NOT_READY_HEADER, ""))
    state.set_cdc_stack_phase("absent")
    assert cdc_shown_state(state, jobs) is CdcShown.NOT_STARTED


def test_an_automatic_start_without_infrastructure_waits_for_the_operator() -> None:
    state = _state(phase="absent", running=[])
    state.cdc_auto_start.arm()
    assert cdc_shown_state(state, _Jobs()) is CdcShown.NOT_STARTED
    state.set_cdc_deploy_job_id("deploy-job", kind="infra")
    assert cdc_shown_state(state, _Jobs("RUNNING")) is CdcShown.STARTS_BY_ITSELF


def test_every_state_has_a_known_tone_and_only_a_running_stream_is_ok() -> None:
    assert {shown.tone for shown in CdcShown} <= set(STATE_TONES)
    assert [shown for shown in CdcShown if shown.tone == "ok"] == [CdcShown.STREAMING]


# ---------------------------------------------------------------------------
# The step's header
# ---------------------------------------------------------------------------


def _view(state, *, mtype=BOTH_PHASES, load=StepStatus.DONE, job=None):
    state.migration_type = mtype
    if mtype is not CDC_ONLY and load is not StepStatus.NOT_STARTED:
        state.job_id = "load"
    session = SimpleNamespace(
        workflow=with_status(WorkflowState(), WorkflowStep.FULL_LOAD, load)
    )
    return cdc_step_view(session, state, _Jobs(job))


def test_after_the_load_the_main_button_goes_on_to_cdc() -> None:
    state = _state(phase="infra", running=[])
    state.prereq_review_open = True
    view = _view(state)
    assert (view.label, view.tone) == ("Full Load done - CDC not started", "neutral")
    assert view.action.label == "Continue to CDC" and view.action.disabled_reason is None
    view.action.on_click()
    assert state.active_substep == "cdc" and not state.prereq_review_open
    # There, it would do nothing.
    assert _view(state).action.disabled_reason == "The CDC step is open below."


def test_an_automatic_start_asks_for_nothing() -> None:
    state = _state(phase="infra", running=[])
    state.cdc_auto_start.arm()
    view = _view(state)
    assert (view.label, view.tone, view.action) == (
        "Full Load done - CDC starts by itself", "active", None
    )


def test_a_start_that_was_held_asks_for_the_operator() -> None:
    state = _state(phase="infra", running=[])
    state.cdc_auto_start.hold(("Foreign keys block CDC", "Drop them."))
    view = _view(state)
    assert (view.label, view.tone) == (
        "Full Load done - CDC did not start by itself", "warning"
    )
    assert view.action.label == "Continue to CDC"


def test_once_cdc_was_started_the_header_says_its_state() -> None:
    view = _view(_streaming())
    assert (view.label, view.tone, view.action) == ("CDC is streaming", "ok", None)
    state = _streaming()
    _poll_reads(state, {SOURCE: "FAILED", SINK: "RUNNING"})
    view = _view(state)
    assert (view.label, view.tone) == ("CDC stopped - action needed", "bad")


@pytest.mark.parametrize("load", [StepStatus.IN_PROGRESS, StepStatus.FAILED])
def test_a_load_that_is_not_complete_is_the_news(load) -> None:
    assert _view(_state(phase="infra", running=[]), load=load) is None
    assert _view(_state(kind="stop", phase="infra", running=[]), load=load, job="DONE") is None


def test_without_a_full_load_only_a_started_cdc_is_said() -> None:
    assert _view(_state(phase="absent"), load=StepStatus.NOT_STARTED) is None
    assert _view(_streaming(), load=StepStatus.NOT_STARTED).label == "CDC is streaming"


def test_cdc_only_says_the_same_without_the_full_load() -> None:
    # A Full Load of this session that ended before the type was changed is not CDC's state.
    view = _view(_state(phase="absent"), mtype=CDC_ONLY)
    assert (view.label, view.tone, view.action) == ("CDC not started", "neutral", None)
    assert _view(_streaming(), mtype=CDC_ONLY).label == "CDC is streaming"


def test_full_load_only_never_speaks_of_cdc() -> None:
    assert _view(_streaming(), mtype=LOAD_ONLY) is None


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------


def _page_state(ui) -> str:
    """The state after "Data Migration status:"."""
    return ui.texts[ui.texts.index("Data Migration status:") + 1]


def test_the_status_box_says_what_the_header_says(monkeypatch) -> None:
    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g25_wire_r6b import _screen

    screen = _screen(
        monkeypatch, SourceType.MYSQL, job=_loaded(), status=StepStatus.DONE, stack="absent"
    )
    screen.content(lambda: None)
    assert _page_state(screen.ui) == "Full Load done - CDC not started"


def test_the_status_box_of_a_load_that_never_ran_is_not_success(monkeypatch) -> None:
    from tests.test_g25_wire_r6b import _screen

    # The step is DONE because CDC ran on its own before the type was changed.
    screen = _screen(monkeypatch, SourceType.MYSQL, status=StepStatus.DONE, stack="absent")
    screen.content(lambda: None)
    assert _page_state(screen.ui) == "Not started"


def test_the_type_card_does_not_promise_that_cdc_opens() -> None:
    from dsql_migrator.ui.data_migration import migration_type_blurb

    for engine in SourceType:
        text = migration_type_blurb(BOTH_PHASES, engine)
        assert "opens automatically" not in text
        assert '"Start CDC when the load is done" ticked, CDC starts by itself' in text
        assert "otherwise you start it on the CDC step" in text


# ---------------------------------------------------------------------------
# The poll of the open page
# ---------------------------------------------------------------------------


class _LivePage:
    """Live status below the pipeline card, with a scripted account."""

    def __init__(self, monkeypatch, state) -> None:
        from tests.test_ui_data_migration import _RecordingUi

        self.state, self.tasks, self.listed = state, {SOURCE: "RUNNING", SINK: "RUNNING"}, BOTH
        self.task_only = False  # a stopped task that MSK's connector list does not show
        self.redrawn = self.reads = 0

        async def io_bound(fn, *args):
            return fn(*args)

        nicegui = types.ModuleType("nicegui")
        nicegui.run = SimpleNamespace(io_bound=io_bound)
        monkeypatch.setitem(sys.modules, "nicegui", nicegui)
        monkeypatch.setattr(
            _cdc_monitoring, "_fetch_cdc_status", lambda *_a: dict(self.tasks)
        )
        monkeypatch.setattr(_cdc_monitoring, "_apply_cdc_status", _poll_reads)
        monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", self._read_connectors)
        page = self

        class _Ui(_RecordingUi):
            def timer(self, _interval, callback, *_a, **_k):
                if callback.__name__ == "_poll_cdc":
                    page.poll_once = callback
                return self._El(self)

        self._ui = _Ui
        self.draw()

    def _read_connectors(self, state, _session) -> None:
        self.reads += 1
        assert state._cdc_discovery_monotonic is None  # not answered from the cache
        state.set_cdc_connector_names(self.listed)
        state.set_cdc_connector_running_names(
            [n for n in self.listed if self.task_only or self.tasks.get(n) == "RUNNING"]
        )

    def _refresh(self) -> None:
        self.redrawn += 1
        self.draw()

    def draw(self) -> None:
        _cdc_monitoring._render_cdc_live_monitoring(
            self._ui(), self.state, _Jobs("DONE"), refresh=self._refresh
        )

    def polls(self, times=1) -> None:
        for _ in range(times):
            self.state._cdc_discovery_monotonic = 1.0
            asyncio.run(self.poll_once())

    @property
    def shown(self):
        return cdc_shown_state(self.state, _Jobs("DONE"))


@pytest.mark.parametrize("task_only", [True, False])
def test_a_stopped_connector_redraws_the_page_once_and_so_does_its_repair(
    monkeypatch, task_only
) -> None:
    page = _LivePage(monkeypatch, _streaming())
    page.task_only = task_only
    page.polls(3)
    assert (page.redrawn, page.reads, page.shown) == (0, 0, CdcShown.STREAMING)
    page.tasks[SINK] = "FAILED"
    page.polls(3)
    assert (page.redrawn, page.reads, page.shown) == (1, 1, CdcShown.BROKEN)
    assert cdc_active_connector_names(page.state) == (SOURCE,)  # what Validation says runs
    page.tasks[SINK] = "RUNNING"
    page.polls(3)
    assert (page.redrawn, page.reads, page.shown) == (2, 2, CdcShown.STREAMING)
    assert cdc_active_connector_names(page.state) == (SOURCE, SINK)


def test_a_connector_that_is_gone_redraws_the_page(monkeypatch) -> None:
    page = _LivePage(monkeypatch, _streaming())
    page.listed, page.tasks = [SOURCE], {SOURCE: "RUNNING"}
    page.polls(2)
    assert (page.redrawn, page.shown) == (1, CdcShown.BROKEN)


def test_a_change_that_the_second_read_does_not_confirm_redraws_nothing(monkeypatch) -> None:
    page = _LivePage(monkeypatch, _streaming())
    page.tasks[SINK] = "FAILED"

    def back_again(state, _session) -> None:
        _poll_reads(state, {SOURCE: "RUNNING", SINK: "RUNNING"})

    monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", back_again)
    page.polls()
    assert page.redrawn == 0


def test_the_poll_redraws_the_page_that_the_step_gives_it() -> None:
    import ast
    import inspect

    from dsql_migrator.ui.data_migration import _cdc_ui

    (call,) = [
        node
        for node in ast.walk(ast.parse(inspect.getsource(_cdc_ui._render_cdc_step)))
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "_render_cdc_live_monitoring"
    ]
    assert {k.arg: ast.unparse(k.value) for k in call.keywords}["refresh"] == "refresh"
