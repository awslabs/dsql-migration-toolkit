# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the screens say about CDC: in the step's header and the sidebar."""

from __future__ import annotations

import asyncio
import sys
import types
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import dsql_migrator.core.cdc_deployer as cdc_deployer
import dsql_migrator.core.msk_connect_controller as msk_connect
from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.cdc_stack_deployer import CdcStackDiscovery
from dsql_migrator.core.models import LoadKind, LoadStatusView, SourceType, StepStatus
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _cdc_monitoring, _cdc_status, _cdc_ui
from dsql_migrator.ui.data_migration._cdc_auto_start import _NOT_READY_HEADER
from dsql_migrator.ui.data_migration._cdc_state import CdcShown, cdc_shown_state
from dsql_migrator.ui.data_migration._step_view import cdc_step_view, data_migration_step_view
from dsql_migrator.ui.design import STATE_TONES
from dsql_migrator.ui.validation import cdc_active_connector_names
from dsql_migrator.ui.workflow import WorkflowState, WorkflowStep, with_status

STACK = "dsql-cdc-app"
SOURCE, SINK = cdc_expected_connector_names(STACK)
BOTH = [SOURCE, SINK]
RUN = {SOURCE: "RUNNING", SINK: "RUNNING"}
# The parameters of an update: a Start's carries the MSK brokers, a Stop's blanks them.
START_UPDATE = {"MskBootstrapServers": "b:9098", "DeploySink": "true"}
STOP_UPDATE = {"MskBootstrapServers": "", "DeploySink": "true"}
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
    committed=False, params=None,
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
        state.set_cdc_deployed_parameters(params)
    state.set_cdc_connector_names(list(names))  # a restored session has these alone
    if running is not None:
        state.set_cdc_controller(object())
        state.set_cdc_connector_running_names(running)
    if tasks is not None:
        _poll_reads(state, tasks)
    return state


def _poll_reads(state, tasks) -> None:
    state.cdc_status_view = LoadStatusView(kind=LoadKind.CDC, connector_states=dict(tasks))
    state.note_cdc_tasks_read(tasks)


def _streaming() -> DataMigrationState:
    return _state(
        kind="start", phase="running", status="UPDATE_COMPLETE", names=BOTH, running=BOTH,
        tasks=RUN,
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
          "names": [SOURCE], "running": [SOURCE], "params": START_UPDATE}, "FAILED",
         CdcShown.STARTING),
        ({"kind": "start", "phase": "unstable", "status": "UPDATE_IN_PROGRESS",
          "running": [], "params": START_UPDATE}, "FAILED", CdcShown.STARTING),
        ({"kind": "start", "phase": "infra", "status": "UPDATE_ROLLBACK_COMPLETE",
          "running": []}, "FAILED", CdcShown.START_FAILED),
        # It runs, or should.
        ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH, "tasks": RUN},
         "DONE", CdcShown.STREAMING),
        ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH,
          "tasks": {SOURCE: "RUNNING", SINK: "FAILED"}}, "DONE", CdcShown.BROKEN),
        ({"kind": "start", "phase": "running", "names": [SOURCE], "running": [SOURCE]}, "DONE",
         CdcShown.BROKEN),
        ({"kind": "start", "phase": "running", "running": []}, "DONE", CdcShown.BROKEN),
        # The operator's own end of it.
        ({"kind": "stop", "phase": "running", "names": BOTH, "running": BOTH}, "RUNNING",
         CdcShown.STOPPING),
        # Its job failed in this process, and the update goes on.
        ({"kind": "stop", "phase": "unstable", "status": "UPDATE_IN_PROGRESS", "names": BOTH,
          "running": BOTH, "params": STOP_UPDATE}, "FAILED", CdcShown.STOPPING),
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
        # Which way the update goes is not known, or it is undone: the connectors that are
        # still listed do not say what comes of it.
        ({"phase": "unstable", "status": "UPDATE_IN_PROGRESS", "names": BOTH, "running": BOTH,
          "tasks": RUN}, None, CdcShown.STACK_BUSY),
        ({"phase": "unstable", "status": "UPDATE_IN_PROGRESS", "running": [],
          "params": {"MskBootstrapServers": "", "DeploySink": "false"}}, None,
         CdcShown.STACK_BUSY),
        ({"phase": "unstable", "status": "UPDATE_ROLLBACK_IN_PROGRESS", "names": BOTH,
          "running": BOTH, "tasks": RUN, "params": START_UPDATE}, None, CdcShown.STACK_BUSY),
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
        # The stack was read, its connectors were not.
        {"started": True, "phase": "running"},
        {"started": True, "phase": "running", "names": BOTH},
        {"started": True, "phase": "infra"},
        # MSK says that both connectors run; whether their tasks do was not read.
        {"kind": "start", "phase": "running", "names": BOTH, "running": BOTH},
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


@pytest.mark.parametrize("page_open", [True, False])
def test_the_stopped_task_of_the_connectors_before_a_repair_is_forgotten(page_open) -> None:
    """Stop CDC and Start CDC repair a stopped task, and the new connectors have the same
    names. Without an open page nothing is read between the two."""
    state, jobs = _streaming(), _Jobs("DONE")
    _poll_reads(state, {SOURCE: "RUNNING", SINK: "FAILED"})
    assert cdc_shown_state(state, jobs) is CdcShown.BROKEN
    for kind, phase, found in (("stop", "infra", []), ("start", "running", BOTH)):
        state._cdc_discovery_monotonic = 1.0
        state.set_cdc_deploy_job_id(f"{kind}-job", kind=kind)
        assert state._cdc_discovery_monotonic is None  # the next draw reads the account
        if kind == "start" or page_open:
            state.set_cdc_stack_phase(phase, status="UPDATE_COMPLETE")
            state.set_cdc_connector_names(found)
            state.set_cdc_connector_running_names(found)
    assert cdc_shown_state(state, jobs) is CdcShown.UNREAD
    assert cdc_active_connector_names(state) == (SOURCE, SINK)
    _poll_reads(state, RUN)
    assert cdc_shown_state(state, jobs) is CdcShown.STREAMING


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
    view = _view(_state(phase="absent"), mtype=CDC_ONLY)
    assert (view.label, view.tone, view.action) == ("CDC not started", "neutral", None)
    assert _view(_streaming(), mtype=CDC_ONLY).label == "CDC is streaming"


def test_full_load_only_never_speaks_of_cdc() -> None:
    assert _view(_streaming(), mtype=LOAD_ONLY) is None


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------


def _page_state(screen) -> str:
    """The state next to the step's title. The page below it does not say it again."""
    assert "Data Migration status:" not in screen.ui.texts
    view = data_migration_step_view(screen.session, screen.state, screen.jobs)
    assert view.label not in screen.ui.texts
    return view.label


def test_the_page_leaves_the_state_to_the_header(monkeypatch) -> None:
    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g25_wire_r6b import _screen

    screen = _screen(
        monkeypatch, SourceType.MYSQL, job=_loaded(), status=StepStatus.DONE, stack="absent"
    )
    screen.content(lambda: None)
    assert _page_state(screen) == "Full Load done - CDC not started"


@pytest.mark.parametrize("shown, mark", [
    (CdcShown.STREAMING, ("check_circle", "positive")),
    (CdcShown.BROKEN, ("error", "negative")),
    (CdcShown.START_FAILED, ("error", "negative")),
    (CdcShown.UNREAD, ("radio_button_unchecked", "grey")),
])
def test_the_cdc_section_has_a_check_mark_only_while_cdc_streams(
    monkeypatch, shown, mark
) -> None:
    from dsql_migrator.ui import data_migration as dm
    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g25_wire_r6b import _screen

    screen = _screen(
        monkeypatch, SourceType.MYSQL, job=_loaded(), status=StepStatus.DONE, stack="absent"
    )
    screen.state.migration_type = BOTH_PHASES
    monkeypatch.setattr(dm, "cdc_shown_state", lambda *_a: shown)
    icons, real = [], screen.ui.icon
    monkeypatch.setattr(
        screen.ui, "icon", lambda name, **k: icons.append((name, k.get("color"))) or real(name, **k)
    )
    titles, label = [], screen.ui.label
    monkeypatch.setattr(
        screen.ui, "label", lambda text="": titles.append((text, len(icons))) or label(text)
    )
    screen.content(lambda: None)
    (drawn,) = {icons[count - 1] for text, count in titles if text == "CDC" and count}
    assert drawn == mark


@pytest.mark.parametrize("mtype", [BOTH_PHASES, LOAD_ONLY])
def test_the_header_of_a_load_that_never_ran_is_not_success(monkeypatch, mtype) -> None:
    from tests.test_g25_wire_r6b import _screen

    # The step is DONE because CDC ran on its own before the type was changed.
    screen = _screen(monkeypatch, SourceType.MYSQL, status=StepStatus.DONE, stack="absent")
    screen.state.migration_type = mtype
    screen.content(lambda: None)
    assert "Data Migration status:" not in screen.ui.texts
    view = data_migration_step_view(screen.session, screen.state, screen.jobs)
    assert (view.label, view.tone) == ("Not started", "neutral")


def test_the_type_card_does_not_promise_that_cdc_opens() -> None:
    from dsql_migrator.ui.data_migration import migration_type_blurb

    for engine in SourceType:
        text = migration_type_blurb(BOTH_PHASES, engine)
        assert "opens automatically" not in text
        assert '"Start CDC when the load is done" ticked, CDC starts by itself' in text
        assert "otherwise you start it on the CDC step" in text


# ---------------------------------------------------------------------------
# What the page reads of the account
# ---------------------------------------------------------------------------


class _Account:
    """An AWS account behind the real controller: one cdc-stack and its connectors."""

    def __init__(self, monkeypatch) -> None:
        self.status, self.params = "UPDATE_COMPLETE", START_UPDATE
        self.listed = dict(RUN)  # MSK's own state of each connector
        self.stopped_tasks: set = set()
        self.silent = False  # CloudWatch answers, without a datapoint
        self.denied: set = set()  # the calls that fail
        self.stack_reads = 0
        monkeypatch.setattr(
            cdc_deployer, "build_cdc_stack_deployer", lambda *_a, **_k: SimpleNamespace(
                describe_stack_or_none=self._describe, list_cdc_stacks=lambda: []
            )
        )
        monkeypatch.setattr(
            msk_connect, "build_msk_connect_controller", lambda *_a, **_k: self.controller()
        )

    def controller(self):
        return msk_connect.MskConnectController("us-east-1", session=self)

    def _describe(self, _name):
        self.stack_reads += 1
        stable = not self.status.endswith("_IN_PROGRESS")
        return CdcStackDiscovery(self.status, self.params, stable)

    def client(self, _service, **_k):
        return SimpleNamespace(
            list_connectors=self._list_connectors, get_metric_data=self._get_metric_data
        )

    def _answer(self, call) -> None:
        if call in self.denied:
            raise RuntimeError("ThrottlingException")

    def _list_connectors(self, **_k):
        self._answer("ListConnectors")
        return {"connectors": [
            {"connectorName": n, "connectorState": s} for n, s in self.listed.items()
        ]}

    def _get_metric_data(self, *, MetricDataQueries, **_k):  # noqa: N803 - boto's name
        self._answer("GetMetricData")
        results = []
        for query in MetricDataQueries:
            metric = query["MetricStat"]["Metric"]
            stopped = metric["Dimensions"][0]["Value"] in self.stopped_tasks
            value = {"RunningTaskCount": not stopped, "ErroredTaskCount": stopped}.get(
                metric["MetricName"], 1
            )
            results.append({"Id": query["Id"], "Values": [] if self.silent else [float(value)]})
        return {"MetricDataResults": results}


SESSION = SimpleNamespace(
    target_config=SimpleNamespace(region="us-east-1", cluster_endpoint="c.dsql.us-east-1.on.aws"),
    source_config=None, aws_profile=None, workflow=None,
)


def _after_a_restart(state) -> DataMigrationState:
    """What a new process knows of ``state``: what the session's snapshot keeps."""
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.session_persistence import (
        apply_session_snapshot,
        capture_session_snapshot,
    )

    evaluation = EvaluationStore().get_or_create("s1")
    conversion = SchemaConversionStore().get_or_create("s1")
    snapshot = capture_session_snapshot(
        "s1", SessionStore().get_or_create("s1"), evaluation, conversion, state
    )
    restored = DataMigrationState()
    apply_session_snapshot(
        snapshot, SessionStore().get_or_create("s1"), evaluation, conversion, restored
    )
    return restored


def _card(state, jobs=None) -> list:
    """The texts of the CDC pipeline card; the second is its badge. Without ``jobs`` its last
    job is forgotten."""
    from tests.test_ui_data_migration import _RecordingUi

    ui = _RecordingUi()
    _cdc_ui._render_cdc_start_action(ui, state, jobs or _Jobs(), lambda: None)
    return ui.texts


@pytest.mark.parametrize(
    "listed",
    [RUN, {SOURCE: "RUNNING", SINK: "DELETING"}, {SOURCE: "DELETING"}, {}],
    ids=["both run", "the sink goes", "one is left", "none is left"],
)
def test_a_stop_goes_on_as_a_stop_after_a_restart(monkeypatch, listed) -> None:
    """The snapshot drops the operation of a Stop, so only the stack says what happens."""
    account, state = _Account(monkeypatch), _streaming()
    state.set_cdc_deploy_job_id("stop-job", kind="stop")
    restored = _after_a_restart(state)
    assert cdc_shown_state(restored, _Jobs()) is CdcShown.UNREAD
    account.status, account.params, account.listed = "UPDATE_IN_PROGRESS", STOP_UPDATE, listed
    _cdc_status._ensure_cdc_controller(restored, SESSION)
    assert cdc_shown_state(restored, _Jobs()) is CdcShown.STOPPING
    texts = _card(restored)
    assert "cdc-stack is busy" in texts and not {"Streaming", "Stop CDC", "Retry CDC"} & set(texts)

    account.status, account.listed = "UPDATE_COMPLETE", {}
    restored._cdc_discovery_monotonic = None
    _cdc_status._ensure_cdc_controller(restored, SESSION)
    assert cdc_shown_state(restored, _Jobs()) is CdcShown.STOPPED


def test_a_start_goes_on_as_a_start_after_a_restart(monkeypatch) -> None:
    account, state = _Account(monkeypatch), _state(kind="start", phase="infra", running=[])
    restored = _after_a_restart(state)
    account.status, account.listed = "UPDATE_IN_PROGRESS", {SOURCE: "RUNNING"}
    _cdc_status._ensure_cdc_controller(restored, SESSION)
    assert cdc_shown_state(restored, _Jobs("FAILED")) is CdcShown.STARTING
    assert "CDC pipeline is incomplete — not streaming" not in _card(restored)


def test_a_start_that_was_refused_at_once_is_said_without_a_click(monkeypatch) -> None:
    """Its job ends before a page was drawn: that draw has nothing but "not read yet", and
    the read after it finds the same stack and no connectors, as before the Start."""
    from tests.test_g12_table_set_after_load import _job, _loaded
    from tests.test_g25_wire_r6b import _screen

    account = _Account(monkeypatch)
    account.params, account.listed = {"MskBootstrapServers": "", "DeploySink": "false"}, {}
    screen = _screen(
        monkeypatch, SourceType.MYSQL, job=_loaded(), status=StepStatus.DONE, stack="absent"
    )
    state, timers = screen.state, []
    screen.ui.timer = lambda _s, call, **_k: timers.append(call) or SimpleNamespace(active=True)
    _cdc_status._ensure_cdc_controller(state, screen.session)  # the automatic start's own read
    state.set_cdc_deploy_job_id("start-job", kind="start")
    state.set_cdc_ops_window_start(None)
    screen.jobs.jobs["start-job"] = _job("FAILED", [])

    drawn = []

    def draw() -> None:
        timers.clear()
        screen.ui.texts.clear()
        screen.content(draw)
        drawn.append(_page_state(screen))

    draw()
    assert drawn == ["CDC state not read yet"]
    for _ in range(2):  # the read, and the one after the redraw
        for call in [t for t in timers if t.__name__ == "_discover_cdc"]:
            asyncio.run(call())
    assert drawn[1:] == ["CDC did not start - action needed"]


# ---------------------------------------------------------------------------
# The poll of the open page
# ---------------------------------------------------------------------------


class _LivePage:
    """Live status below the pipeline card: the real poll against an account."""

    def __init__(self, monkeypatch, state=None) -> None:
        from tests.test_ui_data_migration import _RecordingUi

        self.account = _Account(monkeypatch)
        self.state = _streaming() if state is None else state
        self.state.set_cdc_controller(self.account.controller(), ("us-east-1", None))
        self.redrawn = 0

        async def io_bound(fn, *args):
            return fn(*args)

        nicegui = types.ModuleType("nicegui")
        nicegui.run = SimpleNamespace(io_bound=io_bound)
        monkeypatch.setitem(sys.modules, "nicegui", nicegui)
        page = self

        class _Ui(_RecordingUi):
            def timer(self, _interval, callback, *_a, **_k):
                if callback.__name__ == "_poll_cdc":
                    page.poll_once = callback
                return self._El(self)

        self._ui = _Ui
        self.draw()

    def _refresh(self) -> None:
        self.redrawn += 1
        self.draw()

    def draw(self) -> None:
        self.ui = self._ui()
        _cdc_monitoring._render_cdc_live_monitoring(
            self.ui, self.state, _Jobs("DONE"), session=SESSION, refresh=self._refresh
        )

    def polls(self, times=1) -> None:
        for _ in range(times):
            asyncio.run(self.poll_once())

    @property
    def shown(self):
        return cdc_shown_state(self.state, _Jobs("DONE"))

    @property
    def badge(self):
        return _card(self.state)[1]


@pytest.mark.parametrize("task_only", [True, False])
def test_a_stopped_connector_redraws_the_page_once_and_so_does_its_repair(
    monkeypatch, task_only
) -> None:
    page = _LivePage(monkeypatch)
    page.polls(3)
    assert (page.redrawn, page.account.stack_reads) == (0, 0)
    assert (page.shown, page.badge) == (CdcShown.STREAMING, "Streaming")
    if task_only:  # MSK still says that the connector runs
        page.account.stopped_tasks = {SINK}
    else:
        page.account.listed[SINK] = "FAILED"
    page.polls(3)
    assert (page.redrawn, page.account.stack_reads) == (1, 1)
    assert (page.shown, page.badge) == (CdcShown.BROKEN, "Incomplete")
    assert cdc_active_connector_names(page.state) == (SOURCE,)  # what Validation says runs
    page.account.stopped_tasks, page.account.listed[SINK] = set(), "RUNNING"
    page.polls(3)
    assert (page.redrawn, page.account.stack_reads) == (2, 2)
    assert (page.shown, page.badge) == (CdcShown.STREAMING, "Streaming")
    assert cdc_active_connector_names(page.state) == (SOURCE, SINK)


def test_a_poll_of_a_step_that_was_left_redraws_nothing(monkeypatch) -> None:
    """NiceGUI cancels the poll of a page that is left, and its ``io_bound`` then returns as if
    the read were done. Going on, the poll would redraw the page that is open now."""
    page = _LivePage(monkeypatch)
    page.account.stopped_tasks = {SINK}  # what the poll redraws this page for

    async def _leave_during_the_stack_read() -> None:
        reads = asyncio.Event()

        async def io_bound(fn, *args):
            if fn is not _cdc_status._ensure_cdc_controller:
                return fn(*args)
            reads.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return None

        monkeypatch.setattr(sys.modules["nicegui"].run, "io_bound", io_bound)
        poll = asyncio.create_task(page.poll_once())
        await reads.wait()
        poll.cancel()
        with pytest.raises(asyncio.CancelledError):
            await poll

    asyncio.run(_leave_during_the_stack_read())
    assert page.redrawn == 0


@pytest.mark.parametrize("call", ["ListConnectors", "GetMetricData"])
@pytest.mark.parametrize("stopped", [True, False])
def test_a_read_that_fails_changes_nothing_on_the_page(monkeypatch, call, stopped) -> None:
    """A throttled call or expired credentials say nothing about the connectors. They turned
    a stopped one green, and redrew the page twice each time."""
    page = _LivePage(monkeypatch)
    page.account.stopped_tasks = {SINK} if stopped else set()
    page.polls()
    before = (page.redrawn, page.shown, page.badge, cdc_active_connector_names(page.state))
    assert before[1] is (CdcShown.BROKEN if stopped else CdcShown.STREAMING)
    for _ in range(3):
        page.account.denied = {call}
        page.polls(2)
        page.account.denied = set()
        page.polls()
    assert before == (
        page.redrawn, page.shown, page.badge, cdc_active_connector_names(page.state)
    )


@pytest.mark.parametrize("why", ["no permission", "no datapoint"])
def test_connectors_whose_tasks_were_never_read_are_not_streaming(monkeypatch, why) -> None:
    page = _LivePage(
        monkeypatch, _state(kind="start", phase="running", status="UPDATE_COMPLETE",
                            names=BOTH, running=BOTH)
    )
    page.account.silent = why == "no datapoint"
    page.account.denied = {"GetMetricData"} if why == "no permission" else set()
    page.polls(3)
    page.draw()
    assert (page.redrawn, page.shown, page.badge) == (0, CdcShown.UNREAD, "Not read yet")
    assert page.ui.texts.count("CloudWatch has not reported the state of its task yet.") == 2
    assert "Streaming normally." not in page.ui.texts
    page.account.silent, page.account.denied = False, set()
    page.polls(3)
    assert (page.redrawn, page.shown, page.badge) == (1, CdcShown.STREAMING, "Streaming")


@pytest.mark.parametrize("left", [{SOURCE: "RUNNING"}, {}], ids=["one is gone", "both are"])
def test_a_connector_that_is_gone_redraws_the_page(monkeypatch, left) -> None:
    """Not listed any more is an answer, unlike a list that could not be read."""
    page = _LivePage(monkeypatch)
    page.account.listed = dict(left)
    page.polls()
    assert (page.redrawn, page.shown) == (1, CdcShown.BROKEN)
    assert page.badge == ("Incomplete" if left else "Not streaming")
    assert any(text.startswith("CDC ") and "not streaming" in text for text in _card(page.state))
    # Started again elsewhere: what was read of the earlier connectors' tasks does not count.
    page.account.listed = dict(RUN)
    page.state._cdc_discovery_monotonic = None
    _cdc_status._ensure_cdc_controller(page.state, SESSION)
    assert page.shown is CdcShown.UNREAD


def test_a_change_that_the_second_read_does_not_confirm_redraws_nothing(monkeypatch) -> None:
    page = _LivePage(monkeypatch)
    page.account.stopped_tasks = {SINK}
    monkeypatch.setattr(
        _cdc_status, "_ensure_cdc_controller", lambda state, _session: _poll_reads(state, RUN)
    )
    page.polls()
    assert page.redrawn == 0


def test_the_poll_redraws_the_page_that_the_step_gives_it() -> None:
    import ast
    import inspect

    (call,) = [
        node
        for node in ast.walk(ast.parse(inspect.getsource(_cdc_ui._render_cdc_step)))
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "_render_cdc_live_monitoring"
    ]
    assert {k.arg: ast.unparse(k.value) for k in call.keywords}["refresh"] == "refresh"
