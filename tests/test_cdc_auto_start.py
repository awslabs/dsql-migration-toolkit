# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC starts by itself once the Full Load and the CDC infrastructure are both ready."""

from __future__ import annotations

import asyncio
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import MigrationMode, StepStatus, Watermark
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _cdc_auto_start as auto_start
from dsql_migrator.ui.data_migration import _cdc_status, _cdc_ui, _full_load_ui
from dsql_migrator.ui.data_migration._cdc_auto_start import (
    CHOICE_LABEL,
    HELD_HEADER,
    follow_job,
    render_auto_start,
    try_start,
    waits_for,
)
from dsql_migrator.ui.data_migration._cdc_ui import _CdcStartChecks, _first_hold
from dsql_migrator.ui.workflow import WorkflowState, WorkflowStep, with_status
from tests.test_start_dialog_overlay import _confirm, _open
from tests.test_ui_data_migration import _ConfirmDialogUi

# ---------------------------------------------------------------------------
# A job's end
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fails", [False, True])
def test_when_done_calls_back_after_the_last_status(fails) -> None:
    jobs, release, seen = JobManager(), threading.Event(), []

    def work(_handle) -> None:
        release.wait(5)
        if fails:
            raise RuntimeError("no")

    job_id = jobs.submit(work)
    jobs.when_done(job_id, lambda: seen.append(jobs.get_status(job_id).status))
    jobs.when_done(job_id, lambda: 1 / 0)  # a listener's error does not reach the job
    jobs.when_done(job_id, lambda: seen.append("second"))
    assert seen == []
    release.set()
    assert jobs.wait(job_id, timeout=5)
    ended = "FAILED" if fails else "DONE"
    assert seen == [ended, "second"] and jobs.get_status(job_id).status == ended
    # An ended job calls at once; an unknown one never.
    jobs.when_done(job_id, lambda: seen.append("late"))
    jobs.when_done("unknown", lambda: seen.append("never"))
    assert seen == [ended, "second", "late"]


# ---------------------------------------------------------------------------
# The start itself
# ---------------------------------------------------------------------------


class _Jobs:
    """Holds the status of each job by its id."""

    def __init__(self, **status) -> None:
        self.status = status

    def get_status(self, job_id):
        return SimpleNamespace(
            status=self.status[job_id], chunks=[], error_count=0,
            watermark=Watermark(
                snapshot_timestamp=datetime(2026, 10, 1, tzinfo=timezone.utc),
                binlog_file="bin.000007", binlog_position=4,
            ),
        )


class _World:
    """One armed migration; every read of the account and every check is scripted."""

    def __init__(self, monkeypatch, *, load="DONE", phase="infra", hold=None, refusal=None):
        self.state = DataMigrationState()
        self.state.migration_type = MigrationType.FULL_LOAD_AND_CDC
        self.state.job_id = "load"
        self.state.cdc_auto_start.arm()
        self.jobs = _Jobs(load=load)
        self.session = SimpleNamespace(workflow=with_status(
            WorkflowState(), WorkflowStep.FULL_LOAD, StepStatus.IN_PROGRESS))
        self.hold, self.refusal = hold, refusal
        self.phase, self.status = phase, "CREATE_COMPLETE"
        self.reads, self.checks, self.starts = 0, 0, 0
        self.refreshes, self.events = 0, []

        async def io_bound(fn, *args):
            return fn(*args)

        def read_stack(state, _session):
            self.reads += 1
            state.set_cdc_stack_phase(self.phase, status=self.status)

        async def start_hold(*_a, **_k):
            self.checks += 1
            return self.hold() if callable(self.hold) else self.hold

        def start(_ui, state, *_a, on_refused, **_k):
            if self.refusal:
                on_refused(*self.refusal)
                return False
            self.starts += 1
            state.cdc_auto_start.disarm()
            return True

        monkeypatch.setattr("nicegui.run.io_bound", io_bound)
        monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", read_stack)
        monkeypatch.setattr(_cdc_ui, "cdc_start_hold", start_hold)
        monkeypatch.setattr(_cdc_ui, "_start_cdc_deploy", start)
        monkeypatch.setattr(
            _cdc_ui, "_log_cdc_event",
            lambda action, *, status=None, detail="": self.events.append((action, detail)),
        )

    @property
    def auto(self):
        return self.state.cdc_auto_start

    def _refresh(self) -> None:
        self.refreshes += 1

    def run(self) -> None:
        asyncio.run(self.coroutine())

    def coroutine(self):
        return try_start(self.state, self.jobs, session=self.session, inventory=None,
                         refresh=self._refresh)


def test_it_starts_cdc_once_when_both_are_ready(monkeypatch) -> None:
    world = _World(monkeypatch)
    world.run()
    world.run()
    assert world.starts == 1 and not world.auto.armed and world.auto.held is None
    assert world.events == [("CDC started by itself",
                             "the Full Load and the CDC infrastructure are ready")]


def test_it_does_nothing_unless_the_operator_asked(monkeypatch) -> None:
    world = _World(monkeypatch)
    world.auto.disarm()
    world.run()
    assert (world.reads, world.checks, world.starts) == (0, 0, 0)


@pytest.mark.parametrize("load", ["PENDING", "RUNNING", "FAILED", "CANCELLED"])
def test_it_waits_for_a_complete_load(monkeypatch, load) -> None:
    world = _World(monkeypatch, load=load)
    world.run()
    assert world.starts == world.reads == 0 and world.auto.armed and world.auto.held is None
    assert waits_for(world.state, world.jobs, world.session, probed=False) == (
        "every table is loaded")
    # Retry unfinished tables ends in a new job, whose end tries again.
    world.jobs.status["load"] = "DONE"
    world.run()
    assert world.starts == 1


def test_a_load_whose_gap_the_operator_accepted_is_complete(monkeypatch) -> None:
    world = _World(monkeypatch, load="FAILED")
    world.session.workflow = with_status(
        world.session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
    world.run()
    assert world.starts == 1


def test_a_retry_that_runs_is_not_complete_whatever_the_step_says(monkeypatch) -> None:
    world = _World(monkeypatch, load="RUNNING")
    world.session.workflow = with_status(
        world.session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
    world.run()
    assert world.starts == 0


def test_it_waits_while_the_infrastructure_is_deployed(monkeypatch) -> None:
    world = _World(monkeypatch)
    world.state.set_cdc_deploy_job_id("infra", kind="infra")
    world.jobs.status["infra"] = "RUNNING"
    world.run()
    assert world.starts == world.reads == 0 and world.auto.held is None
    world.jobs.status["infra"] = "DONE"
    world.run()
    assert world.starts == 1


def test_without_infrastructure_it_waits_for_the_operator(monkeypatch) -> None:
    world = _World(monkeypatch, phase="absent")
    world.run()
    assert world.starts == world.checks == 0 and world.auto.armed and world.auto.held is None
    assert waits_for(world.state, world.jobs, world.session) == (
        "you have deployed the CDC infrastructure")


def test_a_failed_infrastructure_deploy_is_said(monkeypatch) -> None:
    world = _World(monkeypatch, phase="unstable")
    world.status = "ROLLBACK_COMPLETE"
    world.run()
    header, body = world.auto.held
    assert world.starts == 0 and header == "The CDC infrastructure is not ready"
    assert "ROLLBACK_COMPLETE" in body


def test_a_check_that_warns_holds_the_start_and_is_logged(monkeypatch) -> None:
    world = _World(monkeypatch, hold=("Foreign keys block CDC", "Drop them."))
    world.run()
    assert world.starts == 0 and world.auto.held == ("Foreign keys block CDC", "Drop them.")
    assert world.events == [(HELD_HEADER, "Foreign keys block CDC. Drop them.")]
    assert world.refreshes == 1
    # A later end of a job (a reload that solved it) tries again.
    world.hold = None
    world.run()
    assert world.starts == 1 and world.auto.held is None


def test_a_refused_start_is_said_too(monkeypatch) -> None:
    world = _World(monkeypatch, refusal=("Select at least one table", "None is ticked."))
    world.run()
    assert world.auto.armed and world.auto.held == ("Select at least one table", "None is ticked.")


def test_an_error_in_the_checks_is_not_silent(monkeypatch) -> None:
    def broken():
        raise RuntimeError("boom")

    world = _World(monkeypatch, hold=broken)
    world.run()
    assert world.starts == 0 and world.auto.held is not None and not world.auto.checking


def test_connectors_that_exist_already_need_no_start(monkeypatch) -> None:
    world = _World(monkeypatch)
    world.state.cdc_connector_names = ["source"]
    world.run()
    assert world.starts == world.checks == 0 and not world.auto.armed


def test_turned_off_or_started_over_while_the_checks_run(monkeypatch) -> None:
    world = _World(monkeypatch)
    world.hold = lambda: world.auto.disarm()
    world.run()
    assert world.starts == 0
    world = _World(monkeypatch)
    world.hold = lambda: world.state.__init__()
    world.run()
    assert world.starts == 0


def test_two_jobs_that_end_together_start_cdc_once(monkeypatch) -> None:
    world = _World(monkeypatch)

    async def both() -> None:
        await asyncio.gather(world.coroutine(), world.coroutine())

    asyncio.run(both())
    assert world.starts == 1


def test_a_job_that_ends_during_the_checks_makes_them_run_again(monkeypatch) -> None:
    # The first answer can be from before that job's end.
    world = _World(monkeypatch)
    answers = [("Old", ""), None]

    def hold():
        if len(answers) == 2:
            world.auto.again = True
        return answers.pop(0)

    world.hold = hold
    world.run()
    assert world.checks == 2 and world.starts == 1 and world.auto.held is None


def test_another_migration_type_turns_it_off() -> None:
    state = DataMigrationState()
    state.set_migration_type(MigrationType.FULL_LOAD_AND_CDC)
    state.cdc_auto_start.arm()
    state.set_migration_type(MigrationType.FULL_LOAD_AND_CDC)
    assert state.cdc_auto_start.armed
    state.set_migration_type(MigrationType.CDC_ONLY)
    assert not state.cdc_auto_start.armed


def test_the_end_of_the_load_starts_cdc_without_a_page(monkeypatch) -> None:
    world = _World(monkeypatch, load="RUNNING")
    jobs, release = JobManager(), threading.Event()
    monkeypatch.setattr(auto_start, "_run_on_main_loop", lambda start: asyncio.run(start()))
    world.state.job_id = jobs.submit(lambda _handle: release.wait(5) and None)
    follow_job(world.state, jobs, world.state.job_id, session=world.session, inventory=None,
               refresh=lambda: None)
    assert world.starts == 0
    release.set()
    assert jobs.wait(world.state.job_id, timeout=5)
    assert world.starts == 1


# ---------------------------------------------------------------------------
# What holds it
# ---------------------------------------------------------------------------


def _notice(name):
    return ("H", f"{name} body")


@pytest.mark.parametrize(
    ("found", "held"),
    [
        ({}, None),
        ({"conn_blocker": "no password"}, "no password"),
        ({"uncovered": ["shop.a"]}, "shop.a"),
        ({"newer": (("error", "block", "H", "newer body"), None)}, "newer body"),
        ({"pg_objects_block": _notice("pg")}, "pg body"),
        ({"pg_unread": ["the slot could not be read"]}, "the slot could not be read"),
        ({"network_block": "network body"}, "network body"),
        ({"binlog_gap": "purged"}, "purged"),
        ({"gtid_notice": ("warning", "i", "H", "gtid body")}, "gtid body"),
        ({"gtid_notice": ("info", "i", "H", "gtid body")}, None),
        ({"sp_notice": ("error", "i", "H", "point body")}, "point body"),
        ({"inet_key_notice": [("warning", "H", "inet body")]}, "inet body"),
        ({"reload_notice": _notice("reload")}, "reload body"),
        ({"unfenced_notice": _notice("unfenced")}, "unfenced body"),
        ({"edited_type_notice": _notice("type")}, "type body"),
        ({"trigger_notice": ("H", "trigger body", "ALTER ...")}, "trigger body"),
        ({"overlay_changes": object()}, "statements that it runs"),
        # A stack that continues from its slot, and what only a re-snapshot would meet.
        ({"pg_resumes": True, "pg_resnapshot_unread": ["x"]}, None),
    ],
)
def test_every_block_and_warning_of_the_start_dialog_holds_it(found, held) -> None:
    hold = _first_hold(_CdcStartChecks(**found), MigrationType.FULL_LOAD_AND_CDC)
    assert (hold is None) if held is None else held in hold[1]


def test_no_check_is_forgotten() -> None:
    """A new field of the checks must be judged by _first_hold, or listed here with a reason."""
    import dataclasses
    import inspect

    judged = inspect.getsource(_first_hold)
    not_a_hold = {
        "sp_verdict", "gtid_verdict",  # their notices are judged
        "pg_resumes",  # says how the start continues
        "pg_resnapshot_block", "pg_resnapshot_unread",  # of a remedy inside pg_objects_block
    }
    for field in dataclasses.fields(_CdcStartChecks):
        assert (f"checks.{field.name}" in judged) is (field.name not in not_a_hold), field.name


def test_an_unfinished_check_of_the_page_holds_it(monkeypatch) -> None:
    async def no_checks(*_a, **_k):
        return _CdcStartChecks()

    monkeypatch.setattr(_cdc_ui, "_cdc_start_checks", no_checks)
    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.job_id = "load"
    session = SimpleNamespace(target_config=SimpleNamespace(region="r"), aws_profile=None)

    def hold(jobs=_Jobs(load="DONE")):
        return asyncio.run(_cdc_ui.cdc_start_hold(state, jobs, session=session, inventory=None))

    # The CDC prerequisite checks have not run for this migration.
    assert hold() is not None
    state.set_prereq_gated_mode(MigrationMode.CDC)
    assert hold() is None
    state.cdc_connector_diagnoses = {
        "sink": SimpleNamespace(headline="Out of memory", guidance="Raise the MCU count.")}
    assert hold() == ("The last CDC run stopped: Out of memory", "Raise the MCU count.")
    state.cdc_connector_diagnoses = {}
    session.target_config = None
    assert hold()[0] == "The target is not connected"


# ---------------------------------------------------------------------------
# The Full Load dialog and the page
# ---------------------------------------------------------------------------


def _load_dialog(monkeypatch, migration_type, *, value=True, opens=None):
    state = DataMigrationState()
    state.migration_type = migration_type
    state.set_cdc_stack_phase("absent")
    box = SimpleNamespace(value=value)
    choice = auto_start.render_load_choice

    def render(ui, *args, **kwargs):
        choice(ui, *args, **kwargs)
        return box

    monkeypatch.setattr(_full_load_ui, "render_load_choice", render)
    real = _full_load_ui._open_confirm_dialog_now
    monkeypatch.setattr(_full_load_ui, "_open_confirm_dialog_now",
                        lambda *a, **k: real(*a, **{**k, "open_cdc_deploy": opens}))
    ctx = _open(monkeypatch, state=state, rows=())
    timers = []
    ctx.ui.timer = lambda _s, callback, **_k: timers.append(callback)
    return ctx, timers


def test_the_load_dialog_offers_the_automatic_start_ticked(monkeypatch) -> None:
    ctx, timers = _load_dialog(monkeypatch, MigrationType.FULL_LOAD_AND_CDC, opens="deploy")
    assert (CHOICE_LABEL, True) in ctx.ui.checkboxes
    assert any("its dialog opens when the load has started" in t for t in ctx.ui.texts)
    assert not ctx.state.cdc_auto_start.armed
    _confirm(ctx.ui)
    assert ctx.started and ctx.state.cdc_auto_start.armed and timers == ["deploy"]


def test_unticked_it_leaves_the_start_to_the_operator(monkeypatch) -> None:
    ctx, timers = _load_dialog(
        monkeypatch, MigrationType.FULL_LOAD_AND_CDC, value=False, opens="deploy")
    ctx.state.cdc_auto_start.arm()  # by an earlier load
    _confirm(ctx.ui)
    assert ctx.started and not ctx.state.cdc_auto_start.armed and timers == []


def test_a_full_load_only_migration_is_not_asked(monkeypatch) -> None:
    ctx, timers = _load_dialog(monkeypatch, MigrationType.FULL_LOAD_ONLY, opens="deploy")
    _confirm(ctx.ui)
    assert all(label != CHOICE_LABEL for label, _value in ctx.ui.checkboxes)
    assert not ctx.state.cdc_auto_start.armed and timers == []


def test_a_refused_load_turns_it_off(monkeypatch) -> None:
    # The session goes back to the earlier load, which may be complete.
    from dsql_migrator.ui.data_migration._full_load_engine import FullLoadRefusedError
    from dsql_migrator.ui.data_migration._state import BeforeLoad

    state = DataMigrationState()
    state.job_id, state.before_load = "new", BeforeLoad("old", StepStatus.DONE, StepStatus.DONE)
    state.cdc_auto_start.arm()
    session = SimpleNamespace(workflow=WorkflowState(), set_workflow=lambda _w: None)
    jobs = SimpleNamespace(get_error=lambda _id: f"{FullLoadRefusedError.__name__}: CDC runs")
    assert _full_load_ui.undo_refused_load(session, state, jobs)
    assert state.job_id == "old" and not state.cdc_auto_start.armed


def _page(world, *, timers=None):
    ui = _ConfirmDialogUi()
    ui.timer = lambda _s, callback, **_k: (timers if timers is not None else []).append(callback)
    render_auto_start(ui, world.state, world.jobs, world._refresh, session=world.session,
                      inventory=None)
    return ui


def test_the_page_says_what_it_waits_for_and_turns_it_off(monkeypatch) -> None:
    world = _World(monkeypatch, load="RUNNING", phase="absent")
    world.state.set_cdc_stack_phase("absent")
    world.state.cdc_stack_phase_checked = True
    ui = _page(world)
    assert any(
        "CDC starts by itself when every table is loaded and you have deployed the CDC "
        "infrastructure" in text for text in ui.texts)
    dict(ui.handlers)["Turn off"]()
    assert not world.auto.armed and _page(world).texts == []


def test_the_page_says_why_it_did_not_start(monkeypatch) -> None:
    world = _World(monkeypatch, hold=("Foreign keys block CDC", "Drop them."))
    world.run()
    text = " ".join(_page(world).texts)
    assert HELD_HEADER in text and "Foreign keys block CDC. Drop them." in text


def test_an_open_page_starts_it_when_no_job_did(monkeypatch) -> None:
    # Infrastructure that this session attached to after the load: no job of its own ends.
    world, timers = _World(monkeypatch), []
    world.state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    _page(world, timers=timers)
    asyncio.run(timers[0]())
    assert world.starts == 1


# ---------------------------------------------------------------------------
# The screen: every load is followed
# ---------------------------------------------------------------------------


def _step(monkeypatch, *, job=None, status=StepStatus.NOT_STARTED, stack="absent"):
    """The real Data Migration screen, the callbacks of its Full Load step, and the jobs that
    the automatic start follows."""
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui import data_migration as dm
    from tests.test_g25_wire_r6b import (
        STREAMED,
        _record_new_start_point_runs,
        _RunningJobs,
        _screen,
        _step_callbacks,
    )

    screen = _screen(
        monkeypatch, SourceType.MYSQL, job=job, status=status,
        stack=stack if stack == "absent" else next(iter(STREAMED.values())),
        jobs=_RunningJobs({"job-1": job} if job is not None else {}),
    )
    followed: list = []
    monkeypatch.setattr(dm, "follow_job", lambda _s, _j, job_id, **_k: followed.append(job_id))
    _record_new_start_point_runs(monkeypatch)
    screen.state.cdc_auto_start.arm()
    return screen, _step_callbacks(monkeypatch, screen), followed


def test_a_started_load_is_followed(monkeypatch) -> None:
    screen, step, followed = _step(monkeypatch)
    step["start_full_load"]()
    assert screen.state.job_id is not None and followed == [screen.state.job_id]
    assert screen.state.cdc_auto_start.armed


def test_a_load_that_did_not_start_turns_it_off(monkeypatch) -> None:
    screen, step, followed = _step(monkeypatch, stack="streamed")
    step["start_full_load"]()
    assert followed == [] and not screen.state.cdc_auto_start.armed


def test_a_reload_is_followed_too(monkeypatch) -> None:
    from tests.test_g12_table_set_after_load import _loaded

    screen, step, followed = _step(monkeypatch, job=_loaded(), status=StepStatus.DONE)
    monkeypatch.setattr("dsql_migrator.ui.data_migration.run_full_load_retry", lambda *a, **k: None)
    step["reload_table"]("app.a")
    assert screen.state.job_id != "job-1" and followed == [screen.state.job_id]
    assert screen.state.cdc_auto_start.armed


def test_the_deploy_dialog_opens_itself_only_with_a_known_vpc(monkeypatch) -> None:
    screen, step, _followed = _step(monkeypatch)
    screen.state.set_cdc_infra_inputs({"vpc_id": ""})
    assert step["open_cdc_deploy"]() is None
    screen.state.set_cdc_infra_inputs({"vpc_id": "vpc-1"})
    assert callable(step["open_cdc_deploy"]())


# ---------------------------------------------------------------------------
# The Deploy dialog
# ---------------------------------------------------------------------------


def _deploy_dialog(monkeypatch, *, load, armed, ticked=None):
    """Open the real dialog over a scripted account, and press Deploy. Returns the checkboxes
    it drew and the state."""
    from tests.test_ui_data_migration import _DialogUi, _SimpleSourceSession

    async def io_bound(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr("nicegui.run.io_bound", io_bound)
    monkeypatch.setattr(_cdc_ui, "cdc_deploy_connection_blocker", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_diagnose_for_dialog", lambda *_a, **_k: ("", "discovered", ""))
    monkeypatch.setattr(_cdc_ui, "_source_vpc_warning_for_dialog", lambda *_a, **_k: ("", ""))
    monkeypatch.setattr(_cdc_ui, "_render_cdc_cost_estimate", lambda _ui, **_k: None)
    state = DataMigrationState()
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.set_cdc_infra_inputs({"vpc_id": "vpc-app"})
    state.cdc_auto_start.arm(armed)
    boxes: list = []

    class Ui(_DialogUi):
        def checkbox(self, text="", *, value=False, **_k):
            box = SimpleNamespace(text=text, value=value if ticked is None else ticked)
            boxes.append((text, value))
            return box

    ui, deployed = Ui(), []
    job = _Jobs(load=load).get_status("load") if load else None
    asyncio.run(_cdc_ui._open_cdc_infra_dialog(
        ui, state, lambda: deployed.append(state.cdc_auto_start.armed),
        session=_SimpleSourceSession(), job=job))
    asyncio.run(ui.buttons["Deploy"].on_click())
    assert deployed == [state.cdc_auto_start.armed]
    return boxes, state


def test_a_deploy_during_the_load_keeps_the_choice_of_its_dialog(monkeypatch) -> None:
    label = auto_start.LOAD_AND_DEPLOY_CHOICE_LABEL
    for armed in (True, False):
        boxes, state = _deploy_dialog(monkeypatch, load="RUNNING", armed=armed)
        assert boxes == [(label, armed)] and state.cdc_auto_start.armed is armed


def test_a_deploy_after_the_load_offers_the_start(monkeypatch) -> None:
    boxes, state = _deploy_dialog(monkeypatch, load="DONE", armed=False)
    assert boxes == [(auto_start.DEPLOY_CHOICE_LABEL, True)] and state.cdc_auto_start.armed
    _boxes, state = _deploy_dialog(monkeypatch, load="DONE", armed=True, ticked=False)
    assert not state.cdc_auto_start.armed


def test_a_deploy_before_the_load_leaves_the_question_to_the_load(monkeypatch) -> None:
    boxes, state = _deploy_dialog(monkeypatch, load=None, armed=False)
    assert boxes == [] and not state.cdc_auto_start.armed
