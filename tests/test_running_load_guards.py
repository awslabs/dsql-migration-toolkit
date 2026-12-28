# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A running Full Load is stopped by Start over and never doubled by a second start.

* Start over dropped the job id, the only handle Stop Full Load has, and left the load
  writing to Aurora DSQL with no page that showed it. It stops the running Full Load and
  Validation now, and its dialog says what a running load or schema apply does.
* A second confirm of the Start Full Load dialog (a double-click, or a second tab of the
  session) submitted a second load over the same tables.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import sys
import threading
import types
from types import SimpleNamespace

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import SourceType, StepStatus
from dsql_migrator.ui.workflow import WorkflowStep, with_status

from tests.test_g25_wire_r6b import (
    NAMES,
    NEVER_STARTED,
    _confirm_dialog,
    _open_header_dialog,
    _screen,
    _step_callbacks,
    _toasts,
)
from tests.test_ui_data_migration import _FakeMigrator, _tables
from tests.test_workflow import _render_start_over_dialog

ALREADY_RUNNING = "A Full Load is already running"


class _SlowMigrator(_FakeMigrator):
    """Writes until it is cancelled or released, polling as the real loader does."""

    def __init__(self) -> None:
        super().__init__()
        self.release = threading.Event()
        self.started = threading.Event()

    def migrate_table(self, table, *, on_rows=None, should_cancel=None):
        self.migrated.append(table.name)
        self.started.set()
        while not self.release.wait(0.005):
            if should_cancel is not None and should_cancel():
                break
        return 0


@pytest.fixture
def jobs():
    manager = JobManager(stall_timeout_seconds=None)
    slow: list[_SlowMigrator] = []
    yield SimpleNamespace(manager=manager, slow=slow)
    for migrator in slow:
        migrator.release.set()
    for job in manager.list_jobs():
        manager.wait(job.job_id, timeout=5.0)


# ---------------------------------------------------------------------------
# Start over
# ---------------------------------------------------------------------------


def _page(monkeypatch, manager: JobManager, session_id: str):
    """The app's real page builder; returns the app module and the sidebar hooks."""
    from tests.test_ai_panel import _Ui

    fake = types.ModuleType("nicegui")
    fake.ui = _Ui()
    fake.run = SimpleNamespace(io_bound=None, cpu_bound=None)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    from dsql_migrator.ui import app as app_module

    hooks: dict = {}
    monkeypatch.setattr(
        app_module, "build_workflow_sidebar", lambda *_a, **kw: hooks.update(kw)
    )
    monkeypatch.setattr(app_module, "JOB_MANAGER", manager)
    app_module.build_page(app_module.AppConfig(), session_id)
    return app_module, hooks


def test_start_over_stops_the_running_full_load(monkeypatch, jobs) -> None:
    from dsql_migrator.ui.data_migration import run_full_load

    app_module, hooks = _page(monkeypatch, jobs.manager, "so-load")
    logged: list = []
    monkeypatch.setattr(
        "dsql_migrator.core.activity_log.log_activity",
        lambda _category, action, **kw: logged.append((action, kw.get("detail") or "")),
    )
    state = app_module.DATA_MIGRATION_STORE.get_or_create("so-load")
    migrator = _SlowMigrator()
    jobs.slow.append(migrator)
    job_id = state.job_id = jobs.manager.submit(
        lambda handle: run_full_load(
            handle, _tables(), migrator=migrator, error_log=state.error_log
        )
    )
    assert migrator.started.wait(5.0)
    assert hooks["running_jobs_getter"]() == ("full_load",)

    hooks["on_reset"]()

    assert state.job_id is None  # the session no longer shows it, so it must have ended
    assert jobs.manager.wait(job_id, timeout=5.0) is True
    assert jobs.manager.get_status(job_id).status == "CANCELLED"
    assert any(
        action == "stop requested" and "Start over stopped the running Full Load" in detail
        for action, detail in logged
    )
    assert hooks["running_jobs_getter"]() == ()


def test_start_over_stops_the_running_validation_and_names_a_schema_apply(
    monkeypatch, jobs
) -> None:
    app_module, hooks = _page(monkeypatch, jobs.manager, "so-val")
    release = threading.Event()

    def _until_cancelled(handle) -> None:
        while not handle.cancelled and not release.wait(0.005):
            pass

    validation = app_module.VALIDATION_STORE.get_or_create("so-val")
    conversion = app_module.SCHEMA_CONVERSION_STORE.get_or_create("so-val")
    val_id = validation.job_id = jobs.manager.submit(_until_cancelled)
    apply_id = conversion.job_id = jobs.manager.submit(lambda _h: release.wait(5.0))
    try:
        assert hooks["running_jobs_getter"]() == ("schema_apply",)
        hooks["on_reset"]()
        assert jobs.manager.wait(val_id, timeout=5.0) is True
        assert jobs.manager.get_status(val_id).status == "CANCELLED"
        # The apply never polls for a cancel, so the reset does not pretend to stop it.
        assert not jobs.manager.is_cancel_requested(apply_id)
    finally:
        release.set()


def test_the_start_over_dialog_says_what_a_running_load_or_apply_does() -> None:
    quiet = " ".join(_render_start_over_dialog().texts)
    assert "stops a running evaluation, Full Load or validation" in quiet
    assert "A Full Load is still running" not in quiet
    assert "A schema apply is still running" not in quiet

    ui = _render_start_over_dialog(running_jobs=("full_load", "schema_apply"))
    text = " ".join(ui.texts)
    assert "A Full Load is still running" in text
    assert "the rows already written stay in Aurora DSQL" in text
    assert "A schema apply is still running" in text
    assert "It cannot be stopped" in text
    assert ui.click_wired  # a warning, not a block


def test_a_validation_that_ends_after_start_over_writes_nothing_into_the_new_session(
    monkeypatch,
) -> None:
    from dsql_migrator.ui import validation

    from tests.test_ui_validation import _build_runner_with_session, _report

    reached, release = threading.Event(), threading.Event()

    def _past_its_last_cancel_check(_inputs, **_kw):
        reached.set()
        release.wait(5.0)
        return _report()

    monkeypatch.setattr(validation, "run_validation", _past_its_last_cancel_check)
    advanced: list = []
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True,
        sync_sequences=lambda names, **_kw: advanced.extend(names) or {},
    )
    runner()
    job_id = state.job_id
    assert reached.wait(5.0)
    state.__init__()  # what Start over's reset_in_place does to this same object
    release.set()
    assert manager.wait(job_id, timeout=5.0) is True

    assert (state.result, state.progress, state.completed_at) == (None, None, None)
    assert advanced == []  # nor does it advance a sequence for a session that is gone


# ---------------------------------------------------------------------------
# One Full Load at a time
# ---------------------------------------------------------------------------


def _slow_screen(monkeypatch, jobs):
    """The real screen over a real job manager, its load engine replaced by a slow one."""
    from dsql_migrator.ui import data_migration as dm

    migrator = _SlowMigrator()
    jobs.slow.append(migrator)

    def _load(handle, tables, **_kw) -> None:
        for table in tables:
            migrator.migrate_table(table, should_cancel=lambda: handle.cancelled)

    monkeypatch.setattr(dm, "run_full_load", _load)
    monkeypatch.setattr(
        dm, "run_full_load_retry", lambda handle, _prior, tables, **_kw: _load(handle, tables)
    )
    return _screen(
        monkeypatch, SourceType.MYSQL, stack=NEVER_STARTED, jobs=jobs.manager
    ), migrator


def test_confirming_the_start_dialog_twice_runs_one_load(monkeypatch, jobs) -> None:
    screen, migrator = _slow_screen(monkeypatch, jobs)
    screen.header_run()
    dialog = _open_header_dialog(monkeypatch, screen, rows=NAMES)
    _confirm_dialog(dialog)
    first = screen.state.job_id
    assert first is not None

    _confirm_dialog(dialog)  # the second click of a double-click

    assert screen.state.job_id == first
    assert [job.job_id for job in jobs.manager.list_jobs()] == [first]
    assert _toasts(screen.ui) == []  # the user confirmed once, as far as they know
    migrator.release.set()
    assert jobs.manager.wait(first, timeout=5.0) is True
    assert sorted(migrator.migrated) == NAMES


@pytest.mark.parametrize("action", ["start", "reload", "retry"])
def test_a_second_tab_cannot_start_another_load(monkeypatch, jobs, action) -> None:
    screen, migrator = _slow_screen(monkeypatch, jobs)
    first_tab = _step_callbacks(monkeypatch, screen)
    second_tab = _step_callbacks(monkeypatch, screen)  # drawn before any load ran
    first_tab["start_full_load"]()
    running = screen.state.job_id
    assert migrator.started.wait(5.0)
    # What the second tab's dialog hands over at its confirm.
    screen.state.set_exclusion_forced_replace({"app.a": "a changed exclusion"})
    screen.state.confirm_exclusion_forced_replace()

    if action == "start":
        second_tab["start_full_load"]()
    elif action == "reload":
        second_tab["reload_table"]("app.a")
    else:
        second_tab["retry_failed_load"]()

    assert screen.state.job_id == running
    assert len(jobs.manager.list_jobs()) == 1
    (toast,) = [t for t in _toasts(screen.ui) if ALREADY_RUNNING in t]
    assert "Stop Full Load" in toast
    assert screen.state.error is None  # an error would read as the running load having failed
    # A stale tab's confirmed set must not reach the next run.
    assert screen.state.take_run_choice() == (frozenset(), None)


def test_a_load_that_ended_does_not_block_the_next_one(monkeypatch, jobs) -> None:
    screen, migrator = _slow_screen(monkeypatch, jobs)
    callbacks = _step_callbacks(monkeypatch, screen)
    callbacks["start_full_load"]()
    first = screen.state.job_id
    migrator.release.set()
    assert jobs.manager.wait(first, timeout=5.0) is True
    screen.session.set_workflow(
        with_status(screen.session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
    )
    callbacks["start_full_load"]()
    assert screen.state.job_id != first
    assert not any(ALREADY_RUNNING in t for t in _toasts(screen.ui))
