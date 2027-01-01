# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC only has no Full Load: the button in the page header never starts one. It goes on to the
CDC step, and a Full Load from before the type was changed is not hidden."""

from __future__ import annotations

import sys
import types
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    MigrationMode,
    PrerequisiteReport,
    SourceType,
    StepStatus,
)
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration._step_view import data_migration_step_view
from dsql_migrator.ui.workflow import StepView, WorkflowStep, with_status
from tests.test_g12_table_set_after_load import _job, _loaded
from tests.test_g25_wire_r6b import (
    _failed_b,
    _record_new_start_point_runs,
    _RunningJobs,
    _screen,
    _toasts,
)

CDC = MigrationType.CDC_ONLY
DONE, FAILED = StepStatus.DONE, StepStatus.FAILED


def _page(monkeypatch, *, job=None, status=StepStatus.NOT_STARTED, checked=True):
    """The real Data Migration page of a CDC only session, drawn once."""
    s = _screen(monkeypatch, SourceType.MYSQL, job=job, status=status, stack="absent",
                jobs=_RunningJobs({"job-1": job} if job is not None else {}))
    s.state.migration_type = CDC
    if checked:
        s.state.set_prereq_report(
            MigrationMode.CDC, PrerequisiteReport(mode=MigrationMode.CDC, can_proceed=True))
    s.content(lambda: None)
    return s


def _view(s) -> StepView:
    return data_migration_step_view(s.session, s.state, s.jobs)


def test_the_header_goes_on_to_cdc_when_the_page_does(monkeypatch) -> None:
    s = _page(monkeypatch, checked=False)
    view = _view(s)
    # The prerequisites are next, and the page has their button.
    assert (view.label, view.tone, view.action) == ("CDC not started", "neutral", None)
    assert "Continue to CDC" not in s.ui.texts and not view.can_run
    s = _page(monkeypatch)
    view = _view(s)
    assert "Continue to CDC" in s.ui.texts
    assert (view.label, view.action.label) == ("CDC not started", "Continue to CDC")
    assert view.action.disabled_reason is None
    view.action.on_click()
    assert s.state.active_substep == "cdc"
    assert _view(s).action.disabled_reason == "The CDC step is open below."


def test_the_header_offers_only_what_the_last_page_offered(monkeypatch) -> None:
    s = _page(monkeypatch)
    s.state.set_prereq_report(
        MigrationMode.CDC, PrerequisiteReport(mode=MigrationMode.CDC, can_proceed=False))
    s.content(lambda: None)
    assert _view(s).action is None
    # A page that stops before its steps offers nothing either.
    s = _page(monkeypatch)
    monkeypatch.setattr(type(s.session), "has_target", lambda _self: False)
    s.content(lambda: None)
    assert _view(s).action is None


def test_an_automatic_start_asks_for_nothing(monkeypatch) -> None:
    s = _page(monkeypatch)
    s.state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    s.state.cdc_auto_start.arm()
    view = _view(s)
    assert (view.label, view.action, view.can_run) == ("CDC starts by itself", None, False)


@pytest.mark.parametrize("record", ["none", "loaded"])
def test_a_click_on_a_page_from_before_the_type_changed_starts_nothing(
    monkeypatch, record
) -> None:
    job = _loaded() if record == "loaded" else None
    s = _page(monkeypatch, job=job, status=DONE if job else StepStatus.NOT_STARTED)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert runs == [] and s.built == [] and s.jobs.submitted == [] and _toasts(s.ui) == []
    # A dialog asked for here would open later, in a type that has one.
    assert not s.state.pending_full_load_confirm


@pytest.mark.parametrize(
    ("job", "status", "label", "tone"),
    [
        (_job("RUNNING", []), StepStatus.IN_PROGRESS, "In progress", "active"),
        (_failed_b(), FAILED, "1 table not loaded - CDC not started", "bad"),
        (_job("FAILED", []), FAILED, "Full Load failed - CDC not started", "bad"),
        (_loaded(), DONE, "Full Load done - CDC not started", "neutral"),
    ],
)
def test_a_full_load_from_before_the_type_changed_is_shown(
    monkeypatch, job, status, label, tone
) -> None:
    s = _page(monkeypatch, job=job, status=status)
    view = _view(s)
    assert (view.label, view.tone, view.can_run) == (label, tone, False)
    # CDC is next, as on the page: this type cannot load the tables that are left.
    if status is StepStatus.IN_PROGRESS:
        assert view.action is None
    else:
        assert "Continue to CDC" in s.ui.texts and view.action.label == "Continue to CDC"
        assert view.action.disabled_reason is None


def test_a_failed_load_does_not_hide_the_state_of_cdc(monkeypatch) -> None:
    s = _page(monkeypatch, job=_failed_b(), status=FAILED)
    s.state.set_cdc_stack_phase("unstable", status="UPDATE_ROLLBACK_FAILED")
    view = _view(s)
    assert view.label == "1 table not loaded - CDC infrastructure failed - action needed"
    assert view.tone == "bad" and view.action is None


@pytest.mark.parametrize(
    ("view", "buttons"),
    [(StepView("CDC not started", "neutral", can_run=False), []),
     (StepView("CDC not started", "neutral"), ["Start migration"])],
)
def test_a_step_that_has_nothing_to_run_has_no_run_button(monkeypatch, view, buttons) -> None:
    """The real page around the step, with its header."""
    from dsql_migrator.ui import workflow as wf
    from dsql_migrator.ui.session import SessionStore
    from tests.test_s3_bucket_owner import _NoPanel
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui
    fake.run = SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    monkeypatch.setattr(wf, "build_ai_panel", lambda *_a, **_k: _NoPanel())
    sessions = SessionStore()
    session = sessions.get_or_create("s1")
    for done in (WorkflowStep.EVALUATION, WorkflowStep.SCHEMA_CONVERSION):
        session.set_workflow(with_status(session.workflow, done, DONE))
    session.restore_workflow_unlock(True)
    session.set_active_view(WorkflowStep.FULL_LOAD.value)
    wf.build_workflow_sidebar(
        sessions, "s1", app_title="t", version="v", connect_builder=lambda *_a: None,
        step_content={WorkflowStep.FULL_LOAD: lambda _refresh: None},
        step_views={WorkflowStep.FULL_LOAD: lambda: view},
    )
    assert any(el.kind == "label" and el.text == "Data Migration" for el in ui.els)
    runs = {"Start migration", "Re-run migration"}
    assert [el.text for el in ui.els if el.kind == "button" and el.text in runs] == buttons
