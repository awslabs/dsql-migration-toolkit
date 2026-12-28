# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A Full Load whose job record is lost ends Failed, with a way to start again.

The step stayed "In progress" for ever: after a restart nothing polled a job that has no
record, and a poll that did run wrote the failure to a step no screen reads. The page then
offered only Stop, which does nothing for such a job.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import SourceType, StepStatus
from dsql_migrator.ui.data_migration import MigrationType, _full_load_ui as fl
from dsql_migrator.ui.workflow import WorkflowStep, get_status

from tests.test_g12_table_set_after_load import _c, _job, _Jobs
from tests.test_g25_wire_r6b import _screen
from tests.test_ui_data_migration import _ScreenUi

LOST = "The Full Load job record was lost"


class _StepUi(_ScreenUi):
    """Draws the Full Load step; keeps its timers."""

    def __init__(self) -> None:
        super().__init__()
        self.timers: list = []

    def timer(self, _interval, callback=None, *_a, **_k):
        self.timers.append(callback)
        return self._El(self)

    def refreshable(self, fn):
        fn.refresh = fn
        return fn


def _load_step(monkeypatch, *, record: bool, fk_running: bool = False):
    from dsql_migrator.ui import data_migration as dm

    job = _job("RUNNING", [_c("app.a", status="IN_PROGRESS"), _c("app.b", status="PENDING")],
               counts={"app.a": 1, "app.b": 1})
    jobs = _Jobs({"job-1": job} if record else {})
    if fk_running:
        jobs.jobs["fk-1"] = SimpleNamespace(job_id="fk-1", status="RUNNING", chunks=[])
    s = _screen(monkeypatch, SourceType.MYSQL, job=job, status=StepStatus.IN_PROGRESS,
                jobs=jobs, stack="absent")
    s.session.set_migration_type(MigrationType.FULL_LOAD_ONLY)
    if fk_running:
        s.state.set_fk_apply_job("fk-1")
    captured: dict = {}
    monkeypatch.setattr(dm, "_render_full_load_step",
                        lambda *a, **kw: captured.update(args=a, kw=kw))

    def _draw() -> _StepUi:
        s.content(lambda: None)
        ui = _StepUi()
        fl._render_full_load_step(ui, *captured["args"][1:], **captured["kw"])
        return ui

    s.draw = _draw
    return s


def _status(s) -> StepStatus:
    return get_status(s.session.workflow, WorkflowStep.FULL_LOAD)


def _polls(ui) -> list:
    return [t for t in ui.timers if getattr(t, "__name__", "") == "_poll_live"]


def _buttons(ui) -> list:
    return [b.text for b in ui.buttons]


def _assert_can_start_again(s, ui) -> None:
    assert _status(s) is StepStatus.FAILED
    assert LOST in (s.state.error or "")
    assert "Start Full Load" in _buttons(ui)
    assert "Stop Full Load" not in _buttons(ui)


def test_a_record_missing_when_the_page_opens_fails_the_step(monkeypatch) -> None:
    s = _load_step(monkeypatch, record=False)
    ui = s.draw()
    _assert_can_start_again(s, ui)


def test_a_record_lost_while_the_page_is_open_fails_the_step(monkeypatch) -> None:
    s = _load_step(monkeypatch, record=True)
    ui = s.draw()
    assert _status(s) is StepStatus.IN_PROGRESS and "Stop Full Load" in _buttons(ui)
    (poll,) = _polls(ui)
    s.jobs.jobs.clear()
    poll()
    _assert_can_start_again(s, s.draw())


def test_the_step_waits_for_a_running_foreign_key_pass(monkeypatch) -> None:
    s = _load_step(monkeypatch, record=True, fk_running=True)
    ui = s.draw()
    del s.jobs.jobs["job-1"]
    s.content(lambda: None)
    assert _status(s) is StepStatus.IN_PROGRESS and s.state.error is None
    # The open page keeps polling, and settles the step once the pass ends.
    _polls(ui)[-1]()
    assert _status(s) is StepStatus.IN_PROGRESS and len(_polls(ui)) == 2
    s.jobs.jobs["fk-1"].status = "DONE"
    _polls(ui)[-1]()
    _assert_can_start_again(s, s.draw())


def test_a_job_that_cannot_be_read_right_now_is_not_a_lost_one(monkeypatch) -> None:
    s = _load_step(monkeypatch, record=True)

    def _unreadable(_job_id):
        raise OSError("try again")

    monkeypatch.setattr(s.jobs, "get_status", _unreadable)
    with pytest.raises(OSError):
        s.content(lambda: None)
    assert _status(s) is StepStatus.IN_PROGRESS and s.state.error is None
