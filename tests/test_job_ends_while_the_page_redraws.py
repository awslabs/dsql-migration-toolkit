# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A job that ends between a poll's read and the redraw it causes still redraws the page.

The poll read RUNNING and redrew only the live region, which showed the ended job and started
no new poll. The rest of the page then kept "In progress" and the Stop button until the user
reloaded it.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import MigrationJob, StepStatus
from dsql_migrator.core.job_manager import JobNotFoundError
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.data_migration._state import DataMigrationState

from tests.test_full_load_lost_record import _buttons, _load_step, _polls, _status
from tests.test_g12_table_set_after_load import _c, _job


def _ends_after_one_read(monkeypatch, jobs, ended) -> None:
    """The next ``get_status`` still answers RUNNING; every later one sees ``ended``."""
    read = jobs.get_status

    def _get_status(job_id):
        answer = read(job_id)
        monkeypatch.setattr(jobs, "get_status", read)
        if ended is None:
            del jobs.jobs[job_id]
        else:
            jobs.jobs[job_id] = ended
        return answer

    monkeypatch.setattr(jobs, "get_status", _get_status)


@pytest.mark.parametrize(
    "ended, expected",
    [
        (_job("DONE", [_c("app.a"), _c("app.b")], counts={"app.a": 1, "app.b": 1}),
         StepStatus.DONE),
        (_job("CANCELLED", [_c("app.a"), _c("app.b", status="PENDING")],
              counts={"app.a": 1, "app.b": 1}), StepStatus.FAILED),
        (None, StepStatus.FAILED),
    ],
    ids=["done", "stopped", "record lost"],
)
def test_a_full_load_that_ends_during_a_redraw_ends_the_step(
    monkeypatch, ended, expected
) -> None:
    s = _load_step(monkeypatch, record=True)
    ui = s.draw()
    (poll,) = _polls(ui)
    _ends_after_one_read(monkeypatch, s.jobs, ended)
    poll()
    assert _status(s) is StepStatus.IN_PROGRESS  # only the live region was redrawn
    assert len(_polls(ui)) == 2, "one more poll must follow"
    _polls(ui)[-1]()
    assert _status(s) is expected
    redrawn = s.draw()
    assert "Stop Full Load" not in _buttons(redrawn)
    assert _polls(redrawn) == []  # an ended load is not polled


class _LiveUi:
    def __init__(self) -> None:
        self.polls: list = []

    def refreshable(self, fn):
        fn.refresh = fn
        return fn

    def timer(self, _interval, callback, **_kw):
        self.polls.append(callback)


@pytest.mark.parametrize("ended", ["DONE", "FAILED", None])
@pytest.mark.parametrize("first_draw", ["RUNNING", "ended"])
def test_a_cdc_operation_that_ends_during_a_redraw_redraws_the_card(
    monkeypatch, ended, first_draw
) -> None:
    for name in ("render_notice", "_render_deploy_stages", "_render_deploy_log"):
        monkeypatch.setattr(_cdc_ui, name, lambda *_a, **_k: None)
    # The first draw of the live region, and the read of the first poll. Or the job ends before
    # that first draw, after the card read that it runs.
    statuses = ["RUNNING", "RUNNING"] if first_draw == "RUNNING" else []

    def _get_status(job_id):
        status = statuses.pop(0) if statuses else ended
        if status is None:
            raise JobNotFoundError(job_id)
        job = MigrationJob(job_id=job_id)
        job.status = status
        return job

    jobs = SimpleNamespace(get_status=_get_status, get_error=lambda _job_id: None)
    state = DataMigrationState()
    state.set_cdc_deploy_job_id("job-1", kind="infra")
    redraws: list = []
    ui = _LiveUi()
    _cdc_ui._render_cdc_deploy_live(
        ui, state, jobs, lambda: redraws.append(1), card_running=True
    )
    if statuses:
        ui.polls.pop()()
    assert redraws == [] and len(ui.polls) == 1, "one more poll must follow"
    ui.polls.pop()()
    assert redraws == [1] and ui.polls == []
    # The redrawn card shows an ended operation: nothing is polled, so nothing repeats.
    _cdc_ui._render_cdc_deploy_live(ui, state, jobs, lambda: redraws.append(1))
    assert ui.polls == []
