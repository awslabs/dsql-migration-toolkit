# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The target browser's refresh after an Apply is not lost when the screen is left early.

Leaving (or redrawing) the screen cancels the read of the target. The refresh was marked as
done before it started, so coming back still showed the target without the new tables.
"""

from __future__ import annotations

import asyncio
import sys
import types

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    SourceConnectionConfig,
    SourceInventory,
    TargetConnectionConfig,
    TargetInventory,
)
from dsql_migrator.ui import evaluation as ev
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.session import SessionStore

from tests.test_ui_data_migration import _ScreenUi

ENDPOINT = "c.dsql.us-east-1.on.aws"


class _Ui(_ScreenUi):
    def __init__(self) -> None:
        super().__init__()
        self.timers: list = []

    def timer(self, _interval, callback=None, *_a, **_k):
        self.timers.append(callback)
        return self._El(self)


@pytest.fixture
def screen(monkeypatch):
    """The Schema Conversion screen with a refresh pending; ``answers`` are its reads."""
    ui = _Ui()
    answers: list = []

    async def io_bound(fn, *args, **kwargs):
        if fn is browse:
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer  # None: cancelled, as NiceGUI gives it
        return fn(*args, **kwargs)

    def browse(_config):
        raise AssertionError("only through io_bound")

    fake = types.ModuleType("nicegui")
    fake.ui, fake.run = ui, types.SimpleNamespace(io_bound=io_bound)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    monkeypatch.setattr(
        ev, "_default_target_browser_factory", lambda _profile: types.SimpleNamespace(browse=browse)
    )
    store, eval_store, conv_store = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
    session = store.get_or_create("s1")
    session.set_source(SourceConnectionConfig(host="a.example", port=3306, database="shop"), None)
    session.set_source_verified(True)
    session.set_target(TargetConnectionConfig(cluster_endpoint=ENDPOINT, region="us-east-1"))
    session.set_target_verified(True)
    eval_state = eval_store.get_or_create("s1")
    eval_state.set_result(
        EvaluationResult(
            inventory=SourceInventory(tables=[]), assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]), target_conflicts=[],
            target_endpoint=ENDPOINT,
        )
    )
    state = conv_store.get_or_create("s1")
    state.pending_target_refresh = True
    content, _runner = sc.build_schema_conversion_screen(
        store, "s1", job_manager=JobManager(), eval_store=eval_store, conv_store=conv_store,
    )

    def draw() -> list:
        ui.timers.clear()
        content(lambda: None)
        return [t for t in ui.timers if getattr(t, "__name__", "") == "refresh_target"]

    return types.SimpleNamespace(draw=draw, answers=answers, state=state, eval_state=eval_state, ui=ui)


def test_a_read_cancelled_by_leaving_the_screen_runs_again_on_return(screen) -> None:
    before = screen.eval_state.result
    (refresh,) = screen.draw()
    screen.answers[:] = [None]
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(refresh())
    assert screen.eval_state.result is before

    read = TargetInventory(schemas=[])
    (refresh,) = screen.draw()
    screen.answers[:] = [read]
    asyncio.run(refresh())
    assert screen.eval_state.result.target_inventory is read
    assert screen.draw() == []  # once


def test_a_read_that_fails_is_reported_once_and_not_repeated(screen) -> None:
    (refresh,) = screen.draw()
    screen.answers[:] = [ConnectionError("no route")]
    asyncio.run(refresh())
    assert any("Could not refresh target" in m for m, _ in screen.ui.notified)
    assert screen.draw() == []
