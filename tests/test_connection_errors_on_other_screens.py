# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A lost source is explained in the same words wherever a screen reads it again.

Evaluation, the two Refresh buttons, the prerequisite checks and Fix target schema showed the
driver's raw text inside SQLAlchemy's. Each keeps its own framing and uses the text of the
Connect step. The real screens on the doubles of their own tests.
"""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pymysql
import pytest
from sqlalchemy.exc import OperationalError

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import MigrationMode, SourceConnectionConfig, WorkflowState
from dsql_migrator.core.validator import _connect_cause, _safe_error_message
from dsql_migrator.ui.evaluation import EvaluationState, _install_poll_timer
from tests.test_g12_table_set_after_load import _loaded, _screen
from tests.test_g81_refresh_review import _run_sc_refresh
from tests.test_ui_evaluation import _empty_target, _screen_runner, _target_factory

_SAID = "The source cannot be reached. No connection to "


def _lost() -> OperationalError:
    return OperationalError(
        None, None,
        pymysql.err.OperationalError(2003, "Can't connect to MySQL server on 'h' (timed out)"),
    )


def _only(messages: list) -> str:
    (said,) = [text for text in messages if "cannot be reached" in str(text)]
    assert "pymysql" not in said and "sqlalche.me" not in said
    return said


def _evaluate(monkeypatch, error, *, previous=None, password=None):  # noqa: ANN001, ANN202
    """Run the real Evaluation on a source that raises ``error``: what it then says, before
    and after the screen's own poll, and the detail of the last log line."""
    from dsql_migrator.ui import evaluation

    started = threading.Event()  # the worker settles only the job the session knows

    class _Source:
        def introspect(self, _conn, *, progress=None):  # noqa: ANN001, ANN202
            started.wait(5)
            raise error

    logged: list = []
    monkeypatch.setattr(evaluation, "log_activity", lambda *a, **k: logged.append(k))
    target_factory, _ = _target_factory(_empty_target())
    runner, manager, state, session = _screen_runner(lambda _p: _Source(), target_factory)
    session.set_source(SourceConnectionConfig(host="db"), password)
    state._result = previous
    runner()
    started.set()
    assert manager.wait(state.job_id, timeout=5.0)

    def said() -> str:
        return state.run_notice[2] if previous else state.error

    worker, polls = said(), []
    evaluation._install_poll_timer(
        SimpleNamespace(timer=lambda _seconds, poll: polls.append(poll)),
        manager, session, state, lambda: None,
    )
    polls[0]()
    return worker, said(), logged[-1]["detail"]


@pytest.mark.parametrize("rerun", [False, True])
def test_evaluation_explains_it(monkeypatch, rerun: bool) -> None:
    # A re-run keeps the report of the earlier run, and a notice says why it failed.
    worker, polled, logged = _evaluate(
        monkeypatch, _lost(), previous=object() if rerun else None
    )
    assert worker.startswith(f"{_SAID}db on port 3306")
    assert polled == worker  # the poll does not put the driver's text back
    assert logged == (
        "OperationalError: MySQL error 2003: Can't connect to MySQL server on 'h' (timed out)"
    )


def test_a_new_evaluation_forgets_why_the_last_one_failed() -> None:
    """A run that the stall watchdog ends has no words of its own worker: the poll must show
    the watchdog's message, not the error of the run before."""
    state = EvaluationState()
    state.begin_run()
    state.run_failure = "The source cannot be reached."
    state.job_token, state.job_id = state.begin_run(), "job"
    polls: list = []
    _install_poll_timer(
        SimpleNamespace(timer=lambda _seconds, poll: polls.append(poll)),
        SimpleNamespace(
            get_status=lambda _job: SimpleNamespace(status="FAILED"),
            get_error=lambda _job: "No progress for 600s",
        ),
        SimpleNamespace(workflow=WorkflowState(), set_workflow=lambda _workflow: None),
        state,
        lambda: None,
    )
    polls[0]()
    assert state.error == "No progress for 600s"


def test_evaluation_shows_and_logs_no_password(monkeypatch) -> None:
    error = RuntimeError("bad URL postgresql://app:hunter%2F2@db/shop, or hunter/2")
    for shown in _evaluate(monkeypatch, error, password=SecretValue("hunter/2")):
        assert "bad URL postgresql://***@db/shop, or ***" in shown and "hunter" not in shown


def test_the_schema_conversion_refresh_explains_it(monkeypatch) -> None:
    def lose(_eval_state, _newer_run):
        raise _lost()

    _state, _newer, notified = _run_sc_refresh(monkeypatch, lose)
    said = _only(notified)
    assert said.startswith(f"Could not refresh source: {_SAID}big-a.example on port 3306")


def _data_migration(monkeypatch):  # noqa: ANN202
    """The Data Migration screen, with the callbacks of its two source reads."""
    from dsql_migrator.ui import data_migration as dm

    screen = _screen(monkeypatch, job=_loaded(), selected=["app.a"])
    screen.session.set_source_verified(True)
    screen.session.set_target_verified(True)
    callbacks: dict = {}
    real_panel, real_picker = dm._render_prerequisites_panel, dm._render_table_selection

    def _panel(ui_, state, run_checks, *a, **k):  # noqa: ANN001, ANN202
        callbacks["run_checks"] = run_checks
        return real_panel(ui_, state, run_checks, *a, **k)

    def _picker(*a, **k):  # noqa: ANN202
        callbacks["on_refresh"] = k.get("on_refresh") or callbacks.get("on_refresh")
        return real_picker(*a, **k)

    monkeypatch.setattr(dm, "_render_prerequisites_panel", _panel)
    monkeypatch.setattr(dm, "_render_table_selection", _picker)
    return dm, screen, callbacks


def test_the_prerequisite_checks_explain_it(monkeypatch) -> None:
    class _Checker:
        def check(self, _request, **_k):  # noqa: ANN202
            raise _lost()

    dm, screen, callbacks = _data_migration(monkeypatch)
    monkeypatch.setattr(dm, "build_prerequisite_checker", lambda **_k: _Checker())
    screen.content(lambda: None)
    asyncio.run(callbacks["run_checks"](MigrationMode.FULL_LOAD))
    said = _only([screen.state._error])
    assert said.startswith(f"Prerequisite checks could not complete: {_SAID}h on port 3306")


def test_the_data_migration_refresh_explains_it(monkeypatch) -> None:
    from dsql_migrator.ui import evaluation

    class _Lost:
        def introspect(self, _config):  # noqa: ANN001, ANN202
            raise _lost()

    _dm, screen, callbacks = _data_migration(monkeypatch)
    screen.state.job_id = None  # nothing loaded yet, so the picker offers Refresh
    monkeypatch.setattr(evaluation, "_default_introspector_factory", lambda _pw: _Lost())
    screen.content(lambda: None)
    asyncio.run(callbacks["on_refresh"]())
    said = _only([message for message, _type in screen.ui.notified])
    assert said.startswith(f"Could not refresh objects: {_SAID}h on port 3306")


def test_fix_target_schema_explains_it(monkeypatch) -> None:
    from dsql_migrator.ui import connect
    from tests.test_ui_data_migration import _g4_stub_fix_dialog, _g6_open, _g6_setup

    session, state, _tones, _lines = _g6_setup(monkeypatch)
    _g4_stub_fix_dialog(monkeypatch, source_columns=[("id", "int")], added=set())

    def factory(_password, **_k):  # noqa: ANN001, ANN202
        def refuse(_config):  # noqa: ANN001, ANN202
            raise _lost()
        return refuse

    monkeypatch.setattr(connect, "make_source_engine_factory", factory)
    ui = _g6_open(session, state)
    said = _only([text for text, _type in ui.notes])
    assert said.startswith(f"Could not read the schemas: {_SAID}")


def test_validation_names_the_cause_without_what_sqlalchemy_adds() -> None:
    cause = "MySQL error 2003: Can't connect to MySQL server on 'h' (timed out)"
    assert _connect_cause(_lost()) == cause
    assert _safe_error_message(_lost()) == f"OperationalError: {cause}"
    assert _safe_error_message(TimeoutError()) == "TimeoutError"
    assert _safe_error_message(ValueError("no such column\nDETAIL: row (1)")) == (
        "ValueError: no such column"
    )
