# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""From the tables that differ to the dialog that reloads them.

The recovery card of a Full load only migration told the operator to open Data Migration,
open Reload specific tables, find each table and choose Drop & reload. Its button opens that
dialog with the tables ticked -- only when that page offers the dialog at all.

Doubles only: no AWS, no source, no Aurora DSQL, no UI start.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    SourceInventory,
    StepStatus,
    TableDef,
    TargetInventory,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.ui import validation as v
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.evaluation import EvaluationResult
from dsql_migrator.ui.validation import ValidationState
from dsql_migrator.ui.workflow import WorkflowStep, with_status
from tests.test_full_load_step_view import DONE, FAILED, FLC, FLO, _failed_b, _page
from tests.test_g12_table_set_after_load import _c, _job, _loaded
from tests.test_g25_fl import _tick
from tests.test_g25_fl_r6 import RUNNING, _click
from tests.test_g25_wire_r6b import NAMES, _confirm_dialog, _open_header_dialog
from tests.test_ui_validation import _ScreenUi
from tests.test_v597_recovery_checksum_only import _item
from tests.test_validation_identity_sync_phase import _Ui

BUTTON = "Reload these tables…"
TITLE = "Reload selected tables?"


def _report(*items) -> ValidationReport:
    return ValidationReport.build(mode=ValidationMode.CHECKSUM, items=list(items))


def _ok(name):
    return _item(name, checksum=True).model_copy(update={"matched": True})


CHANGED = _report(_item("app.a"), _ok("app.b"))


class _Store:
    def __init__(self, held) -> None:
        self.held = held

    def get_or_create(self, _session_id):
        return self.held

    get = get_or_create


def _inventory() -> SourceInventory:
    return SourceInventory(tables=[
        TableDef(name=n, columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                 primary_key=["id"]) for n in NAMES])


def _both(monkeypatch, report=CHANGED, *, job=None, status=DONE, **kw):
    """The real Data Migration screen and the real Validation screen over one session."""
    import sys

    s = _page(monkeypatch, job or _loaded(), status, **kw)
    s.session.set_migration_type(s.state.migration_type)
    for step in (WorkflowStep.EVALUATION, WorkflowStep.SCHEMA_CONVERSION,
                 WorkflowStep.VALIDATION):
        s.session.set_workflow(with_status(s.session.workflow, step, StepStatus.DONE))
    s.vstate = ValidationState()
    s.vstate.set_result(report)
    s.opened = []
    s.vui = _Ui()
    evaluated = EvaluationResult(
        inventory=_inventory(), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(schemas=[]), target_conflicts=[])
    with monkeypatch.context() as m:
        m.setattr(sys.modules["nicegui"], "ui", s.vui)
        s.validation, _run = v.build_validation_screen(
            _Store(s.session), "s1", job_manager=s.jobs,
            eval_store=_Store(SimpleNamespace(result=evaluated)),
            migration_store=_Store(s.state), validation_store=_Store(s.vstate),
            open_step=s.opened.append)
    return s


def _buttons(s) -> list:
    s.vui.clear()
    s.validation(lambda: None)
    return [cb for text, cb in s.vui.clicks if text == BUTTON]


def _press(s) -> None:
    (click,) = _buttons(s)
    click()


def test_the_button_opens_the_dialog_with_the_changed_tables_ticked(monkeypatch) -> None:
    from dsql_migrator.ui import data_migration as dm

    retried: list = []
    monkeypatch.setattr(dm, "run_full_load_retry",
                        lambda _h, _prior, tables, **_kw: retried.append([t.name for t in tables]))
    s = _both(monkeypatch, _report(_ok("app.a"), _item("app.b")))
    s.state.set_active_substep("prerequisites")
    _press(s)
    assert ("Opens the reload dialog on Data Migration with 1 table ticked and Drop & reload "
            "chosen. Nothing is reloaded until you confirm it there.") in s.vui.texts
    assert s.opened == [WorkflowStep.FULL_LOAD] and s.state.active_substep == "full_load"

    dialog = _open_header_dialog(monkeypatch, s, rows=NAMES)
    assert dialog.opened == 1 and TITLE in dialog.texts
    # app.b first: the ticked ones can be few of many.
    assert [value for _text, value in dialog.checkboxes] == [True, False]
    listed = dialog.texts[dialog.texts.index(TITLE):]
    assert listed.index("app.b") < listed.index("app.a")
    assert s.state.reload_mode == "drop"
    assert "Drop, recreate and load" in dialog.buttons
    _confirm_dialog(dialog)
    ((work,),) = [s.jobs.submitted]
    work(SimpleNamespace(job_id="job-2"))
    assert retried == [["app.b"]]


def test_the_choice_is_used_once(monkeypatch) -> None:
    s = _both(monkeypatch)
    _press(s)
    assert _open_header_dialog(monkeypatch, s, rows=NAMES).opened == 1
    # Later, by hand: nothing opens by itself, nothing is ticked, Append is chosen.
    own = _open_header_dialog(monkeypatch, s, rows=NAMES)
    assert own.opened == 0
    _click(own, "Reload specific tables")
    assert own.opened == 1
    assert [value for _text, value in own.checkboxes] == [False, False]
    assert s.state.reload_mode == "append"


def test_nothing_waits_when_data_migration_cannot_be_opened(monkeypatch) -> None:
    # The apply of the schema is running again: the shell refuses to open Data Migration and
    # says why. The dialog must not open later, when the user goes there for another reason.
    s = _both(monkeypatch)
    (click,) = _buttons(s)
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS))
    click()
    assert s.opened == [WorkflowStep.FULL_LOAD] and s.state.pending_reload_confirm is None


def test_a_dialog_of_another_tab_runs_what_it_shows(monkeypatch) -> None:
    from dsql_migrator.ui import data_migration as dm

    taken: list = []
    monkeypatch.setattr(dm, "run_full_load_retry", lambda *_a, **_kw: None)
    s = _both(monkeypatch)
    own = _open_header_dialog(monkeypatch, s, rows=NAMES)
    _click(own, "Reload specific tables")
    for name in NAMES:
        _tick(own, name, True)
    assert "Append and load" in own.buttons
    # Validation in another tab opens its dialog with Drop & reload chosen.
    s.state.set_reload_mode("drop")
    real = s.state.confirm_exclusion_forced_replace
    monkeypatch.setattr(s.state, "confirm_exclusion_forced_replace",
                        lambda: (taken.append(s.state.reload_mode), real()))
    _confirm_dialog(own)
    assert taken == ["append"]


def _untested(s):
    s.session.set_target_verified(False)


def _vanished(s):
    s.jobs.jobs.clear()


def _reloaded_since(s):
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    s.vstate._compared_run_start = now - timedelta(hours=1)
    s.jobs.jobs["job-1"] = _job("DONE", [_c("app.a", finished_at=now), _c("app.b")])


@pytest.mark.parametrize("kw, change", [
    ({}, _untested),
    ({}, _vanished),
    ({}, _reloaded_since),
    ({"job": _failed_b(), "status": FAILED}, None),
    ({"job": _job("RUNNING", [_c("app.a"), _c("app.b")])}, None),
    ({"job": _job("DONE", [_c("app.a", indexes_pending=True), _c("app.b")])}, None),
    ({"job": _job("DONE", [_c("app.b")])}, None),  # the changed table was not loaded here
    ({"mtype": FLC}, None),
    ({"mtype": FLC, "stack": RUNNING}, None),
    ({"mtype": MigrationType.CDC_ONLY}, None),
], ids=["connection not tested", "no load record", "reloaded since", "unfinished table",
        "load runs", "indexes pending", "not loaded", "full load and cdc", "cdc runs",
        "cdc only"])
def test_no_button_where_the_dialog_is_not_available(monkeypatch, kw, change) -> None:
    s = _both(monkeypatch, **kw)
    if change is not None:
        assert _buttons(s)
        change(s)
    assert _buttons(s) == []
    # The card still says what to do.
    assert "How to recover" in s.vui.texts


def test_the_button_asks_again_when_it_is_clicked(monkeypatch) -> None:
    s = _both(monkeypatch)
    (click,) = _buttons(s)
    _untested(s)
    click()
    assert s.opened == [] and s.state.pending_reload_confirm is None
    assert s.vui.notes == [
        "These tables cannot be reloaded right now. Open Data Migration: its Full Load section "
        "says why."
    ]


def test_the_button_waits_for_the_identity_sequences(monkeypatch) -> None:
    s = _both(monkeypatch)
    s.vstate.set_result(CHANGED, syncing=True)
    s.vstate.job_id = "v-1"
    s.jobs.jobs["v-1"] = SimpleNamespace(status="RUNNING", chunks=[])
    s.jobs.is_cancel_requested = lambda _job_id: False
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.IN_PROGRESS))
    assert _buttons(s) == [] and "Updating identity sequences" in s.vui.body()


def _offer(s, report):
    s.vstate.set_result(report)
    return v._reload_tables_offer(
        s.session, s.vstate, s.state, s.jobs, _inventory(), None)


def test_which_tables_are_ticked(monkeypatch) -> None:
    s = _both(monkeypatch)
    dropped = _item("app.b", target=4, missing=1).model_copy(update={"rows_quarantined": 1})
    unread = _item("app.b", error="denied")
    missing = _item("app.b", target=4, missing=1, checksum=None)
    extra = _item("app.b", target=6, extra=1, checksum=None)
    # Short by exactly the rows the load dropped and reported, or not compared: not ticked.
    assert _offer(s, _report(_item("app.a"), dropped)) == (("app.a",), True)
    assert _offer(s, _report(_item("app.a"), unread)) == (("app.a",), True)
    assert _offer(s, _report(_ok("app.a"), dropped)) is None
    # Append repairs missing rows; a changed or an extra row needs Drop & reload.
    assert _offer(s, _report(_ok("app.a"), missing)) == (("app.b",), False)
    assert _offer(s, _report(_ok("app.a"), extra)) == (("app.b",), True)
    assert _offer(s, _report(_item("app.a"), missing)) == (("app.a", "app.b"), True)


def test_a_card_that_does_not_ask_for_drop_and_reload_has_no_button(monkeypatch) -> None:
    s = _both(monkeypatch, _report(_ok("app.a"), _item("app.b", target=4, missing=1, checksum=None)))
    assert _buttons(s) == [] and "Re-run Full Load to backfill the gap" in s.vui.texts
    s = _both(monkeypatch, _report(_ok("app.a"), _item("app.b", target=6, extra=1)))
    assert len(_buttons(s)) == 1


def test_a_large_schema_is_not_converted_to_draw_the_button(monkeypatch) -> None:
    s = _both(monkeypatch)
    monkeypatch.setattr(v, "conversion_pending", lambda *_a: True)
    monkeypatch.setattr("dsql_migrator.ui.data_migration.retry_added_tables_guard",
                        lambda *_a: pytest.fail("this converts the schema"))
    assert _buttons(s) == []
