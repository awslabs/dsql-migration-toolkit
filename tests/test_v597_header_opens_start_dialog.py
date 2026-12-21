# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 3: the page header's Start migration / Re-run migration opens the Full Load
step's Start dialog, and a Drop & reload counts only for the run its dialog confirmed.

* When the migration type has a Full Load step (Full load only, Full load + CDC), the page
  header's click opens that step's Start dialog, as the step's own Start Full Load does,
  first run included: the same Append / Drop & reload choice (Append the default), the forced
  reload of a table the last Full Load read in parts, the "CDC from this run's new start point
  needs 'Drop & reload'" line, and the trigger lists. It used to run directly unless a column
  exclusion was in play, and so skipped all of them. In CDC only (no Full Load step) the click
  runs directly as before and never asks for the dialog.
* The Drop & reload choice the dialog's radio records counts only when that dialog's confirm
  hands it over, and only for that run: a cancelled dialog, one lost without a close event (a
  tab reload or a disconnect), and a run no dialog confirmed append. It used to stay armed
  until the next dialog, so the header's direct run dropped the tables an earlier, even a
  cancelled, dialog had chosen to drop.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import SourceType, StepStatus
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration._full_load_ui import _APPEND_NEW_CDC_START_POINT

from tests.test_g12_table_set_after_load import _loaded
from tests.test_g25_wire_r6b import (
    NAMES,
    _confirm_dialog,
    _open_header_dialog,
    _record_new_start_point_runs,
    _RunningJobs,
    _screen,
    _toasts,
)

A, B = NAMES
FLO = MigrationType.FULL_LOAD_ONLY
FLC = MigrationType.FULL_LOAD_AND_CDC
CDC = MigrationType.CDC_ONLY


def _replace_tables(runs) -> "frozenset[str]":
    """The one recorded run's replace set (what the engine drops and recreates)."""
    ((_tables, kwargs),) = runs
    return kwargs["inputs"].replace_tables


def _screen_of(monkeypatch, mtype, *, job=None, status=StepStatus.NOT_STARTED):
    s = _screen(monkeypatch, SourceType.MYSQL, job=job, status=status, stack="absent",
                jobs=_RunningJobs({"job-1": job} if job is not None else {}))
    s.state.migration_type = mtype
    return s


# ---------------------------------------------------------------------------
# 1. The header opens the Start dialog when the type has a Full Load step
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mtype", [FLO, FLC], ids=["Full load only", "Full load + CDC"])
@pytest.mark.parametrize("record", ["first run", "re-run"])
def test_the_page_header_asks_for_the_start_dialog_first_run_included(
    monkeypatch, mtype, record
) -> None:
    # FAILS WITHOUT THE FIX: with no column exclusion in play the click ran the load directly.
    job = _loaded() if record == "re-run" else None
    s = _screen_of(monkeypatch, mtype, job=job,
                   status=StepStatus.DONE if job is not None else StepStatus.NOT_STARTED)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert s.state.pending_full_load_confirm is True
    assert s.state.active_substep == "full_load"
    # Nothing ran at the click: the dialog decides.
    assert runs == [] and s.built == [] and s.jobs.submitted == [] and _toasts(s.ui) == []
    assert s.state.job_id == ("job-1" if job is not None else None)


def test_the_dialog_the_header_opens_is_the_steps_start_dialog(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: no dialog opened (the click had already run the load).
    s = _screen_of(monkeypatch, FLO)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    ui = _open_header_dialog(monkeypatch, s, rows=(A,))
    assert ui.opened == 1 and "Start Full Load?" in ui.texts
    assert s.state.pending_full_load_confirm is False  # opened once
    # The Append / Drop & reload choice over the table holding rows, Append the default.
    assert len(ui.radios) == 1 and s.state.reload_mode == "append"
    ui.radios[0].pick("drop")
    _confirm_dialog(ui)
    # The dialog's Confirm ran the screen's own start: its run drops what the dialog chose.
    assert [tables for tables, _kw in runs] == [NAMES]
    assert _replace_tables(runs) == frozenset({A})


def test_the_header_re_run_drops_and_reloads_a_table_read_in_parts(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the header's direct re-run of every table appended to app.b,
    # which the last Full Load read in parts (a new start point: CDC never replays the changes
    # before it), and never showed the line that CDC from the new start point needs Drop &
    # reload.
    from tests.test_g137_mysql_reader_shards import _split_record

    job = _split_record(NAMES, split="app.b")
    s = _screen_of(monkeypatch, FLC, job=job, status=StepStatus.DONE)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    ui = _open_header_dialog(monkeypatch, s, rows=(A, B))
    assert ui.opened == 1
    assert s.state.exclusion_forced_replace.keys() == {B}
    assert _APPEND_NEW_CDC_START_POINT in ui.texts
    _confirm_dialog(ui)  # Append kept for app.a
    assert [tables for tables, _kw in runs] == [NAMES]
    assert _replace_tables(runs) == frozenset({B})


@pytest.mark.parametrize("record", ["first run", "a Full Load record, step done"])
def test_a_cdc_only_header_click_runs_directly_and_never_asks_for_the_dialog(
    monkeypatch, record
) -> None:
    # Guard: CDC only has no Full Load step to open the dialog on. A Full Load record (from
    # before a switch to CDC only) or a step a streaming CDC only run promoted to DONE (the
    # button then reads Re-run migration) does not change that.
    job = _loaded() if record != "first run" else None
    s = _screen_of(monkeypatch, CDC, job=job,
                   status=StepStatus.DONE if job is not None else StepStatus.NOT_STARTED)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert s.state.pending_full_load_confirm is False
    assert [tables for tables, _kw in runs] == [NAMES]
    assert _replace_tables(runs) == frozenset()


# ---------------------------------------------------------------------------
# 2. A Drop & reload counts once, for the run whose dialog confirmed it
# ---------------------------------------------------------------------------


def test_the_state_counts_the_drop_choice_only_when_a_confirm_handed_it_over() -> None:
    # FAILS WITHOUT THE FIX: take_run_choice returned {"a"} with no confirm.
    state = DataMigrationState()
    state.set_tables_with_data(frozenset({"a"}))
    state.set_reload_mode("drop")
    assert state.take_run_choice() == (frozenset(), None)
    assert state.reload_mode == "append" and state.replace_targets == frozenset()
    state.set_reload_mode("drop")
    state.confirm_exclusion_forced_replace()
    assert state.take_run_choice()[0] == frozenset({"a"})
    assert state.take_run_choice()[0] == frozenset()  # consumed with the confirm
    assert state.reload_mode == "append"


def test_the_dialogs_confirmed_drop_is_its_runs_replace_set_and_only_its(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX (second half): the choice stayed "drop" for every later run.
    from tests.test_start_dialog_overlay import PAGES
    from tests.test_start_dialog_overlay import _open as _overlay_open

    ctx = _overlay_open(monkeypatch, rows=(PAGES,), tables=(PAGES,))
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    _confirm_dialog(ctx.ui)
    assert ctx.started == [frozenset({PAGES})]
    assert ctx.state.take_run_choice() == (frozenset(), None)
    assert ctx.state.reload_mode == "append"


@pytest.mark.parametrize("ending", ["Cancel", "lost without a close event"])
def test_an_unconfirmed_drop_and_reload_never_reaches_a_later_run(monkeypatch, ending) -> None:
    # FAILS WITHOUT THE FIX: the radio wrote "drop" into the session's state and only the next
    # dialog reset it, so a run no dialog confirmed -- here the header's direct run after a
    # switch to CDC only -- dropped app.a.
    s = _screen_of(monkeypatch, FLC)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    ui = _open_header_dialog(monkeypatch, s, rows=(A,))
    ui.radios[0].pick("drop")
    if ending == "Cancel":
        ui.dialogs[-1].close()  # Cancel / Esc / a backdrop click
    assert runs == []
    s.state.migration_type = CDC
    s.header_run()
    assert [tables for tables, _kw in runs] == [NAMES]
    assert _replace_tables(runs) == frozenset()
