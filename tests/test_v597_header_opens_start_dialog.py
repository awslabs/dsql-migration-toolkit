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
  never asks for the dialog: it runs directly as before, but refuses with a toast naming the
  route through Full load + CDC while a table the last Full Load read in parts awaits CDC's
  replay or column exclusions are in play (it ran over the first and asked, in vain, for a
  dialog CDC only never renders for the second).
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


def _warning_toasts(ui) -> "list[str]":
    assert all(kw.get("type") == "warning" for _text, kw in ui.notified), ui.notified
    return _toasts(ui)


def test_a_cdc_only_header_click_refuses_a_run_over_a_table_read_in_parts(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the click ran a Full Load of every table directly and appended to
    # app.b, which the last MySQL Full Load read in parts, under a new start point. CDC from it
    # never replays the changes before it, and the new record no longer marks app.b, so its rows
    # from several snapshots stayed for good; only the Start dialog drops and reloads it.
    from tests.test_g137_mysql_reader_shards import _split_record

    s = _screen_of(monkeypatch, CDC, job=_split_record(NAMES, split=B), status=StepStatus.DONE)
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert runs == [] and s.built == [] and s.jobs.submitted == []
    assert s.state.pending_full_load_confirm is False
    (toast,) = _warning_toasts(s.ui)
    assert "The Full Load read app.b in parts" in toast
    assert "Switch the migration type to Full load + CDC and re-run the migration there." in toast
    from dsql_migrator.ui.data_migration import cdc_only_header_split_refusal

    assert toast == cdc_only_header_split_refusal([B])


def test_a_cdc_only_header_click_with_column_exclusions_in_play_refuses(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the click asked for the Full Load step's Start dialog, which CDC only
    # never renders: nothing happened, no word said why, and the request stayed armed, so a later
    # switch to Full load + CDC opened the dialog unasked.
    s = _screen_of(monkeypatch, CDC, job=_loaded(), status=StepStatus.DONE)
    s.state.mark_overlay_ledger_in_use()  # an earlier run excluded a column
    active = s.state.active_substep
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert runs == [] and s.built == [] and s.jobs.submitted == []
    assert s.state.pending_full_load_confirm is False and s.state.active_substep == active
    (toast,) = _warning_toasts(s.ui)
    assert "Switch the migration type to Full load + CDC and start the run there." in toast
    from dsql_migrator.ui.data_migration import CDC_ONLY_HEADER_OVERLAY_REFUSAL

    assert toast == CDC_ONLY_HEADER_OVERLAY_REFUSAL
    s.state.migration_type = FLC
    assert _open_header_dialog(monkeypatch, s).opened == 0


@pytest.mark.parametrize("stack", ["stopped", "rolled back"])
@pytest.mark.parametrize("why", ["a table read in parts", "column exclusions"])
def test_on_a_stack_that_has_streamed_the_cdc_only_route_redeploys_first(
    monkeypatch, stack, why
) -> None:
    # FAILS WITHOUT THE FIX: the toast said only to switch to Full load + CDC and re-run there,
    # which that type's new-start-point gate then refused on this stack: the user learned of
    # Delete CDC infrastructure and deploy it again only from a second refusal.
    from dsql_migrator.ui.data_migration import (
        cdc_only_header_overlay_refusal,
        cdc_only_header_split_refusal,
    )
    from dsql_migrator.ui.data_migration._full_load_engine import new_start_point_block

    from tests.test_g25_fl_r6 import STREAMED
    from tests.test_g25_wire_r6b import _screen
    from tests.test_g137_mysql_reader_shards import _split_record

    job = _split_record(NAMES, split=B) if why == "a table read in parts" else _loaded()
    s = _screen(monkeypatch, SourceType.MYSQL, job=job, status=StepStatus.DONE,
                stack=STREAMED[stack], jobs=_RunningJobs({"job-1": job}))
    s.state.migration_type = CDC
    if why == "column exclusions":
        s.state.mark_overlay_ledger_in_use()
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert runs == [] and s.jobs.submitted == []
    (toast,) = _warning_toasts(s.ui)
    assert (
        "This CDC stack has streamed, so a new start point needs new CDC topics: Delete CDC "
        "infrastructure and deploy it again, then switch the migration type to Full load + CDC "
        "and " in toast
    )
    assert toast == (
        cdc_only_header_split_refusal([B], streamed=True) if why == "a table read in parts"
        else cdc_only_header_overlay_refusal(streamed=True)
    )
    # Why the step comes first: Full load + CDC refuses the run on this stack until then.
    s.state.migration_type = FLC
    assert new_start_point_block(s.state, SourceType.MYSQL) is not None


_REDEPLOY_FIRST = {
    "en": "On a CDC stack that has streamed, **Delete CDC infrastructure** and deploy it again first.",
    "ko": "스트리밍한 적이 있는 CDC 스택이면 먼저 **Delete CDC infrastructure** 후 다시 배포하세요.",
    "ja": "ストリーミングしたことのある CDC スタックでは、先に **Delete CDC infrastructure** して"
          "再デプロイしてください。",
}


@pytest.mark.parametrize("lang", list(_REDEPLOY_FIRST))
def test_section_3_8_says_the_cdc_only_route_redeploys_a_stack_that_has_streamed(lang) -> None:
    # The fact: test_on_a_stack_that_has_streamed_the_cdc_only_route_redeploys_first.
    from tests.test_g25_docs import _flat, _has, _page

    section = _page(lang, "03-full-load.md").split(_flat(lang, "## 3.8"), 1)[1]
    assert _has(lang, section, _REDEPLOY_FIRST[lang]), lang


def test_a_cdc_only_header_click_while_cdc_holds_every_full_load_names_that_wait(
    monkeypatch,
) -> None:
    # Guard: while a CDC Start runs (or CDC streams), every Full Load waits (G129, G132), and the
    # click says so first, not the route through Full load + CDC that the CDC lock holds anyway.
    from dsql_migrator.core.models import MigrationJob
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    s = _screen_of(monkeypatch, CDC, job=_loaded(), status=StepStatus.DONE)
    s.state.mark_overlay_ledger_in_use()
    s.jobs.jobs["cdc-1"] = MigrationJob(job_id="cdc-1", status="RUNNING")
    s.state.set_cdc_deploy_job_id("cdc-1", kind="start")
    runs = _record_new_start_point_runs(monkeypatch)
    s.header_run()
    assert runs == [] and s.state.pending_full_load_confirm is False
    assert _warning_toasts(s.ui) == [fl._CDC_OP_WAIT_START["start"]]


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
