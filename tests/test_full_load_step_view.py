# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""After a Full Load that left something open, the page says so and offers the right button.

* The header said "Failed", or "Success" over dropped rows, and its one button was "Re-run
  migration", which loads every table again. It names the tables that are not loaded and
  offers Retry unfinished tables: the dialog of the Full Load section's own button, disabled
  for the same reasons.
* A click on the header's button showed nothing while the target was read.
* The foreign key card said "The load itself succeeded" above a failed load, with a button
  that puts the keys in place before their rows.
* The same failure text stood at the top and again at the bottom of the page.
* A load that only dropped rows said "Migration failed" above its own "3 rows dropped".

Doubles only: no source, no Aurora DSQL, no AWS.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import SourceType, StepStatus, TableSelection
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration._full_load_ui import CHECKING_TARGET
from dsql_migrator.ui.data_migration._step_view import data_migration_step_view

from tests.test_g12_table_set_after_load import _c, _job, _Jobs, _loaded
from tests.test_g25_fl_r6 import RUNNING, _btn, _click
from tests.test_g25_wire_r6b import NAMES, _confirm_dialog, _open_header_dialog, _screen

FLO = MigrationType.FULL_LOAD_ONLY
FLC = MigrationType.FULL_LOAD_AND_CDC
DONE, FAILED = StepStatus.DONE, StepStatus.FAILED
RETRY_B = "Retry unfinished tables (1)"
ERROR = "FullLoadIncompleteError: 1 table did not load: app.b (connection lost)."


def _failed_b(status="FAILED", **b):
    return _job(status, [_c("app.a"), _c("app.b", status="FAILED", **b)],
                counts={"app.a": 1, "app.b": 1})


def _page(monkeypatch, job, status, *, mtype=FLO, stack="absent", error=None):
    jobs = _Jobs({"job-1": job} if job is not None else {},
                 {"job-1": error} if error else {})
    s = _screen(monkeypatch, SourceType.MYSQL, job=job, status=status, stack=stack, jobs=jobs)
    s.state.job_id = "job-1"
    s.state.migration_type = mtype
    return s


def _view(s):
    return data_migration_step_view(s.session, s.state, s.jobs)


def _shown(s):
    view = _view(s)
    return None if view is None else (view.label, view.tone)


def _draw(s) -> None:
    s.ui.texts.clear()
    s.content(lambda: None)


# ---------------------------------------------------------------------------
# 1. What the step shows
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("job, status, shown", [
    (_failed_b(), FAILED, ("1 table not loaded", "bad")),
    # One that failed, one the run never reached.
    (_job("FAILED", [_c("app.a", status="PENDING"), _c("app.b", status="FAILED")]), FAILED,
     ("2 tables not loaded", "bad")),
    (_failed_b("CANCELLED"), FAILED, ("Stopped - 1 table not loaded", "warning")),
    # Stopped after the last row: what follows the rows did not run.
    (_job("CANCELLED", [_c("app.a"), _c("app.b")]), FAILED, ("Stopped", "warning")),
    (_job("FAILED", [_c("app.a", rows_quarantined=1), _c("app.b", rows_quarantined=2)]), FAILED,
     ("Loaded - 3 rows dropped", "warning")),
    # Accepted: the step is done and its later steps open, and the rows are still missing.
    (_job("FAILED", [_c("app.a", rows_quarantined=1), _c("app.b")]), DONE,
     ("Loaded - 1 row dropped", "warning")),
    (_job("DONE", [_c("app.a", rows_quarantined=1200), _c("app.b")]), DONE,
     ("Loaded - 1,200 rows dropped", "warning")),
    (_job("FAILED", [_c("app.a"), _c("app.b", indexes_pending=True)]), FAILED,
     ("1 table without secondary indexes", "warning")),
    # Nothing to add to the status: loaded, running, or a failure after every table loaded.
    (_loaded(), DONE, None),
    (_job("RUNNING", [_c("app.a"), _c("app.b", status="PENDING")]), StepStatus.IN_PROGRESS, None),
    # It ended while another step was open: this page has not read it yet.
    (_failed_b(), StepStatus.IN_PROGRESS, ("1 table not loaded", "bad")),
    (_loaded(), StepStatus.IN_PROGRESS, ("Finished - open this step", "neutral")),
    (_job("FAILED", [_c("app.a"), _c("app.b")]), FAILED, None),
])
def test_the_step_shows_what_a_finished_load_left_open(monkeypatch, job, status, shown) -> None:
    assert _shown(_page(monkeypatch, job, status)) == shown


def test_a_table_that_is_no_longer_selected_is_not_counted(monkeypatch) -> None:
    s = _page(monkeypatch, _failed_b(), DONE)
    s.state.set_selection(TableSelection(selected_tables=["app.a"]))
    assert _shown(s) is None
    s = _page(monkeypatch, _failed_b("CANCELLED"), DONE)
    s.state.set_selection(TableSelection(selected_tables=["app.a"]))
    assert _shown(s) is None


def test_the_view_waits_for_nothing(monkeypatch) -> None:
    # The live selection may first convert the whole schema, which is seconds for a large one,
    # and every step's page asks for this view. The selection drawn last does.
    s = _page(monkeypatch, _failed_b(), FAILED)
    s.state.set_selection(TableSelection(selected_tables=["app.a"]))
    monkeypatch.setattr(s.state, "exclusion_inputs", lambda: pytest.fail("a live read"))
    assert _shown(s) is None  # not drawn yet: the stored selection
    s.state.set_resolved_selection(NAMES)
    assert _shown(s) == ("1 table not loaded", "bad")


def test_rows_dropped_by_the_load_stay_in_view_until_cdc_starts(monkeypatch) -> None:
    job = _job("FAILED", [_c("app.a", rows_quarantined=3), _c("app.b")])
    s = _page(monkeypatch, job, DONE, mtype=FLC)
    assert _shown(s) == ("Loaded - 3 rows dropped - CDC not started", "warning")
    assert _view(s).action.label == "Continue to CDC"
    # A load that is still to be finished: nothing about CDC yet.
    s = _page(monkeypatch, _failed_b(), FAILED, mtype=FLC)
    assert _shown(s) == ("1 table not loaded", "bad")


def test_dropped_rows_alone_do_not_ask_for_a_retry_before_cdc(monkeypatch) -> None:
    # No table failed, so there is nothing to retry: the rows are accepted or reloaded.
    accept = "Accept the dropped rows, or reload their tables, before starting CDC."
    retry = "Retry the failed tables before starting CDC"
    only_dropped = _job("FAILED", [_c("app.a", rows_quarantined=3), _c("app.b")])
    s = _page(monkeypatch, only_dropped, FAILED, mtype=FLC)
    _draw(s)
    assert any(t.startswith(accept) for t in s.ui.texts)
    assert not any(t.startswith(retry) for t in s.ui.texts)
    both = _job("FAILED", [_c("app.a", rows_quarantined=3), _c("app.b", status="FAILED")])
    s = _page(monkeypatch, both, FAILED, mtype=FLC)
    _draw(s)
    assert any(t.startswith(retry) for t in s.ui.texts)
    assert not any(t.startswith(accept) for t in s.ui.texts)


def test_cdc_only_and_a_session_without_a_load_say_nothing_about_a_load(monkeypatch) -> None:
    s = _page(monkeypatch, _failed_b(), DONE, mtype=MigrationType.CDC_ONLY)
    assert _shown(s) == ("CDC not started", "neutral")
    s = _page(monkeypatch, None, StepStatus.NOT_STARTED)
    s.state.job_id = None
    assert _view(s) is None


def test_a_load_whose_record_is_gone_is_not_shown_as_a_success(monkeypatch) -> None:
    # After a restart without the record nothing here knows whether rows were dropped.
    assert _shown(_page(monkeypatch, None, DONE)) == ("Load result not available", "neutral")
    assert _view(_page(monkeypatch, None, FAILED)) is None


# ---------------------------------------------------------------------------
# 2. Retry unfinished tables in the page header
# ---------------------------------------------------------------------------


def test_the_header_offers_the_retry_that_the_page_shows(monkeypatch) -> None:
    s = _page(monkeypatch, _failed_b(), FAILED)
    assert _view(s).action is None  # the page did not draw its button yet
    _draw(s)
    action = _view(s).action
    assert (action.label, action.disabled_reason) == (RETRY_B, None)
    # The record of another load does not answer for this one.
    s.state.job_id, s.jobs.jobs["job-2"] = "job-2", _failed_b()
    assert _view(s).action is None


def test_no_retry_where_the_page_draws_no_full_load_section(monkeypatch) -> None:
    from dsql_migrator.ui import data_migration as dm

    s = _page(monkeypatch, _failed_b(), FAILED)
    _draw(s)
    monkeypatch.setattr(dm, "render_conversion_wait", lambda *_a, **_k: True)
    _draw(s)
    assert _shown(s) == ("1 table not loaded", "bad") and _view(s).action is None


def _untested(s) -> None:
    s.session.set_source_verified(False)


def _no_start_point(s) -> None:
    s.jobs.jobs["job-1"].watermark = None


@pytest.mark.parametrize("mtype, stack, change, words", [
    (FLO, "absent", _untested, "Reconnect the source connection"),
    (FLC, RUNNING, None, "CDC"),
    (FLC, "absent", _no_start_point, "start point"),
], ids=["connection not tested", "CDC running", "no start point"])
def test_the_header_and_the_page_disable_the_retry_for_the_same_reason(
    monkeypatch, mtype, stack, change, words
) -> None:
    s = _page(monkeypatch, _failed_b(), FAILED, mtype=mtype, stack=stack)
    if change is not None:
        change(s)
    dialog = _open_header_dialog(monkeypatch, s)
    button = _btn(dialog, "Retry unfinished tables")
    action = _view(s).action
    assert action.label == button.text == RETRY_B
    assert button.tips == [action.disabled_reason] and words in action.disabled_reason

    action.on_click()  # a click that was on its way when the button was disabled
    dialog = _open_header_dialog(monkeypatch, s)
    assert dialog.opened == 0 and s.state.pending_retry_confirm is False
    assert _view(s).action == action


def test_the_header_opens_the_dialog_of_the_pages_own_retry_button(monkeypatch) -> None:
    from dsql_migrator.ui import data_migration as dm

    retried: list = []
    monkeypatch.setattr(dm, "run_full_load_retry",
                        lambda _h, _prior, tables, **_kw: retried.append([t.name for t in tables]))
    s = _page(monkeypatch, _failed_b(), FAILED)
    _draw(s)
    own = _open_header_dialog(monkeypatch, s, rows=NAMES)
    assert own.opened == 0
    _click(own, "Retry unfinished tables")
    title = "Retry 1 unfinished table(s)?"
    assert own.opened == 1 and title in own.texts

    s.state.set_active_substep("prerequisites")
    _view(s).action.on_click()
    assert s.state.active_substep == "full_load"  # the section with the dialog is open
    header = _open_header_dialog(monkeypatch, s, rows=NAMES)
    assert header.opened == 1 and title in header.texts
    assert "Start Full Load?" not in header.texts
    assert header.checkboxes == own.checkboxes
    assert s.state.pending_retry_confirm is False  # opened once

    _confirm_dialog(header)
    ((work,),) = [s.jobs.submitted]
    work(SimpleNamespace(job_id="job-2"))
    assert retried == [["app.b"]]


@pytest.mark.parametrize("ask, job, status, shown, opened_meanwhile", [
    ("retry", _failed_b(), FAILED, ("1 table not loaded", "bad"), None),
    ("run", _loaded(), DONE, ("Success", "ok"), None),
    ("run", None, StepStatus.NOT_STARTED, ("Not started", "neutral"), None),
    ("retry", _failed_b(), FAILED, ("1 table not loaded", "bad"), "connect"),
])
def test_the_headers_button_says_that_its_dialog_is_coming(
    monkeypatch, ask, job, status, shown, opened_meanwhile
) -> None:
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    s = _page(monkeypatch, job, status)
    if job is None:
        s.state.job_id = None
    _draw(s)
    before = _view(s)
    (_view(s).action.on_click if ask == "retry" else s.header_run)()
    s.session.set_active_view(opened_meanwhile or "full_load")
    during: list = []
    refreshed: list = []
    real_step, real_set = fl._render_full_load_step, s.state.set_tables_with_data
    monkeypatch.setattr(fl, "_render_full_load_step", lambda *a, **kw: real_step(
        *a, **{**kw, "refresh": lambda: refreshed.append(_view(s))}))
    monkeypatch.setattr(s.state, "set_tables_with_data",  # what the check of the target found
                        lambda found: (during.append(_view(s)), real_set(found)))
    dialog = _open_header_dialog(monkeypatch, s)

    assert dialog.opened == 1
    checking = during[-1]
    assert (checking.label, checking.tone) == shown  # the load's state stays readable
    assert checking.action.label == CHECKING_TARGET and checking.action.disabled_reason
    # Drawn again once, with the button as it was. Not another page that was opened while the
    # target was checked: that would drop what the operator types there.
    assert refreshed == ([] if opened_meanwhile else [before])
    assert _view(s) == before


def test_a_dialog_that_never_opened_gives_the_button_back(monkeypatch) -> None:
    # Its browser was closed first: nothing runs that could reset the mark.
    from dsql_migrator.ui.data_migration import _step_view

    s = _page(monkeypatch, _failed_b(), FAILED)
    _draw(s)
    now = {"t": 1000.0}
    monkeypatch.setattr(_step_view.time, "monotonic", lambda: now["t"])
    s.state.load_dialog_opening_since = 1000.0
    now["t"] = 1059.0
    assert _view(s).action.label == CHECKING_TARGET
    now["t"] = 1061.0
    assert _view(s).action.label == RETRY_B


# ---------------------------------------------------------------------------
# 3. The foreign key card, and one copy of the failure text
# ---------------------------------------------------------------------------


def _with_keys(monkeypatch, s, pending):
    """Draw the real Full Load section with ``pending`` keys not applied yet."""
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    real = fl._render_full_load_step
    monkeypatch.setattr(fl, "_render_full_load_step", lambda *a, **kw: real(
        *a, **{**kw, "foreign_keys_pending": lambda: pending}))
    return _open_header_dialog(monkeypatch, s)


@pytest.mark.parametrize("pending, text", [
    (2, "2 foreign keys: apply them after the unfinished tables are loaded."),
    (1, "1 foreign key: apply it after the unfinished tables are loaded."),
])
def test_foreign_keys_wait_for_the_unfinished_tables(monkeypatch, pending, text) -> None:
    ui = _with_keys(monkeypatch, _page(monkeypatch, _failed_b(), FAILED), pending)
    assert text in ui.texts
    assert "Apply foreign keys" not in ui.buttons
    assert not any("not yet applied" in t for t in ui.texts)


@pytest.mark.parametrize("dropped", [0, 3])
def test_foreign_keys_are_offered_once_every_table_is_loaded(monkeypatch, dropped) -> None:
    job = _job("FAILED" if dropped else "DONE",
               [_c("app.a"), _c("app.b", rows_quarantined=dropped)])
    ui = _with_keys(monkeypatch, _page(monkeypatch, job, DONE), 2)
    assert "Apply foreign keys" in ui.buttons
    assert any(t.startswith("Every table is loaded.") for t in ui.texts)
    assert not any("The load itself succeeded" in t for t in ui.texts)


@pytest.mark.parametrize("above, repeated", [
    (ERROR, False),
    (None, True),  # after a restart the page has no notice of its own: the section says why
    ("Another failure.", True),
])
def test_the_failure_text_is_shown_once(monkeypatch, above, repeated) -> None:
    s = _page(monkeypatch, _failed_b(), FAILED, error=ERROR)
    if above:
        s.state.set_error(above)
    _draw(s)
    assert sum(t.count(ERROR) for t in s.ui.texts) == 1
    assert ("Migration failed" in s.ui.texts) is (above is not None)
    assert ("Load failed" in s.ui.texts) is repeated


# ---------------------------------------------------------------------------
# 4. A load that only dropped rows did not fail
# ---------------------------------------------------------------------------


def _dropped(b: int, **chunk):
    return _job("FAILED", [_c("app.a"), _c("app.b", rows_quarantined=b, **chunk)])


def _refused(rows: int) -> str:
    from dsql_migrator.ui.data_migration._full_load_engine import incomplete_load_message

    return "FullLoadIncompleteError: " + incomplete_load_message(
        incomplete=1, total=2, quarantined_rows=rows, quarantine_only=True
    )


def _notice(monkeypatch, job, error) -> "tuple[str, str, str]":
    """The tone, the header and the text of the notice at the top of the page."""
    from dsql_migrator.ui import data_migration as dm

    notices: list = []
    monkeypatch.setattr(
        dm, "render_notice",
        lambda _ui, *, tone, header, body="", **_k: notices.append((tone, header, body)),
    )
    s = _page(monkeypatch, job, FAILED, error=error)
    s.state.set_error(error)
    _draw(s)
    return notices[0]


@pytest.mark.parametrize("rows, header", [
    (1, "Every table is loaded, but 1 row was dropped"),
    (1200, "Every table is loaded, but 1,200 rows were dropped"),
])
def test_a_load_that_only_dropped_rows_is_not_called_failed(monkeypatch, rows, header) -> None:
    tone, shown, body = _notice(monkeypatch, _dropped(rows), _refused(rows))
    assert (tone, shown) == ("warning", header)
    assert "accept the missing row" in body and "reload the table" in body  # the next action
    assert "FullLoadIncompleteError" not in body


@pytest.mark.parametrize("job, error", [
    (_failed_b(), ERROR),  # a table is not loaded
    # Rows were dropped and something else went wrong too: that text is the news.
    (_dropped(3), "FullLoadIncompleteError: 1 view was not created again: app.v."),
    (_dropped(3, indexes_pending=True), _refused(3)),
], ids=["a table failed", "another error", "secondary indexes left"])
def test_any_other_failure_keeps_its_own_text(monkeypatch, job, error) -> None:
    assert _notice(monkeypatch, job, error) == ("error", "Migration failed", error)
