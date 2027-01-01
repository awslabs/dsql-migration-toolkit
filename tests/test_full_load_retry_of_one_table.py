# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A retry of one table is judged with the tables it left alone.

* It ended DONE while another selected table was still not loaded, so Validation and Continue
  to CDC opened over a table with missing rows.
* It counted the refused rows listed for a table that did not load as rows permanently
  dropped, in the step's error and in the activity log.

Doubles only: no database, no AWS.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

import dsql_migrator.ui.data_migration._full_load_engine as engine
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import SourceType, StepStatus, TableSelection, Watermark
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration._state import DataMigrationState
from tests.test_full_load_failure_reasons import _failed_result, _log_entries
from tests.test_full_load_lost_record import _buttons, _load_step, _polls, _status
from tests.test_full_load_overlay import DOCS, PLAIN, _ProcRig, no_real_identity_sync  # noqa: F401
from tests.test_g12_table_set_after_load import _c, _job


def _loaded_result(name, dropped=0):
    return engine._TableWorkerResult(
        table_name=name, status="DONE", rows_loaded=10,
        quarantine_records=tuple(
            {"primary_key": f"id={i}", "message": "too large", "error_code": "54000"}
            for i in range(dropped)))


class _Runs:
    """A Full Load and its retries in one app, as the step submits them. ``outcomes[table]``
    is what the table's worker answers next."""

    def __init__(self, monkeypatch) -> None:
        self.rig = _ProcRig(monkeypatch, excluded={}, overlay={})
        self.manager, self.log = JobManager(), ErrorLogStore()
        self.outcomes: dict = {}
        self.lines = _log_entries(monkeypatch)
        monkeypatch.setattr(engine, "_migrate_one_table_in_process",
                            lambda args: self.outcomes[args.table.name])

    def _submit(self, work):
        self.lines.clear()
        job_id = self.manager.submit(work)
        assert self.manager.wait(job_id, timeout=60.0)
        self.job, self.error = self.manager.get_status(job_id), self.manager.get_error(job_id)
        return self.job.status

    def load(self, **outcomes):
        self.outcomes = outcomes
        tables = [t for t in (DOCS, PLAIN) if t.name in outcomes]
        return self._submit(lambda h: engine.run_full_load(
            h, tables, migrator=self.rig.migrator, error_log=self.log,
            inputs=self.rig.inputs))

    def retry(self, tables, **kw):
        prior = self.job
        return self._submit(lambda h: engine.run_full_load_retry(
            h, prior.chunks, tables, migrator=self.rig.migrator, error_log=self.log,
            inputs=self.rig.inputs, prior_job_id=prior.job_id,
            prior_table_error_job_ids=prior.table_error_job_ids, **kw))

    def states(self):
        return {c.chunk_id: c.status for c in self.job.chunks}

    def ended(self):
        action, kw = [x for x in self.lines if x[0].startswith("run ")][-1]
        return action, kw["detail"]


def test_a_retry_leaves_the_run_incomplete_while_another_table_is_not_loaded(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    assert runs.load(docs=_failed_result("docs"), plain=_failed_result("plain")) == "FAILED"

    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS]) == "FAILED"
    assert runs.states() == {"docs": "DONE", "plain": "FAILED"}
    assert "1 of 2 table(s) did not fully load" in runs.error
    assert "'Retry unfinished tables'" in runs.error and "quarantine" not in runs.error.lower()
    action, detail = runs.ended()
    assert action == "run incomplete" and "1 of 2 table(s) did not fully load" in detail
    # Which one, and why: its record belongs to the run before.
    assert "plain: BatchesFailedError" in detail and "docs:" not in detail

    # The table left alone loads too: the run is complete.
    runs.outcomes["plain"] = _loaded_result("plain")
    assert runs.retry([PLAIN]) == "DONE" and runs.error is None
    assert runs.ended()[0] == "run completed"


def test_a_table_no_longer_selected_does_not_hold_the_retry(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_failed_result("plain"))
    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS], run_table_names=["docs"]) == "DONE"


def test_a_selected_table_that_was_never_loaded_is_not_counted_by_the_retry(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    assert runs.load(docs=_loaded_result("docs")) == "DONE"

    # plain was selected after the load, and this reload is of docs only.
    assert runs.retry([DOCS], run_table_names=["docs", "plain"]) == "DONE"
    assert runs.states() == {"docs": "DONE"}
    assert runs.ended() == ("run completed", "1 table(s) loaded")

    runs.outcomes["docs"] = _failed_result("docs")
    assert runs.retry([DOCS], run_table_names=["docs", "plain"]) == "FAILED"
    assert "1 of 1 table(s) did not fully load" in runs.error
    assert "1 of 1 table(s) did not fully load" in runs.ended()[1]

    # Once a retry loads it, it counts.
    runs.outcomes.update(docs=_loaded_result("docs"), plain=_loaded_result("plain"))
    assert runs.retry([DOCS, PLAIN], run_table_names=["docs", "plain"]) == "DONE"
    assert runs.ended() == ("run completed", "2 table(s) loaded")


def test_a_stopped_retry_counts_only_the_selected_tables(monkeypatch) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_loaded_result("plain"))

    def _stopped_after_docs(args):
        runs.manager.request_cancel(runs.manager.list_jobs()[-1].job_id)
        return _loaded_result(args.table.name)

    monkeypatch.setattr(engine, "_migrate_one_table_in_process", _stopped_after_docs)
    # plain loaded, and is no longer selected.
    runs.retry([DOCS], run_table_names=["docs"])
    action, detail = runs.ended()
    assert action == "run stopped" and "-- 1 of 1 table(s) loaded." in detail


def test_a_retry_counts_only_the_rows_dropped_from_tables_that_loaded(monkeypatch) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs", rows=20), plain=_failed_result("plain", rows=20))
    # The rows a table that did not load refused first are not dropped rows.
    assert "row(s)" not in runs.error and "row(s) quarantined" not in runs.ended()[1]

    runs.outcomes["docs"] = _loaded_result("docs", dropped=2)
    runs.retry([DOCS])
    assert "some tables failed and 2 row(s) were quarantined" in runs.error
    assert "2 of 2 table(s) did not fully load; 2 row(s) quarantined" in runs.ended()[1]


def test_an_accepted_gap_still_covers_a_retry_beside_a_table_that_did_not_load(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs", rows=20), plain=_loaded_result("plain", dropped=2))
    runs.outcomes["docs"] = _failed_result("docs", rows=20)
    runs.retry([DOCS], accept_quarantined_rows=True, accepted_quarantine_rows=2)
    assert "some tables failed and 2 row(s) were quarantined" in runs.error
    # Only what this retry left unfinished is explained, not the table that loaded.
    assert "docs: BatchesFailedError" in runs.ended()[1] and "plain:" not in runs.ended()[1]
    runs.outcomes["plain"] = _loaded_result("plain", dropped=2)
    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS, PLAIN], accept_quarantined_rows=True,
                      accepted_quarantine_rows=2) == "DONE"
    assert runs.ended()[0] == "run completed (quarantine accepted)"


def test_a_retry_is_not_complete_while_a_table_it_left_alone_has_dropped_rows(
    monkeypatch,
) -> None:
    # FAILS WITHOUT THE FIX: the retry ended DONE with "run completed", and an automatic
    # start of CDC took that for a complete Full Load.
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_loaded_result("plain", dropped=2))
    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS]) == "FAILED"
    assert "quarantined" in runs.error and "'Accept quarantined rows & continue'" in runs.error
    action, detail = runs.ended()
    assert action == "run incomplete"
    assert "1 of 2 table(s) did not fully load; 2 row(s) quarantined" in detail
    assert "plain: " in detail and "docs:" not in detail  # which table holds the run
    # A later retry keeps asking, and an accepted gap no longer holds it.
    assert runs.retry([DOCS]) == "FAILED"
    asked = runs.error
    assert runs.retry([DOCS], accept_quarantined_rows=True,
                      accepted_quarantine_rows=2) == "DONE"
    assert runs.ended()[0] == "run completed (quarantine accepted)"
    # It is the verdict of one run over both tables.
    both = _Runs(monkeypatch)
    both.load(docs=_loaded_result("docs"), plain=_loaded_result("plain", dropped=2))
    assert both.error == asked


def test_dropped_rows_of_a_table_no_longer_selected_do_not_hold_the_retry(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_loaded_result("plain", dropped=2))
    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS], run_table_names=["docs"]) == "DONE"
    # Nor do they count against the gap that was accepted for the selected tables.
    runs.outcomes["docs"] = _loaded_result("docs", dropped=1)
    assert runs.retry([DOCS], run_table_names=["docs"], accept_quarantined_rows=True,
                      accepted_quarantine_rows=1) == "DONE"


def test_an_accepted_gap_of_one_table_does_not_complete_a_retry_that_drops_rows_of_another(
    monkeypatch,
) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_loaded_result("plain", dropped=3))
    runs.outcomes["docs"] = _loaded_result("docs", dropped=2)
    agreed = dict(accept_quarantined_rows=True, accepted_quarantine_rows=3)
    # plain, whose rows were accepted, is not selected any more.
    assert runs.retry([DOCS], run_table_names=["docs"], **agreed,
                      accepted_quarantine_tables=["plain"]) == "FAILED"
    assert "'Accept quarantined rows & continue'" in runs.error
    assert runs.retry([DOCS], run_table_names=["docs"], **agreed,
                      accepted_quarantine_tables=["docs", "plain"]) == "DONE"


def test_a_retry_after_an_app_restart_still_counts_the_rows_dropped_before_it(
    monkeypatch,
) -> None:
    # FAILS WITHOUT THE FIX: the rows were counted in the error log, which an app restart
    # empties. A retry that dropped 2 more then passed for the 2 rows the operator had accepted.
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_loaded_result("plain", dropped=2))
    runs.log = ErrorLogStore()
    runs.outcomes["docs"] = _loaded_result("docs", dropped=2)
    agreed = dict(accept_quarantined_rows=True, accepted_quarantine_rows=2)
    assert runs.retry([DOCS], **agreed) == "FAILED"
    assert "4 row(s)" in runs.error
    # Within what was agreed, the load is still complete.
    runs.log = ErrorLogStore()
    runs.outcomes["docs"] = _loaded_result("docs")
    assert runs.retry([DOCS], **agreed) == "DONE"
    assert "2 row(s) quarantined and ACCEPTED" in runs.ended()[1]


@pytest.mark.parametrize("first_load", [True, False], ids=["first load", "after a retry"])
def test_cdc_from_postgresql_resumes_from_the_slot_once_the_dropped_rows_are_accepted(
    monkeypatch, first_load
) -> None:
    # FAILS WITHOUT THE FIX: accepting the rows completes the step, not the job, so Start CDC
    # dropped the slot and copied every table again, and said "Retry the failed tables first"
    # where no table was left to retry.
    from dsql_migrator.ui.data_migration._cdc_ui import _cdc_watermark, pg_resnapshot_reason

    start_point = Watermark(
        snapshot_timestamp=datetime.now(timezone.utc), wal_lsn="0/16B3748",
        slot_name="dsqlmig_s", table_row_counts={"docs": 10, "plain": 10})
    runs = _Runs(monkeypatch)
    monkeypatch.setattr(
        runs.rig.migrator, "capture_watermark", lambda *_a, **_k: start_point, raising=False)
    first = _loaded_result("docs") if first_load else _failed_result("docs")
    assert runs.load(docs=first, plain=_loaded_result("plain", dropped=2)) == "FAILED"
    if not first_load:
        runs.outcomes["docs"] = _loaded_result("docs")
        assert runs.retry([DOCS], watermark=start_point) == "FAILED"
    runs.job.watermark = start_point

    state = DataMigrationState()
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.set_selection(TableSelection(selected_tables=["docs", "plain"]))

    def _start():
        return _cdc_watermark(runs.job, state).slot_name, pg_resnapshot_reason(
            runs.job, source_type=SourceType.POSTGRES, start_mode="auto", migration_state=state)

    assert _start() == (None, "dropped_rows")  # nobody accepted the missing rows yet
    state.set_accept_quarantined_rows(True, gap=2)
    assert _start() == ("dsqlmig_s", None)
    state.set_accept_quarantined_rows(True, gap=1)  # fewer than are missing now
    assert _start() == (None, "dropped_rows")


@pytest.mark.parametrize("selected, without_index, why", [
    # FAILS WITHOUT THE FIX: "accept the dropped rows" named a button that was not there.
    (["app.a", "app.b"], "app.a", "unfinished_load"),
    (["app.a", "app.b"], "app.b", "unfinished_load"),
    (["app.a"], "app.b", "dropped_rows"),  # not a table of this migration any more
    (["app.a", "app.b"], None, "dropped_rows"),
])
def test_accepting_the_dropped_rows_is_advised_only_where_it_is_offered(
    monkeypatch, selected, without_index, why
) -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import pg_resnapshot_reason

    s = _load_step(monkeypatch, record=True)
    s.state.set_selection(TableSelection(selected_tables=selected))
    job = s.jobs.jobs["job-1"] = _job("FAILED", [
        _c("app.a", rows_quarantined=2, indexes_pending=without_index == "app.a"),
        _c("app.b", indexes_pending=without_index == "app.b"),
    ], counts={"app.a": 9, "app.b": 1})
    job.watermark.slot_name = "dsqlmig_s"
    s.jobs.errors["job-1"] = "the load left rows out"
    assert pg_resnapshot_reason(
        job, source_type=SourceType.POSTGRES, start_mode="auto", migration_state=s.state) == why
    offered = "Accept quarantined rows & continue" in _buttons(s.draw())
    assert offered is (why == "dropped_rows")


# ---------------------------------------------------------------------------
# The step
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mtype", [MigrationType.FULL_LOAD_ONLY, MigrationType.FULL_LOAD_AND_CDC])
def test_the_step_stays_failed_after_a_retry_of_one_of_two_failed_tables(
    monkeypatch, mtype
) -> None:
    runs = _Runs(monkeypatch)
    runs.load(docs=_failed_result("docs"), plain=_failed_result("plain"))
    runs.outcomes["docs"] = _loaded_result("docs")
    runs.retry([DOCS])
    s = _load_step(monkeypatch, record=True)
    s.session.set_migration_type(mtype)
    ui = s.draw()
    s.jobs.jobs["job-1"] = _job(
        runs.job.status, [_c("app.a"), _c("app.b", "FAILED")], counts={"app.a": 1, "app.b": 1})
    s.jobs.errors["job-1"] = runs.error
    _polls(ui)[0]()
    for _render in range(2):
        ui = s.draw()
        assert _status(s) is StepStatus.FAILED
        assert "1 of 2 table(s) did not fully load" in s.state.error
        assert "Retry unfinished tables (1)" in _buttons(ui)


@pytest.mark.parametrize("narrowed", [False, True], ids=["every table", "one unticked"])
@pytest.mark.parametrize("dropped, done", [(2, True), (3, False)])
def test_more_dropped_rows_than_accepted_ask_the_operator_again(
    monkeypatch, narrowed, dropped, done
) -> None:
    # FAILS WITHOUT THE FIX: the reload dropped more rows than the operator had accepted, its
    # job ended Failed, and the page set the step to Done: Validation opened, and nothing asked.
    s = _load_step(monkeypatch, record=True)
    s.state.set_accept_quarantined_rows(True, gap=2)
    if narrowed:
        s.state.set_selection(TableSelection(selected_tables=["app.a"]))
    ui = s.draw()
    s.jobs.jobs["job-1"] = _job(
        "FAILED", [_c("app.a", rows_quarantined=dropped), _c("app.b")],
        counts={"app.a": 9, "app.b": 1})
    s.jobs.errors["job-1"] = "the load left rows out"
    expected = StepStatus.DONE if done else StepStatus.FAILED
    _polls(ui)[0]()
    assert _status(s) is expected  # by the poll itself, before the page is drawn again
    ui = s.draw()
    assert _status(s) is expected
    accept = "Accept quarantined rows & continue"
    assert (accept in _buttons(ui)) is not done
    assert ("the load left rows out" == s.state.error) is not done
    # The step's own error notice, which an accepted gap hides.
    assert any("the load left rows out" in t for t in s.ui.texts) is not done


@pytest.mark.parametrize("left_alone, offered", [
    # It was not selected while the retry ran, and is selected again.
    (_c("app.b", "FAILED"), "Retry unfinished tables (1)"),
    # It loaded, but rows of it were dropped and nobody accepted that.
    (_c("app.b", rows_quarantined=2), "Accept quarantined rows & continue"),
])
def test_a_retry_that_ended_done_does_not_finish_the_step_for_the_table_it_left_alone(
    monkeypatch, left_alone, offered
) -> None:
    s = _load_step(monkeypatch, record=True)
    ui = s.draw()
    s.jobs.jobs["job-1"] = _job(
        "DONE", [_c("app.a"), left_alone], counts={"app.a": 1, "app.b": 1})
    _polls(ui)[0]()
    ui = s.draw()
    assert _status(s) is StepStatus.FAILED and offered in _buttons(ui)
