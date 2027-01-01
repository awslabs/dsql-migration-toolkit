# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What a Validation result may still release once the target changed under it.

A result describes the rows it compared. A new Full Load discards it; a retry, a per-table
reload or a schema REPLACE holds Cut over (and the green verdict) until the changed tables
are compared again. The normal order -- load, validate, cut over -- shows none of it.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    OrphanFinding,
    ReconcileResult,
    SourceType,
    StepStatus,
    TableSelection,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.validation import (
    ValidationState,
    stale_tables_hold,
    validation_stale_tables,
)
from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status

from tests.test_g12_table_set_after_load import _c, _cutover, _job, _Jobs, _report
from tests.test_ui_validation import (
    _CopyUi,
    _drift_na,
    _quarantine_report,
    _render_cutover_screen,
)

T0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
BEFORE, COMPARED, AFTER = T0, T0 + timedelta(hours=1), T0 + timedelta(hours=2)

PASSED = "Validation passed — you're ready to switch your app to DSQL"
FINISH = "I've cut over to DSQL"
CHANGED = "Tables may have changed after they were validated — cut over waits"
LOADING = "A Full Load is running — cut over waits until it finishes"
REPLACED_B = "Schema Conversion ran Replace on b after this validation"


def _loaded(name, at=BEFORE, status="DONE", **kw):
    return _c(name, status=status, finished_at=at, **kw)


def _held(monkeypatch, job, *, selected=("a", "b"), report=("a", "b"), full_load=StepStatus.DONE,
          mtype=MigrationType.FULL_LOAD_ONLY):
    """The REAL Cut over screen over a matching report compared at ``COMPARED``."""
    s = _cutover(monkeypatch, selected=list(selected), report_tables=list(report),
                 full_load=full_load, mtype=mtype,
                 jobs=_Jobs({"job-1": job} if job is not None else {}))
    s.vstate._compared_run_start = COMPARED
    s.content(lambda: None)
    return s


def _body(s) -> str:
    return " ".join(s.ui.texts)


# ---------------------------------------------------------------------------
# 1. A new Full Load discards the result
# ---------------------------------------------------------------------------


def test_a_new_full_load_discards_the_validation_result(monkeypatch) -> None:
    from tests.test_g12_table_set_after_load import _loaded as _loaded_job
    from tests.test_g25_wire_r6b import (
        NAMES,
        _record_new_start_point_runs,
        _screen,
        _step_callbacks,
    )

    s = _screen(monkeypatch, SourceType.MYSQL, job=_loaded_job(), status=StepStatus.DONE)
    s.session.set_migration_type(MigrationType.FULL_LOAD_ONLY)
    s.state.migration_type = MigrationType.FULL_LOAD_ONLY
    vstate = ValidationState()
    vstate.set_result(_report(*NAMES))
    vstate.job_id = "validation-1"  # a comparison still running reads tables being dropped
    s.state.validation_state_provider = lambda: vstate
    cancelled: list = []
    monkeypatch.setattr(s.jobs, "request_cancel", cancelled.append)
    runs = _record_new_start_point_runs(monkeypatch)
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    _step_callbacks(monkeypatch, s)["start_full_load"]()
    (work,) = s.jobs.submitted
    assert s.state.error is None
    # Not before the job thread accepted the run: a refused one reloads nothing.
    assert vstate.result is not None and cancelled == []
    work(SimpleNamespace(job_id="job-2"))
    runs[0][1]["on_accepted"]()
    assert vstate.result is None
    assert cancelled == ["validation-1"]
    assert get_status(s.session.workflow, WorkflowStep.VALIDATION) is StepStatus.NOT_STARTED
    assert get_status(s.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.IN_PROGRESS


# ---------------------------------------------------------------------------
# 2. Retries, reloads and a schema REPLACE hold Cut over
# ---------------------------------------------------------------------------


def test_the_normal_order_shows_no_hold(monkeypatch) -> None:
    job = _job("DONE", [_loaded("a"), _loaded("b")], counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job)
    body = _body(s)
    assert PASSED in body and FINISH in body
    assert CHANGED not in body and LOADING not in body
    s.runner()
    assert s.ui.notes == []
    assert get_status(
        s.sessions.get_or_create("s1").workflow, WorkflowStep.CUT_OVER) is StepStatus.DONE


@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_ONLY, MigrationType.FULL_LOAD_AND_CDC])
def test_cut_over_waits_while_a_reload_runs(monkeypatch, mtype) -> None:
    job = _job("RUNNING", [_loaded("a"), _c("b", status="IN_PROGRESS")], counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job, full_load=StepStatus.IN_PROGRESS, mtype=mtype)
    body = _body(s)
    assert LOADING in body
    assert PASSED not in body and FINISH not in body
    s.runner()
    assert s.ui.notes == [LOADING + "."]
    assert get_status(
        s.sessions.get_or_create("s1").workflow, WorkflowStep.CUT_OVER) is not StepStatus.DONE


def test_cut_over_waits_from_the_moment_a_reload_is_submitted(monkeypatch) -> None:
    # The new job has no per-table record until its worker seeds one.
    assert LOADING in _body(_held(monkeypatch, _job("PENDING", [])))


def test_cut_over_waits_for_a_table_whose_reload_failed(monkeypatch) -> None:
    job = _job("FAILED", [_loaded("a"), _loaded("b", AFTER, status="FAILED")],
               counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job, full_load=StepStatus.FAILED)
    body = _body(s)
    assert CHANGED in body and FINISH not in body
    assert "b is not completely loaded" in body and "Retry unfinished tables" in body
    s.runner()
    assert s.ui.notes and get_status(
        s.sessions.get_or_create("s1").workflow, WorkflowStep.CUT_OVER) is not StepStatus.DONE


def test_cut_over_waits_for_a_reloaded_table_until_it_is_compared_again(monkeypatch) -> None:
    job = _job("DONE", [_loaded("a"), _loaded("b", AFTER)], counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job)
    body = _body(s)
    assert CHANGED in body and FINISH not in body and PASSED not in body
    assert "b was loaded again after this validation" in body
    assert "Re-check it on the Validation step" in body
    # The documented repair: Re-check compares it again (from a later start) and releases it.
    s.vstate.start_recheck(["b"])
    s.vstate.merge_recheck_result(_report("b").items)
    s.ui.texts.clear()
    s.content(lambda: None)
    assert PASSED in _body(s) and FINISH in _body(s) and CHANGED not in _body(s)
    s.runner()
    assert s.ui.notes == []


RECORD_LOST = "The record of the last Full Load was lost"


@pytest.mark.parametrize("step", [StepStatus.IN_PROGRESS, StepStatus.FAILED])
@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_ONLY, MigrationType.FULL_LOAD_AND_CDC])
def test_cut_over_waits_when_the_record_of_an_unfinished_load_is_lost(
        monkeypatch, step, mtype) -> None:
    # A reload that a restart interrupted, whose job record could not be read back.
    s = _held(monkeypatch, None, full_load=step, mtype=mtype)
    body = _body(s)
    assert CHANGED in body and PASSED not in body and FINISH not in body
    assert RECORD_LOST in body and "Start a new Full Load on the Data Migration step" in body
    s.runner()
    assert s.ui.notes == [CHANGED + "."]
    assert get_status(
        s.sessions.get_or_create("s1").workflow, WorkflowStep.CUT_OVER) is not StepStatus.DONE


def test_a_lost_record_of_a_finished_load_does_not_hold(monkeypatch) -> None:
    # Old job records are pruned; the step says that the load finished.
    body = _body(_held(monkeypatch, None))
    assert PASSED in body and FINISH in body and RECORD_LOST not in body


def test_an_index_only_retry_does_not_hold(monkeypatch) -> None:
    # It writes no rows: every table stays loaded, with its earlier end time.
    job = _job("RUNNING", [_loaded("a"), _loaded("b", indexes_pending=True)],
               counts={"a": 1, "b": 1})
    assert PASSED in _body(_held(monkeypatch, job, full_load=StepStatus.IN_PROGRESS))


def test_a_table_no_longer_selected_does_not_hold(monkeypatch) -> None:
    job = _job("DONE", [_loaded("a"), _loaded("b", AFTER, status="FAILED")],
               counts={"a": 1, "b": 1})
    assert PASSED in _body(_held(monkeypatch, job, selected=["a"]))


def test_an_unknown_compare_time_falls_back_to_the_finish_time(monkeypatch) -> None:
    # A session saved by an earlier version keeps only when the validation finished.
    job = _job("DONE", [_loaded("a"), _loaded("b", AFTER)], counts={"a": 1, "b": 1})
    s = _cutover(monkeypatch, selected=["a", "b"], report_tables=["a", "b"],
                 jobs=_Jobs({"job-1": job}))
    s.vstate.restore(_report("a", "b"), COMPARED)
    s.content(lambda: None)
    assert CHANGED in _body(s)
    s.vstate.restore(_report("a", "b"), AFTER + timedelta(hours=1))
    s.ui.texts.clear()
    s.content(lambda: None)
    # Released, and not in the words of a validation of this process.
    assert "Validation passed in the last session - now follow the steps" in _body(s)


def test_a_schema_replace_holds_until_the_table_is_loaded_and_compared(monkeypatch) -> None:
    job = _job("DONE", [_loaded("a"), _loaded("b")], counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job)
    assert PASSED in _body(s)
    s.vstate.note_tables_recreated(["b"], at=AFTER)
    s.ui.texts.clear()
    s.content(lambda: None)
    assert CHANGED in _body(s) and FINISH not in _body(s)
    assert REPLACED_B in _body(s) and "Reload specific tables" in _body(s)
    # Loaded again: only the comparison is left.
    job.chunks[1].finished_at = AFTER + timedelta(minutes=5)
    s.ui.texts.clear()
    s.content(lambda: None)
    assert "b was loaded again after this validation" in _body(s)
    assert "ran Replace" not in _body(s)
    s.vstate._recheck_started_wall = AFTER + timedelta(minutes=10)
    s.vstate.merge_recheck_result(_report("b").items)
    s.ui.texts.clear()
    s.content(lambda: None)
    assert PASSED in _body(s)


def test_a_validation_after_the_replace_releases_it(monkeypatch) -> None:
    """The way on when the table was not reloaded, or the Replace changed nothing."""
    job = _job("DONE", [_loaded("a"), _loaded("b")], counts={"a": 1, "b": 1})
    s = _held(monkeypatch, job)
    s.vstate.note_tables_recreated(["b"], at=AFTER)
    s.vstate._run_started_wall = AFTER + timedelta(minutes=10)
    s.vstate.set_result(_report("a", "b"))
    s.ui.texts.clear()
    s.content(lambda: None)
    assert PASSED in _body(s) and CHANGED not in _body(s)


def test_a_failed_replace_is_not_said_to_have_emptied_its_tables(monkeypatch) -> None:
    """A Replace marks its tables before the first DROP, so it also holds them when it is not
    known whether the DROP ran: the notice said they were recreated and empty, and asked for a
    reload."""
    from tests.test_v596_replace_trigger_disclosure import _TABLES, _screen

    vstate = ValidationState()
    screen = _screen(monkeypatch, triggers={}, on_replaced=vstate.note_tables_recreated)

    def _lost(*_args):
        raise RuntimeError("the connection is lost")

    monkeypatch.setattr(screen.applier, "apply_object", _lost)
    screen.runner()
    screen.ui.run_timers()
    screen.ui.click("Confirm replace")
    screen.jobs.works[0](SimpleNamespace(heartbeat=lambda: None))
    assert set(vstate.tables_recreated_at) == set(_TABLES)
    vstate.set_result(_report(*_TABLES))
    vstate._compared_run_start = COMPARED
    _tone, header, body = stale_tables_hold(validation_stale_tables(vstate, None, None))
    assert header == CHANGED
    for claim in ("recreated shop", "are empty", "is empty"):
        assert claim not in body
    assert "Schema Conversion ran Replace on shop.orders, shop.items after" in body
    assert "The tables that it recreated have lost their rows: load them again" in body
    assert body.endswith("Then re-check them on the Validation step.")


@pytest.mark.parametrize("go", ["all", "one object"])
def test_a_table_whose_drop_aurora_dsql_refused_is_not_noted(monkeypatch, go) -> None:
    """It still has its rows. The note of an earlier Replace stays, and during the Replace
    every table is noted: each can be empty by then."""
    import asyncio

    from tests.test_v596_replace_trigger_disclosure import _screen

    vstate, told, during = ValidationState(), [], []
    vstate.note_tables_recreated(["shop.orders"], at=BEFORE)
    s = _screen(monkeypatch, triggers={}, on_replaced=vstate.note_tables_recreated)
    real = s.applier.apply_object

    def _apply(name, *rest):
        during.append(vstate.tables_recreated_at["shop.orders"] > BEFORE)
        if name == "shop.orders":
            raise RuntimeError("cannot drop table because other objects depend on it")
        return real(name, *rest)

    monkeypatch.setattr(s.applier, "apply_object", _apply)
    if go == "all":
        s.runner()
        s.ui.run_timers()
        s.ui.click("Confirm replace")
        s.jobs.works[0](SimpleNamespace(
            heartbeat=lambda: None,
            mark_dropped=lambda tables, dropped: told.append((list(tables), dropped))))
        assert told == [(["shop.orders"], False)]
    else:
        asyncio.run(s.apply_object("shop.orders"))
        s.ui.click("Confirm replace")
    assert during[0]
    assert vstate.tables_recreated_at.pop("shop.orders") == BEFORE
    assert ("shop.items" in vstate.tables_recreated_at) is (go == "all")


def test_one_objects_replace_marks_its_table_before_and_after(monkeypatch) -> None:
    """A validation that started while the object was applied may have read the old table."""
    import asyncio

    from tests.test_v596_replace_trigger_disclosure import _screen

    steps: list = []
    s = _screen(monkeypatch, triggers={}, on_replaced=lambda names: steps.append(list(names)))
    real = s.applier.apply_object
    monkeypatch.setattr(
        s.applier, "apply_object", lambda *a: (steps.append("apply"), real(*a))[1])
    asyncio.run(s.apply_object("shop.orders"))
    s.ui.click("Confirm replace")
    assert steps == [["shop.orders"], "apply", ["shop.orders"]]


def test_the_schema_screen_names_the_tables_it_replaces(monkeypatch) -> None:
    from tests.test_v596_replace_trigger_disclosure import _TABLES, _screen

    replaced: list = []
    s = _screen(monkeypatch, triggers={}, on_replaced=lambda names: replaced.append(list(names)))
    s.runner()
    s.ui.run_timers()
    s.ui.click("Confirm replace")
    assert replaced == []  # nothing is dropped before the job runs
    real = s.applier.apply_object
    monkeypatch.setattr(
        s.applier, "apply_object", lambda *a: (replaced.append("apply"), real(*a))[1])
    s.jobs.works[0](SimpleNamespace(heartbeat=lambda: None))
    # Before the first DROP, and again once every table is recreated.
    assert replaced[0] == list(_TABLES) and replaced[-1] == list(_TABLES)
    assert "apply" in replaced[1:-1]


@pytest.mark.parametrize("validated", [True, False])
def test_a_replace_reports_its_tables_and_a_restart_keeps_them(validated) -> None:
    from dsql_migrator.ui import app
    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.evaluation import EvaluationState
    from dsql_migrator.ui.schema_conversion import SchemaConversionState
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.session_persistence import (
        _validation_sig,
        apply_session_snapshot,
        capture_session_snapshot,
    )

    take_back = app._forget_applied_foreign_keys("s-replace", ["app.b", "app.c"])
    vstate = app.VALIDATION_STORE.get_or_create("s-replace")
    assert set(vstate.tables_recreated_at) == {"app.b", "app.c"}
    take_back(["app.c"])
    assert set(vstate.tables_recreated_at) == {"app.b"}

    saved = ValidationState()
    if validated:  # without it, Start CDC still waits for a load of the table
        saved.set_result(_report("app.a", "app.b"))
    before = _validation_sig(saved)
    saved.note_tables_recreated(["app.b"], at=AFTER)
    assert _validation_sig(saved) != before  # the change alone is saved

    def states():
        return (SessionStore().get_or_create("s1"), EvaluationState(), SchemaConversionState(),
                DataMigrationState())

    snapshot = capture_session_snapshot("s1", *states(), saved)
    restored = ValidationState()
    apply_session_snapshot(snapshot, *states(), restored)
    assert restored.tables_recreated_at == {"app.b": AFTER}


# ---------------------------------------------------------------------------
# 3. The Validation step says the same, and offers the re-check
# ---------------------------------------------------------------------------


def _validation(monkeypatch, job, *, report=None):
    """The REAL Validation screen over ``report`` (default: both tables match)."""
    from tests.test_ui_validation import _g1_screen, _ModeAwareValidator, _TimerUi

    ui = _TimerUi()
    validator = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, validator, ledger_tables=(), ui=ui)
    s.ui, s.validator = ui, validator
    s.session.set_migration_type(MigrationType.FULL_LOAD_ONLY)
    s.mstate.migration_type = MigrationType.FULL_LOAD_ONLY
    s.mstate.selection = TableSelection(selected_tables=["orders", "customers"])
    s.mstate.job_id = "job-1"
    real = s.manager.get_status
    monkeypatch.setattr(
        s.manager, "get_status", lambda job_id: job if job_id == "job-1" else real(job_id))
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    s.vstate.set_result(report or _report("orders", "customers"))
    s.vstate._compared_run_start = COMPARED
    s.content(lambda: None)
    return s


def test_the_validation_verdict_waits_for_a_reloaded_table_and_offers_the_re_check(
        monkeypatch) -> None:
    job = _job("DONE", [_loaded("orders", AFTER), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    body = s.ui.body()
    assert "Ready for cut-over" not in body
    assert CHANGED in body and "orders was loaded again after this validation" in body
    (recheck,) = [cb for text, cb in s.ui.clicks if text == "Re-check 1 table(s)"]
    recheck()
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    s.ui.texts.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" in s.ui.body() and CHANGED not in s.ui.body()


def test_the_validation_step_offers_the_re_check_of_a_replaced_table(monkeypatch) -> None:
    """It is what releases a table that the Replace left as it was, without a full run."""
    job = _job("DONE", [_loaded("orders"), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    s.vstate.note_tables_recreated(["orders"], at=AFTER)
    s.ui.texts.clear()
    s.ui.clicks.clear()
    s.content(lambda: None)
    assert "Schema Conversion ran Replace on orders after this validation" in s.ui.body()
    (recheck,) = [cb for text, cb in s.ui.clicks if text == "Re-check 1 table(s)"]
    recheck()
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    s.ui.texts.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" in s.ui.body() and CHANGED not in s.ui.body()


def test_the_validation_verdict_of_a_normal_run_is_unchanged(monkeypatch) -> None:
    job = _job("DONE", [_loaded("orders"), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    assert "Ready for cut-over" in s.ui.body()
    assert CHANGED not in s.ui.body() and LOADING not in s.ui.body()


def test_a_load_that_ends_during_the_comparison_is_logged_as_held(monkeypatch) -> None:
    from tests.test_ui_validation import _g1_detail

    job = _job("DONE", [_loaded("orders"), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    s.run()
    assert "; ready for cut-over" in _g1_detail(s.logged, "validation completed")
    s.logged.clear()
    s.validator.on_call = lambda _n: setattr(
        job.chunks[0], "finished_at", datetime.now(timezone.utc))
    s.run()
    detail = _g1_detail(s.logged, "validation completed")
    assert "; cut over held: tables may have changed while they were compared" in detail
    assert "ready for cut-over" not in detail


def test_a_mismatch_reloaded_since_says_what_to_do_next(monkeypatch) -> None:
    from tests.test_ui_validation import _failing_report_for_render

    job = _job("DONE", [_loaded("orders", AFTER), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job, report=_failing_report_for_render())
    body = s.ui.body()
    assert "Not ready for cut-over" in body and CHANGED in body


def test_a_table_the_result_never_compared_is_asked_for_first(monkeypatch) -> None:
    # The re-run it asks for compares the reloaded table too: one instruction, not two.
    job = _job("DONE", [_loaded("orders", AFTER)], counts={"orders": 1})
    s = _validation(monkeypatch, job, report=_report("orders"))
    body = s.ui.body()
    assert "cut over waits until the result covers every migrated table" in body
    assert CHANGED not in body
    assert not [text for text, _cb in s.ui.clicks if text.startswith("Re-check 1")]


def test_the_validation_step_waits_for_a_new_load_when_the_record_is_lost(monkeypatch) -> None:
    job = _job("DONE", [_loaded("orders"), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    s.mstate.job_id = "lost"
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.FULL_LOAD, StepStatus.FAILED))
    s.ui.texts.clear()
    s.content(lambda: None)
    assert RECORD_LOST in s.ui.body() and "Ready for cut-over" not in s.ui.body()


def test_no_re_check_is_offered_for_a_table_still_to_load(monkeypatch) -> None:
    job = _job("FAILED", [_loaded("orders", AFTER, status="FAILED"), _loaded("customers")],
               counts={"orders": 1, "customers": 1})
    s = _validation(monkeypatch, job)
    assert "orders is not completely loaded" in s.ui.body()
    assert not [text for text, _cb in s.ui.clicks if text.startswith("Re-check 1")]


# ---------------------------------------------------------------------------
# 4. "Explained" needs the record evidence to agree
# ---------------------------------------------------------------------------


def _short(*, missing, extra=0, dropped=3, source=15, target=12, reconcile=True):
    return TableValidationResult(
        table="app.media", source_row_count=source, target_row_count=target,
        row_count_match=False, checksum_match=False, matched=False, rows_quarantined=dropped,
        reconcile=ReconcileResult(
            pk_column="id", source_count=source, target_count=target,
            missing_on_target=missing, extra_on_target=extra, consistent=False,
        ) if reconcile else None,
    )


def test_a_deficit_is_explained_only_when_the_records_agree() -> None:
    assert _short(missing=3).deficit_explained_by_quarantine
    assert _short(missing=3, reconcile=False).deficit_explained_by_quarantine
    # 5 missing and 2 extra also leave a deficit of 3.
    assert not _short(missing=5, extra=2).deficit_explained_by_quarantine
    assert not _short(missing=4).deficit_explained_by_quarantine


def test_hidden_missing_and_extra_rows_are_not_offered_a_sign_off() -> None:
    from dsql_migrator.ui.validation import (
        _failure_reasons,
        _render_recovery_section,
        cutover_release_state,
        summarize_validation,
    )

    item = _short(missing=5, extra=2)
    summary = summarize_validation(
        ValidationReport.build(mode=ValidationMode.CHECKSUM, items=[item]))
    assert cutover_release_state(summary, gap_accepted=True) == "blocked"
    reasons = " ".join(_failure_reasons(item))
    assert "Fully explained" not in reasons
    assert "Partly explained: 3 row(s)" in reasons and "but 2 more are missing" in reasons
    ui = _CopyUi()
    _render_recovery_section(ui, summary, _drift_na())
    assert "extra" in ui.body().lower() and "Drop & reload" in ui.body()


def test_an_explained_gap_does_not_claim_the_other_rows_were_proven() -> None:
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        _render_verdict,
        summarize_validation,
    )

    summary = summarize_validation(_quarantine_report(dropped=3, missing=3))
    verdict, checks = _CopyUi(), _CopyUi()
    _render_verdict(verdict, summary, _drift_na())
    _render_readiness_checks(checks, summary, _drift_na())
    sign_off = _render_cutover_screen(summary_kind="explained")[0].body()
    accepted = _render_cutover_screen(summary_kind="explained", accepted=True)[0].body()
    unproven = "did not prove the values of the other rows in ecommerce.product_media"
    for text in (verdict.body(), sign_off, accepted):
        assert unproven in text
    for text in (verdict.body(), checks.body(), sign_off, accepted):
        for claim in ("no unexplained difference", "nothing unexplained", "Nothing unexplained",
                      "Everything else matched", "Every difference is explained"):
            assert claim not in text


def _dropped_parent_report(orphans=40, *, unrelated=False) -> ValidationReport:
    """3 rows of ``b`` were dropped, and ``a`` holds rows that reference ``b``."""
    def _table(name, source, target, dropped=0):
        same = source == target
        return TableValidationResult(
            table=name, source_row_count=source, target_row_count=target,
            row_count_match=same, checksum_match=same, matched=same, rows_quarantined=dropped,
            reconcile=ReconcileResult(
                pk_column="id", source_count=source, target_count=target,
                missing_on_target=dropped, extra_on_target=0, consistent=same))

    findings = [OrphanFinding(table="a", foreign_key="fk_b", referenced_table="b",
                              orphan_count=orphans)] if orphans else []
    if unrelated:
        findings.append(OrphanFinding(table="b", foreign_key="fk_a", referenced_table="a",
                                      orphan_count=2))
    return ValidationReport.build(
        mode=ValidationMode.CHECKSUM, items=[_table("a", 100, 100), _table("b", 15, 12, 3)],
        orphan_findings=findings, orphan_check_performed=True)


def test_the_sign_off_of_a_dropped_parent_row_names_its_orphan_rows(monkeypatch) -> None:
    job = _job("DONE", [_loaded("a"), _loaded("b")], counts={"a": 100, "b": 15})
    s = _held(monkeypatch, job)
    s.vstate.set_result(_dropped_parent_report())
    s.vstate._compared_run_start = COMPARED
    s.ui.texts.clear()
    s.content(lambda: None)
    offer = _body(s)
    # Still an offer, never a dead end: the source's child rows are correct.
    assert "gap and continue to cut-over" in offer and "How to cut over" not in offer

    s.vstate.accept_explained_gap = True
    s.ui.texts.clear()
    s.content(lambda: None)
    accepted = _body(s)
    assert FINISH in accepted and "Cutting over with an accepted gap" in accepted
    for text in (offer, accepted):
        assert "a.fk_b -> b (40 row(s))" in text
        assert "child rows with no parent row" in text
        # What it means for the foreign keys that the runbook adds.
        assert "check of the rows already loaded fails for" in text
    # A target that is knowingly short is not "proven consistent".
    assert "Validation passed" not in accepted and "proven the target" not in accepted
    assert "you're ready to switch your app to DSQL" in accepted
    # The record of the sign-off covers them too.
    details = []
    monkeypatch.setattr("dsql_migrator.ui.cutover.log_activity",
                        lambda *a, **k: details.append(k.get("detail", "")))
    s.runner()
    assert any("on 1 foreign key(s) with orphan rows" in d for d in details), details


def test_the_sign_off_says_nothing_of_orphans_when_there_are_none(monkeypatch) -> None:
    for accepted in (False, True):
        body = _render_cutover_screen(summary_kind="explained", accepted=accepted)[0].body()
        assert "no parent row" not in body


def test_a_recheck_that_finds_other_orphan_rows_asks_for_the_gap_again() -> None:
    state = ValidationState()
    before = _dropped_parent_report()
    state.set_result(before)
    state.accept_explained_gap = True
    child = [item for item in before.items if item.table == "a"]
    assert state.merge_recheck_result(child, orphan_findings=before.orphan_findings)
    assert state.accept_explained_gap is True
    assert state.merge_recheck_result(
        child, orphan_findings=_dropped_parent_report(41).orphan_findings)
    assert state.accept_explained_gap is False


# ---------------------------------------------------------------------------
# 5. An accepted gap belongs to the result it was accepted for
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("reset", ["set_result", "clear_outputs"])
def test_a_new_validation_asks_for_the_gap_again(reset) -> None:
    state = ValidationState()
    state.set_result(_quarantine_report(dropped=3, missing=3))
    state.accept_explained_gap = True
    if reset == "set_result":
        state.set_result(_quarantine_report(dropped=5, missing=5, target=10))
    else:
        state.clear_outputs()
    assert state.accept_explained_gap is False


def test_a_re_check_keeps_the_acceptance_only_for_the_same_gap() -> None:
    state = ValidationState()
    state.set_result(_quarantine_report(dropped=3, missing=3))
    state.accept_explained_gap = True
    same = _quarantine_report(dropped=3, missing=3).items
    state.merge_recheck_result([same[0], same[-1]])
    assert state.accept_explained_gap is True
    state.merge_recheck_result([_quarantine_report(dropped=5, missing=5, target=10).items[-1]])
    assert state.accept_explained_gap is False


# ---------------------------------------------------------------------------
# 6. A row count does not prove an UPDATE arrived
# ---------------------------------------------------------------------------


def _verdict(report) -> "list[tuple[str, str]]":
    from dsql_migrator.ui import validation as v

    seen: list = []
    real, v.render_notice = v.render_notice, lambda _ui, *, tone, header, body="", **_k: (
        seen.append((tone, f"{header} {body}")))
    try:
        v._render_verdict(_CopyUi(), v.summarize_validation(report), _drift_na())
    finally:
        v.render_notice = real
    return seen


def _matching(mode, *, reconcile=True):
    return ValidationReport.build(mode=mode, reconcile_requested=reconcile, items=[
        TableValidationResult(
            table="app.a", source_row_count=5, target_row_count=5, row_count_match=True,
            checksum_match=True if mode is ValidationMode.CHECKSUM else None, matched=True,
            reconcile=ReconcileResult(
                pk_column="id", source_count=5, target_count=5, missing_on_target=0,
                extra_on_target=0, consistent=True) if reconcile else None)])


def test_a_row_count_verdict_says_the_values_were_not_compared() -> None:
    for reconcile in (True, False):
        ((tone, text),) = _verdict(_matching(ValidationMode.ROW_COUNT, reconcile=reconcile))
        assert tone == "success" and text.startswith("Row counts match - run ")
        assert "Source and target are consistent" not in text
        assert "not the other values" in text and "Row count + checksum" in text
        assert ("primary keys were compared" in text) is reconcile
    ((tone, text),) = _verdict(_matching(ValidationMode.CHECKSUM))
    assert tone == "success" and "not the other values" not in text


def test_the_cdc_runbook_names_the_checksum_mode_for_the_final_validation(monkeypatch) -> None:
    from dsql_migrator.ui import cutover as uic

    s = _cutover(monkeypatch, selected=["a"], report_tables=["a"],
                 mtype=MigrationType.FULL_LOAD_AND_CDC,
                 jobs=_Jobs({"job-1": _job("DONE", [_loaded("a")], counts={"a": 1})}))
    monkeypatch.setattr(uic, "_cdc_in_use", lambda _s: True)
    s.content(lambda: None)
    body = _body(s)
    assert "Re-run validation here for the final go/no-go in Row count + checksum mode" in body
    assert "reads every row on both sides while writes are stopped" in body


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
@pytest.mark.parametrize("chapter", ["10-cut-over.md", "11-customer-faq.md"])
def test_the_manual_names_the_checksum_mode_after_the_drain(lang, chapter) -> None:
    from pathlib import Path

    text = (Path(__file__).parents[1] / "docs" / "manual" / lang / chapter).read_text("utf-8")
    steps = [line for line in text.splitlines() if line.startswith("4.")]
    assert any("**Row count + checksum**" in line for line in steps), steps
