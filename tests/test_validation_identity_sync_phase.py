# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The report comes first, the identity sequences after it.

The report used to wait for the sequences of every table. It is shown when the comparison
ends; until the sequences are done, nothing may call the target ready for cut over.

Doubles only: no AWS, no source, no Aurora DSQL, no UI start.
"""

from __future__ import annotations

import json
import threading
import time

import pytest

from dsql_migrator.core.models import (
    StepStatus,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.target_introspector import IDENTITY_SYNC_STOPPED_REASON
from dsql_migrator.ui import validation as v
from dsql_migrator.ui.session_persistence import _validation_sig
from dsql_migrator.ui.validation import ValidationState, identity_sync_sentence
from dsql_migrator.ui.workflow import (
    StepView,
    WorkflowStep,
    get_status,
    is_prerequisite_met,
    with_status,
)
from tests.test_g12_table_set_after_load import _cutover, _report
from tests.test_ui_validation import _g1_screen, _ModeAwareValidator, _ScreenUi

WAITS = "Tables match — cut over waits until the identity sequences are updated"
UPDATE = "Tables match — update the identity sequences before you cut over"
NOT_YET = "Tables match — the identity sequences are not updated yet"
UNFINISHED = "The update of the identity sequences did not finish"
OPEN = (v.IDENTITY_SYNC_RUNNING, v.IDENTITY_SYNC_DEFERRED, v.IDENTITY_SYNC_FAILED,
        v.IDENTITY_SYNC_UNFINISHED)


class _Ui(_ScreenUi):
    """Also keeps the timers, the notifications and every text that is set later."""

    def __init__(self) -> None:
        super().__init__()
        self.timers: list = []
        self.notes: list[str] = []

    class _El(_ScreenUi._El):
        is_deleted = False

        def set_text(self, text):
            self._ui.texts.append(str(text))

    def timer(self, _interval, callback, *_a, **_k):
        self.timers.append(callback)
        return self._El(self)

    def notify(self, message="", **_k):
        self.notes.append(str(message))

    def clear(self) -> None:
        self.texts.clear()
        self.clicks.clear()
        self.timers.clear()


class _Run:
    """A run whose sync stops at a gate after ``before`` of its tables."""

    def __init__(self, monkeypatch, *, outcome=None, before=1, validator=None):
        self.at_gate, self.go = threading.Event(), threading.Event()
        self.ui = _Ui()
        self.refreshed = 0

        def sync(names, *, heartbeat, should_stop, **_kw):
            out: dict = {}
            for index, name in enumerate(names):
                heartbeat()
                if index == before:
                    self.at_gate.set()
                    assert self.go.wait(5.0)
                out[name] = IDENTITY_SYNC_STOPPED_REASON if should_stop() else (
                    (outcome or {}).get(name)
                )
            return out

        self.s = _g1_screen(monkeypatch, validator or _ModeAwareValidator(), ledger_tables=(),
                            ui=self.ui, sync=sync)
        # As the app: the step before is done, so only Validation holds Cut over.
        self.s.session.set_workflow(
            with_status(self.s.session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
        )
        self.s.vstate.mode = ValidationMode.CHECKSUM

    def start(self) -> None:
        self.thread = threading.Thread(target=self.s.run, daemon=True)
        self.thread.start()
        assert self.at_gate.wait(5.0)
        self.await_job()

    def await_job(self) -> None:
        # The app sets it on the event loop, before any page is drawn.
        while self.s.vstate.job_id is None:
            time.sleep(0.001)

    def finish(self) -> None:
        self.go.set()
        self.thread.join(5.0)
        assert not self.thread.is_alive()

    def page(self) -> str:
        self.ui.clear()

        def refresh():
            self.refreshed += 1

        self.s.content(refresh)
        return self.ui.body()

    def poll(self) -> None:
        armed, self.ui.timers = self.ui.timers, []
        for callback in armed:
            callback()

    @property
    def status(self):
        return get_status(self.s.session.workflow, WorkflowStep.VALIDATION)


@pytest.fixture
def started(monkeypatch):
    runs: list[_Run] = []

    def _make(**kw):
        run = _Run(monkeypatch, **kw)
        runs.append(run)
        run.start()
        return run

    yield _make
    for run in runs:
        run.go.set()


def test_the_report_is_shown_while_the_sequences_are_updated(started) -> None:
    run = started()
    body = run.page()
    assert WAITS in body and "Per-table results" in body
    assert "Updating identity sequences: 1 of 2 tables" in body
    # Nothing calls it ready, and Cut over stays closed.
    assert "Ready for cut-over" not in body
    assert run.status is StepStatus.IN_PROGRESS
    assert not is_prerequisite_met(run.s.session.workflow, WorkflowStep.CUT_OVER)
    # A re-check would take the job slot of the sync.
    assert not [text for text, _cb in run.ui.clicks if "check" in text.lower()]
    assert "Objects to validate" not in body

    run.finish()
    run.poll()
    assert run.status is StepStatus.DONE and run.refreshed == 1
    body = run.page()
    assert "Ready for cut-over" in run.ui.texts and WAITS not in body
    assert "Updating identity sequences" not in body
    assert is_prerequisite_met(run.s.session.workflow, WorkflowStep.CUT_OVER)


def test_the_page_of_the_comparison_draws_the_report_when_it_arrives(monkeypatch) -> None:
    """The poll of a running comparison only updated its label, so the report waited for the
    end of the job."""
    compared = threading.Event()
    run = _Run(monkeypatch, validator=_ModeAwareValidator(lambda _n: compared.wait(5.0)))
    thread = threading.Thread(target=run.s.run, daemon=True)
    thread.start()
    run.await_job()
    assert "Per-table results" not in run.page()
    run.poll()
    assert run.refreshed == 0
    compared.set()
    assert run.at_gate.wait(5.0)
    run.poll()
    assert run.refreshed == 1
    run.go.set()
    thread.join(5.0)


def test_the_step_and_the_log_do_not_say_ready_before_the_sequences_are_done(started) -> None:
    run = started()
    state = run.s.vstate
    assert v.validation_step_view(
        run.s.session, state, run.s.mstate, run.s.manager, None
    ) == StepView("Updating identity sequences", "active")
    (done,) = [e for e in run.s.logged if e["action"] == "validation completed"]
    assert "ready for cut-over once the identity sequences are updated" in done["detail"]
    assert not [e for e in run.s.logged if e["action"] == "identity sequences checked"]
    run.finish()
    (closing,) = [e for e in run.s.logged if e["action"] == "identity sequences checked"]
    assert closing["detail"] == "2 table(s): no identity sequence had to be advanced"


def test_a_new_run_is_refused_while_the_sequences_are_updated(started) -> None:
    run = started()
    job = run.s.vstate.job_id
    report = run.s.vstate.result
    # run() calls the step's runner, then waits for the job.
    again = threading.Thread(target=run.s.run, daemon=True)
    again.start()
    again.join(0.5)
    assert run.ui.notes == [
        "Validation is still updating the identity sequences. Wait until it finishes, then "
        "start this again."
    ]
    assert run.s.vstate.job_id == job and run.s.vstate.result is report
    run.finish()


def test_a_stop_keeps_the_report_and_says_that_the_sequences_are_not_done(started) -> None:
    run = started()
    run.page()
    ((_text, stop),) = [c for c in run.ui.clicks if c[0] == "Stop updating"]
    stop()
    assert "Stopping after the current tables" in run.ui.texts
    run.finish()
    assert run.s.manager.get_status(run.s.vstate.job_id).status == "CANCELLED"
    run.poll()
    # The comparison is finished: not "Not started" beside a finished report.
    assert run.status is StepStatus.DONE
    assert run.s.vstate.identity_sync_open == v.IDENTITY_SYNC_UNFINISHED
    body = run.page()
    assert UPDATE in body and UNFINISHED in body and "Ready for cut-over" not in body
    # A table the stop left out did not fail.
    assert "Identity sequence sync failed" not in body
    assert "Click Re-run validation, or use Sync identity sequences" in body


def test_a_sync_that_broke_is_not_done(started) -> None:
    """resync_identity_sequences never raises; whatever else ends the job early must not read
    as a finished sync, nor as a failed comparison."""
    run = started()
    run.s.manager.request_cancel(run.s.vstate.job_id)
    run.s.vstate.set_identity_sync_progress(1, 2)
    run.finish()
    run.s.vstate._identity_sync_phase = v.IDENTITY_SYNC_RUNNING  # nobody recorded an end
    body = run.page()  # not polled: the page was away when the job ended
    assert run.status is StepStatus.DONE
    assert UNFINISHED in body and "Ready for cut-over" not in body


def test_a_failed_sequence_holds_the_word_ready(started) -> None:
    run = started(outcome={"orders": "denied"})
    run.finish()
    run.poll()
    body = run.page()
    assert run.s.vstate.identity_sync_open == v.IDENTITY_SYNC_FAILED
    assert UPDATE in body and "Ready for cut-over" not in body
    assert "Identity sequence sync failed — do not cut over yet" in body


def test_an_older_sync_does_not_write_over_a_reset_session(started) -> None:
    run = started()
    run.s.vstate.clear_outputs()
    run.s.vstate.mark_run_started()  # a newer run (or Start over) owns the state now
    run.finish()
    assert run.s.vstate.identity_sync is None
    assert run.s.vstate.identity_sync_open == ""
    assert run.s.vstate.identity_sync_progress is None


def test_a_deferred_sync_is_not_forgotten_by_a_re_check(monkeypatch) -> None:
    """A table behind the source deferred the sync; once a re-check found it equal, the page
    said "Ready for cut-over" although no sequence had been advanced."""
    state = ValidationState()
    behind = TableValidationResult(table="orders", source_row_count=3, target_row_count=2,
                                   row_count_match=False, matched=False)
    state.set_result(ValidationReport.build(mode=ValidationMode.CHECKSUM, items=[behind]))
    state.set_identity_sync(None, None)
    equal = behind.model_copy(update={
        "target_row_count": 3, "row_count_match": True, "checksum_match": True, "matched": True})
    assert state.merge_recheck_result([equal])
    verdict = v.report_verdict(
        v.summarize_validation(state.result), v.format_drift(state.result),
        identity_open=state.identity_sync_open,
    )
    ((tone, header, body),) = verdict.notices
    assert (tone, header) == ("info", NOT_YET)
    assert "Sync identity sequences on the Cut over step" in body


@pytest.mark.parametrize("phase", OPEN)
def test_no_open_state_reads_as_ready(phase) -> None:
    state = ValidationState()
    state.set_result(_report("a"))
    state._identity_sync_phase = phase
    for mode in (ValidationMode.CHECKSUM, ValidationMode.ROW_COUNT):
        report = state.result.model_copy(update={"mode": mode})
        verdict = v.report_verdict(
            v.summarize_validation(report), v.format_drift(report), identity_open=phase
        )
        assert all("Ready" not in h and t != "success" for t, h, _b in verdict.notices)
        assert verdict.tone != "ok"
    assert identity_sync_sentence(state)


def test_the_sync_on_cut_over_settles_it() -> None:
    state = ValidationState()
    state.set_result(_report("a"))
    state.set_identity_sync({}, {"a": "denied"})
    state.set_cutover_identity_sync({}, {"a": "denied"}, covered=["a"])
    assert state.identity_sync_open == v.IDENTITY_SYNC_FAILED
    state.set_cutover_identity_sync({}, covered=())  # no report there: nothing was synced
    assert state.identity_sync_open == v.IDENTITY_SYNC_FAILED
    state.set_cutover_identity_sync({"a": 7}, covered=["a"])
    assert state.identity_sync_open == ""


# ---------------------------------------------------------------------------
# A restart, the Cut over page, the AI tools
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("before, after", [
    (v.IDENTITY_SYNC_RUNNING, v.IDENTITY_SYNC_UNFINISHED),
    (v.IDENTITY_SYNC_UNFINISHED, v.IDENTITY_SYNC_UNFINISHED),
    (v.IDENTITY_SYNC_DEFERRED, v.IDENTITY_SYNC_DEFERRED),
    (v.IDENTITY_SYNC_FAILED, v.IDENTITY_SYNC_FAILED),
    ("", ""),
])
def test_a_restart_keeps_what_is_open(before, after) -> None:
    from dsql_migrator.core.session_state_store import SessionSnapshot
    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.evaluation import EvaluationState
    from dsql_migrator.ui.schema_conversion import SchemaConversionState
    from dsql_migrator.ui.session import SessionConnectionState
    from dsql_migrator.ui.session_persistence import (
        apply_session_snapshot,
        capture_session_snapshot,
    )

    state = ValidationState()
    state.set_result(_report("a"))
    done = _validation_sig(state)
    state._identity_sync_phase = before
    assert (_validation_sig(state) != done) is bool(before)  # so the snapshot is saved again
    snapshot = capture_session_snapshot(
        "s1", SessionConnectionState(), EvaluationState(), SchemaConversionState(),
        DataMigrationState(), state,
    )
    stored = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    restored = ValidationState()
    apply_session_snapshot(stored, SessionConnectionState(), EvaluationState(),
                           SchemaConversionState(), DataMigrationState(), restored)
    assert restored.identity_sync_open == after
    # A snapshot of an older version has no such field.
    old = json.loads(snapshot.model_dump_json())
    del old["validation_identity_sync"]
    assert SessionSnapshot.model_validate(old).validation_identity_sync == ""


def test_cut_over_waits_for_the_sequences(monkeypatch) -> None:
    opened: list = []
    page = _cutover(monkeypatch, selected=["a"], report_tables=["a"], open_step=opened.append)
    page.vstate.set_result(_report("a"), syncing=True)
    page.content(lambda: None)
    assert "Validation is still updating the identity sequences" in page.ui.texts
    assert "I've cut over to DSQL" not in page.ui.body()
    ((_text, open_validation),) = [c for c in page.ui.clicks if c[0] == "Open Validation"]
    open_validation()
    assert opened == [WorkflowStep.VALIDATION]
    page.runner()
    assert page.ui.notes == [
        "Validation is still updating the identity sequences. Wait until it finishes, then "
        "confirm the cut over."
    ]
    session = page.sessions.get_or_create("s1")
    assert get_status(session.workflow, WorkflowStep.CUT_OVER) is not StepStatus.DONE
    page.vstate.set_identity_sync({}, {})
    page.ui.texts.clear()
    page.content(lambda: None)
    assert "I've cut over to DSQL" in page.ui.body()


@pytest.mark.parametrize("phase, ran, shown", [
    ("", None, False),
    (v.IDENTITY_SYNC_UNFINISHED, None, True),
    (v.IDENTITY_SYNC_DEFERRED, None, True),
    (v.IDENTITY_SYNC_FAILED, {}, False),  # the sync here ran since: its own lines say more
])
def test_cut_over_asks_for_the_sync_that_validation_did_not_finish(phase, ran, shown) -> None:
    from tests.test_ui_validation import _cutover_summary, _CutoverUi

    ui = _CutoverUi()
    v._render_cutover_section(
        ui, _cutover_summary(), v.format_drift(_report("a")),
        identity_sync_provider=lambda: None, identity_pending_count=1,
        identity_sync_behind=bool(phase), identity_sync_result=ran,
    )
    assert ("Validation did not update every identity sequence" in ui.texts) is shown


@pytest.mark.parametrize("phase, pending, header, tone", [
    ("", 1, "Validation passed — you're ready to switch your app to DSQL", "green"),
    (v.IDENTITY_SYNC_UNFINISHED, 1,
     "Validation passed — update the identity sequences before you switch", "amber"),
    # No migrated table has an identity key: nothing to update, and no button to do it with.
    (v.IDENTITY_SYNC_UNFINISHED, 0,
     "Validation passed — you're ready to switch your app to DSQL", "green"),
])
def test_cut_over_does_not_say_ready_while_the_sequences_are_behind(
    phase, pending, header, tone
) -> None:
    from tests.test_ui_validation import _cutover_summary, _CutoverUi

    ui = _CutoverUi()
    v._render_cutover_section(
        ui, _cutover_summary(), v.format_drift(_report("a")),
        identity_sync_provider=lambda: None, identity_pending_count=pending,
        identity_sync_behind=bool(phase), identity_sync_result=None,
    )
    assert header in ui.texts
    proven = any("The tool has proven the target is consistent" in text for text in ui.texts)
    assert proven is (tone == "green")


@pytest.mark.parametrize("phase", ["", v.IDENTITY_SYNC_RUNNING, v.IDENTITY_SYNC_UNFINISHED])
def test_the_ai_reads_a_readiness_check_with_what_is_open(phase) -> None:
    summary = v.summarize_validation(_report("a"))
    asked: dict = {}
    explain = v._readiness_explainer(
        lambda **kw: asked.update(kw), summary, v.format_drift(_report("a")),
        "No source drift", "d", identity_open=phase,
    )
    explain("Heads-up")
    ready = "Overall cut-over readiness for this run: "
    assert (ready + ("NOT ready" if phase else "READY")) in asked["facts"]
    assert ("identity sequences" in asked["facts"]) is bool(phase)


def test_the_ai_tools_read_a_match_with_what_is_open() -> None:
    state = ValidationState()
    state.set_result(_report("a"), syncing=True)
    assert identity_sync_sentence(state) == (
        "Updating identity sequences. Not ready for cut over until this is done."
    )
    state.set_identity_sync_progress(312, 500)
    assert identity_sync_sentence(state).startswith(
        "Updating identity sequences: 312 of 500 tables."
    )
    state.set_identity_sync({}, {})
    assert identity_sync_sentence(state) == ""


def test_the_failed_tables_are_bounded_on_the_page() -> None:
    lines = v._bounded_outcomes(f"t{i} (denied)" for i in range(500))
    assert lines.count("(denied)") == 10
    assert lines.endswith(" (and 490 more, in the activity log)")
    assert v._bounded_outcomes(["a (x)"]) == "a (x)"
