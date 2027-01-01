# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The verdict of a validation: in the step's header and the sidebar, at the top of the page,
and on Cut over. A run that found differences is DONE, and used to read "Success" there."""

from __future__ import annotations

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    OrphanFinding,
    StepStatus,
    TableSelection,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.design import STATE_TONES
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.validation import (
    ValidationState,
    _render_cutover_section,
    _render_failing_tables,
    _render_readiness_checks,
    _table_row,
    format_drift,
    report_verdict,
    summarize_validation,
    validation_step_view,
)
from dsql_migrator.ui.workflow import StepView, WorkflowStep, with_status
from tests.test_g12_table_set_after_load import _cutover, _inv, _Jobs
from tests.test_g12_table_set_after_load import _job as _load_job
from tests.test_ui_validation import _CopyUi, _drift_na, _g1_screen, _ScreenUi
from tests.test_validation_freshness import AFTER, COMPARED, _loaded
from tests.test_validation_recovery_card import _Fixed

CHECKSUM, COUNTS = ValidationMode.CHECKSUM, ValidationMode.ROW_COUNT


def _table(name="a", *, matched=True, checksum=True, **fields) -> TableValidationResult:
    return TableValidationResult(**{
        "table": name, "source_row_count": 5, "target_row_count": 5, "row_count_match": True,
        "checksum_match": checksum, "matched": matched, **fields,
    })


def _differs(name) -> TableValidationResult:
    return _table(name, matched=False, checksum=False)


def _dropped(name) -> TableValidationResult:
    """Short by exactly the row that the load reported as dropped."""
    return _table(name, matched=False, checksum=False, target_row_count=4,
                  row_count_match=False, rows_quarantined=1)


def _unread(name) -> TableValidationResult:
    return _table(name, matched=False, checksum=None, error="OperationalError: denied")


def _report(*items, mode=CHECKSUM, orphans=(), reconcile=False) -> ValidationReport:
    return ValidationReport.build(
        mode=mode, items=list(items), orphan_findings=list(orphans),
        reconcile_requested=reconcile,
    )


_ORPHANS = OrphanFinding(table="a", foreign_key="fk", referenced_table="p", orphan_count=2)


def _state(report, *, restored=False) -> ValidationState:
    state = ValidationState()
    if restored:
        state.restore(report, COMPARED)
    else:
        state.set_result(report)
    return state


def _shown(vstate, *, status=StepStatus.DONE, migration=None, jobs=None, inventory=None):
    session = SessionStore().get_or_create("s1")
    session.set_workflow(with_status(session.workflow, WorkflowStep.VALIDATION, status))
    return validation_step_view(
        session, vstate, migration or DataMigrationState(), jobs or _Jobs({}), inventory
    )


# ---------------------------------------------------------------------------
# The state of the step
# ---------------------------------------------------------------------------

REPORTS = [
    ("match", _report(_table("a"), _table("b")), StepView("Match", "ok")),
    ("row counts", _report(_table(checksum=None), mode=COUNTS),
     StepView("Row counts match", "ok")),
    # Equal counts, so Fast sweep compared no values although the run was asked to.
    ("fast sweep", _report(_table(checksum=None, deep_checks_skipped=True)),
     StepView("Row counts match", "ok")),
    ("one differs", _report(_table("a"), _differs("b")), StepView("1 table differs", "bad")),
    ("three differ", _report(*map(_differs, "abc"), _table("d")),
     StepView("3 tables differ", "bad")),
    ("dropped rows only", _report(_dropped("a"), _table("b")),
     StepView("Missing rows explained", "warning")),
    ("dropped rows and a difference", _report(_dropped("a"), _differs("b")),
     StepView("1 table differs", "bad")),
    ("unread table", _report(_unread("a"), _table("b")),
     StepView("1 table could not be compared", "warning")),
    ("unread table and dropped rows", _report(_unread("a"), _dropped("b")),
     StepView("1 table could not be compared", "warning")),
    ("unread table and a difference", _report(_unread("a"), _differs("b")),
     StepView("1 table differs", "bad")),
    ("orphan check did not run",
     _report(_table(matched=False, orphan_check_error="denied")),
     StepView("Not everything was compared", "warning")),
    ("records not compared", _report(_table(checksum=None), mode=COUNTS, reconcile=True),
     StepView("Not everything was compared", "warning")),
    ("orphan rows", _report(_table(), orphans=[_ORPHANS]), StepView("Orphan rows found", "bad")),
]


@pytest.mark.parametrize(
    "report, view", [r[1:] for r in REPORTS], ids=[r[0] for r in REPORTS]
)
def test_the_step_shows_what_the_validation_found(report, view) -> None:
    assert _shown(_state(report)) == view
    assert view.tone in STATE_TONES


@pytest.mark.parametrize("report", [r[1] for r in REPORTS], ids=[r[0] for r in REPORTS])
def test_the_box_has_the_tone_of_the_state(report) -> None:
    """One source for both, so that they cannot disagree."""
    verdict = report_verdict(summarize_validation(report), format_drift(report))
    ((tone, header, _body),) = verdict.notices
    assert {"success": "ok", "error": "bad"}.get(tone, tone) == _shown(_state(report)).tone
    assert header.startswith(
        {"ok": ("Ready for cut-over", "Row counts match - run Row count + checksum"),
         "bad": "Not ready for cut-over"}.get(verdict.tone, "")
    )


def test_each_table_counts_as_what_its_row_says() -> None:
    """"2 tables differ" sends the operator to look for a second one that says "Differs"."""
    report = _report(_unread("a"), _dropped("b"), _differs("c"), _table("d"))
    rows = [_table_row(item)["result"] for item in report.items]
    assert [row["text"] for row in rows] == [
        "Could not be compared", "Missing rows explained", "Differs", "Match",
    ]
    assert _shown(_state(report)) == StepView("1 table differs", "bad")
    summary = summarize_validation(report)
    checks, failing = _Tree(), _Tree()
    _render_readiness_checks(checks, summary, format_drift(report))
    assert checks.texts[checks.texts.index("Data identical") + 2].startswith(
        "1/4 tables matched, 1 differs, 1 could not be compared, 1 with missing rows "
        "explained (mode: Row count + checksum)."
    )
    _render_failing_tables(failing, report, summary)
    (_title, *icons) = [node.text for node in failing.nodes("icon")]
    assert icons == [row["icon"] for row in rows[:3]] == ["warning", "warning", "error"]


@pytest.mark.parametrize("status", [s for s in StepStatus if s is not StepStatus.DONE])
def test_a_run_that_is_not_done_shows_its_status(status) -> None:
    assert _shown(_state(_report(_table())), status=status) is None
    assert _shown(ValidationState()) is None


def test_a_run_that_ended_on_another_page_is_not_in_progress() -> None:
    # The page records the result only when it is open; the sidebar said "In progress" until then.
    vstate = ValidationState()
    vstate.job_id = "run"
    running = _Jobs({"run": _load_job("RUNNING", [])})
    assert _shown(vstate, status=StepStatus.IN_PROGRESS, jobs=running) is None
    ended = _Jobs({"run": _load_job("DONE", [])})
    assert _shown(vstate, status=StepStatus.IN_PROGRESS, jobs=ended) == StepView(
        "Finished - open this step", "neutral")


def test_a_recheck_shows_that_it_runs() -> None:
    vstate = _state(_report(_differs("a"), _differs("b")))
    vstate.job_id = "recheck"
    vstate.start_recheck(["a", "b"])
    running = _Jobs({"recheck": _load_job("RUNNING", [])})
    assert _shown(vstate, jobs=running) == StepView("Re-checking 2 tables", "active")
    ended = _Jobs({"recheck": _load_job("DONE", [])})
    assert _shown(vstate, jobs=ended) == StepView("2 tables differ", "bad")


@pytest.mark.parametrize(
    "report, label",
    [
        (_report(_table()), "Matched in the last session"),
        (_report(_table(checksum=None), mode=COUNTS), "Row counts matched in the last session"),
    ],
)
def test_a_result_from_before_a_restart_is_not_shown_as_a_match_of_now(report, label) -> None:
    assert _shown(_state(report, restored=True)) == StepView(label, "neutral")
    ((tone, header, _),) = report_verdict(
        summarize_validation(report), format_drift(report), restored=True
    ).notices
    assert tone == "info" and header.startswith(label)
    # A difference stays one.
    assert _shown(_state(_report(_differs("a")), restored=True)).tone == "bad"


def _migration(selected, mtype=MigrationType.FULL_LOAD_ONLY) -> DataMigrationState:
    state = DataMigrationState()
    state.migration_type, state.job_id = mtype, "job-1"
    state.selection = TableSelection(selected_tables=list(selected))
    return state


def test_a_match_from_before_a_reload_or_of_another_table_set_is_not_a_match() -> None:
    vstate = _state(_report(_table("a"), _table("b")))
    vstate._compared_run_start = COMPARED
    current = _Jobs({"job-1": _load_job("DONE", [_loaded("a"), _loaded("b")],
                                        counts={"a": 1, "b": 1})})
    inventory = _inv("a", "b", "c")
    both = _migration(["a", "b"])
    assert _shown(vstate, migration=both, jobs=current, inventory=inventory).label == "Match"

    reloaded = _Jobs({"job-1": _load_job("DONE", [_loaded("a"), _loaded("b", AFTER)],
                                         counts={"a": 1, "b": 1})})
    assert _shown(vstate, migration=both, jobs=reloaded, inventory=inventory) == StepView(
        "Result out of date", "warning"
    )
    more = _migration(["a", "b", "c"])
    assert _shown(vstate, migration=more, jobs=current, inventory=inventory) == StepView(
        "Not every table was compared", "warning"
    )


def test_a_match_that_cdc_holds_is_not_green(monkeypatch) -> None:
    """Dead-lettered changes of a table that was compared by its row count only."""
    fixed = _Fixed(_report(_table("orders"), _table("customers")))
    s = _g1_screen(monkeypatch, fixed, ui=_ScreenUi(), cdc=True)
    s.run()
    s.vstate.set_result(_report(_table("orders", checksum=None), mode=COUNTS))
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE)
    )
    assert validation_step_view(
        s.session, s.vstate, s.mstate, s.manager, None
    ) == StepView("Tables match, cut over waits", "warning")


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------


class _Tree:
    """A UI double that keeps what is drawn in the order of the page, whenever it is drawn."""

    def __init__(self) -> None:
        self.root = self._open = _Node(self, None)

    def __getattr__(self, kind):
        def _make(text="", *_a, on_click=None, **_k):
            node = _Node(self, self._open, kind, text if isinstance(text, str) else "", on_click)
            self._open.children.append(node)
            return node

        return _make

    def timer(self, _interval, callback, *_a, **_k):
        return self.__getattr__("timer")(on_click=callback)

    def nodes(self, kind=None):
        todo = [self.root]
        while todo:
            node = todo.pop(0)
            todo[:0] = node.children
            if kind in (None, node.kind):
                yield node

    @property
    def texts(self) -> list:
        return [n.text for n in self.nodes() if n.text and n.kind != "icon"]

    def click(self, text) -> None:
        (button,) = [n for n in self.nodes("button") if n.text == text]
        button.on_click()


class _Node:
    def __init__(self, ui, parent, kind="", text="", on_click=None) -> None:
        self.ui, self.parent, self.kind = ui, parent, kind
        self.text, self.on_click, self.children = text, on_click, []

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *_a, **_k: self

    def clear(self) -> None:
        self.children = []

    def __enter__(self):
        self._before, self.ui._open = self.ui._open, self
        return self

    def __exit__(self, *_exc):
        self.ui._open = self._before


def test_the_verdict_is_the_first_thing_on_the_page(monkeypatch) -> None:
    ui = _Tree()
    s = _g1_screen(monkeypatch, _Fixed(_report(_differs("orders"), _table("customers"))),
                   ledger_tables=(), ui=ui)
    s.content(lambda: None)
    assert "Validating" in ui.texts and "Not ready for cut-over" not in ui.texts
    s.run()
    # The first draw finds a finished run that no page took note of, the next one is normal.
    for texts in (_draw(ui, s), _draw(ui, s)):
        assert texts[0] == "Not ready for cut-over"
        assert texts.count("Not ready for cut-over") == 1
    # What to do about it, and the evidence, stay below the scope and the options.
    assert texts.index("Validating") < texts.index("Per-table results")


def _draw(ui, screen) -> list:
    ui.root.clear()
    screen.content(lambda: None)
    return ui.texts


# ---------------------------------------------------------------------------
# Cut over
# ---------------------------------------------------------------------------


def _blocked(monkeypatch, report, opened=None):
    s = _cutover(monkeypatch, selected=[], report_tables=[], open_step=opened)
    if report is None:
        s.vstate.clear_outputs()
    else:
        s.vstate.set_result(report)
    s.content(lambda: None)
    return s


@pytest.mark.parametrize(
    "report, header",
    [
        (_report(*map(_differs, "abc"), _table("d")),
         "The last validation found 3 tables that differ: a, b, c"),
        (_report(_differs("a"), _table("d")),
         "The last validation found 1 table that differs: a"),
        (_report(*map(_differs, "abcdefghi")),
         "The last validation found 9 tables that differ: a, b, c, d, e and 4 more"),
        (_report(_differs("a"), _unread("b")),
         "The last validation found 1 table that differs: a; 1 table it could not compare "
         "completely: b"),
        (_report(_differs("a"), _dropped("b")),
         "The last validation found 1 table that differs: a; 1 table with missing rows "
         "explained: b"),
        (_report(_table(), orphans=[_ORPHANS]),
         "The last validation found 1 foreign key with orphan rows: a.fk -> p (2 row(s))"),
        (None, "Get a clean validation before you cut over"),
    ],
)
def test_cut_over_names_what_the_last_validation_found(monkeypatch, report, header) -> None:
    opened: list = []
    s = _blocked(monkeypatch, report, opened.append)
    assert header in s.ui.texts
    (handler,) = [h for text, h in s.ui.clicks if text == "Open Validation"]
    handler()
    assert opened == [WorkflowStep.VALIDATION]


def test_the_page_does_not_claim_a_proof_that_no_validation_gave(monkeypatch) -> None:
    body = " ".join(_blocked(monkeypatch, None).ui.texts)
    assert "proven" not in body


def _runbook(report, **kw) -> str:
    ui = _CopyUi()
    _render_cutover_section(ui, summarize_validation(report), _drift_na(), **kw)
    return ui.body()


def test_the_title_of_the_runbook_says_what_is_still_to_do() -> None:
    match, counts = _report(_table()), _report(_table(checksum=None), mode=COUNTS)
    ready = "you're ready to switch your app to DSQL"
    proven = "The tool has proven the target is consistent"

    alone = _runbook(match)
    assert f"Validation passed — {ready}" in alone and proven in alone
    # The source still takes writes: the final check comes after the drain.
    with_cdc = _runbook(match, cdc_in_use=True)
    assert "Validation passed - now follow the steps below to switch" in with_cdc
    assert ready not in with_cdc and proven not in with_cdc
    for cdc in (False, True):
        only_counts = _runbook(counts, cdc_in_use=cdc)
        assert "Row counts match - run Row count + checksum before you cut over" in only_counts
        assert ready not in only_counts and proven not in only_counts
    before_restart = _runbook(match, restored=True)
    assert "Validation passed in the last session - now follow" in before_restart
    assert ready not in before_restart and proven not in before_restart
    accepted = _runbook(_report(_dropped("a")), cdc_in_use=True)
    assert "You accepted the known gap - now follow the steps below" in accepted


@pytest.mark.parametrize("mode", [CHECKSUM, COUNTS])
def test_a_fast_sweep_is_to_be_turned_off_for_the_next_run(mode) -> None:
    """The same run again would compare only the row counts again."""
    swept = _report(_table(checksum=None, deep_checks_skipped=True), mode=mode)
    header = "Row counts match - run Row count + checksum with Fast sweep off before you cut over"
    assert header in _runbook(swept, cdc_in_use=True)
    ((_tone, shown, _body),) = report_verdict(
        summarize_validation(swept), format_drift(swept)
    ).notices
    assert shown == header
    assert "Fast sweep" not in _runbook(_report(_table(checksum=None), mode=COUNTS))


def test_the_gates_did_not_change(monkeypatch) -> None:
    """A run of the row counts only still opens the runbook."""
    s = _blocked(monkeypatch, _report(_table(checksum=None), mode=COUNTS))
    assert "I've cut over to DSQL" in s.ui.texts


# ---------------------------------------------------------------------------
# The app
# ---------------------------------------------------------------------------


def test_the_app_shows_the_verdict_and_opens_the_step_that_cut_over_names(monkeypatch) -> None:
    from dsql_migrator.ui import app
    from tests.test_running_load_guards import _page

    given: dict = {}
    monkeypatch.setattr(
        app, "build_cutover_screen",
        lambda *_a, **kw: given.update(kw) or (lambda _refresh: None, lambda: None),
    )
    session_id = "verdict-shown"
    try:
        _module, hooks = _page(monkeypatch, JobManager(), session_id)
        session = app.SESSION_STORE.get_or_create(session_id)
        session.set_workflow(
            with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE)
        )
        app.VALIDATION_STORE.get_or_create(session_id).set_result(_report(_differs("a")))
        assert hooks["step_views"][WorkflowStep.VALIDATION]() == StepView(
            "1 table differs", "bad"
        )
        opened: list = []
        hooks["nav_export"](opened.append)
        given["open_step"](WorkflowStep.VALIDATION)
        assert opened == [WorkflowStep.VALIDATION]
    finally:
        for store in (app.SESSION_STORE, app.VALIDATION_STORE, app.DATA_MIGRATION_STORE,
                      app.EVALUATION_STORE, app.SCHEMA_CONVERSION_STORE):
            store.clear(session_id)
