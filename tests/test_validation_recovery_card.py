# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What Validation's "How to recover" card tells the user to do, for each kind of finding.

* Orphan rows: the card sent an orphan-only result to the backfill -- "re-run Full Load", or
  delete the CDC infrastructure and Drop & reload every table -- which copies the same orphans
  again. They are fixed on the source.
* A table whose comparison failed: nothing was found to differ, but it got the same rebuild.
  Fix the cause and Re-check.
* A difference while CDC streams: the page said "may be lag, not loss" and the card "not lag",
  then listed the rebuild. Letting CDC catch up comes first.
* CDC only never has an export watermark, so it is not told to run Data Migration for one.

Doubles only: no AWS, no source, no Aurora DSQL, no UI start.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.models import (
    OrphanFinding,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.validator import render_text_report
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration._cdc_state import CdcShown
from dsql_migrator.ui.validation import (
    _render_readiness_checks,
    _render_recovery_section,
    _render_verdict,
    _validation_run_facts,
    format_drift,
    summarize_validation,
)
from tests.test_ui_validation import _CopyUi, _drift_na, _g1_render, _g1_screen, _ScreenUi
from tests.test_v597_recovery_checksum_only import _item

FLO = MigrationType.FULL_LOAD_ONLY
FLC = MigrationType.FULL_LOAD_AND_CDC
CDC_ONLY = MigrationType.CDC_ONLY

_REBUILD = ("Delete CDC infrastructure", "Stop CDC", "Drop & reload", "backfill the gap",
            "Steps to recover")
_DENIED = "OperationalError: SELECT command denied to user"


def _ok(name: str = "app.ok") -> TableValidationResult:
    return TableValidationResult(
        table=name, source_row_count=5, target_row_count=5, row_count_match=True,
        checksum_match=True, matched=True)


def _error(name: str = "app.denied") -> TableValidationResult:
    return _item(name, checksum=None, error=_DENIED)


_ORPHANS = OrphanFinding(table="app.orders", foreign_key="fk_customer",
                         referenced_table="app.customers", orphan_count=3)


def _report(*items, orphans=()) -> ValidationReport:
    return ValidationReport.build(mode=ValidationMode.CHECKSUM, items=list(items),
                                  orphan_findings=list(orphans),
                                  orphan_check_performed=bool(orphans))


_ORPHAN_ONLY = _report(_ok("app.orders"), _ok("app.customers"), orphans=[_ORPHANS])
_ERROR_ONLY = _report(_ok(), _error())
_SHORT = _report(_ok(), _item("app.short", target=4, missing=1))


def _card(report: ValidationReport, **kwargs) -> _CopyUi:
    ui = _CopyUi()
    _render_recovery_section(ui, summarize_validation(report), format_drift(report), **kwargs)
    return ui


def _steps(ui: _CopyUi, title: str) -> list:
    texts = ui.texts[ui.texts.index(title) + 1:]
    out = []
    for n in range(1, len(texts) // 2 + 1):
        if texts[2 * n - 2] != str(n):
            break
        out.append(texts[2 * n - 1])
    return out


_TYPES = pytest.mark.parametrize("mtype, streamed", [
    (FLO, False), (FLC, False), (FLC, True), (CDC_ONLY, True)],
    ids=["flo", "flc", "flc_streamed", "cdc_only"])


# ---------------------------------------------------------------------------
# Orphan rows
# ---------------------------------------------------------------------------


@_TYPES
@pytest.mark.parametrize("running", [False, True])
def test_orphan_rows_alone_are_fixed_on_the_source_not_reloaded(mtype, streamed, running) -> None:
    ui = _card(_ORPHAN_ONLY, migration_type=mtype, cdc_stack_streamed=streamed,
               cdc_running=running)
    body = ui.body()
    assert "1 foreign key(s) have orphan rows — fix the rows on the source" in body
    assert "app.orders.fk_customer -> app.customers (3 row(s))" in body
    assert "Loading the same rows again does not fix them." in body
    # No rebuild and no lag notice about differing rows: no table differs.
    for word in ("Delete CDC infrastructure", "Stop CDC", "backfill the gap",
                 "Steps to recover", "Re-check"):
        assert word not in body, word
    steps = _steps(ui, "Steps to fix the orphan rows")
    assert "On the source, correct the child rows or add their parent rows." in steps
    # A matched table has no Re-check button.
    assert steps[-1] == "Come back here and click Re-run validation."
    if mtype is FLO:
        assert "Reload specific tables" in steps[1] and "Drop & reload" in steps[1]
        assert "CDC" not in body
    elif running:
        # A child row can arrive before its parent: wait before any fix on the source.
        assert steps[0].startswith("Let CDC catch up, then click Re-run validation")
        assert len(steps) == 4 and "Start CDC" not in body
    else:
        assert len(steps) == 3 and "Start CDC if it is not running" in steps[1]
    # The check counts a source key whatever Schema Conversion strips. No key can be left out
    # on its own.
    assert ("turn off Preserve foreign keys in Schema Conversion (this applies to all of them), "
            "turn off Check for orphan records and re-run Validation") in body


def test_only_a_mysql_cdc_stream_can_leave_orphans_the_source_does_not_have() -> None:
    clause = "a MySQL ON DELETE or ON UPDATE action"
    assert clause in _card(_ORPHAN_ONLY, migration_type=FLC).body()
    assert clause not in _card(_ORPHAN_ONLY, migration_type=FLO).body()
    ui = _CopyUi()
    _render_recovery_section(ui, summarize_validation(_ORPHAN_ONLY),
                             format_drift(_ORPHAN_ONLY, postgres_source=True), migration_type=FLC)
    assert clause not in ui.body()


def test_orphan_rows_beside_a_real_gap_come_after_its_steps() -> None:
    report = _report(_item("app.customers", target=4, missing=1), _ok("app.orders"),
                     orphans=[_ORPHANS])
    ui = _card(report, migration_type=FLO)
    body = ui.body()
    assert "Re-run Full Load to backfill the gap" in body
    assert "A parent row that is missing on Aurora DSQL also leaves orphan rows" in body
    assert ui.texts.index("Steps to recover") < ui.texts.index("Steps to fix the orphan rows")
    assert "A parent row that is missing" not in _card(_ORPHAN_ONLY, migration_type=FLO).body()


def _dropped_parent(*orphans) -> ValidationReport:
    parent = _item("app.customers", target=2, missing=3).model_copy(
        update={"rows_quarantined": 3})
    assert parent.deficit_explained_by_quarantine
    return _report(parent, _ok("app.orders"), _ok("app.regions"), orphans=orphans)


@_TYPES
def test_orphans_of_a_dropped_parent_row_are_not_fixed_in_the_child_table(mtype, streamed) -> None:
    ui = _card(_dropped_parent(_ORPHANS), migration_type=mtype, cdc_stack_streamed=streamed)
    body = ui.body()
    assert "app.orders.fk_customer -> app.customers (3 row(s))" in body
    assert "The load did not store some parent rows" in body
    # The source has the parents: neither the child rows nor the parents need a correction.
    assert "correct the child rows" not in body and "fix the rows on the source" not in body
    assert "Steps to fix the orphan rows" not in ui.texts
    assert "Do not change the child rows on the source." in body


def test_orphans_of_another_parent_keep_their_steps_beside_a_dropped_parent() -> None:
    other = OrphanFinding(table="app.customers", foreign_key="fk_region",
                          referenced_table="app.regions", orphan_count=1)
    ui = _card(_dropped_parent(_ORPHANS, other), migration_type=FLO)
    body = ui.body()
    assert "Do not change the child rows on the source." in body
    assert "1 foreign key(s) have orphan rows — fix the rows on the source" in body
    after = body[body.index("fix the rows on the source"):]
    assert "app.customers.fk_region -> app.regions (1 row(s))" in after
    assert "app.orders.fk_customer" not in after
    assert "Steps to fix the orphan rows" in ui.texts


def test_the_verdict_and_readiness_name_the_orphan_rows_not_a_failed_table() -> None:
    summary = summarize_validation(_ORPHAN_ONLY)
    verdict = _CopyUi()
    _render_verdict(verdict, summary, _drift_na())
    assert "Not ready for cut-over" in verdict.body()
    assert "All 2 table(s) matched, but 1 foreign key(s) have orphan rows" in verdict.body()
    assert "0 of 2" not in verdict.body()

    checks = _CopyUi()
    _render_readiness_checks(checks, summary, _drift_na())
    at = checks.texts.index("Data identical")
    assert checks.texts[at + 1] == "Passed" and "2/2 tables matched" in checks.texts[at + 2]
    at = checks.texts.index("No orphan rows")
    assert checks.texts[at + 1] == "Failed"
    assert "app.orders.fk_customer -> app.customers (3 row(s))" in checks.texts[at + 2]

    clean = _CopyUi()
    _render_readiness_checks(clean, summarize_validation(_report(_ok())), _drift_na())
    assert "No orphan rows" not in clean.texts


def test_the_verdict_names_orphan_rows_beside_failed_tables() -> None:
    report = _report(_item("app.customers", target=4, missing=1), _ok("app.orders"),
                     orphans=[_ORPHANS])
    ui = _CopyUi()
    _render_verdict(ui, summarize_validation(report), _drift_na())
    assert "1 of 2 table(s) did not pass." in ui.body()
    assert "1 foreign key(s) also have orphan rows" in ui.body()


def test_the_text_report_separates_the_data_from_the_orphan_rows() -> None:
    text = render_text_report(_ORPHAN_ONLY)
    assert "- Data identical: yes (2/2 tables matched)" in text
    assert "- No orphan rows: NO (1 foreign key(s) with orphan rows, listed below)" in text
    assert "Overall: MISMATCH" in text
    assert "No orphan rows" not in render_text_report(_SHORT)


# ---------------------------------------------------------------------------
# A table that could not be compared
# ---------------------------------------------------------------------------


@_TYPES
@pytest.mark.parametrize("running", [False, True])
def test_a_table_that_could_not_be_compared_gets_no_rebuild(mtype, streamed, running) -> None:
    ui = _card(_ERROR_ONLY, migration_type=mtype, cdc_stack_streamed=streamed,
               cdc_running=running)
    body = ui.body()
    assert "1 table(s) could not be compared — fix the cause, then Re-check" in body
    assert "app.denied: the comparison failed, so nothing was found to differ in it." in body
    for word in _REBUILD:
        assert word not in body, word
    assert "The rest of this card" not in body
    # The error itself is in the section the card points at.
    page = _g1_render(_ERROR_ONLY, None, migration_type=mtype, cdc_stack_streamed=streamed)
    assert f"Could not be compared: {_DENIED}" in page.texts


def test_the_steps_beside_an_error_are_chosen_by_the_tables_that_were_compared() -> None:
    changed = _card(_report(_error(), _item("app.changed")), migration_type=FLO)
    assert "The rest of this card is for the other tables." in changed.body()
    assert "app.changed: its row counts match, but its CHECKSUM differs" in changed.body()

    # Every compared table is short by exactly the rows the load reported: no backfill.
    dropped = TableValidationResult(table="app.blobs", source_row_count=5, target_row_count=4,
                                    row_count_match=False, matched=False, rows_quarantined=1)
    known = _card(_report(_error(), dropped), migration_type=FLC, cdc_stack_streamed=True)
    assert "These rows can't be stored as-is" in known.body()
    assert "could not be compared" in known.body()
    for word in _REBUILD:
        assert word not in known.body(), word


# ---------------------------------------------------------------------------
# A difference while CDC streams, and once it does not
# ---------------------------------------------------------------------------

_LAG = "CDC is still streaming — let it catch up, then Re-check"
_NOT_CARRIED = "First rule out changes that CDC has not applied yet"


@pytest.mark.parametrize("mtype", [FLC, CDC_ONLY, None], ids=["flc", "cdc_only", "unknown"])
def test_while_cdc_streams_the_rebuild_is_only_for_a_difference_that_stays(mtype) -> None:
    ui = _card(_SHORT, migration_type=mtype, cdc_stack_streamed=True, cdc_running=True)
    texts, body = ui.texts, ui.body()
    order = [texts.index(t) for t in (
        _LAG,
        "If the difference stays on a few tables, reload only those",
        "If the difference stays, re-run Full Load + CDC to backfill the gap",
        "Steps to recover, only if the difference stays",
    )]
    assert order == sorted(order)
    assert "Delete CDC infrastructure" not in " ".join(texts[: order[2]])
    assert "do not shrink" not in body
    assert "A difference that stays the same after CDC has caught up is a standing gap" in body
    # The rebuild is long; the reload of a few tables keeps the start point.
    assert "so the CDC infrastructure stays as it is" in body
    # The note at the top of the page says how to do the final check, while CDC streams. A
    # stop that runs has another note, and the connectors can still be listed.
    final = "For the final check, stop source writes first and let CDC drain."
    assert final in body
    streams = _card(_SHORT, migration_type=mtype, cdc_stack_streamed=True, cdc_running=True,
                    cdc=CdcShown.STREAMING)
    assert final not in streams.body() and _LAG in streams.texts


@pytest.mark.parametrize("streamed", [False, True])
def test_with_cdc_stopped_the_changes_cdc_has_not_carried_come_first(streamed) -> None:
    ui = _card(_SHORT, migration_type=FLC, cdc_stack_streamed=streamed)
    body = ui.body()
    assert _LAG not in body and "do not shrink" not in body
    order = [ui.texts.index(t) for t in (
        _NOT_CARRIED,
        "If only a few tables differ, reload only those",
        "Re-run Full Load + CDC to backfill the gap",
        "Steps to recover",
    )]
    assert order == sorted(order)
    assert "If the source changed while CDC was not running, Start CDC, let it catch up" in body
    assert ("Delete CDC infrastructure" in " ".join(_steps(ui, "Steps to recover"))) is streamed


def test_the_reload_of_a_few_tables_needs_a_full_load_record() -> None:
    def few(**kw) -> bool:
        return "reload only those" in _card(_SHORT, cdc_stack_streamed=True, **kw).body()

    assert few(migration_type=FLC) and few(migration_type=CDC_ONLY)
    assert not few(migration_type=CDC_ONLY, full_load_record=False)
    assert not few(migration_type=FLO)


def test_extra_rows_while_cdc_streams_may_be_a_delete_not_applied_yet() -> None:
    extra = _report(_item("app.t", target=6, extra=1))
    ui = _card(extra, migration_type=FLC, cdc_stack_streamed=True, cdc_running=True)
    assert ui.texts.index(_LAG) < ui.texts.index("If the extra rows stay, a delete never landed")
    stopped = _card(extra, migration_type=FLC, cdc_stack_streamed=True)
    assert stopped.texts.index(_NOT_CARRIED) < stopped.texts.index(
        "The target holds rows the source does not — a delete never landed")


def test_full_load_only_never_waits_for_cdc() -> None:
    # CDC ran earlier in the session under another type: this type has no stream to wait for.
    body = _card(_SHORT, migration_type=FLO, cdc_running=True, cdc_stack_streamed=True).body()
    assert _LAG not in body and _NOT_CARRIED not in body
    assert "Re-run Full Load to backfill the gap" in body
    assert "Full load only has no CDC, so the missing rows do not arrive later." in body


def test_rows_known_to_be_dropped_do_not_wait_for_cdc() -> None:
    dropped = TableValidationResult(table="app.blobs", source_row_count=5, target_row_count=4,
                                    row_count_match=False, matched=False, rows_quarantined=1)
    for running in (True, False):
        body = _card(_report(_ok(), dropped), migration_type=FLC, cdc_running=running).body()
        assert "These rows can't be stored as-is" in body
        assert _LAG not in body and _NOT_CARRIED not in body


# ---------------------------------------------------------------------------
# The real screen
# ---------------------------------------------------------------------------


class _Fixed:
    """A validator that returns ``report`` for any call."""

    def __init__(self, report: ValidationReport) -> None:
        self._report = report

    def validate(self, *_a, **_kw) -> ValidationReport:
        return self._report


@pytest.mark.parametrize("running", [False, True])
def test_the_screen_never_says_lag_and_not_lag_at_once(monkeypatch, running) -> None:
    report = _report(_item("orders", target=4, missing=1), _ok("customers"))
    ui = _ScreenUi()
    s = _g1_screen(monkeypatch, _Fixed(report), ledger_tables=(), ui=ui, cdc=True)
    if running:
        names = list(cdc_expected_connector_names(s.mstate.cdc_stack_name))
        s.mstate.set_cdc_connector_names(names)
        s.mstate.set_cdc_controller(object())
        s.mstate.set_cdc_stack_phase("running")
        s.mstate.note_cdc_tasks_read(names)
    s.mstate.set_cdc_connector_running_names(names if running else [])
    s.run()
    ui.texts.clear()
    s.content(lambda: None)
    assert ("CDC is still streaming — differences may be lag, not loss" in ui.texts) is running
    assert (_LAG in ui.texts) is running
    assert not any("not lag" in t and "do not shrink" in t for t in ui.texts)


@pytest.mark.parametrize("mtype", [FLO, FLC, CDC_ONLY], ids=["flo", "flc", "cdc_only"])
def test_cdc_only_is_not_sent_to_data_migration_for_a_watermark(monkeypatch, mtype) -> None:
    ui = _ScreenUi()
    s = _g1_screen(monkeypatch, _Fixed(_SHORT), ledger_tables=(), ui=ui)
    s.session.set_migration_type(mtype)
    s.content(lambda: None)
    texts = " ".join(ui.texts)
    cdc_only = mtype is CDC_ONLY
    assert ("Run Step 3 (Data Migration) first" in texts) is not cdc_only
    assert ("No export watermark" in texts) is not cdc_only
    assert ("CDC only has no Full Load start point, so Validation compares with the live "
            "source.") in texts or not cdc_only


def test_the_completed_log_names_the_orphan_rows(monkeypatch) -> None:
    s = _g1_screen(monkeypatch, _Fixed(_ORPHAN_ONLY), ledger_tables=())
    s.run()
    (entry,) = [e for e in s.logged if e["action"] == "validation completed"]
    assert "2/2 table(s) matched, 0 mismatched, 1 foreign key(s) with orphan rows" in (
        entry["detail"])


# ---------------------------------------------------------------------------
# AI Assist gives the card's answer
# ---------------------------------------------------------------------------


def test_the_ai_facts_and_grounding_follow_the_card() -> None:
    from dsql_migrator.core.ai_prompts import _validation_recovery_context

    report = _report(_ok("app.orders"), _error(), orphans=[_ORPHANS])
    facts = _validation_run_facts(summarize_validation(report), format_drift(report))
    assert "fix the cause and re-check, nothing to backfill): app.denied" in facts
    assert "app.orders.fk_customer -> app.customers (3 row(s))" in facts
    for engine in ("MySQL", "PostgreSQL"):
        text = _validation_recovery_context(engine)
        assert text.index("While CDC is running") < text.index("A standing gap is backfilled")
        assert "First let CDC catch up" in text
        assert "A table that could not be compared (an error) shows no difference" in text
        assert "Neither finding is a gap to backfill." in text
