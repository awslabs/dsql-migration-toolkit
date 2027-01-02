# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the Step 4 (Validation) screen's NiceGUI-agnostic logic.

These cover the parts of the Validation screen that do not touch NiceGUI:

- Run orchestration (:func:`run_validation`) wiring the validator with the
  inventory tables, mode, orphan flag, and the as-of export watermark, using an
  injected fake validator (no database) (Requirements 8.2, 6.5 / Property 11).
- Job-status -> step-status mapping used to drive the workflow transitions.
- Report summary and the drift/as-of-watermark presentation (Requirement 6.5).
- Report export serialization (JSON/text) for download (Requirement 8.4).
- Per-session validation state and its store (isolation, result/error handoff).
- End-to-end background run through the real :class:`JobManager`, asserting the
  Validation step transitions NOT_STARTED -> DONE / FAILED.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    ColumnDef,
    DriftReport,
    OrphanFinding,
    ReconcileResult,
    SourceConnectionConfig,
    SourceInventory,
    StepStatus,
    TableDef,
    TableSelection,
    TableValidationResult,
    TargetConnectionConfig,
    ValidationMode,
    ValidationReport,
    Watermark,
)
from dsql_migrator.ui.cdc_now import cdc_state_note
from dsql_migrator.ui.validation import (
    StaleTables,
    ValidationInputs,
    ValidationState,
    ValidationStore,
    apply_table_filter,
    build_validation_scope,
    failed_table_names,
    format_drift,
    humanize_as_of,
    job_status_to_step_status,
    reconcile_skipped_tables,
    resolve_validation_tables,
    run_validation,
    summarize_validation,
    validation_download,
)
from dsql_migrator.ui.data_migration._cdc_state import CdcShown
from dsql_migrator.ui.validation import build_validation_screen


# ---------------------------------------------------------------------------
# Fixtures / fakes
# ---------------------------------------------------------------------------


def _tables() -> list[TableDef]:
    return [
        TableDef(
            name="orders",
            columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
            primary_key=["id"],
        ),
        TableDef(
            name="customers",
            columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
            primary_key=["id"],
        ),
    ]


def _inventory() -> SourceInventory:
    return SourceInventory(tables=_tables())


def _watermark() -> Watermark:
    return Watermark(
        gtid_executed="3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
        snapshot_timestamp=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        table_row_counts={"orders": 10, "customers": 3},
    )


def _report(
    *,
    matched: bool = True,
    drift: DriftReport | None = None,
    snapshot: datetime | None = None,
    mode: ValidationMode = ValidationMode.ROW_COUNT,
    orphan_check: bool = False,
    orphans: list[OrphanFinding] | None = None,
) -> ValidationReport:
    """Build a small validation report for the presentation/export tests."""
    items = [
        TableValidationResult(
            table="orders",
            source_row_count=10,
            target_row_count=10 if matched else 9,
            row_count_match=matched,
            matched=matched,
        ),
        TableValidationResult(
            table="customers",
            source_row_count=3,
            target_row_count=3,
            row_count_match=True,
            matched=True,
        ),
    ]
    return ValidationReport.build(
        mode=mode,
        items=items,
        orphan_findings=orphans,
        orphan_check_performed=orphan_check,
        drift=drift,
        snapshot_timestamp=snapshot,
    )


class _FakeValidator:
    """A fake validator returning a canned report and recording its call args."""

    def __init__(self, report: ValidationReport) -> None:
        self.report = report
        self.calls: list[dict[str, object]] = []

    def validate(
        self,
        source: SourceConnectionConfig,
        target: TargetConnectionConfig,
        tables: list[TableDef],
        mode: ValidationMode = ValidationMode.ROW_COUNT,
        *,
        watermark: Watermark | None = None,
        check_orphans: bool = False,
        reconcile: bool = False,
        should_cancel=None,
        on_progress=None,
        max_workers: int = 1,
        deep_only_on_count_mismatch: bool = False,
        quarantined_by_table: dict[str, int] | None = None,
    ) -> ValidationReport:
        # Drive the progress callback like the real validator (before each table),
        # so a test can assert progress is reported.
        if on_progress is not None:
            for index, table in enumerate(tables, start=1):
                on_progress(table.name, index, len(tables))
        self.calls.append(
            {
                "tables": [table.name for table in tables],
                "mode": mode,
                "watermark": watermark,
                "check_orphans": check_orphans,
                "reconcile": reconcile,
                "should_cancel": should_cancel,
                "on_progress": on_progress,
                "max_workers": max_workers,
                "deep_only_on_count_mismatch": deep_only_on_count_mismatch,
                "quarantined_by_table": quarantined_by_table,
            }
        )
        return self.report


def _inputs(
    *,
    mode: ValidationMode = ValidationMode.ROW_COUNT,
    check_orphans: bool = False,
    watermark: Watermark | None = None,
) -> ValidationInputs:
    return ValidationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=SecretValue("pw"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="cluster.dsql.example", region="us-east-1"
        ),
        inventory=_inventory(),
        mode=mode,
        check_orphans=check_orphans,
        watermark=watermark,
    )


# ---------------------------------------------------------------------------
# run_validation orchestration (Requirements 8.2, 6.5 / Property 11)
# ---------------------------------------------------------------------------


def test_run_validation_passes_tables_mode_and_options() -> None:
    fake = _FakeValidator(_report())
    inputs = _inputs(mode=ValidationMode.CHECKSUM, check_orphans=True)

    result = run_validation(inputs, validator_factory=lambda _i: fake)

    assert result is fake.report
    call = fake.calls[0]
    assert call["tables"] == ["orders", "customers"]
    assert call["mode"] is ValidationMode.CHECKSUM
    assert call["check_orphans"] is True


def test_run_validation_passes_watermark_for_as_of_comparison() -> None:
    fake = _FakeValidator(_report())
    watermark = _watermark()
    inputs = _inputs(watermark=watermark)

    run_validation(inputs, validator_factory=lambda _i: fake)

    assert fake.calls[0]["watermark"] is watermark


def test_run_validation_without_watermark_passes_none() -> None:
    fake = _FakeValidator(_report())
    run_validation(_inputs(), validator_factory=lambda _i: fake)
    assert fake.calls[0]["watermark"] is None


def test_run_validation_defaults_reconcile_on() -> None:
    # The pre-cut-over report reconciles every record by default (Step 5's job).
    fake = _FakeValidator(_report())
    run_validation(_inputs(), validator_factory=lambda _i: fake)
    assert fake.calls[0]["reconcile"] is True


def test_run_validation_passes_reconcile_off_when_disabled() -> None:
    fake = _FakeValidator(_report())
    inputs = _inputs()
    inputs = ValidationInputs(
        source_config=inputs.source_config,
        source_password=inputs.source_password,
        target_config=inputs.target_config,
        inventory=inputs.inventory,
        reconcile=False,
    )
    run_validation(inputs, validator_factory=lambda _i: fake)
    assert fake.calls[0]["reconcile"] is False


def test_run_validation_propagates_validator_failure() -> None:
    class _Boom:
        def validate(self, *args: object, **kwargs: object) -> ValidationReport:
            raise RuntimeError("target unreachable")

    with pytest.raises(RuntimeError, match="target unreachable"):
        run_validation(_inputs(), validator_factory=lambda _i: _Boom())


def test_run_validation_forwards_should_cancel() -> None:
    fake = _FakeValidator(_report())
    sentinel = lambda: True  # noqa: E731 - identity check only
    run_validation(
        _inputs(), validator_factory=lambda _i: fake, should_cancel=sentinel
    )
    assert fake.calls[0]["should_cancel"] is sentinel


def test_run_validation_forwards_on_progress_per_table() -> None:
    # The progress callback must fire once per table so the UI can show
    # "i of N tables compared" while a long run streams.
    from dsql_migrator.ui.validation import run_validation as _rv

    fake = _FakeValidator(_report())
    seen: list[tuple[str, int, int]] = []
    _rv(
        _inputs(),
        validator_factory=lambda _i: fake,
        on_progress=lambda t, i, n: seen.append((t, i, n)),
    )
    assert seen == [("orders", 1, 2), ("customers", 2, 2)]
    assert fake.calls[0]["on_progress"] is not None


def test_in_progress_label_says_how_many_tables_are_compared() -> None:
    from dsql_migrator.ui.validation import _in_progress_label

    assert _in_progress_label(None) == "Comparing source and target…"
    assert _in_progress_label(("orders", 312, 1500)) == "312 of 1,500 tables compared"
    assert _in_progress_label(("orders", 0, 1)) == "0 of 1 table compared"


def test_validation_state_progress_roundtrip_and_clear() -> None:
    from dsql_migrator.ui.validation import ValidationState

    st = ValidationState()
    assert st.progress is None
    st.set_progress("orders", 2, 5)
    assert st.progress == ("orders", 2, 5)
    st.clear_progress()
    assert st.progress is None


def test_run_validation_default_should_cancel_is_none() -> None:
    fake = _FakeValidator(_report())
    run_validation(_inputs(), validator_factory=lambda _i: fake)
    assert fake.calls[0]["should_cancel"] is None


# ---------------------------------------------------------------------------
# Job-status -> step-status mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("job_status", "expected"),
    [
        ("DONE", StepStatus.DONE),
        ("FAILED", StepStatus.FAILED),
        # A cancelled run produced no report -> the step reads as "not run" (it is
        # re-runnable), not a failure.
        ("CANCELLED", StepStatus.NOT_STARTED),
        ("PENDING", None),
        ("RUNNING", None),
    ],
)
def test_job_status_to_step_status(job_status: str, expected) -> None:
    assert job_status_to_step_status(job_status) is expected


# ---------------------------------------------------------------------------
# Report summary (Requirement 6.4)
# ---------------------------------------------------------------------------


def test_summarize_validation_counts_matches_and_as_of() -> None:
    snapshot = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    summary = summarize_validation(
        _report(matched=True, snapshot=snapshot, mode=ValidationMode.CHECKSUM)
    )
    assert summary.total_tables == 2
    assert summary.matched_tables == 2
    assert summary.mismatched_tables == 0
    assert summary.is_match is True
    assert summary.mode == "CHECKSUM"
    assert summary.as_of == "2026-01-02 03:04 UTC"


def test_summarize_validation_reports_mismatch_and_live_source() -> None:
    summary = summarize_validation(_report(matched=False))
    assert summary.matched_tables == 1
    assert summary.mismatched_tables == 1
    assert summary.is_match is False
    assert summary.as_of == "live source (no watermark)"


def test_summarize_validation_counts_orphans() -> None:
    orphans = [
        OrphanFinding(
            table="orders",
            foreign_key="fk_customer",
            referenced_table="customers",
            orphan_count=2,
        )
    ]
    summary = summarize_validation(
        _report(orphan_check=True, orphans=orphans)
    )
    assert summary.orphan_count == 1
    # An orphan finding makes the overall verdict a mismatch (Property 9).
    assert summary.is_match is False


# ---------------------------------------------------------------------------
# Cut-over readiness summary: reconciliation + per-table errors
# ---------------------------------------------------------------------------


def _reconciled_report(
    *,
    missing: int = 0,
    extra: int = 0,
    error: str | None = None,
) -> ValidationReport:
    """Build a one-table report carrying a reconciliation result and/or an error."""
    if error is not None:
        item = TableValidationResult(
            table="orders",
            source_row_count=0,
            target_row_count=0,
            row_count_match=False,
            matched=False,
            error=error,
        )
    else:
        consistent = missing == 0 and extra == 0
        item = TableValidationResult(
            table="orders",
            source_row_count=10,
            target_row_count=10 - missing + extra,
            row_count_match=missing == 0 and extra == 0,
            matched=consistent,
            reconcile=ReconcileResult(
                pk_column="id",
                source_count=10,
                target_count=10 - missing + extra,
                missing_on_target=missing,
                extra_on_target=extra,
                missing_sample=[str(i) for i in range(missing)],
                extra_sample=[str(i) for i in range(extra)],
                consistent=consistent,
            ),
        )
    return ValidationReport.build(mode=ValidationMode.ROW_COUNT, items=[item])


def test_summarize_validation_reports_clean_reconciliation() -> None:
    summary = summarize_validation(_reconciled_report())
    assert summary.reconcile_performed is True
    assert summary.reconciled_tables == 1
    assert summary.inconsistent_tables == 0
    assert summary.missing_on_target == 0
    assert summary.extra_on_target == 0
    assert summary.errored_tables == 0
    assert summary.ready_for_cutover is True


def test_summarize_validation_reports_missing_and_extra_records() -> None:
    summary = summarize_validation(_reconciled_report(missing=2, extra=3))
    assert summary.reconcile_performed is True
    assert summary.inconsistent_tables == 1
    assert summary.missing_on_target == 2
    assert summary.extra_on_target == 3
    # A record-level divergence blocks cut-over even though no table errored.
    assert summary.ready_for_cutover is False
    assert summary.errored_tables == 0


def test_summarize_validation_reports_table_error() -> None:
    summary = summarize_validation(
        _reconciled_report(error='relation "orders" does not exist')
    )
    assert summary.errored_tables == 1
    assert summary.ready_for_cutover is False
    # An errored table did not reconcile, so the reconcile check is "not run".
    assert summary.reconcile_performed is False


def test_summarize_validation_reconcile_off_is_not_performed() -> None:
    # The default _report() carries no reconcile results (count-only).
    summary = summarize_validation(_report())
    assert summary.reconcile_performed is False
    assert summary.inconsistent_tables == 0
    assert summary.missing_on_target == 0


# ---------------------------------------------------------------------------
# UX helpers: humanized as-of, failing-table list, reconcile-skipped tables
# ---------------------------------------------------------------------------


def test_humanize_as_of_formats_timestamp_and_live_source() -> None:
    ts = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    assert humanize_as_of(ts) == "2026-01-02 03:04 UTC"
    # No watermark -> the live-source sentinel.
    assert humanize_as_of(None) == "live source (no watermark)"


def test_summary_as_of_uses_humanized_form() -> None:
    snapshot = datetime(2026, 6, 26, 14, 30, 0, tzinfo=timezone.utc)
    summary = summarize_validation(_report(snapshot=snapshot))
    assert summary.as_of == "2026-06-26 14:30 UTC"


def test_failed_table_names_lists_only_failing_in_order() -> None:
    # orders mismatches, customers matches -> only orders is "failing".
    report = _report(matched=False)
    assert failed_table_names(report) == ("orders",)
    summary = summarize_validation(report)
    assert summary.failed_tables == ("orders",)
    # A clean report has no failing tables.
    assert failed_table_names(_report(matched=True)) == ()


def test_failed_table_names_includes_errored_tables() -> None:
    report = _reconciled_report(error='relation "orders" does not exist')
    assert failed_table_names(report) == ("orders",)


def test_reconcile_skipped_tables_flags_unreconciled_when_pass_ran() -> None:
    # One reconciled table + one table that was compared by count only (no
    # reconcile result, no error) while the reconciliation pass ran.
    reconciled = TableValidationResult(
        table="orders",
        source_row_count=10,
        target_row_count=10,
        row_count_match=True,
        matched=True,
        reconcile=ReconcileResult(
            pk_column="id",
            source_count=10,
            target_count=10,
            consistent=True,
        ),
    )
    skipped = TableValidationResult(
        table="audit_log",  # composite/non-integer PK -> reconcile is None
        source_row_count=5,
        target_row_count=5,
        row_count_match=True,
        matched=True,
    )
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT, items=[reconciled, skipped]
    )
    assert reconcile_skipped_tables(report) == ("audit_log",)


def test_reconcile_skipped_tables_empty_when_reconcile_off() -> None:
    # No table has a reconcile result -> the pass did not run -> nothing skipped.
    assert reconcile_skipped_tables(_report()) == ()


def test_count_verified_and_reconcile_skipped_are_distinct() -> None:
    # Fast sweep: a count-matched table is verified-by-count (deep_checks_skipped),
    # which must be reported SEPARATELY from a composite-PK reconcile skip so the
    # composite-PK footnote never mislabels a fast-sweep skip.
    from dsql_migrator.ui.validation import count_verified_tables

    reconciled = TableValidationResult(
        table="orders", source_row_count=10, target_row_count=10,
        row_count_match=True, matched=True,
        reconcile=ReconcileResult(
            pk_column="id", source_count=10, target_count=10, consistent=True
        ),
    )
    composite_pk_skip = TableValidationResult(
        table="audit_log", source_row_count=5, target_row_count=5,
        row_count_match=True, matched=True,  # composite PK -> reconcile None
    )
    fast_sweep_skip = TableValidationResult(
        table="events", source_row_count=7, target_row_count=7,
        row_count_match=True, matched=True, deep_checks_skipped=True,
    )
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[reconciled, composite_pk_skip, fast_sweep_skip],
    )
    # The fast-sweep table is "verified by count", NOT a composite-PK skip.
    assert count_verified_tables(report) == ("events",)
    assert reconcile_skipped_tables(report) == ("audit_log",)


# ---------------------------------------------------------------------------
# Reconcile REQUESTED but no table eligible (all composite/UUID PK) -- must NOT
# be misreported as "turned off" nor released as a clean cut-over pass (FIX 1).
# ---------------------------------------------------------------------------


def _all_inapplicable_report(
    *, mode: ValidationMode = ValidationMode.ROW_COUNT, requested: bool = True
) -> ValidationReport:
    """A report where reconciliation was REQUESTED but NO table was eligible.

    Every table has a composite/UUID PK (``reconcile_applicable=False``, ``reconcile``
    None), yet the row counts match (so ``is_match`` is True) -- the false-match trap:
    a row-count match does NOT prove the record sets match.
    """
    items = [
        TableValidationResult(
            table="events",
            source_row_count=5,
            target_row_count=5,
            row_count_match=True,
            matched=True,
            reconcile_applicable=False,
        ),
        TableValidationResult(
            table="audit_log",
            source_row_count=3,
            target_row_count=3,
            row_count_match=True,
            matched=True,
            reconcile_applicable=False,
        ),
    ]
    return ValidationReport.build(
        mode=mode, items=items, reconcile_requested=requested
    )


def test_reconcile_skipped_tables_fires_when_zero_reconciled_but_requested() -> None:
    # FIX 1(b): the old `if not any_reconciled: return ()` short-circuit hid an
    # all-composite/UUID-PK run (reconciliation requested, zero tables eligible). It must
    # now list every requested-but-inapplicable table even though NOTHING reconciled.
    assert reconcile_skipped_tables(_all_inapplicable_report()) == ("events", "audit_log")
    # Not requested -> still empty (the UI explains the global "off" state separately).
    assert reconcile_skipped_tables(_all_inapplicable_report(requested=False)) == ()


def test_the_page_names_both_kinds_of_key_that_it_reconciles() -> None:
    from dsql_migrator.ui.validation import _render_options, _render_tables

    texts: list[str] = []

    class _Ui:
        """Every element of the page: any call on it records its texts."""

        def __getattr__(self, _name):  # noqa: ANN001, ANN204
            return lambda *args, **_kw: texts.extend(a for a in args if isinstance(a, str)) or self

        def __enter__(self):  # noqa: ANN204
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    _render_options(_Ui(), ValidationState(), StepStatus.DONE)
    _render_tables(_Ui(), _all_inapplicable_report())
    (switch,) = [t for t in texts if "every primary key" in t]
    (footnote,) = [t for t in texts if "in Missing/Extra" in t]
    for text in (switch, footnote):
        assert "one integer column, or one MySQL binary column changed to uuid" in text


def test_reconcile_requested_but_no_table_eligible_is_not_a_clean_pass() -> None:
    # FIX 1(c) (i): reconciliation requested + an all-UUID/composite-PK schema must
    # surface "reconcile inapplicable for all tables" -- NOT "turned off", NOT a clean
    # green pass that releases cut over.
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        _render_verdict,
        summarize_validation,
    )

    summary = summarize_validation(_all_inapplicable_report())
    # The summary distinguishes this state from both "ran" and "turned off".
    assert summary.reconcile_requested is True
    assert summary.reconcile_performed is False
    assert summary.reconcile_inapplicable_tables == ("events", "audit_log")
    assert summary.reconcile_inapplicable_for_all is True

    # Readiness Check 2: a WARNING that reconciliation could not run for any table, NOT
    # the quiet "turned off" neutral pass.
    rc = _CopyUi()
    _render_readiness_checks(rc, summary, _drift_na())
    body = rc.body()
    assert "could not run for any table" in body
    assert "turned off" not in body
    assert "Heads-up" in body  # amber warning chip, not a green "Passed"

    # Verdict: NOT the clean green "Ready for cut-over" pass -- a warning that the record
    # sets are unverified, so cut over is not released as a clean match.
    v = _CopyUi()
    _render_verdict(v, summary, _drift_na())
    vbody = v.body()
    assert "Ready for cut-over" not in vbody
    assert "records are unverified" in vbody
    assert "does NOT prove the record sets match" in vbody


def test_the_page_lists_the_tables_it_could_not_reconcile_once() -> None:
    """The list has no limit: a large schema had every name in the verdict and again in the
    readiness check. The check has it only where the verdict says something else."""
    report = _all_inapplicable_report()
    short = ValidationReport.build(
        mode=report.mode, reconcile_requested=True,
        items=[report.items[0].model_copy(update={"row_count_match": False, "matched": False}),
               report.items[1]],
    )
    unverified = "Row counts match, but records are unverified"
    stale = StaleTables(reloaded=("events",))
    for page, in_verdict in (
        (_g1_render(report, None), True),
        (_g1_render(report, None, stale=stale, scope_missing=("new_table",)), True),
        (_g1_render(report, None, stale=stale), False),  # the verdict: out of date
        (_g1_render(short, None), False),  # the verdict: a mismatch
    ):
        assert (unverified in page.texts) is in_verdict
        body = page.body()
        assert body.count("Reconcile inapplicable for all 2 table(s): events, audit_log.") == 1
        assert body.count("Re-run in Row count + checksum mode") == 1
        (check,) = [t for t in page.texts
                    if t.startswith("Record-level reconciliation could not run for any table")]
        assert ("events" in check) is not in_verdict


def test_reconcile_genuinely_off_still_says_turned_off() -> None:
    # FIX 1(c) (ii): when reconciliation was NOT requested, the readiness panel still says
    # "turned off" and the verdict stays a pass, of the row counts that were compared.
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        _render_verdict,
        summarize_validation,
    )

    summary = summarize_validation(_all_inapplicable_report(requested=False))
    assert summary.reconcile_requested is False
    assert summary.reconcile_inapplicable_for_all is False
    assert summary.reconcile_inapplicable_tables == ()

    rc = _CopyUi()
    _render_readiness_checks(rc, summary, _drift_na())
    assert "turned off" in rc.body()

    v = _CopyUi()
    _render_verdict(v, summary, _drift_na())
    assert "Row counts match - run Row count + checksum before you cut over" in v.texts


def test_reconcile_ran_on_a_table_is_unchanged() -> None:
    # FIX 1(c) (iii): a run that reconciled >=1 table is unaffected -- the readiness panel
    # shows the real reconciliation verdict, not the "inapplicable" warning.
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        summarize_validation,
    )

    summary = summarize_validation(_reconciled_report())
    assert summary.reconcile_performed is True
    assert summary.reconcile_inapplicable_for_all is False

    rc = _CopyUi()
    _render_readiness_checks(rc, summary, _drift_na())
    body = rc.body()
    assert "table(s) reconciled" in body
    assert "could not run for any table" not in body


def test_reconcile_inapplicable_for_all_stays_green_in_checksum_mode() -> None:
    # In CHECKSUM mode the checksum value-compared every row (so a missing/extra row
    # changes the sum and IS caught), so an all-inapplicable run is safe: the verdict
    # stays green but says PK reconciliation could not run (never "off").
    from dsql_migrator.ui.validation import _render_verdict, summarize_validation

    summary = summarize_validation(
        _all_inapplicable_report(mode=ValidationMode.CHECKSUM)
    )
    assert summary.reconcile_inapplicable_for_all is True
    v = _CopyUi()
    _render_verdict(v, summary, _drift_na())
    vbody = v.body()
    assert "Ready for cut-over" in vbody  # checksum covered it -> still ready
    assert "could not run" in vbody  # but honestly notes PK reconciliation didn't run


# ---------------------------------------------------------------------------
# Validation scope: WHAT is validated (tables + identity context card)
# ---------------------------------------------------------------------------


def test_resolve_validation_tables_empty_selection_is_all() -> None:
    scope = resolve_validation_tables(_inventory(), TableSelection())
    assert [t.name for t in scope.tables] == ["orders", "customers"]
    assert scope.total_in_inventory == 2
    assert scope.is_subset is False


def test_resolve_validation_tables_narrows_to_selection() -> None:
    scope = resolve_validation_tables(
        _inventory(), TableSelection(selected_tables=["customers"])
    )
    assert [t.name for t in scope.tables] == ["customers"]
    assert scope.total_in_inventory == 2
    assert scope.is_subset is True


def test_resolve_validation_tables_unknown_selection_degrades_to_all() -> None:
    # A stale selection naming a table no longer in the inventory must not raise;
    # it falls back to validating all tables.
    scope = resolve_validation_tables(
        _inventory(), TableSelection(selected_tables=["ghost_table"])
    )
    assert [t.name for t in scope.tables] == ["orders", "customers"]
    assert scope.is_subset is False


def test_build_validation_scope_labels_source_target_and_subset() -> None:
    scope = resolve_validation_tables(
        _inventory(), TableSelection(selected_tables=["customers"])
    )
    view = build_validation_scope(
        source_config=SourceConnectionConfig(
            host="db.abc.us-east-1.rds.amazonaws.com", database="app"
        ),
        target_config=TargetConnectionConfig(
            cluster_endpoint="mycluster.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        target_cluster_name=None,
        scope=scope,
        watermark=_watermark(),
    )
    assert "app" in view.source_label
    assert view.source_detail == "db.abc.us-east-1.rds.amazonaws.com"
    # Cluster id derived from the endpoint when no friendly name is set.
    assert "mycluster" in view.target_label
    assert "us-east-1" in view.target_detail
    # Subset scope is surfaced as N of M.
    assert view.table_count == 1
    assert view.total_in_inventory == 2
    assert view.is_subset is True
    assert view.table_sample == ("customers",)
    assert view.sample_overflow == 0
    assert view.as_of == "2026-01-02 03:04 UTC"


def test_build_validation_scope_prefers_cluster_name_and_live_as_of() -> None:
    scope = resolve_validation_tables(_inventory(), TableSelection())
    view = build_validation_scope(
        source_config=SourceConnectionConfig(host="h", database="app"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        target_cluster_name="prod-orders",
        scope=scope,
        watermark=None,
    )
    # A friendly cluster name wins over the endpoint-derived id.
    assert "prod-orders" in view.target_label
    # No watermark -> live-source as-of.
    assert view.as_of == "live source (no watermark)"
    assert view.is_subset is False


def test_build_validation_scope_samples_and_overflows_many_tables() -> None:
    many = SourceInventory(
        tables=[
            TableDef(
                name=f"t{i}",
                columns=[ColumnDef(name="id", mysql_type="int")],
                primary_key=["id"],
            )
            for i in range(12)
        ]
    )
    scope = resolve_validation_tables(many, TableSelection())
    view = build_validation_scope(
        source_config=SourceConnectionConfig(host="h", database="app"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        target_cluster_name=None,
        scope=scope,
        watermark=None,
    )
    # Inline chip sample is capped; the rest collapse into '+N more'.
    assert view.table_count == 12
    assert len(view.table_sample) == 8
    assert view.sample_overflow == 4


# ---------------------------------------------------------------------------
# Object filter: validate only chosen tables within the migration scope
# ---------------------------------------------------------------------------


def test_apply_table_filter_empty_keeps_all_in_order() -> None:
    tables = _tables()  # orders, customers
    assert [t.name for t in apply_table_filter(tables, set())] == [
        "orders",
        "customers",
    ]


def test_apply_table_filter_narrows_and_preserves_scope_order() -> None:
    tables = _tables()
    # Filter set order is irrelevant; scope order (orders, customers) is kept.
    kept = apply_table_filter(tables, {"customers", "orders"})
    assert [t.name for t in kept] == ["orders", "customers"]
    kept_one = apply_table_filter(tables, {"customers"})
    assert [t.name for t in kept_one] == ["customers"]


def test_apply_table_filter_unknown_only_degrades_to_all() -> None:
    tables = _tables()
    # A stale filter naming only out-of-scope tables must not empty the run.
    assert [t.name for t in apply_table_filter(tables, {"ghost"})] == [
        "orders",
        "customers",
    ]
    # Mixed known + unknown keeps just the known ones.
    assert [t.name for t in apply_table_filter(tables, {"orders", "ghost"})] == [
        "orders"
    ]


def test_validation_state_table_exclude_defaults_empty() -> None:
    # No exclusions by default -> validate every in-scope object.
    state = ValidationState()
    assert state.table_exclude == set()


def test_included_from_exclusions_semantics() -> None:
    from dsql_migrator.ui.validation import included_from_exclusions

    scope = ["s.a", "s.b", "s.c"]
    # Nothing excluded -> empty include-set (the "validate all" sentinel).
    assert included_from_exclusions(scope, set()) == set()
    # One excluded -> include-set is the remaining names.
    assert included_from_exclusions(scope, {"s.b"}) == {"s.a", "s.c"}
    # Excluding everything degrades to "all" (never an empty run).
    assert included_from_exclusions(scope, {"s.a", "s.b", "s.c"}) == set()


def test_build_validation_scope_reports_filtered_counts() -> None:
    scope = resolve_validation_tables(_inventory(), TableSelection())  # 2 tables
    view = build_validation_scope(
        source_config=SourceConnectionConfig(host="h", database="app"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        target_cluster_name=None,
        scope=scope,
        watermark=None,
        table_filter={"customers"},
    )
    assert view.is_filtered is True
    assert view.table_count == 1  # filtered set
    assert view.scope_count == 2  # migration scope before the filter
    assert view.table_sample == ("customers",)


def test_build_validation_scope_not_filtered_when_filter_covers_scope() -> None:
    scope = resolve_validation_tables(_inventory(), TableSelection())
    view = build_validation_scope(
        source_config=SourceConnectionConfig(host="h", database="app"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        target_cluster_name=None,
        scope=scope,
        watermark=None,
        table_filter={"orders", "customers"},  # == whole scope
    )
    # Selecting everything is not a "filtered" subset.
    assert view.is_filtered is False
    assert view.table_count == 2


def test_validation_scope_does_not_carry_or_show_migration_type() -> None:
    """The "Validating" card must not surface a migration type.

    Validation is a pure source-vs-target comparison -- ``validator.validate`` takes no
    migration type and behaves identically however the rows arrived (Full Load vs CDC).
    A session also records only the LAST-chosen type, so "CDC only" after a Full Load ->
    CDC run was both irrelevant and misleading. So the field is gone from ValidationScope,
    build_validation_scope takes no such kwarg, and the scope card renders no "Migration
    type" pair.
    """
    import inspect

    from dsql_migrator.ui.validation import (
        ValidationScope,
        _render_scope_card,
        build_validation_scope,
    )

    # The dataclass no longer has the field, and the builder no longer accepts the kwarg.
    assert "migration_type" not in ValidationScope.__dataclass_fields__
    assert "migration_type" not in inspect.signature(build_validation_scope).parameters

    # The card body does not render a "Migration type" key-value pair (and the removed
    # _migration_type_label helper is gone from the module).
    card_src = inspect.getsource(_render_scope_card)
    assert '"Migration type"' not in card_src
    module_src = inspect.getsource(inspect.getmodule(_render_scope_card))
    assert "_migration_type_label" not in module_src


# ---------------------------------------------------------------------------
# Drift / as-of-watermark presentation (Requirement 6.5 / Property 11)
# ---------------------------------------------------------------------------


def test_format_drift_reports_advance_since_snapshot() -> None:
    drift = DriftReport(
        watermark_gtid="uuid:1-5",
        current_gtid="uuid:1-9",
        drifted=True,
        detail="Source advanced since the snapshot (GTID changed).",
        basis="gtid",
    )
    display = format_drift(_report(drift=drift))
    assert display.available is True
    assert display.determinable is True
    assert display.drifted is True
    assert display.watermark_gtid == "uuid:1-5"
    assert display.current_gtid == "uuid:1-9"
    # The summary names its evidence, so a reader knows what "changed" was derived from.
    assert "changed since the snapshot" in display.summary
    assert "GTID changed" in display.summary
    assert display.basis == "gtid"


def test_format_drift_reports_no_change_since_snapshot() -> None:
    drift = DriftReport(
        watermark_gtid="uuid:1-5",
        current_gtid="uuid:1-5",
        drifted=False,
        detail="No source changes since the snapshot.",
    )
    display = format_drift(_report(drift=drift))
    assert display.determinable is True
    assert display.drifted is False
    assert "No source changes since the snapshot." in display.summary


def test_format_drift_degrades_when_gtid_unavailable() -> None:
    drift = DriftReport(
        watermark_gtid=None,
        current_gtid=None,
        drifted=False,
        detail="GTID unavailable; drift since snapshot could not be determined.",
    )
    display = format_drift(_report(drift=drift))
    assert display.available is True
    assert display.determinable is False
    assert display.watermark_gtid == "unavailable"
    assert display.current_gtid == "unavailable"
    assert "could not be determined" in display.summary


def test_format_drift_not_available_without_watermark() -> None:
    display = format_drift(_report(drift=None))
    assert display.available is False
    assert display.determinable is False
    assert display.watermark_gtid == "unavailable"
    assert "not available" in display.summary


# ---------------------------------------------------------------------------
# Report export serialization (Requirement 8.4)
# ---------------------------------------------------------------------------


def test_validation_download_json_is_valid_and_named() -> None:
    drift = DriftReport(
        watermark_gtid="uuid:1-5",
        current_gtid="uuid:1-9",
        drifted=True,
        detail="Source advanced since the snapshot (GTID changed).",
    )
    download = validation_download(_report(drift=drift), "json")
    assert download.filename == "validation_report.json"
    assert download.media_type == "application/json"
    parsed = json.loads(download.content)
    assert "items" in parsed
    assert parsed["drift"]["drifted"] is True


def test_validation_download_text_is_human_readable() -> None:
    download = validation_download(_report(matched=False), "text")
    assert download.filename == "validation_report.txt"
    assert download.media_type == "text/plain"
    assert "Validation Report" in download.content
    assert "Overall: MISMATCH" in download.content


def test_validation_download_text_includes_drift_section() -> None:
    drift = DriftReport(
        watermark_gtid="uuid:1-5",
        current_gtid="uuid:1-9",
        drifted=True,
        detail="Source advanced since the snapshot (GTID changed).",
    )
    download = validation_download(_report(drift=drift), "text")
    assert "Drift since snapshot:" in download.content
    assert "Current source GTID: uuid:1-9" in download.content


def test_validation_download_rejects_unknown_format() -> None:
    with pytest.raises(ValueError):
        validation_download(_report(), "yaml")


def test_validation_download_text_includes_readiness_and_reconciliation() -> None:
    # The text report carries the cut-over readiness summary and the per-table
    # missing/extra reconciliation detail.
    download = validation_download(_reconciled_report(missing=2, extra=1), "text")
    assert "Cut-over readiness:" in download.content
    assert "No missing or extra records: NO" in download.content
    assert "missing on target" in download.content
    assert "extra on target" in download.content


def test_validation_download_text_reports_table_error() -> None:
    download = validation_download(
        _reconciled_report(error='relation "orders" does not exist'), "text"
    )
    assert "No table errors: NO" in download.content
    assert "ERROR" in download.content
    assert "does not exist" in download.content


def test_validation_download_json_includes_reconcile_and_error() -> None:
    parsed = json.loads(
        validation_download(_reconciled_report(missing=2), "json").content
    )
    assert parsed["items"][0]["reconcile"]["missing_on_target"] == 2
    err = json.loads(
        validation_download(_reconciled_report(error="boom"), "json").content
    )
    assert err["items"][0]["error"] == "boom"


# ---------------------------------------------------------------------------
# Per-table re-check: merging a fresh comparison into an existing report
# ---------------------------------------------------------------------------


def _item(
    table: str,
    *,
    matched: bool = True,
    source: int = 10,
    target: int = 10,
    error: str | None = None,
    reconcile: ReconcileResult | None = None,
) -> TableValidationResult:
    """Build one per-table result for the merge tests."""
    return TableValidationResult(
        table=table,
        source_row_count=source,
        target_row_count=target,
        row_count_match=source == target,
        matched=matched,
        error=error,
        reconcile=reconcile,
    )


def _mismatched_report() -> ValidationReport:
    """A 3-table report where 'orders' fails on row count (the others pass)."""
    from dsql_migrator.ui.validation import merge_revalidated  # noqa: F401

    return ValidationReport.build(
        mode=ValidationMode.CHECKSUM,
        items=[
            _item("orders", matched=False, source=10, target=9),
            _item("customers"),
            _item("products"),
        ],
        snapshot_timestamp=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
    )


def test_merge_revalidated_replaces_only_the_rechecked_table_in_place() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    report = _mismatched_report()
    merged = merge_revalidated(report, [_item("orders", source=10, target=10)])
    # Order preserved; only 'orders' changed; the other verdicts survive untouched.
    assert [i.table for i in merged.items] == ["orders", "customers", "products"]
    assert merged.items[0].target_row_count == 10
    assert merged.items[0].matched is True
    assert merged.items[1] == report.items[1]
    assert merged.items[2] == report.items[2]
    # The run-level fields describe the RUN and are carried over.
    assert merged.mode is ValidationMode.CHECKSUM
    assert merged.snapshot_timestamp == report.snapshot_timestamp
    # The original report is untouched (pure).
    assert report.items[0].matched is False
    assert report.is_match is False


def test_merge_revalidated_recomputes_verdict_in_both_directions() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    report = _mismatched_report()
    assert report.is_match is False
    # The last failing table now passes -> the overall verdict flips to a match.
    fixed = merge_revalidated(report, [_item("orders")])
    assert fixed.is_match is True
    assert summarize_validation(fixed).ready_for_cutover is True
    # And a previously-passing table that now fails flips it back (never a stale
    # carried-over True).
    broken = merge_revalidated(fixed, [_item("customers", matched=False, target=4)])
    assert broken.is_match is False


def test_merge_revalidated_ignores_tables_absent_from_the_report() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    report = _mismatched_report()
    merged = merge_revalidated(
        report, [_item("orders"), _item("not_in_scope", matched=False)]
    )
    # A stale name is dropped, never appended -- the report's scope cannot widen
    # (that would change what "all tables match" means).
    assert [i.table for i in merged.items] == ["orders", "customers", "products"]
    assert merged.is_match is True


def test_merge_revalidated_replaces_orphans_for_rechecked_tables_only() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[_item("orders", matched=False, target=9), _item("customers")],
        orphan_findings=[
            OrphanFinding(
                table="orders",
                foreign_key="fk_o",
                referenced_table="customers",
                orphan_count=5,
            ),
            OrphanFinding(
                table="customers",
                foreign_key="fk_c",
                referenced_table="regions",
                orphan_count=2,
            ),
        ],
        orphan_check_performed=True,
    )
    # 'orders' orphans were fixed: re-checking it with an empty finding list drops
    # its finding, while 'customers' keeps its own.
    merged = merge_revalidated(report, [_item("orders")], orphan_findings=[])
    assert [f.table for f in merged.orphan_findings] == ["customers"]
    assert merged.orphan_check_performed is True
    # Still no overall match: an orphan finding remains (Property 9).
    assert merged.is_match is False

    # Passing None leaves the findings alone (the re-check did not re-run orphans).
    untouched = merge_revalidated(report, [_item("orders")])
    assert [f.table for f in untouched.orphan_findings] == ["orders", "customers"]


def test_merge_revalidated_carries_drift_over_unchanged() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    drift = DriftReport(
        watermark_gtid="uuid:1-5", current_gtid="uuid:1-9", drifted=True
    )
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[_item("orders", matched=False, target=9)],
        drift=drift,
    )
    merged = merge_revalidated(report, [_item("orders")])
    # Drift is a whole-source signal a single-table re-check does not re-measure,
    # so it must be carried over rather than silently re-dated.
    assert merged.drift == drift


def test_merge_revalidated_clears_a_resolved_error() -> None:
    from dsql_migrator.ui.validation import merge_revalidated

    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[_item("orders", matched=False, error="relation does not exist")],
    )
    assert summarize_validation(report).errored_tables == 1
    merged = merge_revalidated(report, [_item("orders")])
    # An errored table is re-checkable and its error clears when it succeeds.
    assert merged.items[0].error is None
    assert summarize_validation(merged).errored_tables == 0
    assert merged.is_match is True


def test_report_run_options_recovers_mode_reconcile_and_orphans() -> None:
    from dsql_migrator.ui.validation import report_run_options

    # A checksum + reconciled + orphan-checked run.
    reconciled = ReconcileResult(
        pk_column="id",
        source_count=10,
        target_count=10,
        missing_on_target=0,
        extra_on_target=0,
        consistent=True,
    )
    report = ValidationReport.build(
        mode=ValidationMode.CHECKSUM,
        items=[_item("orders", reconcile=reconciled), _item("customers")],
        orphan_check_performed=True,
    )
    options = report_run_options(report)
    assert options.mode is ValidationMode.CHECKSUM
    assert options.reconcile is True
    assert options.check_orphans is True
    # Matches the claim summarize_validation makes about the same report, so a
    # re-check reproduces exactly the checks the UI says the report contains.
    assert options.reconcile is summarize_validation(report).reconcile_performed

    # A plain row-count run with no reconciliation and no orphan check.
    plain = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT, items=[_item("orders")]
    )
    plain_options = report_run_options(plain)
    assert plain_options.mode is ValidationMode.ROW_COUNT
    assert plain_options.reconcile is False
    assert plain_options.check_orphans is False


def test_recheck_options_come_from_report_not_live_toggles() -> None:
    # The screen must re-check with the REPORT's options, not whatever the user has
    # since selected on screen -- otherwise a reconciled item spliced into a
    # never-reconciled report would make reconcile_skipped_tables mislabel every
    # other table as composite-PK.
    from dsql_migrator.ui.validation import report_run_options

    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT, items=[_item("orders", matched=False, target=9)]
    )
    state = ValidationState()
    state.mode = ValidationMode.CHECKSUM  # user changed the toggles after the run
    state.reconcile = True
    state.check_orphans = True
    options = report_run_options(report)
    assert options.mode is ValidationMode.ROW_COUNT
    assert options.reconcile is False
    assert options.check_orphans is False


def test_merge_recheck_result_accumulates_marks_and_stamps_time() -> None:
    state = ValidationState()
    state.set_result(_mismatched_report())
    assert state.rechecked_tables == ()
    assert state.rechecked_at is None

    assert state.merge_recheck_result([_item("orders")]) is True
    assert state.rechecked_tables == ("orders",)
    assert state.rechecked_at is not None
    assert state.result is not None and state.result.is_match is True

    # A second re-check accumulates (both rows are newer than the run).
    assert state.merge_recheck_result([_item("customers")]) is True
    assert state.rechecked_tables == ("customers", "orders")


def test_merge_recheck_result_is_a_noop_without_a_report() -> None:
    # A full re-run clears the report while a re-check is in flight: the late merge
    # must NOT resurrect it (or leave a single-table report reading as the whole run).
    state = ValidationState()
    state.set_result(_mismatched_report())
    state.clear_outputs()
    assert state.merge_recheck_result([_item("orders")]) is False
    assert state.result is None
    assert state.rechecked_tables == ()


def test_full_run_result_clears_prior_recheck_marks() -> None:
    state = ValidationState()
    state.set_result(_mismatched_report())
    state.merge_recheck_result([_item("orders")])
    assert state.rechecked_tables == ("orders",)
    # A full run replaces the whole report -> every row is from one run again.
    state.set_result(_mismatched_report())
    assert state.rechecked_tables == ()
    assert state.rechecked_at is None


def test_merge_recheck_result_drops_the_restored_banner() -> None:
    # Part of the report was just measured live, so the "restored, may be stale"
    # banner would be misleading; the re-check note takes over the as-of story.
    state = ValidationState()
    state.restore(_mismatched_report(), datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert state.restored is True
    state.merge_recheck_result([_item("orders")])
    assert state.restored is False


def test_recheck_track_start_and_finish() -> None:
    state = ValidationState()
    assert state.recheck_tables == ()
    state.start_recheck(["orders", "customers"])
    assert state.recheck_tables == ("orders", "customers")
    state.set_recheck_error("token expired")
    assert state.recheck_error == "token expired"
    # Starting another re-check clears the previous error.
    state.start_recheck(["orders"])
    assert state.recheck_error is None
    state.finish_recheck()
    assert state.recheck_tables == ()


def test_restore_rehydrates_recheck_marks_and_defaults_empty() -> None:
    state = ValidationState()
    completed = datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)
    rechecked = datetime(2026, 1, 2, 4, 0, tzinfo=timezone.utc)
    state.restore(
        _mismatched_report(),
        completed,
        rechecked_tables=("orders",),
        rechecked_at=rechecked,
    )
    assert state.rechecked_tables == ("orders",)
    assert state.rechecked_at == rechecked
    # Older snapshots (no marks) restore as a plain uniform run.
    plain = ValidationState()
    plain.restore(_mismatched_report(), completed)
    assert plain.rechecked_tables == ()
    assert plain.rechecked_at is None


def test_reset_in_place_clears_the_recheck_track() -> None:
    store = ValidationStore()
    state = store.get_or_create("s")
    state.set_result(_mismatched_report())
    state.merge_recheck_result([_item("orders")])
    state.start_recheck(["customers"])
    store.reset_in_place("s")
    # Same object (closures keep their reference), fully re-initialised.
    assert store.get_or_create("s") is state
    assert state.result is None
    assert state.recheck_tables == ()
    assert state.rechecked_tables == ()
    assert state.rechecked_at is None
    assert state.recheck_error is None


# ---------------------------------------------------------------------------
# Per-session validation state and store
# ---------------------------------------------------------------------------


def test_validation_state_defaults_and_result_error_handoff() -> None:
    state = ValidationState()
    assert state.mode is ValidationMode.ROW_COUNT
    assert state.check_orphans is False
    assert state.result is None
    assert state.error is None

    report = _report()
    state.set_result(report)
    assert state.result is report
    assert state.error is None

    state.set_error("boom")
    assert state.error == "boom"
    state.clear_outputs()
    assert state.result is None
    assert state.error is None


def test_validation_state_set_result_clears_prior_error() -> None:
    state = ValidationState()
    state.set_error("previous failure")
    state.set_result(_report())
    assert state.error is None


def test_validation_store_is_isolated_per_session() -> None:
    store = ValidationStore()
    a = store.get_or_create("session-a")
    b = store.get_or_create("session-b")
    assert a is not b
    assert store.get_or_create("session-a") is a

    a.mode = ValidationMode.CHECKSUM
    assert b.mode is ValidationMode.ROW_COUNT


def test_validation_store_clear_removes_only_target_session() -> None:
    store = ValidationStore()
    store.get_or_create("session-a")
    store.get_or_create("session-b")

    store.clear("session-a")
    assert store.get("session-a") is None
    assert store.get("session-b") is not None
    store.clear("missing")
    store.clear(None)


# ---------------------------------------------------------------------------
# End-to-end background run through the real JobManager
# ---------------------------------------------------------------------------


def test_background_run_finishes_done_and_records_result() -> None:
    manager = JobManager()
    state = ValidationState()
    fake = _FakeValidator(_report(snapshot=_watermark().snapshot_timestamp))
    inputs = _inputs(watermark=_watermark())

    def work(_handle: object) -> None:
        state.set_result(run_validation(inputs, validator_factory=lambda _i: fake))

    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    job = manager.get_status(job_id)
    assert job_status_to_step_status(job.status) is StepStatus.DONE
    assert state.result is not None
    assert state.result.is_match is True


def test_background_run_failure_maps_to_failed_status() -> None:
    manager = JobManager()

    def work(_handle: object) -> None:
        raise RuntimeError("validation failed")

    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    job = manager.get_status(job_id)
    assert job_status_to_step_status(job.status) is StepStatus.FAILED
    assert "validation failed" in (manager.get_error(job_id) or "")


def test_background_run_cancel_maps_to_cancelled_and_no_result() -> None:
    # Mirrors the screen's work(): a validator that honors should_cancel by
    # raising ValidationCancelled, caught so the job ends CANCELLED (not FAILED)
    # and no report is stored.
    from dsql_migrator.core.validator import ValidationCancelled

    import time

    manager = JobManager()
    state = ValidationState()
    inputs = _inputs()

    class _CancellingValidator:
        """Waits until a cooperative cancel is observed, then raises (no race)."""

        def validate(self, *args, should_cancel=None, **kwargs):
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if should_cancel is not None and should_cancel():
                    raise ValidationCancelled("cancelled")
                time.sleep(0.01)
            return _report()  # pragma: no cover - cancel should always arrive

    def work(handle: object) -> None:
        try:
            result = run_validation(
                inputs,
                validator_factory=lambda _i: _CancellingValidator(),
                should_cancel=lambda: bool(getattr(handle, "cancelled", False)),
            )
        except ValidationCancelled:
            return
        state.set_result(result)

    job_id = manager.submit(work)
    # Request cancel; the worker is polling and will observe it and stop.
    manager.request_cancel(job_id)
    assert manager.wait(job_id, timeout=5.0) is True

    job = manager.get_status(job_id)
    assert job.status == "CANCELLED"
    assert job_status_to_step_status(job.status) is StepStatus.NOT_STARTED
    # No partial report was stored on cancel.
    assert state.result is None


# ---------------------------------------------------------------------------
# runner() connection gating: never start a run on an unverified connection
# ---------------------------------------------------------------------------


def _no_identity_columns(table_names, *, connection_factory, **_extras):
    """The identity-sequence sync of a target without identity columns. Never connects.

    A completed run ends with this sync, and the production one calls
    ``connection_factory`` -- a real ``DsqlConnector`` -- per table: a boto3 session that
    resolves the shell's AWS credentials, then a DNS lookup and a psycopg connect.
    """
    return dict.fromkeys(table_names)


def _build_runner_with_session(
    *, source_verified: bool, target_verified: bool, sync_sequences=None, report=None
):
    """Build the validation screen over real stores with a seeded session.

    Returns (runner, validation_state, job_manager) so a test can call runner()
    and assert whether a job was submitted. A fake validator is injected so a run,
    if it were (wrongly) started, would not touch a real database. ``sync_sequences``
    (when given) injects a fake identity-sequence sync so the post-run re-sync path is
    exercised without a DSQL connection; without one, ``_no_identity_columns`` stands in,
    so no run reaches real AWS credentials. ``report`` overrides the comparison result the
    fake validator returns, so a test can drive the run with a target that is BEHIND
    the source (the identity-sync deferral path).
    """
    from dsql_migrator.core.models import AssessmentReport, TargetInventory
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.data_migration import DataMigrationStore
    from dsql_migrator.ui.session import SessionStore

    session_id = "s1"
    store = SessionStore()
    eval_store = EvaluationStore()
    migration_store = DataMigrationStore()
    validation_store = ValidationStore()
    manager = JobManager()

    session = store.get_or_create(session_id)
    session.set_source(
        SourceConnectionConfig(host="db", database="app"), SecretValue("pw")
    )
    session.set_target(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    session.set_source_verified(source_verified)
    session.set_target_verified(target_verified)

    eval_state = eval_store.get_or_create(session_id)
    eval_state.set_result(
        EvaluationResult(
            inventory=_inventory(),
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(),
            target_conflicts=[],
        )
    )

    _content, runner = build_validation_screen(
        store,
        session_id,
        job_manager=manager,
        eval_store=eval_store,
        migration_store=migration_store,
        validation_store=validation_store,
        validator_factory=lambda _i: _FakeValidator(
            _report() if report is None else report
        ),
        sync_sequences=(
            sync_sequences if sync_sequences is not None else _no_identity_columns
        ),
    )
    return runner, validation_store.get_or_create(session_id), manager


def test_runner_blocks_when_source_unverified() -> None:
    runner, state, manager = _build_runner_with_session(
        source_verified=False, target_verified=True
    )
    runner()
    # No job was submitted and a clear, actionable error is set.
    assert state.job_id is None
    assert state.error is not None
    assert "Source connection is not verified" in state.error


def test_runner_blocks_when_target_unverified() -> None:
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=False
    )
    runner()
    assert state.job_id is None
    assert state.error is not None
    assert "Target connection is not verified" in state.error


def test_runner_submits_when_both_verified() -> None:
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True
    )
    runner()
    # Both connections verified -> a job is submitted (no gating error).
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True


def _record_real_boto3_sessions(monkeypatch) -> list:
    """Record every build of a REAL boto3 session, and build none.

    The tool builds every boto3 session that uses the shell's credential chain -- the
    DSQL IAM token's included -- through ``build_session``, which takes the real
    ``boto3.Session`` constructor from ``aws_session._default_session_factory``. This
    replaces that factory with a recorder that raises before a session exists, so the
    shell's AWS credentials (``AWS_CONFIG_FILE`` / ``AWS_SHARED_CREDENTIALS_FILE`` /
    ``AWS_PROFILE``) are never resolved. Product code may catch the raise (the identity
    sync records it per table), so the caller asserts the record is empty. Stricter than
    the suite guard in tests/conftest.py, whose factory builds dummy-credential sessions
    that refuse any real call: here no session is built at all.
    """
    from dsql_migrator.core import aws_session

    built: list = []

    def _no_real_session():
        built.append("boto3.Session")
        raise AssertionError("a unit test must not build a real boto3 session")

    monkeypatch.setattr(aws_session, "_default_session_factory", _no_real_session)
    return built


def test_a_verified_runner_run_builds_no_real_boto3_session(monkeypatch) -> None:
    """G26 [5]: a run started through the helper never reaches real AWS credentials.

    The run ends with the identity-sequence re-sync. When the helper passed no
    ``sync_sequences``, the production sync opened a real DsqlConnector per table: a fresh
    boto3 session that resolves the shell's AWS credentials, then a DNS lookup and a
    psycopg connect. With a sandbox's AWS variables set, test_runner_submits_when_both_verified
    and test_validation_run_logs_started_and_verdict blocked for about 60 s and failed the
    5 s wait.
    """
    built = _record_real_boto3_sessions(monkeypatch)
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True
    )
    runner()
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert built == []


# ---------------------------------------------------------------------------
# Identity-sequence re-sync on validation (closes the CDC gap: Full Load's own
# sync can't see rows CDC inserted afterwards, and explicit ids don't advance a
# GENERATED BY DEFAULT sequence, so the sequence lags MAX(pk) by cut-over).
# ---------------------------------------------------------------------------


def test_validation_run_resyncs_identity_sequences_and_records_outcome() -> None:
    # After a completed comparison the runner re-syncs identity sequences and stores
    # the per-table RESTART WITH values on the state (so the UI can surface them).
    seen = {}

    def _fake_sync(table_names, *, connection_factory, **_kw):
        seen["tables"] = list(table_names)
        # Simulate two identity tables advanced; a non-identity table yields None.
        return {"orders": 1501, "order_items": 1502, "reference": None}

    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True, sync_sequences=_fake_sync
    )
    runner()
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True

    advanced = state.identity_sync
    # The sync ran (was handed the scoped tables) and only the advanced identity
    # tables are recorded -- the None (non-identity) table is dropped.
    assert seen.get("tables")  # the sync was invoked with the scoped tables
    assert advanced == {"orders": 1501, "order_items": 1502}


def test_identity_sync_deferred_tables_reports_only_a_behind_target() -> None:
    """Only POSITIVE evidence the target is behind defers the sync -- not any mismatch.

    ``MAX(pk) + 1`` is wrong exactly when the source holds ids the target does not, so a
    checksum-only divergence (equal counts, nothing missing) must still let the sync run
    -- skipping it there would drop a real safeguard.
    """
    from dsql_migrator.core.models import (
        ReconcileResult, TableValidationResult, ValidationMode, ValidationReport,
    )
    from dsql_migrator.ui.validation import identity_sync_deferred_tables

    def _rep(items):
        return ValidationReport.build(mode=ValidationMode.CHECKSUM, items=items)

    # Count deficit alone (ROW_COUNT mode, no reconciliation) is enough.
    assert identity_sync_deferred_tables(_rep([
        TableValidationResult(
            table="orders", source_row_count=511, target_row_count=508,
            row_count_match=False, matched=False,
        ),
    ])) == ("orders",)

    # missing_on_target alone is enough even when the COUNTS happen to agree (a
    # simultaneous unapplied delete can mask the deficit -- live-seen on order_items,
    # where the target held MORE rows than the source yet was missing the newest ids).
    assert identity_sync_deferred_tables(_rep([
        TableValidationResult(
            table="order_items", source_row_count=1470, target_row_count=1472,
            row_count_match=False, matched=False,
            reconcile=ReconcileResult(
                pk_column="id", source_count=1470, target_count=1472,
                missing_on_target=5, extra_on_target=7,
            ),
        ),
    ])) == ("order_items",)

    # Checksum-only divergence: counts equal, nothing missing -> MAX(pk) is correct,
    # so the sync must NOT be deferred.
    assert identity_sync_deferred_tables(_rep([
        TableValidationResult(
            table="products", source_row_count=15, target_row_count=15,
            row_count_match=True, matched=False, checksum_match=False,
            reconcile=ReconcileResult(
                pk_column="id", source_count=15, target_count=15,
                missing_on_target=0, extra_on_target=0,
            ),
        ),
    ])) == ()

    # A clean report defers nothing.
    assert identity_sync_deferred_tables(_report()) == ()


def test_validation_run_defers_identity_sync_when_target_is_behind(monkeypatch) -> None:
    """A lagging target must NOT get its sequences advanced to its own MAX(pk) + 1.

    Live-observed failure this pins: with the source still being written and CDC
    stopped, the run logged an identity-sync SUCCESS claiming "the application's first
    insert after cut-over cannot collide" while setting ``orders`` to ``RESTART WITH
    521`` -- in the same report that listed 521-524 as missing on the target. The sync
    must be skipped and the skip recorded, leaving cut over (which re-runs it) as the
    guarantee point.
    """
    from dsql_migrator.core.activity_log import ActivityStatus
    from dsql_migrator.ui import validation as _v

    captured: list[dict] = []
    monkeypatch.setattr(
        _v, "log_activity",
        lambda category, action, **kw: captured.append({"action": action, **kw}),
    )

    called: list[object] = []

    def _spy(table_names, *, connection_factory):
        called.append(table_names)
        return {"orders": 10}

    # matched=False -> orders source 10 / target 9: the target is behind.
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True, sync_sequences=_spy,
        report=_report(matched=False),
    )
    runner()
    assert manager.wait(state.job_id, timeout=5.0) is True

    # The sync never ran, and the state says "not run" (None) rather than "ran with
    # nothing to advance" ({}), which the readiness panel would read as a done safeguard.
    assert called == []
    assert state.identity_sync is None

    deferred = [e for e in captured if "deferred" in e["action"]]
    assert len(deferred) == 1, [e["action"] for e in captured]
    assert deferred[0]["status"] is ActivityStatus.WARNING
    detail = deferred[0]["detail"]
    assert "orders" in detail and "BEHIND" in detail
    # It must say what unblocks it, and that cut over still covers the case.
    assert "drain" in detail.lower() and "cut over" in detail.lower()
    # And no SUCCESS line may claim the sequences were advanced.
    assert not [e for e in captured if e["action"] == "identity sequences re-synced"]


@pytest.mark.parametrize("dead_letter_pass", [False, True])
def test_a_run_that_lost_aurora_dsql_leaves_the_identity_sync_to_cut_over(
    monkeypatch, dead_letter_pass
) -> None:
    """The sync asked for a connection per table after the comparison had ended: with 500
    tables the finished report was not shown for more than an hour."""
    from dsql_migrator.core.validator import EndpointUnreachable

    class _Validator(_ModeAwareValidator):
        def validate(self, *args, **kwargs):
            report = super().validate(*args, **kwargs)
            if dead_letter_pass:
                return report
            lost = TableValidationResult.not_compared(
                "orders", "No connection to Aurora DSQL could be opened", target_unreachable=True
            )
            return report.model_copy(update={"items": [lost, *report.items[1:]]})

    def no_second_run(calls: int) -> None:
        if calls == 2:
            raise EndpointUnreachable("Aurora DSQL", "connection timeout expired")

    synced: list = []
    s = _g1_screen(
        monkeypatch, _Validator(no_second_run),
        ledger_tables=("orders",) if dead_letter_pass else (),
        sync=lambda names, **_kw: synced.append(names) or {},
    )
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    assert s.vstate.result is not None and synced == []
    assert s.vstate.identity_sync is None  # "did not run", not "nothing to advance"
    detail = _g1_detail(s.logged, "identity sequence re-sync deferred to cut-over")
    assert "gave no connection for 1 table(s)" in detail and "orders" in detail
    assert "BEHIND" not in detail and "Cut over syncs" in detail
    # The report does not carry how the run went.
    assert "target_unreachable" not in s.vstate.result.model_dump_json()


def test_a_stop_reaches_the_identity_sync_of_the_run(monkeypatch) -> None:
    seen: list = []

    def _sync(names, *, should_stop, **_kw):
        while s.vstate.job_id is None:  # set once the job was submitted
            time.sleep(0.001)
        seen.append(should_stop())
        s.manager.request_cancel(s.vstate.job_id)
        seen.append(should_stop())
        return dict.fromkeys(names, "not synced: the job was stopped")

    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=(), sync=_sync)
    s.run()
    assert seen == [False, True]
    assert s.manager.get_status(s.vstate.job_id).status == "CANCELLED"
    # The comparison had ended: its report stays, and no table reads as synced.
    assert s.vstate.result is not None
    assert set(s.vstate.identity_sync_failed) == {"orders", "customers"}


def test_validation_run_logs_started_and_verdict(monkeypatch) -> None:
    """Validation PROVES source == target -- its verdict belongs in the audit trail.

    The verdict lived only in the UI, so the downloaded activity log had no record of
    whether the migration was validated. A run now logs a "validation started" event and
    a "validation completed" verdict (mode + match/mismatch + table counts).
    """
    from dsql_migrator.ui import validation as _v

    captured: list[dict] = []
    monkeypatch.setattr(
        _v, "log_activity",
        lambda category, action, **kw: captured.append({"action": action, **kw}),
    )

    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True
    )
    runner()
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True

    actions = [e["action"] for e in captured]
    assert "validation started" in actions
    (verdict,) = [e for e in captured if e["action"] == "validation completed"]
    # _report() is a clean match -> SUCCESS verdict, both tables matched.
    assert verdict["status"].value == "success"
    assert "MATCH" in verdict["detail"]
    assert "2/2 table(s) matched" in verdict["detail"]
    assert "ready for cut-over" in verdict["detail"]


def test_validation_verdict_is_failure_on_mismatch(monkeypatch) -> None:
    # A mismatch verdict is logged at FAILURE so a no-go reads loud in the log.
    from dsql_migrator.core.models import AssessmentReport, TargetInventory
    from dsql_migrator.ui import validation as _v
    from dsql_migrator.ui.data_migration import DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    captured: list[dict] = []
    monkeypatch.setattr(
        _v, "log_activity",
        lambda category, action, **kw: captured.append({"action": action, **kw}),
    )

    session_id = "mismatch1"
    store = SessionStore()
    eval_store = EvaluationStore()
    validation_store = ValidationStore()
    manager = JobManager()
    session = store.get_or_create(session_id)
    session.set_source(SourceConnectionConfig(host="db", database="app"), SecretValue("pw"))
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    eval_store.get_or_create(session_id).set_result(EvaluationResult(
        inventory=_inventory(), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(), target_conflicts=[]))

    _content, runner = build_validation_screen(
        store, session_id, job_manager=manager, eval_store=eval_store,
        migration_store=DataMigrationStore(), validation_store=validation_store,
        validator_factory=lambda _i: _FakeValidator(_report(matched=False)),
    )
    runner()
    state = validation_store.get_or_create(session_id)
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True

    (verdict,) = [e for e in captured if e["action"] == "validation completed"]
    assert verdict["status"].value == "failure"
    assert "MISMATCH" in verdict["detail"]
    assert "1 mismatched" in verdict["detail"]


def test_cut_over_acknowledgement_is_logged(monkeypatch) -> None:
    """Clicking "I've cut over" records the journey's conclusion + release state."""
    from dsql_migrator.ui import cutover as _c
    from dsql_migrator.ui.session import SessionStore

    captured: list[dict] = []
    monkeypatch.setattr(
        _c, "log_activity",
        lambda category, action, **kw: captured.append({"action": action, **kw}),
    )

    session_id = "cutover1"
    store = SessionStore()
    validation_store = ValidationStore()
    manager = JobManager()

    # A clean-match validation result so the release state is "clean".
    vstate = validation_store.get_or_create(session_id)
    vstate.set_result(_report(matched=True))

    _content, runner = _c.build_cutover_screen(
        store, session_id, validation_store=validation_store, job_manager=manager,
    )
    runner()

    (ack,) = [e for e in captured if e["action"] == "cut over acknowledged"]
    assert ack["status"].value == "success"
    assert "clean match" in ack["detail"]
    # And the integrity outcome it is signing off on. Without it, an auditor reading only
    # the log could not tell whether the target went live with its foreign keys enforced --
    # the ABSENCE of an apply line is ambiguous across four situations. (No stores wired
    # here, so nothing is in scope: that must be SAID, not left blank.)
    assert "foreign keys" in ack["detail"], ack["detail"]
    assert "identity sequences" in ack["detail"], ack["detail"]


def test_cut_over_acknowledgement_states_a_waiver(monkeypatch) -> None:
    # The loudest of the four situations: the operator went live with integrity unenforced.
    from dsql_migrator.ui import cutover as _c
    from dsql_migrator.ui.session import SessionStore

    captured: list[dict] = []
    monkeypatch.setattr(
        _c, "log_activity",
        lambda category, action, **kw: captured.append({"action": action, **kw}),
    )
    session_id = "cutover2"
    store = SessionStore()
    validation_store = ValidationStore()
    vstate = validation_store.get_or_create(session_id)
    vstate.set_result(_report(matched=True))
    vstate.proceed_without_foreign_keys = True

    _content, runner = _c.build_cutover_screen(
        store, session_id, validation_store=validation_store, job_manager=JobManager(),
    )
    runner()

    (ack,) = [e for e in captured if e["action"] == "cut over acknowledged"]
    assert "WAIVED" in ack["detail"], ack["detail"]


def test_resync_identity_sequences_partitions_advanced_failed_and_never_raises() -> None:
    from dsql_migrator.ui.validation import resync_identity_sequences

    target = TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
    )

    # Returns (advanced, failed): int -> advanced, str -> failed, None -> dropped.
    # A FAILED RESTART WITH (str) must be surfaced separately, never mistaken for a
    # no-op (audit finding D2).
    def _sync(names, *, connection_factory):
        return {"a": 10, "b": None, "c": "OperationalError: OCC conflict"}

    advanced, failed = resync_identity_sequences(target, ["a", "b", "c"], sync=_sync)
    assert advanced == {"a": 10}
    assert failed == {"c": "OperationalError: OCC conflict"}

    # A sync that raises must NOT propagate (a completed comparison is not failed by
    # this follow-up), but the setup/connection failure is NOT a no-op: it is surfaced
    # as a distinct FAILED marker (never an empty failed, which would paint a connection
    # failure green as "nothing to advance" -- audit finding D2 / FIX 1).
    def _boom(names, *, connection_factory):
        raise RuntimeError("connection refused")

    boom_advanced, boom_failed = resync_identity_sequences(target, ["a"], sync=_boom)
    assert boom_advanced == {}
    assert list(boom_failed) == ["<connection>"]  # the connection-level failure marker
    reason = boom_failed["<connection>"]
    assert "RuntimeError" in reason and "connection refused" in reason
    assert "\n" not in reason  # value-free, single line (Property 7)

    # No tables -> no work, no connection attempt (a genuine no-op, empty failed).
    assert resync_identity_sequences(target, [], sync=_boom) == ({}, {})


def test_render_result_shows_identity_sync_notice_only_when_advanced() -> None:
    # _render_verdict_area draws the verdict and every note on it, which the
    # minimal _CopyUi cannot render, so the identity-notice wiring is guarded at the
    # source level: it must be gated on a truthy identity_sync (empty/None -> nothing),
    # threaded from the state, and passed into _render_result.
    import inspect

    from dsql_migrator.ui import validation as v

    result_src = inspect.getsource(v._render_verdict_area)
    # Gated on truthy identity_sync (so {} / None render no notice), with the header.
    assert "if identity_sync:" in result_src
    assert "Identity sequences advanced for cut-over" in result_src
    # The value is threaded from the state into the render call.
    module_src = inspect.getsource(v)
    assert "identity_sync=validation_state.identity_sync" in module_src
    assert "identity_sync=identity_sync," in inspect.getsource(v._render_result)


def test_source_engine_kwargs_set_bounded_connect_timeout() -> None:
    # An unreachable source must fail fast, not hang: the shared engine settings
    # carry a bounded connect_timeout (and keep pool_pre_ping).
    from dsql_migrator.core.introspector import (
        SOURCE_CONNECT_TIMEOUT_SECONDS,
        source_engine_kwargs,
    )

    kwargs = source_engine_kwargs()
    assert kwargs["pool_pre_ping"] is True
    assert kwargs["connect_args"]["connect_timeout"] == SOURCE_CONNECT_TIMEOUT_SECONDS
    assert SOURCE_CONNECT_TIMEOUT_SECONDS > 0
    # The default (introspection/validation) must NOT carry a per-socket read
    # timeout: a legitimate long COUNT(*)/checksum query must not be killed.
    assert "read_timeout" not in kwargs["connect_args"]


def test_source_engine_kwargs_opt_in_read_timeout() -> None:
    # The Full Load stream opts into a per-socket read/write timeout so a
    # connected-but-stalled read raises instead of blocking forever.
    from dsql_migrator.core.introspector import source_engine_kwargs

    kwargs = source_engine_kwargs(read_timeout_seconds=120)
    assert kwargs["connect_args"]["read_timeout"] == 120
    assert kwargs["connect_args"]["write_timeout"] == 120
    # connect_timeout is still present (unchanged).
    assert "connect_timeout" in kwargs["connect_args"]


# ---------------------------------------------------------------------------
# Orphaned IN_PROGRESS: no live job -> not "alive" (prevents stuck spinner)
# ---------------------------------------------------------------------------


def test_running_job_alive_false_when_no_job_id() -> None:
    # A restored IN_PROGRESS with no in-memory job id (job id is not persisted)
    # must NOT be treated as a live run.
    from dsql_migrator.ui.validation import _running_job_alive

    manager = JobManager()
    state = ValidationState()  # job_id is None
    assert _running_job_alive(manager, state) is False


def test_running_job_alive_false_when_job_unknown() -> None:
    # A job id that the (fresh) JobManager does not know about -> not alive.
    from dsql_migrator.ui.validation import _running_job_alive

    manager = JobManager()
    state = ValidationState()
    state.job_id = "ghost-job-id"
    assert _running_job_alive(manager, state) is False


def test_running_job_alive_false_when_job_terminal() -> None:
    # A finished (DONE) job is not a live in-flight run.
    from dsql_migrator.ui.validation import _running_job_alive

    manager = JobManager()
    state = ValidationState()
    state.job_id = manager.submit(lambda _h: None)
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert _running_job_alive(manager, state) is False


def test_running_job_alive_true_for_in_flight_job() -> None:
    # A genuinely running job is reported alive so the spinner is shown.
    import threading

    from dsql_migrator.ui.validation import _running_job_alive

    manager = JobManager()
    state = ValidationState()
    release = threading.Event()

    state.job_id = manager.submit(lambda _h: release.wait(5.0))
    try:
        # Give the worker a moment to enter RUNNING.
        import time

        for _ in range(50):
            if _running_job_alive(manager, state):
                break
            time.sleep(0.01)
        assert _running_job_alive(manager, state) is True
    finally:
        release.set()
        manager.wait(state.job_id, timeout=5.0)


# ---------------------------------------------------------------------------
# AI diagnosis fact builders (credential-free grounding)
# ---------------------------------------------------------------------------


def test_validation_table_facts_includes_counts_and_reconcile_summary() -> None:
    from dsql_migrator.ui.validation import _validation_table_facts

    item = TableValidationResult(
        table="customers_sample_new.orders",
        source_row_count=72590,
        target_row_count=72516,
        row_count_match=False,
        matched=False,
        reconcile=ReconcileResult(
            pk_column="order_id",
            source_count=72590,
            target_count=72516,
            missing_on_target=74,
            extra_on_target=0,
            missing_sample=["1001", "1002", "1003"],
        ),
    )
    facts = _validation_table_facts(item)
    assert "72,590" in facts and "72,516" in facts
    assert "74 missing on target" in facts
    assert "order_id" in facts
    # A SHORT PK sample is included as a hint (not the full set).
    assert "1001" in facts


def test_validation_run_facts_rolls_up_and_reports_drift() -> None:
    from dsql_migrator.ui.validation import _validation_run_facts, format_drift

    report = _report(matched=False)  # orders mismatches, customers matches
    summary = summarize_validation(report)
    facts = _validation_run_facts(summary, format_drift(report))
    assert "Tables total: 2" in facts
    assert "mismatched: 1" in facts
    assert "orders" in facts  # failing table named


# ---------------------------------------------------------------------------
# Connection prerequisite notice (source + target, symmetric)
# ---------------------------------------------------------------------------


class _FakeSession:
    def __init__(self, *, src=True, src_ok=True, tgt=True, tgt_ok=True):
        self._src, self._tgt = src, tgt
        self.source_verified, self.target_verified = src_ok, tgt_ok

    def has_source(self):
        return self._src

    def has_target(self):
        return self._tgt


# ---------------------------------------------------------------------------
# Cut-over guidance (go-path runbook)
# ---------------------------------------------------------------------------


class _CutoverEl:
    """Chainable no-op element double for the cut-over render test."""

    def classes(self, *_a, **_k):
        return self

    def props(self, *_a, **_k):
        return self

    def tooltip(self, *_a, **_k):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _CutoverUi:
    """Minimal NiceGUI stand-in capturing emitted label/notice/section text."""

    def __init__(self):
        self.texts: list[str] = []
        self.icons: list[str] = []
        # Records (label, on_change) for every checkbox so a test can drive a
        # confirmation toggle (the cut-over FK-apply CDC-drained gate).
        self.checkboxes: list[tuple[str, object]] = []
        # The ``value=`` each checkbox was created with, in the same order.
        self.checkbox_values: list[object] = []

    def card(self, *_a, **_k):
        return _CutoverEl()

    def checkbox(self, text="", *_a, **kwargs):
        if text:
            self.texts.append(str(text))
        self.checkboxes.append((str(text), kwargs.get("on_change")))
        # Recorded separately so the 2-tuple unpacking above keeps working: the double
        # ignores props/value, so an initial tick can only be asserted from here.
        self.checkbox_values.append(kwargs.get("value"))
        return _CutoverEl()

    def row(self, *_a, **_k):
        return _CutoverEl()

    def column(self, *_a, **_k):
        return _CutoverEl()

    def space(self, *_a, **_k):
        return _CutoverEl()

    def label(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _CutoverEl()

    def icon(self, name="", *_a, **_k):
        if name:
            self.icons.append(str(name))
        return _CutoverEl()

    def badge(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _CutoverEl()

    def button(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _CutoverEl()


def _cutover_summary(ready: bool = True):
    """A minimal ValidationSummary for the cut-over render (drift not needed)."""
    from dsql_migrator.ui.validation import ValidationSummary

    return ValidationSummary(
        total_tables=3,
        matched_tables=3,
        mismatched_tables=0,
        orphan_count=0,
        is_match=ready,
        mode="checksum",
        as_of="just now",
        reconcile_performed=True,
        reconciled_tables=3,
        inconsistent_tables=0,
        missing_on_target=0,
        extra_on_target=0,
        errored_tables=0,
        ready_for_cutover=ready,
    )


def _no_drift():
    from dsql_migrator.ui.validation import DriftDisplay

    return DriftDisplay(
        available=False,
        determinable=False,
        drifted=False,
        watermark_gtid="unavailable",
        current_gtid="unavailable",
        detail="",
        summary="",
    )


def test_cutover_section_full_load_only_has_freeze_no_drain() -> None:
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=False
    )
    blob = " ".join(ui.texts)
    # Full-Load-only runbook: a write-freeze + repoint, and NO CDC drain wording.
    assert "How to cut over" in blob
    assert "Steps to cut over (Full Load)" in blob
    assert "read-only" in blob and "DSQL endpoint" in blob
    assert "lag" not in blob and "Stop CDC" not in blob
    # Rollback anchor is always called out.
    assert "rollback" in blob.lower()


def test_cutover_section_cdc_includes_drain_and_teardown() -> None:
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True
    )
    blob = " ".join(ui.texts)
    # CDC runbook: drain, then tear the pipeline down LAST via the
    # exact Start over option ("Delete all CDC infrastructure").
    assert "Steps to cut over (with CDC)" in blob
    assert "lag" in blob
    assert "Start over" in blob and "Delete all CDC infrastructure" in blob
    assert "rollback" in blob.lower()


@pytest.mark.parametrize("cdc_in_use", (True, False))
def test_cutover_steps_prepare_then_repoint_then_end_maintenance(cdc_in_use: bool) -> None:
    # The CDC list never said when to end the maintenance mode; the Full Load one said
    # "Lift the freeze", which reads as making the source writable again.
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(ui, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use)

    def at(start: str) -> int:
        (index,) = [i for i, text in enumerate(ui.texts) if text.startswith(start)]
        return index

    prepare = at("Complete the items shown below these steps, if any")
    repoint = at("Repoint your application")
    end = at("End the maintenance mode")
    assert prepare < repoint < end
    assert "Keep MySQL read-only" in ui.texts[end]
    assert not any("Lift the freeze" in text for text in ui.texts)
    if cdc_in_use:
        assert end < at("Once you're confident, tear the CDC pipeline down")


def test_source_engine_word_maps_source_type() -> None:
    # The cut-over runbook names the source engine ("stops writing to MySQL");
    # a PostgreSQL source must get "PostgreSQL", and an unresolvable source falls
    # back to "MySQL" (SourceType's own default) so the copy is never blank.
    from types import SimpleNamespace

    from dsql_migrator.core.models import SourceConnectionConfig, SourceType
    from dsql_migrator.ui.validation import _source_engine_word

    def _session(stype):
        return SimpleNamespace(
            source_config=SourceConnectionConfig(
                host="h", database="d", source_type=stype,
            )
        )

    assert _source_engine_word(_session(SourceType.POSTGRES)) == "PostgreSQL"
    assert _source_engine_word(_session(SourceType.MYSQL)) == "MySQL"
    # No source config / unresolvable session -> default "MySQL", never blank.
    assert _source_engine_word(SimpleNamespace(source_config=None)) == "MySQL"
    assert _source_engine_word(object()) == "MySQL"


def test_cutover_section_names_source_engine_for_postgres() -> None:
    # Engine-aware runbook: with a PostgreSQL source the freeze/rollback copy must
    # say "PostgreSQL", not the hardcoded "MySQL".
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(),
        cdc_in_use=False, source_engine="PostgreSQL",
    )
    blob = " ".join(ui.texts)
    assert "PostgreSQL" in blob
    assert "MySQL" not in blob  # no hardcoded MySQL leaks through

    # CDC path: the drain/freeze steps also carry the engine word.
    ui_cdc = _CutoverUi()
    _render_cutover_section(
        ui_cdc, _cutover_summary(), _no_drift(),
        cdc_in_use=True, source_engine="PostgreSQL",
    )
    cdc_blob = " ".join(ui_cdc.texts)
    assert "so PostgreSQL stops taking new writes" in cdc_blob
    assert "MySQL" not in cdc_blob

    # Default (MySQL) still reads "MySQL".
    ui_my = _CutoverUi()
    _render_cutover_section(ui_my, _cutover_summary(), _no_drift(), cdc_in_use=False)
    assert "MySQL" in " ".join(ui_my.texts)


def test_cdc_in_use_resolves_from_migration_type() -> None:
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.validation import _cdc_in_use

    class _S:
        def __init__(self, mt):
            self.migration_type = mt

    assert _cdc_in_use(_S(MigrationType.FULL_LOAD_AND_CDC)) is True
    assert _cdc_in_use(_S(MigrationType.CDC_ONLY)) is True
    assert _cdc_in_use(_S(MigrationType.FULL_LOAD_ONLY)) is False
    # Unresolvable type degrades to the simpler (Full-Load-only) runbook.
    assert _cdc_in_use(object()) is False
def test_the_cutover_screen_no_longer_offers_an_ai_dba_chat() -> None:
    """The "Ask AI DBA about cut over" section was removed deliberately.

    Its copy promised a verdict "grounded on your real validation, CDC and identity-sync
    state" -- and that grounding did exist -- but it never carried the FOREIGN-KEY state,
    which is the fact that decides GO/HOLD on this screen (cut over is where a CDC
    migration applies them). A chat that sounds authoritative about a cut over while blind
    to that is worse than not offering one. This pins the removal, including the grounding
    helpers, so the section cannot drift back in half-wired.
    """
    import inspect

    import dsql_migrator.core.assessment_strategist as strategist_mod
    import dsql_migrator.ui.validation as validation_mod

    # Comment lines are stripped: the signature carries a comment EXPLAINING the removal
    # (and naming the section), which is documentation, not rendered copy.
    src = inspect.getsource(validation_mod.build_cutover_screen)
    code = "\n".join(
        line for line in src.splitlines() if not line.lstrip().startswith("#")
    )
    assert "Ask AI DBA about cut over" not in code, code
    assert 'scope_id="cutover"' not in code, code

    # And nothing orphaned: the grounding builder and the strategist entry point are gone
    # too, rather than left as dead code a reader has to reason about. The system prompt
    # that entry point built (build_cutover_chat_system) and its recovery context are
    # pinned gone in tests/test_rr_x1_removed.py.
    assert not hasattr(validation_mod, "cutover_ai_facts")
    assert not hasattr(strategist_mod.AssessmentStrategist, "stream_cutover_chat")

    # The screen still posts to the activity feed -- only the chat went.
    import re as _re

    assert _re.search(r"\bai_post_event\b", src), src


def test_no_copy_still_promises_the_removed_cut_over_verdict() -> None:
    """Two texts kept offering what the chat above gave after v0.1.479 removed it: the
    Connect screen's AI Assist line ("a cut-over repoint recipe with a GO/HOLD verdict")
    and the manual's scoped deep-links bullet in chapter 9.5 (a GO / HOLD "is it safe to
    cut over?" read on Cut over), in English, Korean and Japanese. Neither does now, and
    no manual page or README promises a GO/HOLD verdict."""
    import re
    from pathlib import Path

    from tests.test_ui_connect_ai_status import _render

    # What the operator reads on the REAL Connect page (the suite's NiceGUI double).
    ui, _state = _render(lambda _state: None)
    line = next(
        el.text
        for el in ui.els
        if el.kind == "label" and el.text.startswith("Augment the deterministic workflow")
    )
    for stale in ("go/hold", "go / hold", "verdict", "repoint", "safe to cut over"):
        assert stale not in line.lower(), line
    assert line.endswith("plus an always-available AI chat on every step."), line

    repo = Path(__file__).resolve().parent.parent
    pages = sorted((repo / "docs" / "manual").glob("*/*.md")) + sorted(repo.glob("README*.md"))
    assert len(pages) > 40, pages
    for page in pages:
        flat = " ".join(page.read_text(encoding="utf-8").split())  # KO wrapped "GO / HOLD"
        assert not re.search(r"GO ?/ ?HOLD", flat), page


def test_cutover_runner_marks_step_done() -> None:
    # The Cut over step has no job: its runner records the user's acknowledgement
    # by marking WorkflowStep.CUT_OVER DONE on the session's workflow state.
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.validation import ValidationStore, build_cutover_screen
    from dsql_migrator.ui.workflow import WorkflowStep, get_status
    from dsql_migrator.core.models import StepStatus

    store = SessionStore()
    val_store = ValidationStore()
    _content, runner = build_cutover_screen(
        store, "sess-cutover", validation_store=val_store
    )
    session = store.get_or_create("sess-cutover")
    assert get_status(session.workflow, WorkflowStep.CUT_OVER) is StepStatus.NOT_STARTED
    runner()
    assert get_status(session.workflow, WorkflowStep.CUT_OVER) is StepStatus.DONE


# --- cut-over identity sequence sync (EXPLICIT button, not a render side-effect) ---
# Identity keys are loaded/replicated with explicit ids, which do not advance a
# GENERATED BY DEFAULT sequence, so before repointing the app the sequence must be moved
# past the current target MAX(pk). The cut-over runbook offers this as an operator button
# (_run_cutover_identity_sync) -- viewing the screen never writes to the target.


class _CutoverSyncSession:
    def __init__(self, target_config, aws_profile=None):
        self.target_config = target_config
        self.aws_profile = aws_profile


def _cutover_sync_report(*table_names):
    from dsql_migrator.core.models import ValidationMode, ValidationReport

    items = [
        TableValidationResult(
            table=name, source_row_count=1, target_row_count=1,
            row_count_match=True, matched=True,
        )
        for name in table_names
    ]
    return ValidationReport(items=items, mode=ValidationMode.ROW_COUNT)


def test_run_cutover_identity_sync_advances_and_records_over_validated_tables() -> None:
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_identity_sync

    calls: list = []
    refreshed: list = []

    def _sync(table_names, *, connection_factory):
        calls.append(list(table_names))
        return {"order_items": 1505}

    session = _CutoverSyncSession(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    state = ValidationState()
    report = _cutover_sync_report("order_items", "customers")

    # Not run yet -> no recorded outcome.
    assert state.cutover_identity_sync is None

    # Button click (inline, no job_manager) -> sync over the validated tables, outcome
    # recorded, screen refreshed.
    _run_cutover_identity_sync(
        session, state, report, sync=_sync, refresh=lambda: refreshed.append(True)
    )
    assert calls == [["order_items", "customers"]]
    assert state.cutover_identity_sync == {"order_items": 1505}
    assert refreshed


def test_run_cutover_identity_sync_records_empty_when_nothing_to_advance() -> None:
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_identity_sync

    def _sync(table_names, *, connection_factory):
        return {}  # no identity table needed advancing

    session = _CutoverSyncSession(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    state = ValidationState()
    _run_cutover_identity_sync(session, state, _cutover_sync_report("t"), sync=_sync)
    # A ran-with-nothing-to-do result is {} (distinct from None = not run), so the button
    # can show "done, nothing to advance".
    assert state.cutover_identity_sync == {}


def test_run_cutover_identity_sync_records_a_failed_restart_as_failed() -> None:
    # A failed RESTART WITH must land in cutover_identity_sync_failed (surfaced as an
    # error), NOT be swallowed as "nothing to advance" (audit finding D2).
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_identity_sync

    def _sync(table_names, *, connection_factory):
        # int advanced + str failure, mixed.
        return {"order_items": 1505, "orders": "OperationalError: OCC conflict"}

    session = _CutoverSyncSession(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    state = ValidationState()
    _run_cutover_identity_sync(
        session, state, _cutover_sync_report("order_items", "orders"), sync=_sync
    )
    assert state.cutover_identity_sync == {"order_items": 1505}
    assert state.cutover_identity_sync_failed == {
        "orders": "OperationalError: OCC conflict"
    }


def test_cutover_section_renders_error_when_a_sync_failed() -> None:
    # The runbook must NOT paint a failed sync as "done": a failed RESTART renders an
    # error notice (do-not-cut-over), never the green success line (audit finding D2).
    import inspect

    from dsql_migrator.ui import cutover
    from dsql_migrator.ui import validation as val

    src = inspect.getsource(val._render_cutover_section)
    # The success "no key needed advancing" line is now gated on there being NO failures
    # (nor a migrated identity table the sync was not given, G127).
    assert "elif not identity_sync_failed and not identity_sync_missed:" in src
    # And a failed sync renders an error notice with a do-not-cut-over header.
    assert "do not cut over yet" in src
    assert 'tone="error"' in src
    # The screen (ui/cutover.py) threads the failed map into the render.
    module_src = inspect.getsource(cutover)
    assert "identity_sync_failed=validation_state.cutover_identity_sync_failed" in module_src


def test_run_cutover_identity_sync_noops_without_target_or_tables() -> None:
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_identity_sync

    called: list = []

    def _spy(table_names, *, connection_factory):
        called.append(list(table_names))  # must NOT happen with no target / no tables
        return {}

    target = TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
    )

    # No target -> records {} (ran, nothing possible) and never calls the sync.
    s1 = ValidationState()
    _run_cutover_identity_sync(
        _CutoverSyncSession(None), s1, _cutover_sync_report("t"), sync=_spy
    )
    assert s1.cutover_identity_sync == {}

    # No tables (empty report / None) -> same.
    s2 = ValidationState()
    _run_cutover_identity_sync(_CutoverSyncSession(target), s2, None, sync=_spy)
    assert s2.cutover_identity_sync == {}
    s3 = ValidationState()
    _run_cutover_identity_sync(
        _CutoverSyncSession(target), s3, _cutover_sync_report(), sync=_spy
    )
    assert s3.cutover_identity_sync == {}

    # The guard genuinely short-circuited: the sync seam was never invoked.
    assert called == []


def test_run_cutover_identity_sync_submits_to_job_manager_when_present() -> None:
    import time

    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_identity_sync

    calls: list = []

    def _sync(table_names, *, connection_factory, **_kw):
        calls.append(list(table_names))
        return {}

    manager = JobManager()
    session = _CutoverSyncSession(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    state = ValidationState()
    _run_cutover_identity_sync(
        session, state, _cutover_sync_report("order_items"),
        job_manager=manager, sync=_sync,
    )
    # Submitted as a background job (not inline); wait for it.
    for _ in range(50):
        if calls:
            break
        time.sleep(0.02)
    assert calls == [["order_items"]]


def test_cutover_section_renders_sync_button_and_defers_to_click() -> None:
    # Executable guard for the design fix: the runbook renders a "Sync identity
    # sequences" button whose handler is the provider -- and RENDERING alone must not
    # invoke the provider (no target write on render). The write happens on click.
    from dsql_migrator.ui.validation import _render_cutover_section

    provider_calls: list = []
    ui = _RecheckUi()  # records (text, on_click) for every button
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        identity_sync_provider=lambda: provider_calls.append(True),
        identity_sync_result=None,
        identity_pending_count=1,  # >=1 identity table -> the sync block is shown
    )
    # The button is present with a real click handler...
    sync_buttons = [(t, cb) for t, cb in ui.buttons if "Sync identity sequences" in t]
    assert len(sync_buttons) == 1
    _text, on_click = sync_buttons[0]
    assert callable(on_click)
    # ...and rendering did NOT call the provider (no side-effect on view).
    assert provider_calls == []
    # Clicking runs it.
    on_click()
    assert provider_calls == [True]


def test_cutover_section_shows_sync_outcome_when_present() -> None:
    from dsql_migrator.ui.validation import _render_cutover_section

    # A recorded outcome that advanced a sequence is surfaced next to the button.
    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        identity_sync_provider=lambda: None,
        identity_sync_result={"order_items": 1505},
        identity_pending_count=1,
    )
    blob = " ".join(ui.texts)
    assert "order_items" in blob and "1505" in blob

    # An empty outcome (nothing needed advancing) shows the reassuring done-note.
    ui2 = _CutoverUi()
    _render_cutover_section(
        ui2, _cutover_summary(), _no_drift(), cdc_in_use=True,
        identity_sync_provider=lambda: None,
        identity_sync_result={},
        identity_pending_count=1,
    )
    assert "no server-generated key needed advancing" in " ".join(ui2.texts)


# ---------------------------------------------------------------------------
# Cut-over foreign-key apply (CDC migrations: FKs are applied at cut over)
# ---------------------------------------------------------------------------


def _fk_inventory():
    from dsql_migrator.core.models import (
        ColumnDef, ForeignKeyDef, SourceInventory, TableDef,
    )

    return SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[
                    ColumnDef(name="id", mysql_type="int"),
                    ColumnDef(name="uid", mysql_type="int"),
                ],
                primary_key=["id"],
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_u",
                        columns=["uid"],
                        referenced_table="users",
                        referenced_columns=["id"],
                    )
                ],
            )
        ]
    )


def test_cutover_section_apply_foreign_keys_blocked_until_cdc_drained_confirmed() -> None:
    # FIX 2: for a CDC migration the "Apply foreign keys" pass must run ONLY after CDC
    # has drained (applying mid-stream dead-letters 23503). This screen does not poll
    # MSK, so the apply is gated on an explicit operator confirmation: clicking WITHOUT
    # ticking the "CDC has drained" checkbox is a no-op; ticking it then clicking applies.
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import _render_cutover_section

    provider_calls: list = []
    ui = _RecheckUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        fk_apply_provider=lambda: provider_calls.append(True),
        fk_apply_result=None,
        fk_pending_count=2,
    )
    fk_buttons = [(t, cb) for t, cb in ui.buttons if "Apply foreign keys" in t]
    assert len(fk_buttons) == 1
    _text, on_click = fk_buttons[0]
    assert provider_calls == []  # rendering does not apply

    # A confirmation checkbox with the CDC-drained wording is rendered...
    confirm = [
        (t, cb) for t, cb in ui.checkboxes
        if "CDC has drained" in t and "frozen source writes" in t
    ]
    assert len(confirm) == 1
    _ctext, on_change = confirm[0]
    assert callable(on_change)

    # ...and clicking Apply BEFORE confirming does nothing (the apply is gated).
    on_click()
    assert provider_calls == []

    # After the operator ticks the confirmation, the apply fires.
    on_change(SimpleNamespace(value=True))
    on_click()
    assert provider_calls == [True]

    # Un-ticking it re-gates the apply.
    on_change(SimpleNamespace(value=False))
    on_click()
    assert provider_calls == [True]  # unchanged -- still gated


def test_cutover_fk_confirmation_survives_a_refresh() -> None:
    """A latched "CDC has drained" tick must not be forgotten by the next render.

    The gate's only memory used to be a per-render local, so ANY refresh -- including the
    apply's own completion refresh -- redrew the checkbox unchecked and re-disabled the
    button. That hit the remediation loop this screen itself recommends for skipped /
    failed keys ("click Apply foreign keys again -- it is idempotent"), and applying
    foreign keys does not unfreeze the source, so the attestation was still true.
    """
    from dsql_migrator.ui.validation import _render_cutover_section

    provider_calls: list = []
    ui = _RecheckUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        fk_apply_provider=lambda: provider_calls.append(True),
        fk_apply_result=(1, 1, 0),  # one skipped -> the retry the screen recommends
        fk_pending_count=2,
        cdc_drained_confirmed=True,
    )

    # The checkbox is re-rendered already ticked...
    assert True in ui.checkbox_values
    # ...and Apply fires on the FIRST click, with no re-tick.
    fk_buttons = [(t, cb) for t, cb in ui.buttons if "Apply foreign keys" in t]
    assert len(fk_buttons) == 1
    fk_buttons[0][1]()
    assert provider_calls == [True]


def test_cutover_fk_confirmation_is_latched_onto_the_state() -> None:
    # The toggle reports both directions to the caller, so ValidationState -- not the
    # render -- owns the answer.
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import _render_cutover_section

    latched: list = []
    ui = _RecheckUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        fk_apply_provider=lambda: None,
        fk_apply_result=None,
        fk_pending_count=1,
        on_cdc_drained_change=latched.append,
    )
    confirm = [(t, cb) for t, cb in ui.checkboxes if "CDC has drained" in t]
    assert len(confirm) == 1
    _text, on_change = confirm[0]

    on_change(SimpleNamespace(value=True))
    assert latched == [True]
    on_change(SimpleNamespace(value=False))
    assert latched == [True, False]


def test_validation_state_clears_the_drain_confirmation() -> None:
    """The attestation must not outlive the state it describes."""
    from dsql_migrator.ui.validation import ValidationState, ValidationStore

    state = ValidationState()
    assert state.cutover_cdc_drained_confirmed is False

    state.set_cutover_cdc_drained_confirmed(True)
    assert state.cutover_cdc_drained_confirmed is True
    state.clear_cutover_outcomes()  # a target-schema REPLACE
    assert state.cutover_cdc_drained_confirmed is False

    state.set_cutover_cdc_drained_confirmed(True)
    state.clear_outputs()  # a re-run is starting
    assert state.cutover_cdc_drained_confirmed is False

    state.set_cutover_cdc_drained_confirmed(True)
    state.set_result(_report())  # a new verdict read the source again
    assert state.cutover_cdc_drained_confirmed is False

    state.set_cutover_cdc_drained_confirmed(True)
    store = ValidationStore()
    store._states["S1"] = state  # type: ignore[attr-defined]
    store.reset_in_place("S1")  # Start over
    assert (
        store.get_or_create("S1").cutover_cdc_drained_confirmed is False
    )


def test_the_drain_confirmation_is_never_snapshotted() -> None:
    # A freeze attestation is a claim about a moment: a session restored hours later must
    # not still assert that source writes are frozen. Guard it at the source so nobody
    # "fixes" the restart case by persisting it.
    import inspect

    from dsql_migrator.core import session_state_store
    from dsql_migrator.ui import session_persistence

    for module in (session_persistence, session_state_store):
        assert "cutover_cdc_drained_confirmed" not in inspect.getsource(module)


def test_cutover_finish_gate_is_unknown_when_the_schema_inputs_are_missing() -> None:
    """An indeterminate FK count must not paint the finish button green.

    Both cut-over gates answer 0 when the Step 1/2 state they read is absent, and 0
    normally means "nothing to apply" -- which would let an operator acknowledge cut over
    on a CDC migration with zero enforced foreign keys and no warning anywhere.
    """
    from dsql_migrator.ui.validation import cutover_finish_fk_gate

    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=0, fk_apply_result=None,
        proceed_without_fks=False, inputs_unknown=True,
    ) == "unknown"
    # Full-Load-only is still never gated here.
    assert cutover_finish_fk_gate(
        cdc_in_use=False, fk_pending_count=0, fk_apply_result=None,
        proceed_without_fks=False, inputs_unknown=True,
    ) is None
    # The explicit opt-out still clears it -- a soft-block, not a trap.
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=0, fk_apply_result=None,
        proceed_without_fks=True, inputs_unknown=True,
    ) is None
    # And a known-zero is unchanged (no new blocking for a schema with no FKs).
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=0, fk_apply_result=None,
        proceed_without_fks=False,
    ) is None


def test_cutover_runbook_says_it_cannot_confirm_when_inputs_are_missing() -> None:
    # Without the Step 1/2 inputs neither action can be offered, so the runbook would
    # render as though nothing were outstanding. It must say "unknown" instead.
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        fk_apply_provider=lambda: None,
        fk_apply_result=None,
        fk_pending_count=0,
        identity_pending_count=0,
        inputs_unknown=True,
    )
    blob = " ".join(ui.texts)
    assert "Can't confirm foreign keys / identity sequences" in blob
    assert "not \"nothing to do\"" in blob, blob


def test_cutover_gate_inputs_missing_distinguishes_absent_state() -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui.evaluation import EvaluationState
    from dsql_migrator.ui.schema_conversion import SchemaConversionState
    from dsql_migrator.ui.validation import _cutover_gate_inputs_missing

    assert _cutover_gate_inputs_missing(None, None, "S1") is True
    assert _cutover_gate_inputs_missing(
        SimpleNamespace(get_or_create=lambda _s: EvaluationState()),
        SimpleNamespace(get=lambda _s: None),
        "S1",
    ) is True
    # A conversion state with no evaluation result is still indeterminate.
    assert _cutover_gate_inputs_missing(
        SimpleNamespace(get_or_create=lambda _s: EvaluationState()),
        SimpleNamespace(get=lambda _s: SchemaConversionState()),
        "S1",
    ) is True


def test_cutover_section_full_load_reoffers_skipped_foreign_keys() -> None:
    # FIX 9: a Full-Load-only cut-over surfaces / re-offers the foreign keys so any that
    # were never applied, stopped part-way, skipped or failed can be completed -- the runbook
    # must not read fully-ready while referential integrity is not enforced. No CDC-drained
    # gate (there is no live stream), so the apply fires immediately on click.
    # (This used to say "applied at load end"; since v0.1.461 they are an explicit action.)
    from dsql_migrator.ui.validation import _render_cutover_section

    provider_calls: list = []
    ui = _RecheckUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=False,
        fk_apply_provider=lambda: provider_calls.append(True),
        fk_apply_result=None,
        fk_pending_count=2,
    )
    blob = " ".join(ui.texts)
    # The Full-Load FK section is shown (verification / re-apply), NOT hidden.
    assert "Verify foreign keys are enforced" in blob
    assert "referential integrity is NOT fully enforced" in blob
    # And it must NOT assert they were already applied for us: foreign keys have been an
    # explicit action since v0.1.461, so an operator who never clicked it -- or who clicked
    # "Stop applying" -- was being told integrity was already in place.
    assert "were applied automatically" not in blob, blob
    assert "explicit" in blob and "Apply foreign keys" in blob, blob
    fk_buttons = [(t, cb) for t, cb in ui.buttons if "Apply foreign keys" in t]
    assert len(fk_buttons) == 1
    # No CDC-drained confirmation checkbox for a Full-Load-only migration.
    assert not any("CDC has drained" in t for t, _cb in ui.checkboxes)
    # And the apply fires immediately (not gated).
    fk_buttons[0][1]()
    assert provider_calls == [True]


def test_cutover_section_fk_block_warns_on_orphans() -> None:
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        fk_apply_provider=lambda: None,
        fk_apply_result=(1, 2, 0),  # 2 skipped for orphan rows
        fk_pending_count=3,
    )
    blob = " ".join(ui.texts)
    assert "Some foreign keys were not applied (1 applied)" in blob
    assert "2 skipped (" in blob and "and 0 failed" in blob
    assert blob.count("skipped") == 1  # not a second time beside the button


def test_run_cutover_foreign_keys_applies_and_records(monkeypatch) -> None:
    from types import SimpleNamespace

    import dsql_migrator.ui.cutover as uic
    from dsql_migrator.core.models import (
        SourceConnectionConfig, SourceType, TargetConnectionConfig,
    )
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_foreign_keys

    inv = _fk_inventory()
    eval_store = SimpleNamespace(
        get_or_create=lambda sid: SimpleNamespace(
            result=SimpleNamespace(inventory=inv)
        )
    )
    conv_store = SimpleNamespace(
        get=lambda sid: SimpleNamespace(
            edited_target_ddls={}, preserve_foreign_keys=True
        )
    )
    session = SimpleNamespace(
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        aws_profile=None,
        source_config=SourceConnectionConfig(
            host="h", database="d", source_type=SourceType.MYSQL
        ),
    )
    state = ValidationState()

    captured: dict = {}

    def _fake_apply(conversions, connection_factory, child_pk_columns=None, **_kw):
        captured["tables"] = sorted(conversions)
        captured["child_pk_columns"] = child_pk_columns
        return (1, 0, 0)

    monkeypatch.setattr(uic, "apply_preserved_foreign_keys", _fake_apply)
    monkeypatch.setattr(
        "dsql_migrator.core.target_connection.DsqlConnector",
        lambda *a, **k: SimpleNamespace(connect=lambda: object()),
    )

    _run_cutover_foreign_keys(
        session, state, eval_store=eval_store, conversion_store=conv_store,
        session_id="s", job_manager=None, refresh=lambda: None,
    )
    assert state.cutover_fk_apply == (1, 0, 0)
    assert captured["tables"] == ["orders"]


def test_run_cutover_foreign_keys_noops_without_state() -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import ValidationState, _run_cutover_foreign_keys

    state = ValidationState()
    _run_cutover_foreign_keys(
        SimpleNamespace(target_config=None, aws_profile=None, source_config=None),
        state, eval_store=None, conversion_store=None, session_id="s",
        job_manager=None, refresh=lambda: None,
    )
    assert state.cutover_fk_apply == (0, 0, 0)


def _fk_inventory_with_unsupported():
    # Two tables, each with 1 source FK. "orders" converts cleanly (1 rendered
    # foreign_key_ddl); "broken" has an unparsable MySQL type so it converts to an
    # UNSUPPORTED comment placeholder whose foreign_key_ddls is empty (its FK is
    # never applied). Raw inventory FK count = 2; applied count = 1.
    from dsql_migrator.core.models import (
        ColumnDef, ForeignKeyDef, SourceInventory, TableDef,
    )

    inv = _fk_inventory()
    inv.tables.append(
        TableDef(
            name="broken",
            columns=[
                ColumnDef(name="id", mysql_type="int"),
                ColumnDef(name="oid", mysql_type="weird_udt_zzz"),  # unparsable -> UNSUPPORTED
            ],
            primary_key=["id"],
            foreign_keys=[
                ForeignKeyDef(
                    name="fk_o",
                    columns=["oid"],
                    referenced_table="orders",
                    referenced_columns=["id"],
                )
            ],
        )
    )
    return inv


def test_cutover_pending_foreign_keys_counts_and_respects_toggle() -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import _cutover_pending_foreign_keys

    session = SimpleNamespace(source_config=None)  # -> MySQL default
    eval_store = SimpleNamespace(
        get_or_create=lambda sid: SimpleNamespace(
            result=SimpleNamespace(inventory=_fk_inventory())
        )
    )
    on = SimpleNamespace(
        get=lambda sid: SimpleNamespace(preserve_foreign_keys=True, edited_target_ddls={})
    )
    off = SimpleNamespace(
        get=lambda sid: SimpleNamespace(preserve_foreign_keys=False, edited_target_ddls={})
    )

    assert _cutover_pending_foreign_keys(session, eval_store, on, "s") == 1
    assert _cutover_pending_foreign_keys(session, eval_store, off, "s") == 0  # toggle off
    assert _cutover_pending_foreign_keys(session, None, on, "s") == 0  # no eval store


def test_cutover_pending_foreign_keys_excludes_unsupported_tables() -> None:
    # An FK on a table that converts UNSUPPORTED (empty foreign_key_ddls) must NOT be
    # counted: the count must equal the APPLIED foreign_key_ddls (1), not the raw
    # inventory FK count (2) that apply_preserved_foreign_keys would never reach.
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import _cutover_pending_foreign_keys

    session = SimpleNamespace(source_config=None)
    inv = _fk_inventory_with_unsupported()
    raw_inventory_fk_count = sum(len(t.foreign_keys) for t in inv.tables)
    assert raw_inventory_fk_count == 2  # sanity: the old (buggy) count

    eval_store = SimpleNamespace(
        get_or_create=lambda sid: SimpleNamespace(
            result=SimpleNamespace(inventory=inv)
        )
    )
    on = SimpleNamespace(
        get=lambda sid: SimpleNamespace(preserve_foreign_keys=True, edited_target_ddls={})
    )
    assert _cutover_pending_foreign_keys(session, eval_store, on, "s") == 1


def test_cutover_screen_has_no_render_time_sync_entrypoint() -> None:
    # The old render-time entrypoint is gone; the screen wires an explicit button
    # provider instead. Source-level backstop for the executable tests above.
    import inspect

    from dsql_migrator.ui import validation as v

    assert not hasattr(v, "_maybe_resync_identity_for_cutover")
    src = inspect.getsource(v.build_cutover_screen)
    assert "identity_sync_provider=" in src
    section_src = inspect.getsource(v._render_cutover_section)
    assert "identity_sync_provider" in section_src
    assert "Sync identity sequences" in section_src


def test_connection_prereq_inventory_first() -> None:
    from dsql_migrator.ui.validation import _connection_prerequisite_notices

    notices = _connection_prerequisite_notices(_FakeSession(), inventory_ready=False)
    # Inventory-missing is returned ALONE (source schema unknown until Step 1).
    assert len(notices) == 1 and "Step 1" in notices[0][1]


def test_connection_prereq_shows_both_source_and_target_at_once() -> None:
    from dsql_migrator.ui.validation import _connection_prerequisite_notices

    # Both unverified -> BOTH notices, together (not one-then-the-other).
    both = _connection_prerequisite_notices(
        _FakeSession(src_ok=False, tgt_ok=False), inventory_ready=True
    )
    headers = [h for _t, h, _b in both]
    assert headers == ["Source connection needed", "Target connection needed"]

    # Only target unverified -> just the target notice (symmetric to source).
    only_tgt = _connection_prerequisite_notices(
        _FakeSession(tgt_ok=False), inventory_ready=True
    )
    assert [h for _t, h, _b in only_tgt] == ["Target connection needed"]
    assert "Aurora DSQL" in only_tgt[0][2] and "short-lived" in only_tgt[0][2]


def test_connection_prereq_empty_when_all_ready() -> None:
    from dsql_migrator.ui.validation import _connection_prerequisite_notices

    assert _connection_prerequisite_notices(_FakeSession(), inventory_ready=True) == []


def test_validation_state_run_timing_roundtrip() -> None:
    # mark_run_started -> mark_run_finished records a non-negative elapsed time;
    # a fresh run clears the prior elapsed until it finishes again.
    state = ValidationState()
    assert state.elapsed_seconds is None
    state.mark_run_started()
    assert state.elapsed_seconds is None  # not finished yet
    state.mark_run_finished()
    assert state.elapsed_seconds is not None and state.elapsed_seconds >= 0.0
    # Starting a new run clears the previous elapsed until it finishes.
    state.mark_run_started()
    assert state.elapsed_seconds is None


def test_source_engine_kwargs_pins_session_time_zone_to_utc() -> None:
    # Hardening: every source MySQL engine pins the session to UTC so TIMESTAMP
    # columns (stored UTC, displayed in the session tz) can't drift vs the target's
    # UTC rendering in the checksum. DATETIME is a wall-clock and unaffected. The same
    # SET pins the session's sql_mode (G148 / G154, tests/test_g148_source_server_settings.py).
    from dsql_migrator.core.introspector import source_engine_kwargs

    ca = source_engine_kwargs()["connect_args"]
    assert ca["init_command"] == (
        "SET time_zone = '+00:00', sql_mode = 'ALLOW_INVALID_DATES', net_write_timeout = 600"
    )
    # Still present when the Full Load stream opts into per-socket timeouts.
    ca2 = source_engine_kwargs(read_timeout_seconds=30)["connect_args"]
    assert ca2["init_command"] == ca["init_command"]


# ---------------------------------------------------------------------------
# Per-table re-check: run guard, render output, and the screen's recheck runner
# ---------------------------------------------------------------------------


def test_validation_run_guard_blocks_rerun_while_a_recheck_runs() -> None:
    # A re-check and a full run share ONE job slot: while a re-check is in flight the
    # shell's Re-run must be disabled, or a full run would orphan the re-check job
    # AND clear the very report it is about to merge into.
    import time

    from dsql_migrator.ui.validation import validation_run_guard_reason

    manager = JobManager()
    state = ValidationState()
    # No re-check in flight -> runnable.
    assert validation_run_guard_reason(manager, state) is None

    release = threading.Event()
    state.start_recheck(["orders"])
    state.job_id = manager.submit(lambda _h: release.wait(5.0))
    # Wait for the job to actually be observable as in-flight.
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if manager.get_status(state.job_id).status in ("PENDING", "RUNNING"):
            break
        time.sleep(0.01)
    reason = validation_run_guard_reason(manager, state)
    assert reason is not None and "re-check is running" in reason

    release.set()
    assert manager.wait(state.job_id, timeout=5.0) is True
    # Settled job -> no longer blocking, even before the marker is cleared.
    assert validation_run_guard_reason(manager, state) is None
    # And a cleared marker alone is enough.
    state.finish_recheck()
    assert validation_run_guard_reason(manager, state) is None


class _TableEl(_CutoverEl):
    """A ui.table double supporting the slot/bind chaining _render_tables uses."""

    def add_slot(self, *_a, **_k):
        return _CutoverEl()

    def bind_value(self, *_a, **_k):
        return self


class _RecheckUi(_CutoverUi):
    """A NiceGUI double that also records button callbacks, spinners and tooltips."""

    def __init__(self):
        super().__init__()
        self.buttons: list[tuple[str, object]] = []
        self.spinners = 0

    def button(self, text="", *_a, **kwargs):
        if text:
            self.texts.append(str(text))
        self.buttons.append((str(text), kwargs.get("on_click")))
        return _CutoverEl()

    def spinner(self, *_a, **_k):
        self.spinners += 1
        return _CutoverEl()

    def separator(self, *_a, **_k):
        return _CutoverEl()

    def table(self, *_a, **_k):
        return _TableEl()

    def input(self, *_a, **_k):
        return _TableEl()

    def add_css(self, *_a, **_k) -> None:
        pass


def _failing_report_for_render() -> ValidationReport:
    return ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[
            TableValidationResult(
                table="orders",
                source_row_count=10,
                target_row_count=9,
                row_count_match=False,
                matched=False,
            ),
            TableValidationResult(
                table="customers",
                source_row_count=3,
                target_row_count=1,
                row_count_match=False,
                matched=False,
            ),
        ],
    )


def test_failing_tables_render_recheck_actions_and_invoke_provider() -> None:
    from dsql_migrator.ui.validation import _render_failing_tables

    report = _failing_report_for_render()
    called: list[list[str]] = []
    ui = _RecheckUi()
    _render_failing_tables(
        ui,
        report,
        summarize_validation(report),
        recheck_provider=lambda tables: called.append(list(tables)),
    )
    blob = " ".join(ui.texts)
    # A per-table action for each failing table + a bulk action for the whole set.
    assert "Re-check" in blob
    assert "Re-check all 2 tables" in blob
    labels = [text for text, _cb in ui.buttons]
    assert labels.count("Re-check") == 2

    # The bulk button passes ALL failing table names; a row button passes just its own.
    bulk = next(cb for text, cb in ui.buttons if text.startswith("Re-check all"))
    bulk()
    assert called == [["orders", "customers"]]
    row = next(cb for text, cb in ui.buttons if text == "Re-check")
    row()
    assert called[-1] == ["orders"]


def test_failing_table_ai_button_scopes_the_chat_to_its_own_table() -> None:
    """The per-table "Explain with AI" button must NAME its table to the opener.

    Live-observed: clicking it on one of 7 failing tables returned an answer covering
    ALL of them. The chat is handed run-wide tools that take no table argument, so the
    single-table ``facts`` block alone does not confine the answer -- the table has to be
    passed so the system prompt can restrict it. This pins the wiring: without
    ``table=``, the prompt-side restriction is never triggered and the bug returns
    silently (no other test fails).
    """
    from dsql_migrator.ui.validation import _render_failing_tables

    report = _failing_report_for_render()
    opened: list[dict] = []
    ui = _RecheckUi()
    _render_failing_tables(
        ui,
        report,
        summarize_validation(report),
        diagnose_provider=lambda **kw: opened.append(kw),
    )
    buttons = [cb for text, cb in ui.buttons if text == "Explain with AI"]
    assert len(buttons) == 2  # one per failing table
    buttons[0]()
    assert opened[-1]["scope"] == "table"
    # The clicked table, not just the scope word -- and the facts/scope_id agree with it.
    assert opened[-1]["table"] == "orders"
    assert opened[-1]["scope_id"] == "validation:orders"
    assert "Table: orders" in opened[-1]["facts"]
    # The second row names ITS table, so the value is per-row and not a captured constant.
    buttons[1]()
    assert opened[-1]["table"] == "customers"


def test_failing_tables_show_busy_row_instead_of_action_while_rechecking() -> None:
    from dsql_migrator.ui.validation import _render_failing_tables

    report = _failing_report_for_render()
    ui = _RecheckUi()
    _render_failing_tables(
        ui,
        report,
        summarize_validation(report),
        recheck_provider=lambda _t: None,
        rechecking_tables=("orders",),
    )
    blob = " ".join(ui.texts)
    assert "Re-checking…" in blob and ui.spinners >= 1
    # Only the OTHER table still offers the per-row action.
    assert [t for t, _cb in ui.buttons].count("Re-check") == 1


def test_failing_tables_omit_recheck_actions_without_a_provider() -> None:
    from dsql_migrator.ui.validation import _render_failing_tables

    report = _failing_report_for_render()
    ui = _RecheckUi()
    _render_failing_tables(ui, report, summarize_validation(report))
    blob = " ".join(ui.texts)
    assert "Re-check" not in blob
    assert ui.spinners == 0


def test_recheck_note_states_which_tables_are_newer_and_when() -> None:
    from dsql_migrator.ui.validation import _render_recheck_note

    ui = _RecheckUi()
    _render_recheck_note(
        ui, ("orders",), datetime(2026, 3, 4, 5, 6, tzinfo=timezone.utc)
    )
    blob = " ".join(ui.texts)
    assert "1 table(s) re-checked at 2026-03-04 05:06 UTC" in blob
    assert "newer than the rest" in blob
    assert "orders" in blob
    # And it says how to get one uniform consistency point again.
    assert "re-run the full validation" in blob

    # Nothing renders for an ordinary single-run report.
    quiet = _RecheckUi()
    _render_recheck_note(quiet, (), None)
    assert quiet.texts == []


def test_recheck_note_collapses_a_long_table_list() -> None:
    from dsql_migrator.ui.validation import _render_recheck_note

    ui = _RecheckUi()
    _render_recheck_note(ui, tuple(f"t{i}" for i in range(9)), None)
    blob = " ".join(ui.texts)
    assert "9 table(s) re-checked at just now" in blob
    assert "and 3 more" in blob  # 6 shown + 3 collapsed


def _fast_sweep_report(
    *, mode: ValidationMode = ValidationMode.CHECKSUM, reconciled: bool = False
) -> ValidationReport:
    """A report where 'customers' passed by ROW COUNT only (fast sweep skipped deep).

    'orders' carries the run's deep-check evidence (a reconcile result when
    ``reconciled``), so report_run_options can recover what the run actually ran.
    """
    orders = TableValidationResult(
        table="orders",
        source_row_count=10,
        target_row_count=10,
        row_count_match=True,
        matched=True,
        checksum_match=True if mode is ValidationMode.CHECKSUM else None,
        reconcile=(
            ReconcileResult(
                pk_column="id",
                source_count=10,
                target_count=10,
                missing_on_target=0,
                extra_on_target=0,
                consistent=True,
            )
            if reconciled
            else None
        ),
    )
    customers = TableValidationResult(
        table="customers",
        source_row_count=3,
        target_row_count=3,
        row_count_match=True,
        matched=True,
        deep_checks_skipped=True,  # fast sweep: counts agreed, deep checks skipped
    )
    return ValidationReport.build(mode=mode, items=[orders, customers])


def test_deep_recheck_adds_checks_only_when_a_deeper_check_exists() -> None:
    from dsql_migrator.ui.validation import deep_recheck_adds_checks

    # CHECKSUM mode -> a checksum can be run for the count-only table.
    assert deep_recheck_adds_checks(_fast_sweep_report()) is True
    # ROW_COUNT mode but reconciliation ran -> a record reconciliation can be run.
    assert (
        deep_recheck_adds_checks(
            _fast_sweep_report(mode=ValidationMode.ROW_COUNT, reconciled=True)
        )
        is True
    )
    # ROW_COUNT mode, no reconciliation -> nothing deeper exists; re-checking would
    # repeat the identical count comparison, so the action must be withheld.
    assert (
        deep_recheck_adds_checks(_fast_sweep_report(mode=ValidationMode.ROW_COUNT))
        is False
    )


def test_tables_offer_deep_check_for_count_only_tables() -> None:
    from dsql_migrator.ui.validation import _render_tables

    report = _fast_sweep_report()
    called: list[list[str]] = []
    ui = _RecheckUi()
    _render_tables(ui, report, recheck_provider=lambda t: called.append(list(t)))
    blob = " ".join(ui.texts)
    assert "verified by row count only" in blob
    assert "Deep-check 1 count-only table(s)" in blob
    # It re-checks exactly the count-only tables, not the whole report.
    next(cb for text, cb in ui.buttons if text.startswith("Deep-check"))()
    assert called == [["customers"]]


def test_tables_withhold_deep_check_when_nothing_deeper_can_run() -> None:
    from dsql_migrator.ui.validation import _render_tables

    ui = _RecheckUi()
    _render_tables(
        ui,
        _fast_sweep_report(mode=ValidationMode.ROW_COUNT),
        recheck_provider=lambda _t: None,
    )
    blob = " ".join(ui.texts)
    # No no-op button; the honest fallback advice stands instead.
    assert "Deep-check" not in blob
    assert "turn off " in blob and "re-run" in blob


def test_tables_show_busy_while_deep_checking() -> None:
    from dsql_migrator.ui.validation import _render_tables

    ui = _RecheckUi()
    _render_tables(
        ui,
        _fast_sweep_report(),
        recheck_provider=lambda _t: None,
        rechecking_tables=("customers",),
    )
    blob = " ".join(ui.texts)
    assert "Deep-checking…" in blob and ui.spinners >= 1
    assert "Deep-check 1" not in blob


def test_tables_have_no_recheck_action_without_a_provider() -> None:
    from dsql_migrator.ui.validation import _render_tables

    ui = _RecheckUi()
    _render_tables(ui, _fast_sweep_report())
    blob = " ".join(ui.texts)
    # A passing table never grows a button on its own (only the fast-sweep footnote
    # offers one, and only when a provider is supplied).
    assert "Deep-check" not in blob
    assert ui.spinners == 0


def test_passing_tables_get_no_recheck_button_in_the_failing_section() -> None:
    from dsql_migrator.ui.validation import _render_failing_tables

    # An all-passing report renders NO "tables needing attention" section at all, so
    # a clean run shows no re-check affordance anywhere in it.
    ui = _RecheckUi()
    _render_failing_tables(
        ui,
        _fast_sweep_report(),
        summarize_validation(_fast_sweep_report()),
        recheck_provider=lambda _t: None,
    )
    assert ui.texts == []
    assert ui.buttons == []


def _build_screen_for_recheck(*, target_verified: bool = True):
    """Build the validation screen with a fake validator that returns fixed items.

    Returns ``(content, runner, state, manager, fake)`` so a test can drive the
    re-check through the real screen closures without a database.
    """
    from dsql_migrator.core.models import AssessmentReport, TargetInventory
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.data_migration import DataMigrationStore
    from dsql_migrator.ui.session import SessionStore

    session_id = "s-recheck"
    store = SessionStore()
    eval_store = EvaluationStore()
    migration_store = DataMigrationStore()
    validation_store = ValidationStore()
    manager = JobManager()

    session = store.get_or_create(session_id)
    session.set_source(
        SourceConnectionConfig(host="db", database="app"), SecretValue("pw")
    )
    session.set_target(
        TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        )
    )
    session.set_source_verified(True)
    session.set_target_verified(target_verified)

    eval_store.get_or_create(session_id).set_result(
        EvaluationResult(
            inventory=_inventory(),
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(),
            target_conflicts=[],
        )
    )
    # The fake returns a MATCHING 'orders' result, as a successful re-check would.
    fake = _FakeValidator(
        ValidationReport.build(
            mode=ValidationMode.ROW_COUNT,
            items=[
                TableValidationResult(
                    table="orders",
                    source_row_count=10,
                    target_row_count=10,
                    row_count_match=True,
                    matched=True,
                )
            ],
        )
    )
    content, runner = build_validation_screen(
        store,
        session_id,
        job_manager=manager,
        eval_store=eval_store,
        migration_store=migration_store,
        validation_store=validation_store,
        validator_factory=lambda _i: fake,
    )
    return content, runner, validation_store.get_or_create(session_id), manager, fake


def _recheck_closure(content):
    """Extract the screen's bound ``_recheck`` closure for direct driving.

    ``content`` is the screen's content builder; ``_recheck`` is one of its
    co-closures, reachable through the shared closure cells (the screen returns only
    (content, runner), and the re-check is wired into the render tree via a
    provider). Grabbing it here keeps the test on the REAL closure rather than a
    re-implementation.
    """
    cells = {
        name: cell.cell_contents
        for name, cell in zip(
            content.__code__.co_freevars, content.__closure__ or ()
        )
    }
    return cells["_recheck"]


def test_recheck_merges_into_the_existing_report_keeping_other_tables() -> None:
    content, _runner, state, manager, fake = _build_screen_for_recheck()
    # Seed a completed report where BOTH tables failed.
    state.set_result(_failing_report_for_render())
    recheck = _recheck_closure(content)

    recheck(["orders"])
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True

    report = state.result
    assert report is not None
    # 'orders' now matches; 'customers' keeps its earlier failing verdict.
    assert [i.table for i in report.items] == ["orders", "customers"]
    assert report.items[0].matched is True
    assert report.items[1].matched is False
    assert report.is_match is False
    assert state.rechecked_tables == ("orders",)
    # Only the requested table was compared.
    assert fake.calls[-1]["tables"] == ["orders"]


def test_recheck_uses_report_options_and_forces_deep_checks() -> None:
    content, _runner, state, manager, fake = _build_screen_for_recheck()
    # A CHECKSUM report with orphan checking on; the live toggles say otherwise.
    state.set_result(
        ValidationReport.build(
            mode=ValidationMode.CHECKSUM,
            items=[
                TableValidationResult(
                    table="orders",
                    source_row_count=10,
                    target_row_count=9,
                    row_count_match=False,
                    matched=False,
                    reconcile=ReconcileResult(
                        pk_column="id",
                        source_count=10,
                        target_count=9,
                        missing_on_target=1,
                        extra_on_target=0,
                        consistent=False,
                    ),
                )
            ],
            orphan_check_performed=True,
        )
    )
    state.mode = ValidationMode.ROW_COUNT  # live toggles differ from the report
    state.reconcile = False
    state.check_orphans = False
    state.deep_only_on_count_mismatch = True

    _recheck_closure(content)(["orders"])
    assert manager.wait(state.job_id, timeout=5.0) is True

    call = fake.calls[-1]
    # The REPORT's options are reproduced, not the live toggles...
    assert call["mode"] is ValidationMode.CHECKSUM
    assert call["reconcile"] is True
    assert call["check_orphans"] is True
    # ...and the fast sweep is forced OFF (this table is known to differ, so its
    # deep checks are exactly what we want to run).
    assert call["deep_only_on_count_mismatch"] is False


def test_recheck_does_not_touch_the_step_status() -> None:
    from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status
    from dsql_migrator.ui.session import SessionStore  # noqa: F401

    content, _runner, state, manager, _fake = _build_screen_for_recheck()
    state.set_result(_failing_report_for_render())
    # Put the step where a finished run leaves it.
    cells = {
        name: cell.cell_contents
        for name, cell in zip(
            content.__code__.co_freevars, content.__closure__ or ()
        )
    }
    session = cells["session"]
    session.set_workflow(
        with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE)
    )
    _recheck_closure(content)(["orders"])
    # DONE throughout: flipping to IN_PROGRESS would hide the whole report and lock
    # the shell's Re-run over a perfectly readable result.
    assert get_status(session.workflow, WorkflowStep.VALIDATION) is StepStatus.DONE
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert get_status(session.workflow, WorkflowStep.VALIDATION) is StepStatus.DONE


def test_recheck_blocks_on_an_unverified_target_without_touching_the_report() -> None:
    # DSQL access is a short-lived IAM token, so a report that validated fine an hour
    # ago can face an expired target. The re-check must fail fast with its OWN error
    # (never "Validation failed") and leave the existing report intact.
    content, _runner, state, manager, _fake = _build_screen_for_recheck(
        target_verified=False
    )
    seeded = _failing_report_for_render()
    state.set_result(seeded)
    _recheck_closure(content)(["orders"])
    assert state.job_id is None  # no job submitted
    assert state.recheck_error is not None
    assert "Target connection is not verified" in state.recheck_error
    assert state.error is None  # NOT reported as a full-run failure
    assert state.result is seeded  # report untouched


def test_recheck_is_a_noop_without_a_report_or_tables() -> None:
    content, _runner, state, _manager, _fake = _build_screen_for_recheck()
    recheck = _recheck_closure(content)
    # No report to merge into.
    recheck(["orders"])
    assert state.job_id is None
    # A report but an empty request.
    state.set_result(_failing_report_for_render())
    recheck([])
    assert state.job_id is None


def test_recheck_reports_unknown_tables_instead_of_validating_everything() -> None:
    content, _runner, state, _manager, _fake = _build_screen_for_recheck()
    state.set_result(
        ValidationReport.build(
            mode=ValidationMode.ROW_COUNT,
            items=[
                TableValidationResult(
                    table="dropped_table",
                    source_row_count=1,
                    target_row_count=0,
                    row_count_match=False,
                    matched=False,
                )
            ],
        )
    )
    _recheck_closure(content)(["dropped_table"])
    # Not in the inventory any more -> a clear message, and crucially NO job that
    # would silently re-validate the whole scope instead.
    assert state.job_id is None
    assert state.recheck_error is not None
    assert "no longer in the source inventory" in state.recheck_error


def test_validation_sig_changes_when_a_recheck_merges() -> None:
    # A merge does not change the run's completed_at, so the persistence signature
    # must fold in the re-check time or a merged report would never be saved (the
    # reconnect would restore the PRE-re-check verdict).
    from dsql_migrator.ui.session_persistence import _validation_sig

    state = ValidationState()
    state.set_result(_failing_report_for_render())
    state.mark_run_finished()
    before = _validation_sig(state)
    state.merge_recheck_result(
        [
            TableValidationResult(
                table="orders",
                source_row_count=10,
                target_row_count=10,
                row_count_match=True,
                matched=True,
            )
        ]
    )
    assert _validation_sig(state) != before


def test_snapshot_roundtrip_preserves_recheck_marks() -> None:
    # The "these rows are newer" disclosure must survive a reconnect, or a merged
    # report would silently read as one uniform comparison.
    from dsql_migrator.core.session_state_store import SessionSnapshot
    from dsql_migrator.ui.session_persistence import apply_session_snapshot

    state = ValidationState()
    state.set_result(_failing_report_for_render())
    state.merge_recheck_result(
        [
            TableValidationResult(
                table="orders",
                source_row_count=10,
                target_row_count=10,
                row_count_match=True,
                matched=True,
            )
        ]
    )
    snapshot = SessionSnapshot(
        session_id="s",
        validation_report=state.result,
        validation_completed_at=state.completed_at,
        validation_rechecked_tables=list(state.rechecked_tables),
        validation_rechecked_at=state.rechecked_at,
    )
    # Survives serialization (the snapshot is persisted as JSON).
    revived = SessionSnapshot.model_validate_json(snapshot.model_dump_json())
    assert revived.validation_rechecked_tables == ["orders"]

    fresh = ValidationState()
    apply_session_snapshot(
        revived,
        _RestoreSession(),
        _RestoreEvalState(),
        _RestoreConvState(),
        _RestoreMigrationState(),
        validation_state=fresh,
    )
    assert fresh.rechecked_tables == ("orders",)
    assert fresh.rechecked_at == state.rechecked_at
    assert fresh.result is not None and fresh.result.items[0].matched is True


class _RestoreSession:
    """Minimal session double for the snapshot-restore path."""

    def __init__(self):
        from dsql_migrator.core.models import WorkflowState

        self.workflow = WorkflowState()
        self.ai_assist = None

    def set_workflow(self, workflow):
        self.workflow = workflow

    def set_active_view(self, _view):
        pass

    def set_migration_type(self, _t):
        pass


class _RestoreEvalState:
    result = None

    def set_result(self, _r):
        pass


class _RestoreConvState:
    generated_node_ids = None
    ticked_node_ids = None
    edited_target_ddls: dict = {}


class _RestoreMigrationState:
    """Migration-state double accepting the restore path's setters."""

    def __init__(self):
        from dsql_migrator.core.models import TableSelection as _TS
        from dsql_migrator.ui.data_migration import MigrationType

        self.job_id = None
        self.selection = _TS()
        self.selection_touched = False
        self.active_substep = None
        self.migration_type = MigrationType.FULL_LOAD_ONLY

    def bind_session(self, _s):
        pass

    def set_cdc_start_position(self, **_k):
        pass

    def set_cdc_start_mode(self, _m):
        pass

    def set_lob_exclusion(self, *_a):
        pass


def test_apply_column_exclusions_drops_excluded_but_keeps_pk() -> None:
    # Migration-excluded columns (CDC oversized-LOB exclusion) must be dropped from
    # the checksum's column set -- they're not on the target, so comparing them is a
    # false failure. A PK is never dropped (it anchors each row) even if listed.
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.validation import _apply_column_exclusions

    t = TableDef(
        name="products",
        columns=[
            ColumnDef(name="id", mysql_type="int"),
            ColumnDef(name="tags", mysql_type="json"),
            ColumnDef(name="notes", mysql_type="longtext"),
        ],
        primary_key=["id"],
    )
    (out,) = _apply_column_exclusions([t], {"products": {"notes"}})
    assert [c.name for c in out.columns] == ["id", "tags"]  # 'notes' excluded

    # No exclusions -> the SAME objects pass through untouched (no needless copies).
    assert _apply_column_exclusions([t], {}) == [t]
    assert _apply_column_exclusions([t], {"other": {"x"}})[0] is t

    # A PK listed for exclusion is still kept.
    (out2,) = _apply_column_exclusions([t], {"products": {"id", "notes"}})
    assert "id" in [c.name for c in out2.columns]
    assert "notes" not in [c.name for c in out2.columns]


def test_the_validator_factory_hands_over_the_operators_excluded_columns(
    monkeypatch,
) -> None:
    """The PRODUCTION factory must pass the exclusions, or every LOB run false-alarms.

    ``_apply_column_exclusions`` above strips these columns from each ``TableDef``
    before the comparison, so the validator's stale-inventory gate would otherwise see a
    deliberately omitted column as one the Step-1 inventory never knew about and grade an
    otherwise-clean table UNVERIFIED -- a false MISMATCH on every migration that used the
    oversized-LOB exclusion. The gate takes them on ``Validator.__init__``, so this
    factory is the ONLY place that wires them up: measured, deleting the keyword here
    failed no test in the suite, which is why this one exists.
    """
    from dsql_migrator.ui import validation as uiv

    captured: dict = {}

    class _Recorder:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(uiv, "Validator", _Recorder)
    inputs = ValidationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=SecretValue("pw"),
        target_config=TargetConnectionConfig(
            cluster_endpoint="cluster.dsql.example", region="us-east-1"
        ),
        inventory=_inventory(),
        excluded_columns={"app.products": {"notes"}},
    )

    uiv._default_validator_factory(inputs)

    assert captured["migration_excluded_columns"] == {"app.products": {"notes"}}


# ---------------------------------------------------------------------------
# Cancel copy: the stop is cooperative, so the running panel must say WHAT it is
# waiting on instead of implying an immediate halt.
# ---------------------------------------------------------------------------


class _Tip:
    """A stand-in for NiceGUI's tooltip element: records every text it is given."""

    def __init__(self, owner, text="") -> None:
        self._owner = owner
        self.is_deleted = False
        self.text = ""
        if text:
            self.set_text(text)

    def set_text(self, text="", *_a, **_k):
        self.text = str(text)
        self._owner.tooltips.append(str(text))
        return self

    def classes(self, *_a, **_k):
        return self

    def props(self, *_a, **_k):
        return self


class _CopyUi:
    """A minimal NiceGUI stand-in that records every emitted string.

    ``_render_in_progress`` only needs row/column/label/button/spinner/
    linear_progress; ``render_notice`` adds icon/badge. Buttons record their
    tooltips separately so a test can assert the disabled-state explanation.
    """

    def __init__(self) -> None:
        self.texts: list[str] = []
        self.tooltips: list[str] = []
        self.icons: list[str] = []

    class _El:
        def __init__(self, owner) -> None:
            self._owner = owner
            self.text = ""
            self.enabled = True
            self.visible = True
            self.value = None
            self.is_deleted = False

        def classes(self, *_a, **_k):
            return self

        def props(self, *_a, **_k):
            return self

        def tooltip(self, text="", *_a, **_k):
            # NiceGUI's Element.tooltip() creates the Tooltip and returns ``self`` (the
            # OWNING element) for chaining -- it does NOT hand back the tooltip. This
            # double used to return a _Tip, which made ``x = btn.tooltip("")`` followed by
            # ``x.set_text(...)`` look like it retargeted the tooltip when in the real UI
            # it rewrites the BUTTON'S LABEL. That fiction hid a visible bug (the whole
            # tooltip sentence rendered as the button caption). Mirroring the real return
            # value means such a call now shows up as a label change, where it is caught.
            if text:
                self._owner.tooltips.append(str(text))
            return self

        def set_text(self, text="", *_a, **_k):
            self.text = str(text)
            self._owner.texts.append(str(text))
            return self

        def set_value(self, value=None, *_a, **_k):
            self.value = value
            return self

        def set_visibility(self, visible=True, *_a, **_k):
            self.visible = bool(visible)
            return self

        def set_enabled(self, value=True, *_a, **_k):
            self.enabled = bool(value)
            return self

        def disable(self, *_a, **_k):
            self.enabled = False
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_e):
            return False

    def tooltip(self, text="", *_a, **_k):
        # ui.tooltip() (the standalone factory) DOES return the tooltip element, which is
        # the supported way to get a handle whose text can be swapped later. Distinct from
        # Element.tooltip() above, which returns the owning element.
        return _Tip(self, text)

    def _record(self, text):
        if text:
            self.texts.append(str(text))
        return self._El(self)

    def label(self, text="", *_a, **_k):
        return self._record(text)

    def badge(self, text="", *_a, **_k):
        return self._record(text)

    def button(self, text="", *_a, **_k):
        return self._record(text)

    def row(self, *_a, **_k):
        return self._El(self)

    def column(self, *_a, **_k):
        return self._El(self)

    def card(self, *_a, **_k):
        # A titled _section() opens `ui.card()` as a context manager; _El already
        # supports __enter__/__exit__, so a section's header + body land in self.texts.
        return self._El(self)

    def space(self, *_a, **_k):
        # section_header() emits a spacer between title and badge.
        return self._El(self)

    def spinner(self, *_a, **_k):
        return self._El(self)

    def icon(self, name="", *_a, **_k):
        if name:
            self.icons.append(str(name))
        return self._El(self)

    def linear_progress(self, *_a, **_k):
        return self._El(self)

    def timer(self, *_a, **_k):
        return self._El(self)

    def body(self) -> str:
        return "\n".join(self.texts)

    def tooltip_body(self) -> str:
        return "\n".join(self.tooltips)


class _PanelUi(_CopyUi):
    """Records the panel's live elements so a test can read their FINAL state.

    The panel is built once with placeholder copy and then updated in place, so the
    plain text recorder accumulates both the placeholder and the update. What matters
    is what the user ends up seeing, i.e. each element's last value.
    """

    def __init__(self) -> None:
        super().__init__()
        self.labels: list = []
        self.buttons: list = []
        self.bars: list = []

    def label(self, text="", *_a, **_k):
        element = super().label(text)
        if not isinstance(element, _Tip):
            self.labels.append(element)
        return element

    def button(self, text="", *_a, **_k):
        element = super().button(text)
        self.buttons.append(element)
        return element

    def linear_progress(self, *_a, **_k):
        element = self._El(self)
        self.bars.append(element)
        return element

    def final_text(self) -> str:
        """Every element's CURRENT text (what is actually on screen)."""
        return "\n".join(e.text for e in self.labels if getattr(e, "text", ""))


def _render_running(*, cancel_requested: bool):
    from dsql_migrator.ui.validation import ValidationState, _render_in_progress

    state = ValidationState()
    state.set_progress("orders", 2, 7)
    state.cancel_requested = cancel_requested

    ui = _PanelUi()
    _render_in_progress(ui, JobManager(), object(), state, lambda: None)
    return ui


def test_running_panel_before_cancel_reassures_it_can_be_left_alone() -> None:
    ui = _render_running(cancel_requested=False)
    body = ui.body()
    assert "Cancel validation" in body
    assert "safe to leave running" in body
    # The pre-cancel tooltip sets the expectation BEFORE the click: already-running
    # tables finish, so the stop is not instant.
    assert "already running finish first" in ui.tooltip_body()


def test_stopping_panel_says_what_the_cancel_is_waiting_for() -> None:
    """A bare "Stopping…" read as a cancel that had been ignored.

    The stop is cooperative and only polled before each table and every few thousand
    merged rows, so a COUNT(*)/checksum already running on a large table finishes
    first -- minutes, with concurrent tables doing the same. The copy has to say that,
    or the user retries or assumes the button is broken.
    """
    ui = _render_running(cancel_requested=True)
    body = ui.final_text()  # what is on screen after the in-place update

    # The label names what is being awaited, not just that it is stopping.
    assert "waiting for the in-flight table comparisons to finish" in body
    # The pre-cancel reassurance must be GONE -- it now describes the wind-down.
    assert "safe to leave running" not in body
    assert "Cancelling" in body
    # And it explains the delay: an in-flight query cannot be interrupted.
    assert "cannot be interrupted" in body
    # Read-only is still stated, so a slow cancel never reads as risky.
    assert "reads both engines" in body


def test_stopping_tooltip_explains_the_delay_and_that_nothing_is_written() -> None:
    tooltips = _render_running(cancel_requested=True).tooltip_body()
    assert "Cancel already requested" in tooltips
    # Names the two prompt cases and the one slow case, so the wait is predictable.
    assert "not yet started are skipped" in tooltips
    assert "no interruption point" in tooltips
    assert "read-only" in tooltips


def test_stopping_state_hides_the_progress_bar() -> None:
    # The determinate bar tracks tables COMPLETING; during a wind-down it would keep
    # advancing and contradict "Cancelling". It is created once (so the poll never has
    # to rebuild this region) and hidden instead.
    for cancel_requested, expect_visible in ((False, True), (True, False)):
        ui = _render_running(cancel_requested=cancel_requested)
        assert len(ui.bars) == 1, "one bar, created once -- not per poll tick"
        assert ui.bars[0].visible is expect_visible, cancel_requested


def test_cancel_button_keeps_its_name_while_stopping() -> None:
    # The button used to relabel itself "Stopping…", which duplicated the adjacent
    # status label and left nothing naming the requested action. It stays "Cancel
    # validation" (disabled) -- the same shape as Full Load's "Stop Full Load".
    body = _render_running(cancel_requested=True).body()
    assert "Cancel validation" in body
    assert body.count("Stopping…") == 1  # the status label only, not the button


def test_object_picker_shortcuts_match_the_other_screens_convention() -> None:
    """The bulk include/exclude shortcuts must look like every other object picker.

    Schema Conversion and Data Migration both render their "Select all"/"Unselect all"
    with the same props -- primary + done_all for the affirmative action, grey-7 +
    remove_done for the clearing one. Validation's equivalents carried only
    "flat dense no-caps size=sm", so beside those screens they lost both the color and
    the icon. Asserted against the OTHER screens' source, so changing the convention in
    one place cannot silently leave Validation behind.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion, validation
    # Data Migration's picker renders its shortcuts in _selection_ui (_render_table_selection).
    from dsql_migrator.ui.data_migration import _selection_ui

    affirmative = "flat dense no-caps size=sm color=primary icon=done_all"
    clearing = "flat dense no-caps size=sm color=grey-7 icon=remove_done"

    # The convention is what the other two screens actually use.
    for module in (schema_conversion, _selection_ui):
        src = inspect.getsource(module)
        assert affirmative in src, module.__name__
        assert clearing in src, module.__name__

    # Validation now follows it.
    validation_src = inspect.getsource(validation)
    assert affirmative in validation_src
    assert clearing in validation_src


def test_object_picker_shortcuts_are_disabled_while_a_run_is_in_flight() -> None:
    # Restyling must not change the gating: both shortcuts stay locked during a run,
    # and each is only enabled when it would actually do something.
    from dsql_migrator.core.models import StepStatus
    from dsql_migrator.ui.validation import ValidationState, _render_object_filter

    class _Btn(_CopyUi._El):
        def __init__(self, owner, label) -> None:
            super().__init__(owner)
            self.label = label
            self.enabled = True

        def set_enabled(self, value, *_a, **_k):
            self.enabled = bool(value)
            return self

    class _Ui(_CopyUi):
        def __init__(self) -> None:
            super().__init__()
            self.buttons: list = []

        def button(self, text="", *_a, **_k):
            self.texts.append(str(text))
            element = _Btn(self, str(text))
            self.buttons.append(element)
            return element

        def separator(self, *_a, **_k):
            return self._El(self)

        def space(self, *_a, **_k):
            return self._El(self)

        def element(self, *_a, **_k):
            return self._El(self)

    def _render(*, status, excluded):
        state = ValidationState()
        state.table_exclude = set(excluded)
        ui = _Ui()
        _render_object_filter(ui, ["app.a", "app.b"], state, status, lambda: None)
        return {b.label: b.enabled for b in ui.buttons if "all" in b.label}

    running = _render(status=StepStatus.IN_PROGRESS, excluded=["app.a"])
    assert running["Include all"] is False and running["Exclude all"] is False

    idle = _render(status=StepStatus.NOT_STARTED, excluded=["app.a"])
    assert idle["Include all"] is True  # something to re-include
    assert idle["Exclude all"] is True  # something still included

    nothing_excluded = _render(status=StepStatus.NOT_STARTED, excluded=[])
    assert nothing_excluded["Include all"] is False  # already all included


# ---------------------------------------------------------------------------
# drift_verdict -- drift only threatens a cut-over when NO CDC is carrying the
# post-snapshot writes, so the notice must be read through the migration type.
# ---------------------------------------------------------------------------


def _drifted_display(
    *, drifted=True, determinable=True, available=True, basis="gtid"
):
    from dsql_migrator.ui.validation import DriftDisplay

    return DriftDisplay(
        available=available,
        determinable=determinable,
        drifted=drifted,
        watermark_gtid="uuid:1-5",
        current_gtid="uuid:1-9" if drifted else "uuid:1-5",
        detail="detail",
        summary="summary",
        basis=basis if determinable else "",
        watermark_binlog="mysql-bin.000004:1120",
        current_binlog="mysql-bin.000004:8450" if drifted else "mysql-bin.000004:1120",
    )


def test_drift_with_cdc_is_info_not_a_warning() -> None:
    """An advancing source under live CDC is the NORMAL state, so it must stay calm.

    The section used to state the bare fact regardless of migration type, so a healthy
    CDC run was told its source "has advanced since the snapshot" -- which reads as a
    problem. Per the design system's severity calibration an expected state is info.
    """
    from dsql_migrator.ui.validation import drift_verdict

    tone, header, body = drift_verdict(_drifted_display(), cdc=CdcShown.STREAMING)
    assert tone == "info"
    assert "expected with CDC" in header
    # Says why it is fine. What to do before the final check is in the note at the top of
    # the page, once.
    assert "replicating" in body
    assert "CDC drain" not in body
    _tone, _header, note = cdc_state_note(None, CdcShown.STREAMING)
    assert "For a final cut-over check, stop source writes (let CDC drain)" in note


def test_drift_without_cdc_warns_that_those_rows_are_not_on_the_target() -> None:
    # Full-Load-only: nothing is carrying post-snapshot writes across, so cutting over
    # now would lose them. Real but non-blocking -> warning, not error.
    from dsql_migrator.ui.validation import drift_verdict

    tone, header, body = drift_verdict(_drifted_display(), cdc=None)
    assert tone == "warning"
    assert "not replicated" in header
    assert "NOT on the target" in body
    assert "lose them" in body


def test_no_drift_is_success_regardless_of_cdc() -> None:
    from dsql_migrator.ui.validation import drift_verdict

    for cdc in (*CdcShown, None):
        tone, header, _body = drift_verdict(_drifted_display(drifted=False), cdc=cdc)
        assert tone == "success", cdc
        assert "No source changes" in header


def test_undeterminable_drift_is_info_and_says_what_to_do() -> None:
    # No GTID -> the tool cannot judge. Alarming here would be wrong (nothing is known
    # to be broken), but it must still name the definitive check.
    from dsql_migrator.ui.validation import drift_verdict

    tone, header, body = drift_verdict(
        _drifted_display(determinable=False), cdc=None
    )
    assert tone == "info"
    assert "Could not tell whether the source changed" == header
    assert "Freeze source writes and re-validate" in body


def test_no_watermark_is_described_as_a_live_comparison_not_a_missing_gtid() -> None:
    """No watermark and no GTID are different causes and must not share one message.

    Without a watermark there is no consistency point to have drifted FROM -- the run
    compared against the live source. Blaming a missing GTID would misdescribe it.
    """
    from dsql_migrator.ui.validation import drift_verdict

    tone, header, body = drift_verdict(
        _drifted_display(available=False, determinable=False), cdc=None
    )
    assert tone == "info"
    assert "live source" in header
    assert "no export watermark" in body
    assert "GTID" not in body  # the cause is the watermark, not the GTID


def test_drift_section_keeps_the_gtids_available_but_collapsed() -> None:
    """The GTID pair is diagnostic, not the primary content.

    Its values cannot be read as "how far behind" (a GTID is not a distance) and every
    actionable conclusion is in the notice -- but it must remain reachable for an audit
    trail, so it is collapsed rather than removed.
    """
    from dsql_migrator.ui.validation import _render_drift

    expansions: list[str] = []
    tables: list[list] = []

    class _Ui(_CopyUi):
        def expansion(self, text="", *_a, **_k):
            expansions.append(str(text))
            return self._El(self)

        def table(self, *_a, columns=None, rows=None, **_k):
            tables.append(rows or [])
            return self._El(self)

    ui = _Ui()
    _render_drift(ui, _drifted_display(), cdc=CdcShown.STREAMING)

    # The verdict is rendered as a notice (its header text lands in the recorder).
    assert any("expected with CDC" in t for t in ui.texts)
    # The coordinates live behind one collapsed section, and are still present.
    assert any("replication coordinates" in t for t in expansions)
    fields = {row["field"] for row in tables[0]}
    assert {"Compared using", "At snapshot", "Now"} <= fields


def test_the_migration_type_says_whether_cdc_is_part_of_it() -> None:
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.validation import _cdc_in_use

    class _Session:
        def __init__(self, migration_type) -> None:
            self.migration_type = migration_type

    assert _cdc_in_use(_Session(MigrationType.CDC_ONLY)) is True
    assert _cdc_in_use(_Session(MigrationType.FULL_LOAD_AND_CDC)) is True
    assert _cdc_in_use(_Session(MigrationType.FULL_LOAD_ONLY)) is False
    assert _cdc_in_use(object()) is False  # unresolvable -> the safer Full-Load path


@pytest.mark.parametrize("cdc", [c for c in CdcShown if c is not CdcShown.STREAMING])
def test_drift_is_not_called_replicated_while_cdc_does_not_stream(cdc) -> None:
    from dsql_migrator.ui.validation import drift_verdict

    tone, header, body = drift_verdict(_drifted_display(), cdc=cdc)
    assert "is replicating them" not in body and "expected" not in header
    if cdc is CdcShown.UNREAD:  # nothing read says that they arrive, or that they do not
        assert tone == "info" and "is not known" in body and "NOT on the target" not in body
        return
    assert "not replicated now" in header and "NOT on the target" in body
    # A start that is on its way needs nothing from the operator.
    starting = cdc in (CdcShown.STARTS_BY_ITSELF, CdcShown.STARTING)
    assert tone == ("info" if starting else "warning")


def test_drift_panel_works_on_a_source_without_gtid() -> None:
    """The RDS MySQL 8.0 path must produce a real verdict, not "unavailable".

    GTID cannot be enabled on RDS MySQL 8.0, so before the binlog fallback this panel
    showed two "unavailable" rows and "could not be determined" on EVERY run -- the
    section could never answer its own question on the tool's primary source.
    """
    from dsql_migrator.core.models import DriftReport
    from dsql_migrator.ui.validation import drift_verdict, format_drift

    drift = DriftReport(
        watermark_gtid=None,
        current_gtid=None,
        drifted=True,
        detail=(
            "Source advanced since the snapshot (binlog position moved from "
            "mysql-bin.000004:1120 to mysql-bin.000004:8450)."
        ),
        basis="binlog",
        watermark_binlog="mysql-bin.000004:1120",
        current_binlog="mysql-bin.000004:8450",
    )
    display = format_drift(_report(drift=drift))

    # Determinable DESPITE having no GTID -- that is the whole point of the fallback.
    assert display.determinable is True
    assert display.basis == "binlog"
    assert display.drifted is True
    # The summary names the evidence actually used, not a GTID it never had.
    assert "binlog position moved" in display.summary
    assert "GTID" not in display.summary

    # And the verdict still reads through the CDC lens.
    assert drift_verdict(display, cdc=CdcShown.STREAMING)[0] == "info"
    assert drift_verdict(display, cdc=None)[0] == "warning"


def test_drift_detail_leads_with_the_coordinate_that_was_compared() -> None:
    # Listing GTIDs first when the verdict came from binlog positions put two
    # "unavailable" rows at the top and buried the evidence that was actually used.
    from dsql_migrator.ui.validation import _render_drift

    tables: list[list] = []

    class _Ui(_CopyUi):
        def expansion(self, text="", *_a, **_k):
            return self._El(self)

        def table(self, *_a, columns=None, rows=None, **_k):
            tables.append(rows or [])
            return self._El(self)

    _render_drift(
        _Ui(), _drifted_display(basis="binlog"), cdc=None
    )
    rows = tables[0]
    assert rows[0]["field"] == "Compared using"
    assert "Binlog position" in rows[0]["value"]
    assert "GTID not enabled" in rows[0]["value"]  # says WHY, so it reads as normal
    assert rows[1]["value"] == "mysql-bin.000004:1120"  # at snapshot
    assert rows[2]["value"] == "mysql-bin.000004:8450"  # now


def test_drift_section_header_avoids_replication_jargon() -> None:
    """"Drift since snapshot" was jargon on both words.

    "Drift" is a replication term and "snapshot" is the tool's internal name for the
    watermark, so the old title did not say what the section answers.
    """
    import inspect

    from dsql_migrator.ui import validation

    src = inspect.getsource(validation._render_result)
    assert 'title="Source changes since the comparison"' in src
    assert 'title="Drift since snapshot"' not in src


def test_poll_updates_the_panel_in_place_so_a_hovered_tooltip_survives() -> None:
    """A poll tick must NOT recreate the Cancel button, or its tooltip flickers.

    A q-tooltip is a CHILD of its anchor, so re-rendering the panel destroys the element
    the pointer is over and Quasar closes the tooltip; it only reopens on a fresh hover.
    At the 0.5s validation poll that made the tooltip unreadable. The tick therefore
    updates the existing elements (set_text / set_enabled / set_value) and re-arms its
    own timer instead of calling refresh().
    """
    from dsql_migrator.ui.validation import ValidationState, _render_in_progress

    timers: list = []
    refreshes = {"n": 0}

    class _Ui(_PanelUi):
        def timer(self, interval, callback=None, *_a, **_k):
            timers.append((interval, callback))
            return self._El(self)

    class _RunningJobs:
        """A job manager whose job stays RUNNING, so the poll takes the live path."""

        status = "RUNNING"

        def get_status(self, _job_id):
            return type("_Job", (), {"status": self.status})()

        def is_cancel_requested(self, _job_id):
            return False

    state = ValidationState()
    state.job_id = "job-1"
    state.set_progress("orders", 2, 7)

    ui = _Ui()
    _render_in_progress(
        ui,
        _RunningJobs(),
        object(),
        state,
        lambda: refreshes.__setitem__("n", refreshes["n"] + 1),
    )

    buttons_after_build = list(ui.buttons)
    labels_after_build = list(ui.labels)
    assert timers, "the running panel must arm a poll timer"

    # Fire the poll a few times, as the running job would.
    for _ in range(3):
        interval, callback = timers[-1]
        callback()

    # No element was recreated -> a hovered tooltip is never destroyed.
    assert ui.buttons == buttons_after_build
    assert ui.labels == labels_after_build
    # ...and the panel was NOT re-rendered wholesale.
    assert refreshes["n"] == 0
    # The poll keeps itself alive by re-arming.
    assert len(timers) >= 4


def test_cancel_tooltip_text_is_swapped_not_recreated() -> None:
    # One tooltip element whose text changes, rather than a new tooltip per state: a new
    # element would again mean the hovered one is gone.
    #
    # The handle must come from ui.tooltip() (the standalone factory, which returns the
    # TOOLTIP), not from button.tooltip() (which returns the BUTTON). Tracking the factory
    # is what keeps this test honest: hooking button.tooltip would pass even if the code
    # went back to swapping the button's own label.
    from dsql_migrator.ui.validation import ValidationState, _render_in_progress

    tips: list = []

    class _Ui(_PanelUi):
        def tooltip(self, text="", *_a, **_k):
            tip = super().tooltip(text)
            tips.append(tip)
            return tip

    state = ValidationState()
    state.set_progress("orders", 2, 7)
    ui = _Ui()
    _render_in_progress(ui, JobManager(), object(), state, lambda: None)

    # Exactly one tooltip element for the Cancel button.
    assert len(tips) == 1
    # And it ends up holding the running-state wording.
    assert "Tables not yet started are skipped" in tips[0].text
    # THE regression: that wording must live in the tooltip ONLY -- never become the
    # button's caption. (It did: the whole sentence rendered as the button label and blew
    # the row out to the full panel width.) The button's own text -- its creation label
    # plus any later set_text -- is recorded in `texts`, so the tooltip copy must be absent
    # from every one of them.
    assert "Cancel validation" in ui.texts
    for rendered in ui.texts:
        assert "Tables not yet started are skipped" not in rendered, rendered
        assert "Cancel already requested" not in rendered, rendered


# ---------------------------------------------------------------------------
# Attributing a target deficit to rows the migration permanently dropped
# ---------------------------------------------------------------------------


def _quarantine_item(*, source: int, target: int, dropped: int):
    from dsql_migrator.core.models import TableValidationResult

    return TableValidationResult(
        table="ecommerce.product_media",
        source_row_count=source,
        target_row_count=target,
        row_count_match=(source == target),
        matched=(source == target),
        rows_quarantined=dropped,
    )


def test_deficit_matching_the_dropped_rows_is_reported_as_explained() -> None:
    """The operator must be told a shortfall is the known quarantine, not new loss.

    Validation had no knowledge of quarantine at all, so a table that dropped a row
    simply read as MISMATCH / "investigate" -- and the manual instructed the operator to
    "cross-check the deficit against the Full Load error log / CDC DLQ" by hand,
    information the tool already had. Worst case that trains people to wave off
    mismatches, which is what Validation exists to catch.
    """
    from dsql_migrator.ui.validation import _failure_reasons

    item = _quarantine_item(source=15, target=14, dropped=1)

    assert item.deficit == 1
    assert item.deficit_explained_by_quarantine is True
    reasons = " ".join(_failure_reasons(item))
    assert "Fully explained" in reasons
    assert "permanently dropped" in reasons
    assert "not new data loss" in reasons
    # Still reports the raw counts -- the attribution adds context, never hides it.
    assert "source 15, target 14" in reasons


def test_a_deficit_larger_than_the_drop_is_only_partly_explained() -> None:
    # The critical guard: 4 rows short with 1 dropped leaves 3 unaccounted for. Calling
    # that "expected" would let real loss through the one check meant to catch it.
    from dsql_migrator.ui.validation import _failure_reasons

    item = _quarantine_item(source=15, target=11, dropped=1)

    assert item.deficit_explained_by_quarantine is False
    reasons = " ".join(_failure_reasons(item))
    assert "Partly explained" in reasons
    assert "3 more are missing" in reasons
    assert "NOT accounted for" in reasons
    assert "Fully explained" not in reasons


def test_a_deficit_with_no_known_drop_stays_unexplained() -> None:
    from dsql_migrator.ui.validation import _failure_reasons

    item = _quarantine_item(source=15, target=14, dropped=0)

    assert item.deficit_explained_by_quarantine is False
    reasons = " ".join(_failure_reasons(item))
    assert "explained" not in reasons.lower()


def test_quarantine_never_flips_a_table_to_matched() -> None:
    # The rows really are absent from the target, so the verdict must keep failing --
    # the attribution explains WHY, it does not excuse it. (A future change that made
    # this "expected" gap pass would silently unlock cut-over on missing data.)
    item = _quarantine_item(source=15, target=14, dropped=1)

    assert item.matched is False
    assert item.row_count_match is False


def test_count_match_despite_a_drop_is_not_claimed_as_explained() -> None:
    # Source drift can offset a drop so the counts happen to agree. There is no deficit
    # to attribute, so nothing may claim the gap is "expected" -- that would be false
    # reassurance about a table whose rows are provably not identical.
    item = _quarantine_item(source=15, target=15, dropped=1)

    assert item.deficit == 0
    assert item.deficit_explained_by_quarantine is False


def test_quarantine_counts_are_attached_to_a_finished_report() -> None:
    """The validator's seam: counts come from the job, not from comparing databases."""
    from dsql_migrator.core.models import ValidationMode, ValidationReport
    from dsql_migrator.core.validator import _with_quarantine_counts

    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[
            _quarantine_item(source=15, target=14, dropped=0),
            TableValidationResult(
                table="ecommerce.orders", source_row_count=500, target_row_count=500,
                row_count_match=True, matched=True,
            ),
        ],
    )

    updated = _with_quarantine_counts(report, {"ecommerce.product_media": 1})
    by_table = {i.table: i for i in updated.items}

    assert by_table["ecommerce.product_media"].rows_quarantined == 1
    assert by_table["ecommerce.product_media"].deficit_explained_by_quarantine is True
    # A table with no drop is untouched.
    assert by_table["ecommerce.orders"].rows_quarantined == 0
    # No counts to attach -> the report is returned as-is.
    assert _with_quarantine_counts(report, {}) is report
    assert _with_quarantine_counts(report, None) is report


def test_quarantined_rows_by_table_reads_the_job_chunks() -> None:
    # The engine records the drop on the chunk; this is what carries it to Validation.
    # Empty for an absent job (a reconnect -- the counts are not persisted), so the
    # deficit is reported unexplained rather than assumed away.
    from dsql_migrator.core.models import ChunkState, MigrationJob
    from dsql_migrator.ui.data_migration import quarantined_rows_by_table

    job = MigrationJob(job_id="j1")
    job.chunks = [
        ChunkState(chunk_id="ecommerce.product_media", status="DONE", rows_loaded=12,
                   rows_quarantined=1, attempts=1),
        ChunkState(chunk_id="ecommerce.orders", status="DONE", rows_loaded=500,
                   attempts=1),
    ]

    assert quarantined_rows_by_table(job) == {"ecommerce.product_media": 1}
    assert quarantined_rows_by_table(None) == {}


# ---------------------------------------------------------------------------
# Quarantined rows must not read as an unexplained validation failure
# ---------------------------------------------------------------------------


def _quarantine_report(*, dropped: int, missing: int, source=15, target=12):
    from dsql_migrator.core.models import (
        ReconcileResult,
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )

    def _table(name, src, tgt, q=0, miss=0):
        return TableValidationResult(
            table=name,
            source_row_count=src,
            target_row_count=tgt,
            row_count_match=(src == tgt),
            checksum_match=(src == tgt),
            matched=(src == tgt),
            rows_quarantined=q,
            reconcile=ReconcileResult(
                pk_column="id",
                source_count=src,
                target_count=tgt,
                missing_on_target=miss,
                extra_on_target=0,
                consistent=(miss == 0),
            ),
        )

    items = [_table(f"ecommerce.ok{i}", 100, 100) for i in range(7)]
    items.append(
        _table("ecommerce.product_media", source, target, q=dropped, miss=missing)
    )
    return ValidationReport(
        items=items, mode=ValidationMode.CHECKSUM, snapshot_timestamp=None
    )


def _drift_na():
    from dsql_migrator.ui.validation import DriftDisplay

    return DriftDisplay(
        available=False,
        determinable=False,
        drifted=False,
        summary="No watermark available.",
        watermark_gtid=None,
        current_gtid=None,
        detail="",
    )


def test_summary_separates_quarantine_explained_tables_from_real_mismatches() -> None:
    """The summary must know which differences are already accounted for.

    ``deficit_explained_by_quarantine`` existed on the per-table model but nothing
    aggregated it, so the readiness panel counted rows the migration had already reported
    dropping as unexplained mismatches -- directly contradicting the per-table entry
    beside them ("expected, not new data loss").
    """
    from dsql_migrator.ui.validation import summarize_validation

    explained = summarize_validation(_quarantine_report(dropped=3, missing=3))
    assert explained.mismatched_tables == 1
    assert explained.quarantine_explained_tables == ("ecommerce.product_media",)
    assert explained.quarantine_explained_rows == 3
    assert explained.unexplained_mismatched_tables == 0
    # Rows ARE absent from the target, so this is never "ready".
    assert explained.ready_for_cutover is False

    # Dropped 1 but 3 short -> 2 rows unaccounted for. That must stay unexplained: it is
    # exactly how a real loss would hide behind a known one.
    partial = summarize_validation(_quarantine_report(dropped=1, missing=3))
    assert partial.quarantine_explained_tables == ()
    assert partial.unexplained_mismatched_tables == 1


def test_readiness_checks_name_the_cause_and_soften_only_when_fully_explained() -> None:
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        summarize_validation,
    )

    ui = _CopyUi()
    _render_readiness_checks(
        ui, summarize_validation(_quarantine_report(dropped=3, missing=3)), _drift_na()
    )
    body = ui.body()
    # Fully explained: the cause is stated ONCE, in the lead-in -- the per-check tails
    # are suppressed (change E) so the one fact is not repeated three times in the card.
    assert "Same conclusion as the verdict above" in body
    assert body.count("already reported, not new data loss") == 0
    assert "dropped during the migration" not in body  # only the lead-in phrasing remains
    # Softened to a heads-up -- but NOT passed: rows really are missing on the target.
    assert "Heads-up" in body
    assert "Failed" not in body

    # A partially-explained shortfall keeps the hard failure -- and shows NO "same
    # conclusion" lead-in, because something IS still unexplained.
    partial = _CopyUi()
    _render_readiness_checks(
        partial,
        summarize_validation(_quarantine_report(dropped=1, missing=3)),
        _drift_na(),
    )
    partial_body = partial.body()
    assert "Failed" in partial_body
    assert "already reported, not new data loss" not in partial_body
    assert "Same conclusion as the verdict above" not in partial_body


def test_one_explained_table_does_not_soften_a_run_with_a_real_mismatch() -> None:
    """The mixed case: one table explained, ANOTHER genuinely wrong.

    Softening on "any explained table exists" would hide a real failure behind a known
    one -- the single most costly mistake this whole attribution could make. The checks
    must stay red, while still crediting the part that is accounted for so the reviewer
    knows which table to investigate.
    """
    from dsql_migrator.core.models import (
        ReconcileResult,
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        _render_verdict,
        summarize_validation,
    )

    def _table(name, src, tgt, q=0, miss=0):
        return TableValidationResult(
            table=name,
            source_row_count=src,
            target_row_count=tgt,
            row_count_match=(src == tgt),
            checksum_match=(src == tgt),
            matched=(src == tgt),
            rows_quarantined=q,
            reconcile=ReconcileResult(
                pk_column="id",
                source_count=src,
                target_count=tgt,
                missing_on_target=miss,
                extra_on_target=0,
                consistent=(miss == 0),
            ),
        )

    report = ValidationReport(
        items=[
            _table("ecommerce.ok", 100, 100),
            # Fully explained by dropped rows.
            _table("ecommerce.product_media", 15, 12, q=3, miss=3),
            # NOT explained: nothing was dropped here, rows are simply absent.
            _table("ecommerce.orders", 500, 495, q=0, miss=5),
        ],
        mode=ValidationMode.CHECKSUM,
        snapshot_timestamp=None,
    )
    summary = summarize_validation(report)
    assert summary.quarantine_explained_tables == ("ecommerce.product_media",)
    assert summary.unexplained_mismatched_tables == 1

    checks = _CopyUi()
    _render_readiness_checks(checks, summary, _drift_na())
    checks_body = checks.body()
    assert "Failed" in checks_body, "a real mismatch must not be softened"
    # The explained part is still credited, so the reviewer looks at the right table.
    assert "ecommerce.product_media" in checks_body
    # But the "same conclusion as the verdict" lead-in must NOT appear: something IS
    # unexplained here, so the panel must not claim nothing is. (This is the case that
    # separates the fully_explained gate from a mere "any explained table" gate: one
    # table is exactly explained while another is a real loss.)
    assert "Same conclusion as the verdict above" not in checks_body
    # With no lead-in, the per-check explained-note tail MUST stay so the explained part
    # still carries its cause on the check itself (change E only drops the tail when the
    # lead-in already covers it, i.e. fully explained).
    assert "already reported, not new data loss" in checks_body

    verdict = _CopyUi()
    _render_verdict(verdict, summary, _drift_na())
    verdict_body = verdict.body()
    assert "Not ready for cut-over" in verdict_body
    assert "The missing rows are explained" not in verdict_body
    # It points out the known part rather than leaving all of it to be re-investigated.
    assert "already reported" in verdict_body


def test_readiness_match_label_is_mode_aware_and_discloses_uncompared_columns() -> None:
    # ROW_COUNT mode never reads non-PK column VALUES, so the headline must say
    # "Row counts match", not "Data identical" (which overstates it). CHECKSUM mode
    # value-compares, so it earns "Data identical" AND discloses the float/json
    # columns it cannot value-compare. Audit findings C5 / C1 / C2.
    from dsql_migrator.core.models import (
        ReconcileResult,
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import (
        _render_readiness_checks,
        summarize_validation,
    )

    def _report(mode):
        item = TableValidationResult(
            table="ecommerce.orders",
            source_row_count=100,
            target_row_count=100,
            row_count_match=True,
            checksum_match=(mode is ValidationMode.CHECKSUM),
            matched=True,
        )
        return ValidationReport(items=[item], mode=mode, snapshot_timestamp=None)

    row_count = _CopyUi()
    _render_readiness_checks(
        row_count, summarize_validation(_report(ValidationMode.ROW_COUNT)), _drift_na()
    )
    rc_body = row_count.body()
    assert "Row counts match" in rc_body
    assert "Data identical" not in rc_body
    # ROW_COUNT does not run the checksum, so it makes no float/json claim.
    assert "not value-compared" not in rc_body

    checksum = _CopyUi()
    _render_readiness_checks(
        checksum, summarize_validation(_report(ValidationMode.CHECKSUM)), _drift_na()
    )
    cs_body = checksum.body()
    assert "Data identical" in cs_body
    # Worded WITHOUT a type list: the omitted set is engine-dependent (a PostgreSQL source's
    # float columns ARE value-compared via to_jsonb, a MySQL source's are not), so naming
    # FLOAT/DOUBLE here would claim a PostgreSQL float column went unverified when it did not.
    assert (
        "Columns with no byte-identical cross-engine text form are not value-compared"
        in cs_body
    )
    assert "FLOAT/DOUBLE" not in cs_body


def test_verdict_says_what_is_outstanding_instead_of_review_the_failures() -> None:
    """"1 of 8 did not pass — review the failing checks" sent the reviewer hunting for a
    defect that was already found, reported, and accepted in the Full Load step."""
    from dsql_migrator.ui.validation import _render_verdict, summarize_validation

    ui = _CopyUi()
    _render_verdict(
        ui, summarize_validation(_quarantine_report(dropped=3, missing=3)), _drift_na()
    )
    body = ui.body()
    assert "Not ready for cut-over" not in body
    # The header must NOT call this "blocked": the tool classifies this exact state as
    # "acceptable" (cutover_release_state), so "blocked" -- a red-tier full-stop word --
    # contradicted the gate and out-shouted the actual red "Not ready" verdict.
    assert "blocked" not in body.lower()
    # It names the decision and matches the Cut over step's wording so the two screens
    # read as the same situation.
    assert "The missing rows are explained" in body
    # The rows only: a table with a dropped row never matches by checksum.
    assert "did not prove the values of the other rows" in body
    assert "3 rows the migration could not store" in body
    # Both real options are offered: close the gap, or accept it knowingly.
    assert "reload those tables" in body
    assert "accept the gap" in body
    # The body must not imply a plain reload fills the gap: these rows hit a permanent
    # limit, so it says reloading alone won't help and the source value must change
    # first (change B -- same root as the recovery-section fix).
    assert "reloading alone will not help" in body
    assert "reduce the offending source value" in body

    # Partially explained -> still the blunt hold, but it points out the known part so the
    # reviewer is not re-investigating it.
    partial = _CopyUi()
    _render_verdict(
        partial,
        summarize_validation(_quarantine_report(dropped=1, missing=3)),
        _drift_na(),
    )
    assert "Not ready for cut-over" in partial.body()


# ---------------------------------------------------------------------------
# Cut-over must be reachable when every difference is already explained
# ---------------------------------------------------------------------------


def _release_summary(*, is_match, explained=(), rows=0, mismatched=0, errored=0, extra=0):
    from dsql_migrator.ui.validation import ValidationSummary

    return ValidationSummary(
        total_tables=8,
        matched_tables=8 - mismatched,
        mismatched_tables=mismatched,
        orphan_count=0,
        is_match=is_match,
        mode="CHECKSUM",
        as_of="2026-08-01 02:55 UTC",
        reconcile_performed=True,
        reconciled_tables=8,
        inconsistent_tables=mismatched,
        missing_on_target=rows,
        extra_on_target=extra,
        errored_tables=errored,
        ready_for_cutover=is_match,
        quarantine_explained_tables=explained,
        quarantine_explained_rows=rows,
    )


def test_cutover_release_state_covers_every_situation() -> None:
    """The gate's copy promised cut-over when "every difference is explained", but the
    gate tested ``ready_for_cutover`` -- a bare match. No such path existed, so a run
    whose only finding was a permanently quarantined row could never reach cut-over. And
    reloading cannot fix it: the value is one DSQL is unable to store. The step was
    unreachable by design rather than by any operator decision.
    """
    from dsql_migrator.ui.validation import cutover_release_state

    # No result / clean match: unchanged behaviour.
    assert cutover_release_state(None) == "blocked"
    assert cutover_release_state(_release_summary(is_match=True)) == "clean"

    explained = _release_summary(
        is_match=False, explained=("ecommerce.product_media",), rows=3, mismatched=1
    )
    # Offer the acknowledgement instead of a dead end...
    assert cutover_release_state(explained) == "acceptable"
    # ...and release only once the operator has actually signed off.
    assert cutover_release_state(explained, gap_accepted=True) == "accepted"

    # A genuinely unexplained mismatch stays shut, accepted or not. Critically it must not
    # even be OFFERED a sign-off: "acceptable" here would invite the operator to wave
    # through a difference nobody has accounted for, which is the opposite of the point.
    unexplained = _release_summary(is_match=False, mismatched=1)
    assert cutover_release_state(unexplained) == "blocked"
    assert cutover_release_state(unexplained, gap_accepted=True) == "blocked"
    # Nothing quarantined at all -> there is no "known gap" to acknowledge.
    assert unexplained.quarantine_explained_tables == ()

    # THE leak this must not allow: an acceptance from an earlier run must not release a
    # later run that has a real mismatch beside the explained one.
    mixed = _release_summary(
        is_match=False, explained=("ecommerce.product_media",), rows=3, mismatched=2
    )
    assert cutover_release_state(mixed, gap_accepted=True) == "blocked"

    # An errored table means something could not be compared at all -- never acceptable.
    errored = _release_summary(
        is_match=False,
        explained=("ecommerce.product_media",),
        rows=3,
        mismatched=1,
        errored=1,
    )
    assert cutover_release_state(errored, gap_accepted=True) == "blocked"


def test_explained_gap_offers_a_sign_off_instead_of_a_dead_end() -> None:
    """Behavioural: the screen must offer the acknowledgement, and only unlock after it.

    Asserted through cutover_release_state + the gap-acceptance flag rather than the
    rendered tree, because the cut-over content builder closes over the NiceGUI module
    import; the release decision is the whole behaviour under test and is pure.
    """
    from dsql_migrator.ui.validation import ValidationState, cutover_release_state

    summary = _release_summary(
        is_match=False, explained=("ecommerce.product_media",), rows=3, mismatched=1
    )
    state = ValidationState()
    # Default: not accepted -> offer the sign-off (NOT a dead end, NOT auto-released).
    assert state.accept_explained_gap is False
    assert cutover_release_state(summary, gap_accepted=state.accept_explained_gap) == (
        "acceptable"
    )
    # The operator signs off -> released.
    state.accept_explained_gap = True
    assert cutover_release_state(summary, gap_accepted=state.accept_explained_gap) == (
        "accepted"
    )
    # ...but that same sign-off must not release a later run with a real mismatch.
    worse = _release_summary(
        is_match=False, explained=("ecommerce.product_media",), rows=3, mismatched=2
    )
    assert cutover_release_state(worse, gap_accepted=True) == "blocked"


def _inapplicable_summary(*, mode: str):
    """A ready (row-counts-match) summary where reconciliation was REQUESTED but ran on
    NO table (all composite/non-integer PK) -> ``reconcile_inapplicable_for_all``."""
    from dsql_migrator.ui.validation import ValidationSummary

    return ValidationSummary(
        total_tables=3,
        matched_tables=3,
        mismatched_tables=0,
        orphan_count=0,
        is_match=True,
        mode=mode,
        as_of="just now",
        reconcile_performed=False,
        reconciled_tables=0,
        inconsistent_tables=0,
        missing_on_target=0,
        extra_on_target=0,
        errored_tables=0,
        ready_for_cutover=True,
        reconcile_requested=True,
        reconcile_inapplicable_tables=("orders", "order_items"),
    )


def test_cutover_release_state_unverified_when_records_never_reconciled() -> None:
    # FIX 3: a ROW_COUNT run where reconciliation was REQUESTED but ran on NO table must
    # NOT release cut over as clean -- the records are unverified. CHECKSUM stays clean
    # (it value-compares every row), and a normally-reconciled run stays clean.
    from dsql_migrator.ui.validation import (
        ValidationSummary,
        cutover_release_state,
    )

    # ROW_COUNT + reconcile-inapplicable-for-all -> NOT clean (distinct "unverified").
    row_count = _inapplicable_summary(mode="row_count")
    assert row_count.reconcile_inapplicable_for_all is True
    assert cutover_release_state(row_count) == "unverified"

    # CHECKSUM mode with the same shape stays clean (records verified by value).
    checksum = _inapplicable_summary(mode="checksum")
    assert checksum.reconcile_inapplicable_for_all is True
    assert cutover_release_state(checksum) == "clean"

    # A normal reconciled ROW_COUNT run (reconciliation covered every table) stays clean.
    reconciled = ValidationSummary(
        total_tables=3, matched_tables=3, mismatched_tables=0, orphan_count=0,
        is_match=True, mode="row_count", as_of="just now",
        reconcile_performed=True, reconciled_tables=3, inconsistent_tables=0,
        missing_on_target=0, extra_on_target=0, errored_tables=0,
        ready_for_cutover=True, reconcile_requested=True,
        reconcile_inapplicable_tables=(),
    )
    assert reconciled.reconcile_inapplicable_for_all is False
    assert cutover_release_state(reconciled) == "clean"


def test_cutover_finish_fk_gate_blocks_until_applied_or_opt_out() -> None:
    # FIX 4: for a CDC migration with pending FKs, "I've cut over" is soft-blocked until
    # the deferred FKs applied cleanly OR the operator explicitly opts to proceed without
    # them (the FK ADD CONSTRAINTs are created only by the cut-over button for CDC).
    from dsql_migrator.ui.validation import cutover_finish_fk_gate

    # Never gated for a Full-Load-only migration (FKs applied at load; FIX 9 re-offers).
    assert cutover_finish_fk_gate(
        cdc_in_use=False, fk_pending_count=3, fk_apply_result=None,
        proceed_without_fks=False,
    ) is None
    # Never gated when the schema has no preserved FKs.
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=0, fk_apply_result=None,
        proceed_without_fks=False,
    ) is None

    # CDC + pending FKs, apply never run -> "pending" (blocked).
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=3, fk_apply_result=None,
        proceed_without_fks=False,
    ) == "pending"
    # Applied with some skipped/failed -> "incomplete" (blocked).
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=3, fk_apply_result=(1, 2, 0),
        proceed_without_fks=False,
    ) == "incomplete"
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=3, fk_apply_result=(1, 0, 1),
        proceed_without_fks=False,
    ) == "incomplete"
    # Every FK applied cleanly -> not gated.
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=3, fk_apply_result=(3, 0, 0),
        proceed_without_fks=False,
    ) is None
    # The explicit opt-out clears the gate even when nothing was applied.
    assert cutover_finish_fk_gate(
        cdc_in_use=True, fk_pending_count=3, fk_apply_result=None,
        proceed_without_fks=True,
    ) is None


def test_set_result_and_clear_outputs_reset_cutover_outcomes() -> None:
    # FIX 5: a fresh verdict must start the cut-over outcomes clean -- a stale red
    # "identity sync failed" / FK-apply result / "proceed without FKs" opt-out must not
    # persist onto a run they do not belong to.
    from dsql_migrator.core.models import ValidationMode, ValidationReport
    from dsql_migrator.ui.validation import ValidationState

    def _report():
        return ValidationReport(
            items=[
                TableValidationResult(
                    table="t", source_row_count=1, target_row_count=1,
                    row_count_match=True, matched=True,
                )
            ],
            mode=ValidationMode.ROW_COUNT,
        )

    state = ValidationState()
    state.set_cutover_identity_sync({}, {"orders": "OperationalError: boom"})
    state.set_cutover_fk_apply((1, 1, 0))
    state.proceed_without_foreign_keys = True
    assert state.cutover_identity_sync_failed  # populated

    # A new verdict clears every cut-over outcome.
    state.set_result(_report())
    assert state.cutover_identity_sync_failed == {}
    assert state.cutover_fk_apply is None
    assert state.proceed_without_foreign_keys is False

    # And so does clear_outputs (before a re-run).
    state.set_cutover_identity_sync({}, {"orders": "boom"})
    state.set_cutover_fk_apply((0, 0, 1))
    state.proceed_without_foreign_keys = True
    state.clear_outputs()
    assert state.cutover_identity_sync_failed == {}
    assert state.cutover_fk_apply is None
    assert state.proceed_without_foreign_keys is False
def test_validation_run_identity_sync_failed_stored_and_surfaced() -> None:
    # FIX 7: a failed AUTOMATIC advance (validation-run sync) must be stored on the
    # state (not only logged) and surfaced on the results panel as an error.
    from dsql_migrator.ui.validation import (
        ValidationState,
        _render_result,
    )

    state = ValidationState()
    # set_identity_sync now records the failed map alongside advanced.
    state.set_identity_sync({}, {"orders": "OperationalError: OCC conflict"})
    assert state.identity_sync_failed == {"orders": "OperationalError: OCC conflict"}

    # The results panel renders the red do-not-cut-over notice when a sync failed.
    ui = _ScreenUi()  # full double (the result page draws tables/links/etc.)
    _render_result(
        ui, _failing_report_for_render(),
        identity_sync=None,
        identity_sync_failed=state.identity_sync_failed,
    )
    blob = " ".join(ui.texts)
    assert "Identity sequence sync failed — do not cut over yet" in blob
    assert "orders" in blob


def test_cutover_identity_tables_counts_identity_strategy_tables() -> None:
    # FIX 8: the identity-sync button is gated on the tables converted to a
    # server-generated (IDENTITY) key -- computed from the applied conversions, like
    # _cutover_pending_foreign_keys.
    from types import SimpleNamespace

    from dsql_migrator.core.converter import (
        PrimaryKeyStrategy,
        SchemaConvertOptions,
        SchemaConverter,
    )
    from dsql_migrator.core.models import (
        ColumnDef, SourceInventory, SourceType, TableDef,
    )
    from dsql_migrator.ui.schema_conversion import applied_table_conversions
    from dsql_migrator.ui.validation import _cutover_identity_tables

    # An AUTO_INCREMENT table + a plain (no auto-increment) table.
    inv = SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[ColumnDef(name="id", mysql_type="int")],
                primary_key=["id"],
                auto_increment_column="id",
            ),
            TableDef(
                name="lookup",
                columns=[ColumnDef(name="code", mysql_type="varchar(10)")],
                primary_key=["code"],
            ),
        ]
    )
    session = SimpleNamespace(source_config=None)  # MySQL default
    eval_store = SimpleNamespace(
        get_or_create=lambda sid: SimpleNamespace(
            result=SimpleNamespace(inventory=inv)
        )
    )

    # Default strategy: a MySQL AUTO_INCREMENT key becomes a server-generated identity
    # (wherever bigint holds it) -> counted as 1.
    default_store = SimpleNamespace(
        get=lambda sid: SimpleNamespace(
            preserve_foreign_keys=True, edited_target_ddls={}
        )
    )
    assert len(_cutover_identity_tables(
        session, eval_store, default_store, "s"
    )) == 1
    # An explicit Keep (the picker bakes it into an edited DDL) -> no identity -> 0.
    keep_conv = SchemaConverter(source_type=SourceType.MYSQL).convert(
        inv,
        options=SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER),
    )
    keep_store = SimpleNamespace(
        get=lambda sid: SimpleNamespace(
            preserve_foreign_keys=True,
            edited_target_ddls={
                "orders": next(c.target_ddl for c in keep_conv.tables if c.table == "orders")
            },
        )
    )
    assert len(_cutover_identity_tables(session, eval_store, keep_store, "s")) == 0

    # Bake the IDENTITY_WITH_CACHE conversion for "orders" into an edited DDL (exactly
    # what the Schema-Conversion PK-strategy picker stores) -> counted as 1.
    identity_conv = SchemaConverter(source_type=SourceType.MYSQL).convert(
        inv,
        options=SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE
        ),
    )
    orders_ddl = next(
        c.target_ddl for c in identity_conv.tables if c.table == "orders"
    )
    assert "IDENTITY" in orders_ddl.upper()  # sanity: the strategy rendered
    identity_store = SimpleNamespace(
        get=lambda sid: SimpleNamespace(
            preserve_foreign_keys=True,
            edited_target_ddls={"orders": orders_ddl},
        )
    )
    assert len(_cutover_identity_tables(
        session, eval_store, identity_store, "s"
    )) == 1
    # Scoped to the migrated selection like the FK count: an identity table the
    # migration never loaded is not "pending" (the syncs reach the migrated tables, G127).
    from dsql_migrator.core.models import TableSelection

    def _ms(tables):
        return SimpleNamespace(selection=TableSelection(selected_tables=tables))

    assert len(_cutover_identity_tables(
        session, eval_store, identity_store, "s", migration_state=_ms(["lookup"])
    )) == 0
    assert len(_cutover_identity_tables(
        session, eval_store, identity_store, "s", migration_state=_ms(["orders"])
    )) == 1

    # No conversion / eval state -> 0 (guarded).
    assert len(_cutover_identity_tables(session, None, identity_store, "s")) == 0
    # And the applied overlay actually carries the identity clause (round-trip sanity).
    applied = applied_table_conversions(
        SchemaConverter(source_type=SourceType.MYSQL).convert(inv),
        {"orders": orders_ddl},
    )
    assert "IDENTITY" in applied["orders"].target_ddl.upper()


def test_cutover_section_renders_red_when_identity_sync_connection_failed() -> None:
    # FIX 1: a connection/setup failure in the cut-over identity sync lands in the
    # `failed` map; the runbook then renders the RED do-not-cut-over notice, NOT the
    # green "no server-generated key needed advancing" line.
    from dsql_migrator.ui.validation import _render_cutover_section

    ui = _CutoverUi()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=True,
        identity_sync_provider=lambda: None,
        identity_sync_result={},  # nothing advanced...
        identity_sync_failed={"<connection>": "RuntimeError: connection refused"},
        identity_pending_count=1,
    )
    blob = " ".join(ui.texts)
    assert "Identity sequence sync failed — do not cut over yet" in blob
    assert "no server-generated key needed advancing" not in blob


class _ScreenUi:
    """Records the whole cut-over screen: text, and every button's click handler.

    Wider than ``_CopyUi`` (which only covers the in-progress panel) because the cut-over
    screen builds cards, expansions, separators and links. Click handlers are captured so
    a test can press Accept and observe the state change -- a button whose handler is a
    no-op is indistinguishable from a working one by text alone.
    """

    def __init__(self) -> None:
        self.texts: list[str] = []
        self.clicks: list[tuple[str, object]] = []

    class _El:
        def __init__(self, ui):
            self._ui = ui

        def __getattr__(self, _name):
            return lambda *_a, **_k: self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    def _record(self, text):
        if text:
            self.texts.append(str(text))
        return self._El(self)

    def label(self, text="", *_a, **_k):
        return self._record(text)

    def markdown(self, text="", *_a, **_k):
        return self._record(text)

    def html(self, text="", *_a, **_k):
        return self._record(text)

    def badge(self, text="", *_a, **_k):
        return self._record(text)

    def button(self, text="", *_a, on_click=None, **_k):
        if on_click is not None:
            self.clicks.append((str(text), on_click))
        return self._record(text)

    def link(self, text="", *_a, **_k):
        return self._record(text)

    def expansion(self, text="", *_a, **_k):
        return self._record(text)

    def tooltip(self, text="", *_a, **_k):
        return self._El(self)

    def __getattr__(self, _name):
        # row/column/card/icon/separator/space/timer/... -> chainable no-op container.
        return lambda *_a, **_k: self._El(self)

    def body(self) -> str:
        return "\n".join(self.texts)


def _render_cutover_screen(*, summary_kind, accepted=False, real_ui=False):
    """Render the REAL cut-over screen and return (recorder, validation_state).

    ``real_ui``: with NiceGUI's own elements, and return (the texts on the page, state).

    ``build_cutover_screen`` does ``from nicegui import ui`` at call time, so injecting a
    double into sys.modules exercises the actual gate branches -- which is what the
    AST-literal check cannot do (it passes even when a whole branch is unreachable).
    """
    import sys
    import types

    from dsql_migrator.core.models import (
        ReconcileResult,
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.session import SessionStore

    def _table(name, src_n, tgt_n, q=0, miss=0):
        return TableValidationResult(
            table=name,
            source_row_count=src_n,
            target_row_count=tgt_n,
            row_count_match=(src_n == tgt_n),
            checksum_match=(src_n == tgt_n),
            matched=(src_n == tgt_n),
            rows_quarantined=q,
            reconcile=ReconcileResult(
                pk_column="id",
                source_count=src_n,
                target_count=tgt_n,
                missing_on_target=miss,
                extra_on_target=0,
                consistent=(miss == 0),
            ),
        )

    if summary_kind == "explained":
        items = [
            _table("ecommerce.ok", 100, 100),
            _table("ecommerce.product_media", 15, 12, q=3, miss=3),
        ]
    elif summary_kind == "unexplained":
        items = [_table("ecommerce.ok", 100, 100), _table("ecommerce.orders", 500, 495, miss=5)]
    else:  # clean
        items = [_table("ecommerce.ok", 100, 100)]
    report = ValidationReport(
        items=items, mode=ValidationMode.CHECKSUM, snapshot_timestamp=None
    )

    recorder = _ScreenUi()
    fake = types.ModuleType("nicegui")
    fake.ui = recorder  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        from dsql_migrator.ui.validation import ValidationStore, build_cutover_screen

        store = SessionStore()
        val_store = ValidationStore()
        sid = f"sess-{summary_kind}-{accepted}"
        content, _runner = build_cutover_screen(store, sid, validation_store=val_store)
        state = val_store.get_or_create(sid)
        state.set_result(report)
        state.accept_explained_gap = accepted
        if not real_ui:
            content(lambda: None)
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    if real_ui:
        from nicegui import Client
        from nicegui.page import page

        content, _runner = build_cutover_screen(store, sid, validation_store=val_store)
        with Client(page(""), request=None) as client:
            content(lambda: None)
        return [e.text for e in client.elements.values() if hasattr(e, "text")], state
    return recorder, state


def test_cutover_screen_offers_the_sign_off_and_unlocks_only_after_it() -> None:
    """Renders the real branches: dead end -> sign-off -> released-with-a-warning."""
    ui, state = _render_cutover_screen(summary_kind="explained", accepted=False)
    body = ui.body()
    # Not the old dead end: the acknowledgement is offered...
    assert "The missing rows are explained" in body
    assert "Accept the 3-row gap and continue to cut-over" in body
    # ...and the alternative (reach a real match) is named.
    assert "fix the source value(s)" in body
    # The runbook itself is NOT released yet.
    assert "Cutting over with an accepted gap" not in body

    # Clicking Accept must actually set the flag -- a no-op button would leave the
    # operator permanently stuck with no way to tell why.
    assert state.accept_explained_gap is False
    accepted_ui, _ = _render_cutover_screen(summary_kind="explained", accepted=True)
    accepted_body = accepted_ui.body()
    # Released -- but it must still read as a knowingly-short target, not a clean match.
    assert "Cutting over with an accepted gap" in accepted_body
    assert "will be absent on DSQL after cut-over" in accepted_body
    assert "The missing rows are explained" not in accepted_body


@pytest.mark.parametrize("kind, accepted, preview, runbook", [
    ("explained", True, False, True), ("unexplained", False, True, True),
    ("explained", False, False, False), ("unexplained", False, False, False),
])
def test_cutover_screen_says_what_cut_over_is_once(
    monkeypatch, kind, accepted, preview, runbook
) -> None:
    """The runbook's first notice says it; without a runbook, the card at the top does."""
    import dsql_migrator.ui.cutover as cutover

    monkeypatch.setattr(cutover, "_dev_unlock_steps", lambda: preview)
    texts, _state = _render_cutover_screen(
        summary_kind=kind, accepted=accepted, real_ui=True)
    (told,) = [t for t in texts if t.startswith("Cut-over is the moment your application")]
    assert "with a rollback path" in told and "only you can do" in told
    assert ("How to cut over" in texts) is runbook
    assert ("The final step is yours to perform" in texts) is not runbook
    assert ("Cut over to Aurora DSQL" in texts) is not runbook


def test_cutover_screen_button_actually_records_the_acceptance() -> None:
    """The Accept button's handler must set the flag, not merely exist."""
    ui, state = _render_cutover_screen(summary_kind="explained", accepted=False)
    handlers = [
        h for label, h in getattr(ui, "clicks", []) if "continue to cut-over" in label
    ]
    assert handlers, f"no accept handler captured: {getattr(ui, 'clicks', [])}"
    assert state.accept_explained_gap is False
    handlers[0]()
    assert state.accept_explained_gap is True


def test_cutover_screen_stays_shut_on_an_unexplained_mismatch() -> None:
    """A real mismatch must neither release the runbook nor be offered a sign-off.

    Checked with the flag BOTH unset and set: unset proves the sign-off is not offered for
    a difference nobody has accounted for (offering it would invite waving through exactly
    what the gate exists to catch), and set proves an earlier acceptance cannot leak
    forward onto a later, worse run.
    """
    for accepted in (False, True):
        ui, _ = _render_cutover_screen(summary_kind="unexplained", accepted=accepted)
        body = ui.body()
        assert "The last validation found 1 table that differs: " in body, accepted
        # The blocked copy promises only what the gate can actually deliver.
        assert "acknowledge that gap here" in body, accepted
        assert "Cutting over with an accepted gap" not in body, accepted
        assert "gap and continue to cut-over" not in body, accepted
        assert "The missing rows are explained" not in body, accepted


def test_validation_state_defaults_to_not_accepting_the_gap() -> None:
    from dsql_migrator.ui.validation import ValidationState

    assert ValidationState().accept_explained_gap is False


def test_validation_section_order_puts_evidence_before_the_readiness_rollup() -> None:
    """Verdict -> recovery -> EVIDENCE -> readiness roll-up -> export.

    The reported UX defect: "Cut-over readiness" (a checklist summarised FROM the
    comparison) and the recovery advice rendered ABOVE the evidence that justifies
    them, so a reader on a no-go met the fix and the summary before the "why". The
    verdict/recovery pair stays at the top (the verdict is already the headline
    answer), but the readiness roll-up now sits after the evidence, just before
    Export. Pinned on source order because the sections render top-to-bottom in
    build_validation_screen and nothing else asserted their sequence.
    """
    import ast
    import inspect

    from dsql_migrator.ui import validation as v

    # The sections render inside the nested ``_render_result`` closure, not the top
    # build_validation_screen body -- so parse the whole module and target that def.
    module_src = inspect.getsource(inspect.getmodule(v.build_validation_screen))
    module_tree = ast.parse(module_src)
    tree = next(
        n
        for n in ast.walk(module_tree)
        if isinstance(n, ast.FunctionDef) and n.name == "_render_result"
    )

    # Record, in source order, each section as it is rendered. A _section(...) call
    # names a titled card; the recovery / failing-tables / orphans helpers are their
    # own sections rendered by dedicated functions.
    order: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        rendered = ast.unparse(node)
        func = node.func
        if isinstance(func, ast.Name) and func.id == "_section":
            title = next(
                (kw.value.value for kw in node.keywords if kw.arg == "title"),
                None,
            )
            if title:
                order.append(("_section", node.lineno, title))
        elif isinstance(func, ast.Name) and func.id in (
            "_render_recovery_section",
            "_render_failing_tables",
            "_render_orphans",
        ):
            order.append((func.id, node.lineno, func.id))

    # Sort by line number = render order, then reduce to a comparable label sequence.
    labels = [
        label if kind == "_section" else kind
        for kind, _line, label in sorted(order, key=lambda t: t[1])
    ]

    def pos(needle: str) -> int:
        for i, lbl in enumerate(labels):
            if needle in lbl:
                return i
        raise AssertionError(f"{needle!r} not rendered; got {labels}")

    recovery = pos("_render_recovery_section")
    failing = pos("_render_failing_tables")
    per_table = pos("Per-table results")
    orphans = pos("_render_orphans")
    drift = pos("Source changes since the comparison")
    readiness = pos("Cut-over readiness")
    export = pos("Export report")

    # Recovery (the verdict's action pair) comes before the evidence.
    assert recovery < failing, labels
    # Evidence block, in order.
    assert failing < per_table < orphans < drift, labels
    # The readiness roll-up now follows ALL the evidence...
    assert drift < readiness, labels
    # ...and Export stays last.
    assert readiness < export, labels


def _drift_advanced():
    """A DriftDisplay where the source HAS advanced since the snapshot."""
    from dsql_migrator.ui.validation import DriftDisplay

    return DriftDisplay(
        available=True,
        determinable=True,
        drifted=True,
        summary="Source advanced since the snapshot.",
        watermark_gtid="a:1-10",
        current_gtid="a:1-25",
        detail="",
    )


def test_recovery_section_carries_no_quiesce_notice_in_any_drift_state() -> None:
    """The quiesce-source caveat no longer lives in the recovery card.

    Whether the source drifted since the snapshot -- and what to do about it -- is the
    subject of the dedicated "Source changes since the comparison" section and, while CDC
    streams, of the note at the top of the page. Carrying a
    freeze/re-validate box in this gap-recovery card too was a cross-section duplicate, so
    it was removed: the notice must now be absent whether or not the source has drifted,
    while the core recovery guidance still renders.
    """
    from dsql_migrator.ui.validation import _render_recovery_section

    summary = _release_summary(is_match=False, mismatched=1)

    for drift in (_drift_advanced(), _drift_na()):
        ui = _CopyUi()
        _render_recovery_section(ui, summary, drift)
        body = ui.body()
        assert "quiesce the source first" not in body
        assert "zero-loss verdict" not in body
        # The core recovery guidance is there regardless of drift.
        assert "Re-run Full Load + CDC to backfill the gap" in body


def test_verdict_shows_no_completed_in_elapsed_caption() -> None:
    """The verdict no longer prints a "Completed in Xs" caption under itself.

    The small elapsed-time line read as between-section noise on the small databases the
    tool is demoed with. It was dropped for every verdict branch (ready / explained-gap /
    not-ready); the run's duration is no longer surfaced in the UI.
    """
    from dsql_migrator.ui.validation import _render_verdict, summarize_validation

    # ready-for-cut-over branch
    ok = _CopyUi()
    _render_verdict(ok, _release_summary(is_match=True), _drift_na())
    assert "Completed in" not in ok.body()

    # explained-gap ("acceptable") branch
    explained = _CopyUi()
    _render_verdict(
        explained, summarize_validation(_quarantine_report(dropped=3, missing=3)),
        _drift_na(),
    )
    assert "Completed in" not in explained.body()

    # not-ready (unexplained mismatch) branch
    bad = _CopyUi()
    _render_verdict(bad, _release_summary(is_match=False, mismatched=1), _drift_na())
    assert "Completed in" not in bad.body()


def test_options_section_has_no_post_run_next_run_caption() -> None:
    """After a report is on screen, the options block shows no "applies on the next run".

    The options block is plainly a pre-run config area and the Re-run button sits top
    right, so the reminder line was noise. The IN-PROGRESS greyed-out variant ("Options
    apply to the next run.") stays -- it explains why the toggles are inert mid-run -- so
    the guard is specific to the post-run caption text.
    """
    import inspect

    from dsql_migrator.ui import validation as v

    src = inspect.getsource(v._render_options)
    # The post-run reminder is gone...
    assert "Changing options applies on the next run" not in src
    assert "use Re-run (top right)" not in src
    # ...but the in-flight explanation for the disabled toggles remains.
    assert "Options apply to the next run." in src


def test_recovery_fully_explained_gap_does_not_offer_the_full_load_reload_runbook() -> None:
    """A permanently-quarantined gap must NOT be sent through "re-run Full Load".

    When the whole shortfall is rows the migration already reported dropping, those rows
    hit a permanent DSQL limit (e.g. >1 MiB), so a plain reload re-quarantines them. The
    old recovery notice claimed "the Full Load only fills missing rows" and printed the
    Stop-CDC -> reload -> resume runbook -- false for these rows, and contradicting the
    verdict banner's "accept the gap or fix the source and reload" right above it.
    """
    from dsql_migrator.ui.validation import _render_recovery_section, summarize_validation

    ui = _CopyUi()
    _render_recovery_section(
        ui, summarize_validation(_quarantine_report(dropped=3, missing=3)), _drift_na()
    )
    body = ui.body()
    # Names the real nature and the two real paths.
    assert "can't be stored as-is" in body or "cannot bring them in" in body
    assert "exceeds a permanent Aurora DSQL limit" in body
    assert "Amazon S3" in body           # the "shrink the value" path (workshop 077)
    assert "accept the gap" in body
    # The idempotent-reload runbook must be gone for this case.
    assert "Re-run Full Load + CDC to backfill the gap" not in body
    assert "only fills missing rows" not in body
    assert "Steps to recover" not in body
    # The section title matches the Cut over step ("Acknowledge the known gap"), not the
    # repair-framed "How to recover" -- these rows can't be fixed, only accepted (or the
    # source shrunk). (change C)
    assert "Acknowledge the known gap" in body
    assert "How to recover" not in body
    # ...and the section icon is the acknowledge glyph, not the repair wrench.
    assert "fact_check" in ui.icons
    assert "build" not in ui.icons


def test_recovery_mixed_gap_keeps_the_reload_runbook_not_the_shrink_notice() -> None:
    """One table permanently-quarantined AND another a real loadable loss = unexplained.

    fully_explained must require unexplained_mismatched_tables == 0, not merely "some
    explained table exists": here product_media is exactly explained but orders is a real
    gap the Full Load CAN close, so the reload runbook is correct and the shrink-or-accept
    notice would wrongly tell the operator a loadable gap is unrecoverable.
    """
    from dsql_migrator.core.models import (
        ReconcileResult,
        TableValidationResult,
        ValidationMode,
        ValidationReport,
    )
    from dsql_migrator.ui.validation import _render_recovery_section, summarize_validation

    def _t(name, src, tgt, q=0, miss=0):
        return TableValidationResult(
            table=name, source_row_count=src, target_row_count=tgt,
            row_count_match=(src == tgt), checksum_match=(src == tgt),
            matched=(src == tgt), rows_quarantined=q,
            reconcile=ReconcileResult(
                pk_column="id", source_count=src, target_count=tgt,
                missing_on_target=miss, extra_on_target=0, consistent=(miss == 0),
            ),
        )

    report = ValidationReport(
        items=[
            _t("ecommerce.product_media", 15, 12, q=3, miss=3),  # fully explained
            _t("ecommerce.orders", 500, 495, q=0, miss=5),       # real, loadable gap
        ],
        mode=ValidationMode.CHECKSUM,
        snapshot_timestamp=None,
    )
    summary = summarize_validation(report)
    assert summary.unexplained_mismatched_tables == 1  # not fully explained

    ui = _CopyUi()
    _render_recovery_section(ui, summary, _drift_na())
    body = ui.body()
    assert "Re-run Full Load + CDC to backfill the gap" in body
    assert "Steps to recover" in body
    assert "exceeds a permanent Aurora DSQL limit" not in body
    # Mixed == unexplained, so the title stays "How to recover" (change C): gating the
    # title on "any explained table" would wrongly flip it to acknowledge-the-gap here.
    assert "How to recover" in body
    assert "Acknowledge the known gap" not in body


def test_recovery_unexplained_gap_keeps_the_full_load_reload_runbook() -> None:
    """The control: a gap of rows that CAN load still gets the reload runbook.

    Dropped 1 but 3 short -> 2 rows unaccounted for (unexplained). Those are rows the
    Full Load can bring in, so the Stop-CDC -> reload -> resume path is the right fix and
    must stay.
    """
    from dsql_migrator.ui.validation import _render_recovery_section, summarize_validation

    ui = _CopyUi()
    _render_recovery_section(
        ui, summarize_validation(_quarantine_report(dropped=1, missing=3)), _drift_na()
    )
    body = ui.body()
    assert "Re-run Full Load + CDC to backfill the gap" in body
    assert "Steps to recover" in body
    # A loadable gap IS something to repair, so the section keeps the "How to recover"
    # title and the wrench icon, not the acknowledge-the-gap heading. (change C)
    assert "How to recover" in body
    assert "Acknowledge the known gap" not in body
    assert "build" in ui.icons
    assert "fact_check" not in ui.icons
    # And it must NOT mis-apply the permanent-limit language to a loadable gap.
    assert "exceeds a permanent Aurora DSQL limit" not in body


def _table_result(**fields) -> TableValidationResult:
    return TableValidationResult(**{
        "table": "orders", "source_row_count": 15, "target_row_count": 12,
        "row_count_match": False, "matched": False, **fields,
    })


@pytest.mark.parametrize("fields, word, tone, place", [
    ({}, "Differs", "bad", 0),
    # Neither a comparison that did not finish nor rows that the load already reported as
    # dropped are a new difference: the verdict above the table is amber for them too.
    ({"error": "statement timeout"}, "Could not be compared", "warning", 1),
    ({"rows_quarantined": 3},
     "Missing rows explained", "warning", 1),
    ({"target_row_count": 15, "row_count_match": True, "orphan_check_error": "denied"},
     "Orphan check could not run", "warning", 1),
    ({"target_row_count": 15, "row_count_match": True, "matched": True}, "Match", "ok", 2),
])
def test_the_result_of_a_table_is_a_state_with_its_weight(fields, word, tone, place) -> None:
    from dsql_migrator.ui.design import STATE_TONES
    from dsql_migrator.ui.validation import _table_row

    row = _table_row(_table_result(**fields))
    icon, color, text_class = STATE_TONES[tone]
    assert row["result"] == {
        "text": word, "icon": icon, "color": color, "text_class": text_class,
    }
    assert row["result_sort"] == place


def test_a_comparison_that_did_not_run_says_so() -> None:
    from dsql_migrator.ui.validation import _table_row

    by_count = _table_row(_table_result())
    assert by_count["row_count"]["text"] == "Differs"
    assert by_count["checksum"]["text"] == "Not compared"
    failed = _table_row(_table_result(error="statement timeout"))
    assert failed["row_count"]["text"] == failed["checksum"]["text"] == "Not compared"


def test_the_result_table_lists_what_differs_first_and_shows_each_state() -> None:
    """The order is that of the rows: Quasar's table has no prop that names a first sort."""
    from unittest.mock import MagicMock

    from dsql_migrator.ui.validation import _render_tables

    ui = MagicMock()
    matched = {"target_row_count": 15, "row_count_match": True, "matched": True}
    _render_tables(ui, ValidationReport.build(mode=ValidationMode.ROW_COUNT, items=[
        _table_result(table="same", **matched),
        _table_result(table="failed", error="statement timeout"),
        _table_result(table="short"),
        _table_result(table="equal", **matched),
    ]))
    shown = ui.table.call_args.kwargs
    assert [row["table"] for row in shown["rows"]] == ["short", "failed", "same", "equal"]
    columns = {column["name"]: column for column in shown["columns"]}
    slots = dict(
        call.args for call in ui.table.return_value.classes.return_value.add_slot.call_args_list
        if len(call.args) == 2
    )
    for name in ("row_count", "checksum", "result"):
        # The cell is drawn from the row; the field is the word, for the filter box.
        assert "props.row[props.col.name].text" in slots[f"body-cell-{name}"]
        assert columns[name][":field"] == f"row => (row.{name} || {{}}).text"
    assert "rowA.result_sort - rowB.result_sort" in columns["result"][":sort"]


def test_the_validation_job_reports_liveness_per_table_and_per_page(monkeypatch) -> None:
    """Validation reported progress only to the UI, never to the job.

    So the ENTIRE run -- exact COUNT(*) + MD5 per table plus the trailing identity resync
    -- was one silence gap, and any run past the stall window was reaped as FAILED with
    the Full-Load-worded "the load appears to have stalled" text. _mark_done cannot
    restore DONE, so the operator got a green MATCH report under a red Failed badge with
    Cut over refusing to open.
    """
    import dsql_migrator.ui.validation as validation

    seen: dict = {}

    def _fake_run(inputs, **kwargs):
        seen.update(kwargs)
        cb = kwargs.get("on_progress")
        if cb is not None:
            cb("orders", 1, 1)
        page = kwargs.get("on_page")
        if page is not None:
            page()
            page()
        raise validation.ValidationCancelled("stop here")

    monkeypatch.setattr(validation, "run_validation", _fake_run)

    # Spy on the liveness PRIMITIVE, so this asserts the value the code computes rather
    # than one the test injected.
    from dsql_migrator.core.job_manager import JobHandle

    beats = {"n": 0}
    real_beat = JobHandle.heartbeat

    def _counting_beat(self):
        beats["n"] += 1
        return real_beat(self)

    monkeypatch.setattr(JobHandle, "heartbeat", _counting_beat)

    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True
    )
    runner()
    assert state.job_id is not None
    assert manager.wait(state.job_id, timeout=5.0) is True

    assert "on_page" in seen, "the per-page liveness seam was not passed down"
    assert callable(seen["on_page"]), seen["on_page"]
    # 1 per-table progress callback + 2 pages, each of which must stamp liveness.
    assert beats["n"] >= 3, (
        f"the validation job reported liveness {beats['n']} time(s); progress went only "
        "to the UI state, which is what got healthy runs reaped as stalled"
    )


# --------------------------------------------------------------------------- #
# Cut-over "Apply foreign keys": one pass at a time, and it reports progress
#
# The action submitted a job and then said nothing at all -- no spinner, no count -- for a
# pass that runs an O(child rows) orphan pre-gate per foreign key. On a real schema that is
# minutes, so an operator reasonably concluded the click had not registered and clicked
# again: a second CONCURRENT pass, each re-checking EVERY foreign key, and the newer job id
# displaced the older so the first could no longer be tracked.
# --------------------------------------------------------------------------- #


def _cutover_fk_fixtures(monkeypatch, result=(1, 0, 0)):
    """Session/stores/patches for driving _run_cutover_foreign_keys. Returns captured kwargs."""
    from types import SimpleNamespace

    import dsql_migrator.ui.cutover as uic
    from dsql_migrator.core.models import (
        SourceConnectionConfig, SourceType, TargetConnectionConfig,
    )

    inv = _fk_inventory()
    eval_store = SimpleNamespace(
        get_or_create=lambda sid: SimpleNamespace(result=SimpleNamespace(inventory=inv))
    )
    conv_store = SimpleNamespace(
        get=lambda sid: SimpleNamespace(edited_target_ddls={}, preserve_foreign_keys=True)
    )
    session = SimpleNamespace(
        target_config=TargetConnectionConfig(
            cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
        ),
        aws_profile=None,
        source_config=SourceConnectionConfig(
            host="h", database="d", source_type=SourceType.MYSQL
        ),
    )
    captured: dict = {"calls": 0}

    def _fake_apply(conversions, connection_factory, child_pk_columns=None, **kw):
        captured["calls"] += 1
        captured.update(kw)
        if callable(kw.get("on_progress")):
            kw["on_progress"](1, 3)
        return result

    monkeypatch.setattr(uic, "apply_preserved_foreign_keys", _fake_apply)
    monkeypatch.setattr(
        "dsql_migrator.core.target_connection.DsqlConnector",
        lambda *a, **k: SimpleNamespace(connect=lambda: object()),
    )
    return session, eval_store, conv_store, captured


class _OneJobManager:
    """Job manager double: runs the work inline and reports the job as still RUNNING.

    Inline execution keeps the test deterministic; reporting RUNNING afterwards is what a
    real multi-minute pass looks like to the second click.
    """

    def __init__(self):
        self.submitted = 0

    def submit(self, work):
        self.submitted += 1
        work(None)
        return f"job-{self.submitted}"

    def get_status(self, job_id):
        from types import SimpleNamespace

        return SimpleNamespace(status="RUNNING", job_id=job_id)


def test_cutover_fk_apply_refuses_to_start_a_second_concurrent_pass(monkeypatch) -> None:
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_foreign_keys

    session, eval_store, conv_store, captured = _cutover_fk_fixtures(monkeypatch)
    state = ValidationState()
    jm = _OneJobManager()

    for _ in range(3):  # an impatient operator clicking a silent button
        _run_cutover_foreign_keys(
            session, state, eval_store=eval_store, conversion_store=conv_store,
            session_id="s", job_manager=jm, refresh=lambda: None,
        )

    assert jm.submitted == 1, (
        f"{jm.submitted} concurrent foreign-key passes were submitted; each one re-runs the "
        "orphan pre-gate over every foreign key"
    )
    assert state.cutover_fk_apply_job_id == "job-1", state.cutover_fk_apply_job_id


def test_cutover_fk_apply_publishes_progress(monkeypatch) -> None:
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_foreign_keys

    session, eval_store, conv_store, captured = _cutover_fk_fixtures(monkeypatch)
    state = ValidationState()
    _run_cutover_foreign_keys(
        session, state, eval_store=eval_store, conversion_store=conv_store,
        session_id="s", job_manager=None, refresh=lambda: None,
    )
    assert callable(captured.get("on_progress")), (
        "the pass must be given a progress reporter, or a render during it looks un-run"
    )
    assert state.cutover_fk_apply_progress == (1, 3), state.cutover_fk_apply_progress


def test_cutover_fk_reset_clears_the_job_and_progress_slots() -> None:
    # A stale job id would make the guard refuse every future click ("one is already
    # running") for the rest of the session.
    from dsql_migrator.ui.validation import ValidationState

    state = ValidationState()
    state.set_cutover_fk_apply((2, 0, 0))
    state.set_cutover_fk_apply_job("job-9")
    state.set_cutover_fk_apply_progress(2, 6)
    # The two paths that already reset _cutover_fk_apply: a NEW validation result
    # (set_result) and clear_outputs(). Both must clear the new slots too.
    for name, call in (
        ("clear_outputs", lambda: state.clear_outputs()),
        ("set_result", lambda: state.set_result(_cutover_summary())),
    ):
        state.set_cutover_fk_apply((2, 0, 0))
        state.set_cutover_fk_apply_job("job-9")
        state.set_cutover_fk_apply_progress(2, 6)
        call()
        assert state.cutover_fk_apply_job_id is None, (
            f"{name}() left a stale job id, so the guard would refuse every later click "
            "for the rest of the session"
        )
        assert state.cutover_fk_apply_progress is None, f"{name}() left stale progress"


def test_clear_cutover_outcomes_forgets_every_fk_verdict() -> None:
    """A schema REPLACE drops the target's foreign keys, so cut over must forget its verdict.

    Without this the cut-over card kept showing a green "Applied N foreign key(s)" and the
    finish gate stopped blocking with nothing enforced on the target. The gate reads
    ``proceed_without_foreign_keys`` BEFORE the result, so clearing the result alone would
    leave a previously-ticked "cut over without enforced foreign keys" standing.
    """
    from dsql_migrator.ui.validation import ValidationState

    state = ValidationState()
    state.set_cutover_fk_apply((6, 0, 0))
    state.set_cutover_fk_apply_job("job-1")
    state.set_cutover_fk_apply_progress(6, 6)
    state.proceed_without_foreign_keys = True

    state.clear_cutover_outcomes()

    assert state.cutover_fk_apply is None
    assert state.cutover_fk_apply_job_id is None
    assert state.cutover_fk_apply_progress is None
    assert state.proceed_without_foreign_keys is False, (
        "a stale 'proceed without foreign keys' would un-block the finish gate on its own"
    )


def test_a_lost_validation_job_does_not_freeze_the_poll_forever() -> None:
    """A one-shot poll chain must never bare-return: there is no next tick.

    ``except JobNotFoundError: return`` killed the chain for the rest of the session,
    leaving the screen at IN_PROGRESS with a live spinner and a Cancel button that could
    never resolve -- only a restart triggers the reconcile in ``session_persistence``.
    """
    from types import SimpleNamespace

    from dsql_migrator.core.job_manager import JobNotFoundError
    from dsql_migrator.ui.validation import ValidationState, _install_poll_timer
    from dsql_migrator.ui.workflow import (
        StepStatus,
        WorkflowState,
        WorkflowStep,
        get_status,
    )

    class _Ui:
        def __init__(self):
            self.timers: list = []

        def timer(self, interval, cb, **kwargs):
            self.timers.append((interval, cb, kwargs))
            return SimpleNamespace(
                classes=lambda *a, **k: None, props=lambda *a, **k: None
            )

        def __getattr__(self, _n):
            return lambda *a, **k: SimpleNamespace(
                __enter__=lambda s: s, __exit__=lambda *e: False,
                classes=lambda *a, **k: None, props=lambda *a, **k: None,
            )

    class _LostJobs:
        def get_status(self, job_id):
            raise JobNotFoundError(job_id)

    class _Session:
        def __init__(self):
            self.workflow = WorkflowState()

        def set_workflow(self, wf):
            self.workflow = wf

    for has_report, expected in ((True, StepStatus.DONE), (False, StepStatus.FAILED)):
        state = ValidationState()
        state.job_id = "v1"
        if has_report:
            state.set_result(_report())
            state.job_id = "v1"  # set_result does not clear the id
        session = _Session()
        refreshed: list = []
        ui = _Ui()
        _install_poll_timer(
            ui, _LostJobs(), session, state,
            refresh=lambda: refreshed.append(True),
        )
        assert ui.timers, "the initial one-shot must be armed"
        ui.timers[0][1]()  # fire the poll with the job record gone

        # It reconciled and did ONE full refresh (a terminal exit installs no timer).
        assert refreshed == [True]
        assert get_status(session.workflow, WorkflowStep.VALIDATION) is expected
        if not has_report:
            assert "job record was lost" in (state.error or "")


def test_cutover_ack_records_the_referential_integrity_outcome() -> None:
    """The decisive audit question: did the target go live with its FKs enforced?

    Reading only the log, an auditor could not tell. The waiver click wrote nothing, the
    acknowledgement never mentioned foreign keys, and an ABSENT apply line is ambiguous
    across four situations: no FKs in the schema, applied, never run, or waived.
    """
    from dsql_migrator.ui.validation import ValidationState, _cutover_integrity_detail

    # 1. Nothing in scope.
    state = ValidationState()
    assert "none in scope" in _cutover_integrity_detail(state, 0)

    # 2. Outstanding and never applied -- must NOT read as done.
    state = ValidationState()
    detail = _cutover_integrity_detail(state, 5)
    assert "NOT applied" in detail and "5 outstanding" in detail

    # 3. Applied cleanly.
    state = ValidationState()
    state.set_cutover_fk_apply((5, 0, 0))
    assert "5/5 applied" in _cutover_integrity_detail(state, 5)

    # 4. Applied with orphan skips / failures -- the shortfall is named.
    state = ValidationState()
    state.set_cutover_fk_apply((3, 1, 1))
    detail = _cutover_integrity_detail(state, 5)
    assert "3/5 applied" in detail
    assert "1 skipped on orphan rows" in detail and "1 failed" in detail

    # 5. Explicitly waived -- the loudest of the four.
    state = ValidationState()
    state.proceed_without_foreign_keys = True
    assert "WAIVED" in _cutover_integrity_detail(state, 5)

    # The identity half rides along.
    state = ValidationState()
    assert "identity sequences not synced" in _cutover_integrity_detail(state, 0)
    state.set_cutover_identity_sync({"db.orders": 42}, None)
    assert "identity sequences synced (1 advanced)" in _cutover_integrity_detail(state, 0)
    state2 = ValidationState()
    state2.set_cutover_identity_sync({}, None)
    assert "nothing to advance" in _cutover_integrity_detail(state2, 0)


def _explain_clicks(ui) -> list:
    return [cb for text, cb in ui.clicks if text == "Explain with AI"]


def test_readiness_checks_offer_explain_with_ai_only_on_rows_that_are_not_green() -> None:
    """Every Failed / Heads-up check gets "Explain with AI"; Passed / N/A never do.

    Uses a real failing report (both tables fail) with reconciliation off and drift
    advanced, so the panel holds exactly: Data identical = Failed, No missing or extra
    records = N/A (turned off), No table errors = Passed, No source drift = Heads-up.
    """
    from dsql_migrator.ui.validation import _render_readiness_checks, summarize_validation

    summary = summarize_validation(_failing_report_for_render())
    opened: list[dict] = []

    # Same keyword-only signature as the real opener in build_validation_screen (no
    # **kwargs), so an unexpected or missing keyword fails here instead of at click time.
    def _strict_provider(
        *, title, subtitle, first_question, facts, scope, scope_id, chip, table=None
    ):
        opened.append(dict(
            title=title, subtitle=subtitle, first_question=first_question, facts=facts,
            scope=scope, scope_id=scope_id, chip=chip, table=table,
        ))

    ui = _ScreenUi()
    _render_readiness_checks(
        ui, summary, _drift_advanced(), diagnose_provider=_strict_provider
    )
    clicks = _explain_clicks(ui)
    # Two non-green rows -> two actions (not four: Passed and N/A rows carry none).
    assert len(clicks) == 2, [t for t, _ in ui.clicks]

    clicks[0]()
    first = opened[-1]
    # Grounded on THIS check: its label, its status and the exact detail on screen.
    assert first["subtitle"] == "Row counts match · cut-over readiness"
    assert '"Row counts match" is Failed' in first["first_question"]
    assert "Readiness check: Row counts match" in first["facts"]
    assert "Status: Failed" in first["facts"]
    assert "0/2 tables matched" in first["facts"]  # the detail line, verbatim
    # ...with the run roll-up as context, in its OWN scope: a check can be amber on a run
    # where every table matched, and the "run" prompt presumes a mismatch to resolve.
    assert "Tables total: 2" in first["facts"]
    assert first["scope"] == "readiness"
    # The chip colour is not the go/no-go, so the facts state the actual readiness and
    # never claim amber means non-blocking.
    assert "Overall cut-over readiness for this run: NOT ready" in first["facts"]
    assert "non-blocking" not in first["facts"]
    assert "Status: Failed (red — a failed check)" in first["facts"]

    clicks[1]()
    second = opened[-1]
    assert "Status: Heads-up (amber — flagged for review)" in second["facts"]
    assert "No source drift since snapshot" in second["first_question"]
    # Each check keeps its own conversation, apart from the other and the whole-run chat.
    assert first["scope_id"] != second["scope_id"]
    assert first["scope_id"].startswith("validation:readiness:")
    assert "validation:run" not in (first["scope_id"], second["scope_id"])


def test_readiness_checks_render_no_ai_action_when_ai_is_off() -> None:
    from dsql_migrator.ui.validation import _render_readiness_checks, summarize_validation

    ui = _ScreenUi()
    _render_readiness_checks(
        ui, summarize_validation(_failing_report_for_render()), _drift_advanced()
    )
    assert _explain_clicks(ui) == []


def test_result_page_threads_the_ai_opener_into_the_readiness_checks() -> None:
    # Wiring: the helper is dead code unless _render_result hands it the provider.
    from dsql_migrator.ui.validation import _render_result

    opened: list[dict] = []
    ui = _ScreenUi()
    _render_result(
        ui, _failing_report_for_render(),
        diagnose_provider=lambda **kw: opened.append(kw),
    )
    for cb in _explain_clicks(ui):
        cb()
    readiness = [kw for kw in opened if kw["scope_id"].startswith("validation:readiness:")]
    assert readiness, [kw["scope_id"] for kw in opened]


def test_the_validation_chat_opener_forwards_the_table_to_the_strategist() -> None:
    """The opener closure must hand ``table`` on to ``stream_validation_chat``.

    The per-table button passes it and the prompt builder uses it, but the closure in
    between is only reachable through a live NiceGUI render -- so dropping it there
    fails NO behavioural test while completely restoring the bug (the chat answers about
    every mismatched table again). Guarded at the source for that reason.
    """
    import inspect

    from dsql_migrator.ui import validation as val

    src = inspect.getsource(val.build_validation_screen)
    opener = src[src.index("def diagnose_provider"):]
    # The kwarg is accepted...
    assert "table=None," in opener.split("):")[0]
    # ...and forwarded into the strategist call, not just swallowed.
    call = opener[opener.index("stream_validation_chat"):]
    assert "table=table," in call.split(")")[0] + ")"


def test_the_ack_and_waiver_are_wired_to_the_log() -> None:
    # Wiring: without these the helper is dead code and the waiver stays invisible.
    import inspect

    from dsql_migrator.ui import validation as val

    src = inspect.getsource(val.build_cutover_screen)
    assert '"foreign keys waived at cut over"' in src
    assert "ActivityStatus.WARNING" in src
    assert "_cutover_integrity_detail(" in src
    # The waiver line must be emitted BEFORE the flag flips, or the detail would read
    # the post-decision state and the count would already be irrelevant.
    waiver = src[src.index("def _proceed_without_fks"):]
    # (G142: the flag flips with its scope, through waive_foreign_keys.)
    assert waiver.index("log_activity") < waiver.index("waive_foreign_keys(")


def test_cancelling_validation_is_recorded_once_from_the_click() -> None:
    """An abandoned verdict must be visible: the cut-over gate reads the last one.

    And the line must live in the CLICK handler -- _is_stopping()/_sync() run on every poll
    tick and would re-log the same request every half-second.
    """
    import inspect

    from dsql_migrator.ui import validation as val

    src = inspect.getsource(val)
    assert '"cancel requested"' in src

    # AST, not a character window: _is_stopping / _sync sit right next to _cancel in the
    # source, so a "nearby text" check cannot tell which function the call is IN -- and
    # WHICH function is the whole point (the poll helpers run every half-second).
    import ast
    import textwrap

    tree = ast.parse(textwrap.dedent(src))
    owners = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        body = ast.get_source_segment(textwrap.dedent(src), node) or ""
        if '"cancel requested"' in body:
            owners.append(node.name)
    # The innermost owner is the one that matters.
    assert "_cancel" in owners, owners
    assert "_is_stopping" not in owners and "_sync" not in owners, owners

    # Read-only is the reassuring half of the message, and it is true of validation.
    i = src.index('"cancel requested"')
    block = src[i:i + 600]
    assert "read only" in block or "read-only" in block
    assert "no verdict is produced" in block


def test_an_extra_target_row_is_not_sent_through_a_reload_that_cannot_fix_it() -> None:
    """The recovery card prescribed a remedy that is arithmetically incapable of working.

    Rows on the target that are not on the source are the signature of a DELETE that never
    applied. The card's only non-quarantine branch told the operator to "Re-run Full Load +
    CDC to backfill the gap … The Full Load is idempotent (INSERT ... ON CONFLICT) — it only
    fills missing rows" -- which is exactly why it cannot remove one. Following it means ~30
    minutes of reload to reach the identical mismatch.
    """
    from dsql_migrator.ui.validation import _render_recovery_section

    ui = _CopyUi()
    _render_recovery_section(
        ui, _release_summary(is_match=False, mismatched=1, extra=1), _drift_na()
    )
    body = ui.body()
    # The remedy that cannot work must NOT be the guidance here.
    assert "Re-run Full Load + CDC to backfill the gap" not in body
    # The instruction, not the phrase: this branch itself explains that a reload only
    # FILLS rows, which is WHY it cannot clear an extra one -- so what must be absent is
    # being told to go and do it.
    assert "Backfill them by re-running the migration" not in body
    # It states the state, the count, why a reload will not clear it, and the remedy that
    # will (a DROP + reload of that table).
    assert "a delete never landed" in body
    assert "1 row(s) exist on the target and not on the source" in body
    assert "never removes one" in body
    assert "DROP" in body
    # ...and names the likely cause, because an extra row is otherwise undiagnosable.
    assert "REPLICA IDENTITY" in body
    assert "dead-letter" in body
    # BOTH causes, because this signature has a second one that is not a defect at all and
    # is the likelier on a PostgreSQL start that re-snapshotted: rows deleted on the source
    # between the Full Load and the CDC start were never streamed as deletes, since a fresh
    # snapshot only reports rows that still exist. Asserting one cause in the header sent
    # that operator hunting a REPLICA IDENTITY bug that was not there.
    # Assert the clause that INTRODUCES the second cause, not only its tail: dropping the
    # opening sentence alone would otherwise leave the rest of the paragraph matching while
    # the operator no longer learns that a benign explanation exists.
    assert "benign cause with the same signature" in body
    assert "re-snapshotted" in body
    assert "only reports rows that still exist" in body
    assert "activity log" in body, "the operator needs a way to tell which cause applies"

    # The ordinary missing-rows gap keeps the reload runbook, unchanged.
    plain = _CopyUi()
    _render_recovery_section(
        plain, _release_summary(is_match=False, mismatched=1), _drift_na()
    )
    assert "Re-run Full Load + CDC to backfill the gap" in plain.body()

    # A fully-explained quarantine gap still wins over the extra-row branch: those rows hit
    # a permanent limit and "accept or shrink" remains the honest advice.
    explained = _CopyUi()
    _render_recovery_section(
        explained,
        _release_summary(is_match=False, mismatched=1, explained=("app.t",), rows=3),
        _drift_na(),
    )
    assert "can't be stored as-is" in explained.body()


def test_has_extra_target_rows_is_the_pure_signal() -> None:
    from dsql_migrator.ui.validation import ValidationSummary  # noqa: F401

    assert _release_summary(is_match=False, extra=2).has_extra_target_rows is True
    assert _release_summary(is_match=False, extra=0).has_extra_target_rows is False
    assert _release_summary(is_match=True).has_extra_target_rows is False


# ---------------------------------------------------------------------------
# The verdict must disclose what it did NOT cover (false-reassurance guards)
# ---------------------------------------------------------------------------


def _coverage_report(
    *,
    fast_sweep: int = 0,
    reconciled: int = 0,
    composite_pk: int = 0,
    excluded: dict[str, tuple[str, ...]] | None = None,
) -> ValidationReport:
    """A CHECKSUM report with a chosen mix of coverage shortfalls."""
    items: list[TableValidationResult] = []
    for i in range(fast_sweep):
        items.append(
            TableValidationResult(
                table=f"swept{i}", source_row_count=5, target_row_count=5,
                row_count_match=True, matched=True, deep_checks_skipped=True,
            )
        )
    for i in range(reconciled):
        items.append(
            TableValidationResult(
                table=f"recon{i}", source_row_count=5, target_row_count=5,
                row_count_match=True, matched=True,
                reconcile=ReconcileResult(
                    pk_column="id", source_count=5, target_count=5, consistent=True
                ),
            )
        )
    for i in range(composite_pk):
        items.append(
            TableValidationResult(
                table=f"composite{i}", source_row_count=5, target_row_count=5,
                row_count_match=True, matched=True,
            )
        )
    for table, cols in (excluded or {}).items():
        items.append(
            TableValidationResult(
                table=table, source_row_count=5, target_row_count=5,
                row_count_match=True, matched=True,
                migration_excluded_columns=cols,
            )
        )
    return ValidationReport.build(mode=ValidationMode.CHECKSUM, items=items)


def test_a_verdict_that_covered_everything_discloses_nothing() -> None:
    """No caveat clause when the verdict really is as strong as it reads."""
    from dsql_migrator.ui.validation import verdict_evidence_caveats

    report = _coverage_report(reconciled=3)
    assert verdict_evidence_caveats(summarize_validation(report), report) == ""


def test_a_fast_sweep_verdict_says_how_many_tables_were_count_only() -> None:
    """The line an auditor attaches to a ticket must be falsifiable from the log.

    A fast sweep skips the checksum for every table whose counts agree, yet the verdict
    still named the REQUESTED mode -- so 10 of 11 tables compared by ``COUNT(*)`` alone
    produced the identical "CHECKSUM verdict: MATCH … ready for cut-over" as a fully
    value-compared run.
    """
    from dsql_migrator.ui.validation import verdict_evidence_caveats

    report = _coverage_report(fast_sweep=10, reconciled=1)
    caveat = verdict_evidence_caveats(summarize_validation(report), report)
    assert "10/11" in caveat, caveat
    assert "ROW COUNT" in caveat, caveat
    assert "swept0" in caveat, caveat


def test_reconcile_coverage_is_disclosed_when_it_could_not_cover_every_table() -> None:
    """"0 missing / 0 extra" fires as soon as ONE table reconciled."""
    from dsql_migrator.ui.validation import verdict_evidence_caveats

    report = _coverage_report(reconciled=1, composite_pk=9)
    caveat = verdict_evidence_caveats(summarize_validation(report), report)
    assert "1/10" in caveat, caveat
    assert "composite" in caveat, caveat


def test_an_excluded_column_is_disclosed_on_the_verdict_itself() -> None:
    """v0.1.491 disclosed exclusions in the report and the panel, but not in the log."""
    from dsql_migrator.ui.validation import verdict_evidence_caveats

    report = _coverage_report(
        reconciled=1, excluded={"product_media": ("content",)}
    )
    caveat = verdict_evidence_caveats(summarize_validation(report), report)
    assert "EXCLUDED" in caveat, caveat
    assert "product_media (content)" in caveat, caveat
    assert "not written, so not value-compared" in caveat, caveat
    assert "NULL not proven" in caveat, caveat  # a report without a proof says so


def test_the_caveat_is_bounded_so_it_survives_the_detail_truncation() -> None:
    """A silent truncation would itself be a false reassurance (500-char cap)."""
    from dsql_migrator.core.activity_log import _MAX_DETAIL_CHARS
    from dsql_migrator.ui.validation import verdict_evidence_caveats

    report = _coverage_report(fast_sweep=200, reconciled=1, composite_pk=200)
    caveat = verdict_evidence_caveats(summarize_validation(report), report)
    assert "more" in caveat, "a capped list must say how many it dropped"
    assert len(caveat) < _MAX_DETAIL_CHARS, len(caveat)


def test_both_verdict_and_cutover_lines_carry_the_disclosure() -> None:
    """Wiring: the helper is dead code unless both audit lines call it.

    The verdict line and the cut-over acknowledgement are the two places an auditor
    reads a go/no-go, so one of them disclosing is not enough.
    """
    import ast
    import inspect

    from dsql_migrator.ui import cutover
    from dsql_migrator.ui import validation as val

    # The verdict line is Validation's (ui/validation.py), the acknowledgement Cut over's
    # (ui/cutover.py): both modules are read.
    sources = [inspect.getsource(module) for module in (val, cutover)]
    callers = {
        node.name
        for source in sources
        for node in ast.walk(ast.parse(source))
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(c, ast.Call)
            and isinstance(c.func, ast.Name)
            and c.func.id == "verdict_evidence_caveats"
            for c in ast.walk(node)
        )
    }
    assert callers, "verdict_evidence_caveats is never called"
    src = "".join(sources)
    # Both log details must be built from it.
    for marker in ("NOT covered:", "NOT covered by validation:"):
        assert marker in src, f"{marker} missing -- a verdict line is not disclosing"


def test_stripped_foreign_keys_are_not_reported_as_none_in_scope() -> None:
    """``preserve_foreign_keys=False`` is the fact an auditor most needs, and it read as 0.

    The operator's documented opt-out leaves the target live with NO foreign keys, but it
    reaches the count as a plain ``0`` -- indistinguishable from a schema that had none,
    so the cut-over line said "foreign keys: none in scope".
    """
    from dsql_migrator.ui.validation import _cutover_integrity_detail

    state = ValidationState()
    detail = _cutover_integrity_detail(state, 0, fks_stripped=True)
    assert "STRIPPED" in detail, detail
    assert "application's job" in detail, detail
    assert "none in scope" not in detail, detail


def test_unreadable_schema_state_is_not_reported_as_none_in_scope() -> None:
    """The other ambiguous zero: the state the count reads is simply absent."""
    from dsql_migrator.ui.validation import _cutover_integrity_detail

    detail = _cutover_integrity_detail(ValidationState(), 0, inputs_missing=True)
    assert "NOT KNOWN" in detail, detail
    assert "none in scope" not in detail, detail


def test_a_genuinely_fk_free_schema_still_says_none_in_scope() -> None:
    # The reassuring wording is correct for exactly one of the three zeros.
    from dsql_migrator.ui.validation import _cutover_integrity_detail

    assert "none in scope" in _cutover_integrity_detail(ValidationState(), 0)


def test_cutover_foreign_keys_stripped_reads_the_conversion_toggle() -> None:
    from dsql_migrator.ui.validation import _cutover_foreign_keys_stripped

    class _State:
        def __init__(self, preserve: bool) -> None:
            self.preserve_foreign_keys = preserve

    class _Store:
        def __init__(self, state) -> None:
            self._state = state

        def get(self, _sid):
            return self._state

    assert _cutover_foreign_keys_stripped(_Store(_State(False)), "s") is True
    assert _cutover_foreign_keys_stripped(_Store(_State(True)), "s") is False
    # An ABSENT state must never be reported as a deliberate strip.
    assert _cutover_foreign_keys_stripped(_Store(None), "s") is False
    assert _cutover_foreign_keys_stripped(None, "s") is False


def test_the_cutover_ack_passes_both_ambiguity_predicates() -> None:
    """Wiring: the new branches are dead unless the ack line supplies them."""
    import inspect

    from dsql_migrator.ui import cutover

    src = inspect.getsource(cutover)  # the ack line is the Cut over screen's
    assert "inputs_missing=_cutover_gate_inputs_missing(" in src
    assert "fks_stripped=_cutover_foreign_keys_stripped(" in src


def test_readiness_facts_carry_the_known_dropped_rows_cause() -> None:
    # When the whole gap is rows the migration dropped, the check's detail omits the cause
    # (a lead-in states it once), so the chat would see an amber check with no reason.
    from types import SimpleNamespace

    from dsql_migrator.ui.validation import _readiness_check_facts, summarize_validation

    base = summarize_validation(_failing_report_for_render())
    summary = SimpleNamespace(**{
        **{k: getattr(base, k) for k in base.__dataclass_fields__},
        "quarantine_explained_tables": ("ecommerce.product_media",),
        "quarantine_explained_rows": 3,
    })
    summary.unexplained_mismatched_tables = 0
    facts = _readiness_check_facts("Data identical", "Heads-up", "d", summary, _drift_na())
    assert "knowingly dropped" in facts and "3 in ecommerce.product_media" in facts
    assert "every affected table" in facts


# --- FK scope = the migrated selection (LIVE 8 / 4-5: 'this schema has 1 preserved
# foreign key' for a migration whose tables have none) ---------------------------------


def _fk_scope_stores(inv):
    from types import SimpleNamespace

    eval_store = SimpleNamespace(get_or_create=lambda sid: SimpleNamespace(result=SimpleNamespace(inventory=inv)))
    conv_store = SimpleNamespace(get=lambda sid: SimpleNamespace(preserve_foreign_keys=True, edited_target_ddls={}))
    return eval_store, conv_store


def _fk_scope_inventory():
    from dsql_migrator.core.models import ColumnDef

    inv = _fk_inventory()  # orders(uid) -> users
    from dsql_migrator.core.models import TableDef

    inv.tables.append(TableDef(name="plain", columns=[ColumnDef(name="id", mysql_type="int")], primary_key=["id"]))
    return inv


def test_cutover_pending_foreign_keys_counts_only_the_migrated_selection() -> None:
    from types import SimpleNamespace

    from dsql_migrator.core.models import TableSelection
    from dsql_migrator.ui.validation import _cutover_pending_foreign_keys

    session = SimpleNamespace(source_config=None)
    eval_store, conv_store = _fk_scope_stores(_fk_scope_inventory())

    def ms(tables):
        return SimpleNamespace(selection=TableSelection(selected_tables=tables))

    assert _cutover_pending_foreign_keys(session, eval_store, conv_store, "s", migration_state=ms(["plain"])) == 0
    assert _cutover_pending_foreign_keys(session, eval_store, conv_store, "s", migration_state=ms(["orders"])) == 1
    assert _cutover_pending_foreign_keys(session, eval_store, conv_store, "s", migration_state=ms([])) == 1
    assert _cutover_pending_foreign_keys(session, eval_store, conv_store, "s") == 1


def test_run_cutover_foreign_keys_never_alters_a_table_outside_the_selection(monkeypatch) -> None:
    from types import SimpleNamespace

    import dsql_migrator.ui.cutover as uic
    from dsql_migrator.core.models import (
        SourceConnectionConfig, SourceType, TableSelection, TargetConnectionConfig,
    )
    from dsql_migrator.ui.validation import ValidationState, _run_cutover_foreign_keys

    eval_store, conv_store = _fk_scope_stores(_fk_scope_inventory())
    session = SimpleNamespace(
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"),
        aws_profile=None, source_config=SourceConnectionConfig(host="h", database="d", source_type=SourceType.MYSQL))
    captured = []

    def _fake_apply(conversions, connection_factory, child_pk_columns=None, **_kw):
        captured.append(sorted(t for t, c in conversions.items() if c.foreign_key_ddls))
        return (len(captured[-1]), 0, 0)

    monkeypatch.setattr(uic, "apply_preserved_foreign_keys", _fake_apply)
    monkeypatch.setattr("dsql_migrator.core.target_connection.DsqlConnector",
                        lambda *a, **k: SimpleNamespace(connect=lambda: object()))
    for tables, expected in ((["plain"], []), (["plain", "orders"], ["orders"]), (None, ["orders"])):
        ms = None if tables is None else SimpleNamespace(selection=TableSelection(selected_tables=tables))
        _run_cutover_foreign_keys(session, ValidationState(), eval_store=eval_store, conversion_store=conv_store,
                                  session_id="s", job_manager=None, refresh=lambda: None, migration_state=ms)
        assert captured[-1] == expected, (tables, captured)


def test_cutover_screen_scopes_every_foreign_key_count_to_the_migration_selection() -> None:
    import inspect

    from dsql_migrator.ui.validation import build_cutover_screen

    src = inspect.getsource(build_cutover_screen)
    assert src.count("migration_state=migration_state") >= 4  # ack, provider, count, identity


def test_the_interrupted_notice_survives_validations_own_one_shot_refresh() -> None:
    """Review round 2: the orphan reconcile (IN_PROGRESS, no job, no report -> NOT_STARTED)
    drew the "Previous validation was interrupted" notice from a per-render local, then
    armed its own one-shot refresh -- whose pass no longer reconciles, so the notice
    flashed for ~50 ms. It is drawn from a state flag now, cleared by the next run."""
    import inspect

    from dsql_migrator.ui import validation as module

    state = module.ValidationState()
    assert state.interrupted_by_restart is False
    state.interrupted_by_restart = True
    state.clear_outputs()  # a (re-)run starts
    assert state.interrupted_by_restart is False

    src = inspect.getsource(module.build_validation_screen)
    orphan = src[src.index("# No live job and no result."):]
    orphan = orphan[: orphan.index("if _reconciled_late:")]
    assert "validation_state.interrupted_by_restart = True" in orphan
    flag_gate = "if status is StepStatus.NOT_STARTED and validation_state.interrupted_by_restart:"
    assert flag_gate in orphan
    # the notice is rendered only under the flag gate, not inside the reconcile branch
    assert orphan.index('header="Previous validation was interrupted"') > orphan.index(flag_gate)



def test_an_orphaned_run_whose_job_ended_keeps_its_real_outcome_not_a_restart_notice() -> None:
    """Review round 3: the orphan branch (IN_PROGRESS, no live job, no report) also catches
    a job that FAILED or was CANCELLED while no poll timer ran (it dies on navigation).
    With the persistent flag that read as "interrupted by a restart" and hid the real
    error. Only a missing job record is a restart now."""
    from types import SimpleNamespace

    from dsql_migrator.core.job_manager import JobNotFoundError
    from dsql_migrator.ui import validation as module
    from dsql_migrator.ui.workflow import StepStatus

    class _Jobs:
        def __init__(self, status=None):
            self._status = status

        def get_status(self, _job_id):
            if self._status is None:
                raise JobNotFoundError("gone")
            return SimpleNamespace(status=self._status)

    state = module.ValidationState()
    assert module._ended_job_step_status(_Jobs("FAILED"), state) is None  # no job id yet
    state.job_id = "v-1"
    assert module._ended_job_step_status(_Jobs("FAILED"), state) is StepStatus.FAILED
    assert module._ended_job_step_status(_Jobs("CANCELLED"), state) is StepStatus.NOT_STARTED
    assert module._ended_job_step_status(_Jobs(None), state) is None  # record gone: restart

    import inspect

    orphan = inspect.getsource(module.build_validation_screen)
    orphan = orphan[orphan.index("# No live job and no result."):]
    orphan = orphan[: orphan.index("if _reconciled_late:")]
    assert orphan.index("set_error(") < orphan.index("validation_state.interrupted_by_restart = True")
    assert "if ended is None or ended is StepStatus.DONE:" in orphan


# ---------------------------------------------------------------------------
# G1: tables CDC dead-lettered a change for are compared by CHECKSUM
# ---------------------------------------------------------------------------


class _ModeAwareValidator:
    """Answers per requested table and mode: a CHECKSUM (deep) compare proves the values."""

    def __init__(self, on_call=None) -> None:
        self.calls: list[dict] = []
        self.on_call = on_call

    def validate(self, source, target, tables, mode=ValidationMode.ROW_COUNT, *,
                 watermark=None, check_orphans=False, reconcile=False, should_cancel=None,
                 on_progress=None, max_workers=1, deep_only_on_count_mismatch=False,
                 quarantined_by_table=None):
        self.calls.append({
            "tables": [t.name for t in tables], "mode": mode, "check_orphans": check_orphans,
            "reconcile": reconcile, "deep_only": deep_only_on_count_mismatch,
        })
        if self.on_call is not None:
            self.on_call(len(self.calls))
        deep = mode is ValidationMode.CHECKSUM and not deep_only_on_count_mismatch
        return ValidationReport.build(mode=mode, items=[
            TableValidationResult(
                table=t.name, source_row_count=1, target_row_count=1, row_count_match=True,
                checksum_match=True if deep else None, matched=True,
                deep_checks_skipped=mode is ValidationMode.CHECKSUM and not deep,
            )
            for t in tables
        ])


def _g1_screen(
    monkeypatch, validator, *, ledger_tables=("orders",), ui=None, cdc=False, sync=None
):
    import sys
    import types
    from types import SimpleNamespace

    from dsql_migrator.core.cdc import CdcConnectorError
    from dsql_migrator.core.models import AssessmentReport, TargetInventory
    from dsql_migrator.ui import validation as _v
    from dsql_migrator.ui.data_migration import DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    logged: list[dict] = []
    monkeypatch.setattr(
        _v, "log_activity", lambda _c, action, **kw: logged.append({"action": action, **kw})
    )
    store, eval_store, mstore, vstore = (
        SessionStore(), EvaluationStore(), DataMigrationStore(), ValidationStore()
    )
    manager = JobManager()
    session = store.get_or_create("g1")
    session.set_source(SourceConnectionConfig(host="db", database="app"), SecretValue("pw"))
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    eval_store.get_or_create("g1").set_result(EvaluationResult(
        inventory=_inventory(), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(), target_conflicts=[]))
    if cdc:
        from dsql_migrator.ui.data_migration import MigrationType

        session.set_migration_type(MigrationType.FULL_LOAD_AND_CDC)
    if ui is not None:
        # build_validation_screen imports ``nicegui.ui`` when it is built.
        fake = types.ModuleType("nicegui")
        fake.ui = ui  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "nicegui", fake)
    mstate = mstore.get_or_create("g1")
    if ledger_tables:
        mstate.fold_cdc_dlq_ledger([
            CdcConnectorError(table=name, message=f"DLQ offset={i}: boom")
            for i, name in enumerate(ledger_tables)
        ])
    content, runner = build_validation_screen(
        store, "g1", job_manager=manager, eval_store=eval_store, migration_store=mstore,
        validation_store=vstore, validator_factory=lambda _i: validator,
        sync_sequences=sync or (lambda names, *, connection_factory, **_kw: {}),
    )
    vstate = vstore.get_or_create("g1")

    def run():
        runner()
        assert vstate.job_id is not None
        assert manager.wait(vstate.job_id, timeout=5.0) is True

    return SimpleNamespace(content=content, run=run, vstate=vstate, mstate=mstate,
                           manager=manager, logged=logged, session=session)


def _g1_detail(logged, action):
    (entry,) = [e for e in logged if e["action"] == action]
    return entry["detail"]


def test_a_row_count_run_also_compares_dead_lettered_tables_by_checksum(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    assert [c["mode"] for c in fake.calls] == [ValidationMode.ROW_COUNT, ValidationMode.CHECKSUM]
    assert fake.calls[1]["tables"] == ["orders"] and fake.calls[1]["check_orphans"] is False
    report = s.vstate.result
    assert report.mode is ValidationMode.ROW_COUNT  # the run's mode is kept
    by_name = {i.table: i for i in report.items}
    assert by_name["orders"].checksum_match is True
    assert by_name["customers"].checksum_match is None
    run_start = s.vstate.compared_run_start
    assert s.vstate.compared_overrides["orders"] >= run_start
    assert "also compared by CHECKSUM: orders" in _g1_detail(s.logged, "validation started")
    completed = _g1_detail(s.logged, "validation completed")
    assert "CHECKSUM pass for tables with dead-lettered CDC changes: orders" in completed


def test_a_checksum_run_makes_no_second_pass_unless_it_was_a_fast_sweep(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.mode = ValidationMode.CHECKSUM
    s.run()
    assert len(fake.calls) == 1
    assert "also compared by CHECKSUM" not in _g1_detail(s.logged, "validation started")

    sweep = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, sweep)
    s.vstate.mode = ValidationMode.CHECKSUM
    s.vstate.deep_only_on_count_mismatch = True
    s.run()
    assert [c["deep_only"] for c in sweep.calls] == [True, False]
    assert sweep.calls[1]["tables"] == ["orders"]


def test_a_dead_letter_folded_during_the_run_joins_the_checksum_pass(monkeypatch) -> None:
    from dsql_migrator.core.cdc import CdcConnectorError

    holder: dict = {}

    def _on_call(n):
        if n == 1:
            holder["s"].mstate.fold_cdc_dlq_ledger(
                [CdcConnectorError(table="customers", message="DLQ offset=9: late")]
            )

    fake = _ModeAwareValidator(on_call=_on_call)
    holder["s"] = s = _g1_screen(monkeypatch, fake)
    s.run()
    assert sorted(fake.calls[1]["tables"]) == ["customers", "orders"]


def test_a_cancel_during_the_checksum_pass_stores_no_report(monkeypatch) -> None:
    from dsql_migrator.core.validator import ValidationCancelled

    def _on_call(n):
        if n == 2:
            raise ValidationCancelled()

    s = _g1_screen(monkeypatch, _ModeAwareValidator(on_call=_on_call))
    s.run()
    assert s.vstate.result is None


def test_an_empty_ledger_runs_exactly_as_before(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake, ledger_tables=())
    s.run()
    assert len(fake.calls) == 1 and s.vstate.compared_overrides == {}
    assert _g1_detail(s.logged, "validation started").endswith("table(s), source vs target")
    assert "; ready for cut-over" in _g1_detail(s.logged, "validation completed")


def test_a_recheck_of_a_dead_lettered_table_upgrades_to_checksum(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.set_result(ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[TableValidationResult(table=n, source_row_count=1, target_row_count=1,
                                     row_count_match=True, matched=True)
               for n in ("orders", "customers")],
        orphan_check_performed=True, reconcile_requested=True,
    ))
    recheck = _recheck_closure(s.content)
    recheck(["orders"])
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    call = fake.calls[-1]
    assert call["mode"] is ValidationMode.CHECKSUM
    assert call["reconcile"] is True and call["check_orphans"] is True  # from the report
    recheck(["customers"])  # not in the ledger: the report's mode
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    assert fake.calls[-1]["mode"] is ValidationMode.ROW_COUNT


_UNSET = object()


def _g1_gate(report, *, ledger_tables=("orders",), run_start=None, cdc_start=_UNSET,
             history_from_ms=None):
    from datetime import timedelta

    from dsql_migrator.core.models import CdcDlqLedgerEntry
    from dsql_migrator.ui.cdc_dlq_gate import cdc_dlq_cutover_gate

    t = datetime(2026, 9, 1, 11, 0, tzinfo=timezone.utc)
    return cdc_dlq_cutover_gate(
        ledger={n: CdcDlqLedgerEntry(count=2, last_at=t) for n in ledger_tables},
        cdc_in_use=True, cdc_evidence=True, check_reads=False, report=report,
        release="clean", compared_run_start=run_start or t + timedelta(minutes=5),
        # A pipeline this session started (its CDC start is known), so the dead-letter
        # history is not in question here -- see the attached-pipeline tests for that.
        cdc_start=cdc_start if cdc_start is not _UNSET else t - timedelta(hours=1),
        history_from_ms=history_from_ms,
    )


def _g1_render(report, gate, **kw):
    import sys
    import types

    from dsql_migrator.ui.validation import _render_result

    recorder = _ScreenUi()
    fake = types.ModuleType("nicegui")
    fake.ui = recorder  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        _render_result(recorder, report, cdc_gate=gate, **kw)
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    return recorder


def _g1_match_report(*, checksum=None):
    return ValidationReport.build(
        mode=ValidationMode.ROW_COUNT if checksum is None else ValidationMode.CHECKSUM,
        items=[TableValidationResult(table=n, source_row_count=1, target_row_count=1,
                                     row_count_match=True, checksum_match=checksum,
                                     matched=True)
               for n in ("orders", "customers")],
    )


def test_a_matching_report_is_not_ready_while_a_dead_lettered_table_needs_checksum() -> None:
    report = _g1_match_report()
    picked: list = []
    ui = _g1_render(report, _g1_gate(report), recheck_provider=picked.append)
    body = ui.body()
    assert "Tables match — cut over waits for a CHECKSUM re-check of 1 table(s)" in body
    assert "Ready for cut-over" not in ui.texts
    assert "orders (2)" in body
    (click,) = [cb for text, cb in ui.clicks if text == "Re-check 1 table(s) with CHECKSUM"]
    click()
    assert picked == [["orders"]]
    # Withheld while a comparison runs (no provider).
    busy = _g1_render(report, _g1_gate(report), recheck_provider=None)
    assert "Re-check 1 table(s) with CHECKSUM" not in busy.texts


def test_a_dead_lettered_table_missing_from_the_report_has_its_own_hold() -> None:
    report = _g1_match_report(checksum=True)
    ui = _g1_render(report, _g1_gate(report, ledger_tables=("app.gone",)))
    assert (
        "Tables match — 1 table(s) with dead-lettered CDC changes are not in this report"
        in ui.body()
    )
    assert "Ready for cut-over" not in ui.texts


def test_a_resolved_gate_names_the_tables_in_the_green_verdict() -> None:
    report = _g1_match_report(checksum=True)
    ui = _g1_render(report, _g1_gate(report))
    assert "Ready for cut-over" in ui.texts
    assert (
        "CDC dead-lettered changes for orders (2); each has since matched in a CHECKSUM "
        "comparison started after its last dead-lettered record." in ui.body()
    )
    plain = _g1_render(report, None)  # no gate: exactly as before
    assert "dead-lettered" not in plain.body()


def test_the_options_say_dead_lettered_tables_are_also_compared_by_checksum() -> None:
    from dsql_migrator.ui.validation import _render_options

    ui = _ScreenUi()
    _render_options(ui, ValidationState(), StepStatus.DONE, cdc_checksum_tables=("orders",))
    assert any("whatever mode you pick, this run also compares them by CHECKSUM" in t
               for t in ui.texts)
    quiet = _ScreenUi()
    _render_options(quiet, ValidationState(), StepStatus.DONE)
    assert not any("CHECKSUM, because a row count" in t for t in quiet.texts)


class _ChecksumCannotFinish(_ModeAwareValidator):
    """The CHECKSUM of ``orders`` errors the way a whole-table hash over Aurora DSQL's
    transaction limit does; everything else answers like ``_ModeAwareValidator``."""

    def validate(self, source, target, tables, mode=ValidationMode.ROW_COUNT, **kw):
        report = super().validate(source, target, tables, mode, **kw)
        if mode is not ValidationMode.CHECKSUM:
            return report
        items = [
            TableValidationResult(
                table=i.table, source_row_count=0, target_row_count=0,
                row_count_match=False, matched=False,
                error="QueryCanceled: transaction age limit of 300s exceeded",
            )
            if i.table == "orders"
            else i
            for i in report.items
        ]
        return ValidationReport.build(mode=mode, items=items)


def test_a_dead_lettered_table_whose_checksum_cannot_finish_is_shown_its_exit(monkeypatch) -> None:
    from dsql_migrator.ui.cdc_dlq_gate import cdc_dlq_gate_for
    from dsql_migrator.ui.validation import cutover_release_state, summarize_validation

    s = _g1_screen(monkeypatch, _ChecksumCannotFinish())
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    report = s.vstate.result
    summary = summarize_validation(report)
    release = cutover_release_state(summary, gap_accepted=False)
    gate = cdc_dlq_gate_for(s.mstate, s.vstate, cdc_in_use=True, release=release,
                            summary=summary, check_reads=False)
    assert release == "blocked"  # the hold itself stays: the values are unproven
    assert [i.reason for i in gate.issues] == ["not-matched"] and not gate.can_waive
    body = _g1_render(report, gate, recheck_provider=lambda _t: None).body()
    assert "Validation could not finish comparing 1 table(s) with dead-lettered CDC changes" in body
    assert "turn its chip off under Objects to validate and re-run Validation" in body
    # G138: a composite key is paged now; the notice points at the table's own error.
    assert "(each table's error says why)" in body
    assert "composite" not in body and "one statement" not in body
    # ...and that exit really is waivable on Cut over.
    s.vstate.table_exclude = {"orders"}
    s.run()
    summary = summarize_validation(s.vstate.result)
    release = cutover_release_state(summary, gap_accepted=False)
    left_out = cdc_dlq_gate_for(s.mstate, s.vstate, cdc_in_use=True, release=release,
                                summary=summary, check_reads=False)
    assert release == "clean"
    assert [i.reason for i in left_out.issues] == ["not-validated"] and left_out.can_waive


def test_a_mismatch_never_gets_the_unexplained_checksum_button() -> None:
    def _row(name, *, ok):
        return TableValidationResult(
            table=name, source_row_count=5, target_row_count=5 if ok else 4,
            row_count_match=ok, matched=ok,
        )

    # (a) the dead-lettered table itself mismatches: its per-row Re-check is the action.
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT, items=[_row("orders", ok=False), _row("customers", ok=True)]
    )
    ui = _g1_render(report, _g1_gate(report), recheck_provider=lambda _t: None)
    assert "Not ready for cut-over" in ui.texts
    assert "Re-check 1 table(s) with CHECKSUM" not in ui.texts
    assert [t for t, _cb in ui.clicks if t == "Re-check"] == ["Re-check"]
    # (b) another table fails; the dead-lettered one matched by row count. The button
    # would have re-checked the PASSING table right under a red verdict.
    report = ValidationReport.build(
        mode=ValidationMode.ROW_COUNT, items=[_row("orders", ok=False), _row("customers", ok=True)]
    )
    gate = _g1_gate(report, ledger_tables=("customers",))
    assert gate.recheckable == ("customers",)
    ui = _g1_render(report, gate, recheck_provider=lambda _t: None)
    assert "Re-check 1 table(s) with CHECKSUM" not in ui.texts


def test_a_mixed_recheck_compares_only_the_dead_lettered_table_by_checksum(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.set_result(ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[TableValidationResult(table=n, source_row_count=1, target_row_count=2,
                                     row_count_match=False, matched=False)
               for n in ("orders", "customers")],
        orphan_check_performed=True, reconcile_requested=True,
    ))
    recheck = _recheck_closure(s.content)
    recheck(["orders", "customers"])  # e.g. "Re-check all 2 tables"
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    assert [(c["tables"], c["mode"]) for c in fake.calls] == [
        (["orders"], ValidationMode.CHECKSUM),
        (["customers"], ValidationMode.ROW_COUNT),
    ]
    assert all(c["reconcile"] and c["check_orphans"] for c in fake.calls)  # from the report
    by_name = {i.table: i for i in s.vstate.result.items}
    assert by_name["orders"].checksum_match is True
    assert by_name["customers"].checksum_match is None
    assert s.vstate.rechecked_tables == ("customers", "orders")


def test_the_extra_checksum_pass_never_repeats_the_orphan_scan(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.vstate.check_orphans = True
    s.run()
    assert fake.calls[0]["check_orphans"] is True
    assert fake.calls[1]["check_orphans"] is False and fake.calls[1]["tables"] == ["orders"]


def test_a_mismatched_dead_lettered_table_gets_no_checksum_pass(monkeypatch) -> None:
    class _OrdersShort(_ModeAwareValidator):
        def validate(self, source, target, tables, mode=ValidationMode.ROW_COUNT, **kw):
            report = super().validate(source, target, tables, mode, **kw)
            return ValidationReport.build(mode=mode, items=[
                TableValidationResult(table="orders", source_row_count=2, target_row_count=1,
                                      row_count_match=False, matched=False)
                if i.table == "orders" else i
                for i in report.items
            ])

    fake = _OrdersShort()
    s = _g1_screen(monkeypatch, fake)
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    assert len(fake.calls) == 1  # a known mismatch is not hashed on top


class _TimerUi(_ScreenUi):
    def __init__(self) -> None:
        super().__init__()
        self.timers: list = []

    def timer(self, interval, callback, *_a, **_k):
        self.timers.append(callback)
        return self._El(self)


def test_the_validation_screen_wires_the_dead_letter_gate(monkeypatch) -> None:
    """End to end through ``content``: the Options hint, the one background read, the hold
    verdict with its button, and the "cut over held" log clause."""
    ui = _TimerUi()
    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=("orders", "app.gone"),
                   ui=ui, cdc=True)
    s.mstate.set_cdc_ops_window_start(datetime.now(timezone.utc))
    s.content(lambda: None)
    assert "whatever mode you pick, this run also compares them by CHECKSUM" in ui.body()
    assert len(ui.timers) == 1  # one background dead-letter read, armed, not run
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    completed = _g1_detail(s.logged, "validation completed")
    assert "; cut over held:" in completed and "app.gone" in completed
    assert "; ready for cut-over" not in completed
    ui.texts.clear()
    ui.clicks.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" not in ui.texts
    assert "Tables match — cut over waits for a CHECKSUM re-check of 1 table(s)" in ui.texts
    assert "Re-check 1 table(s) with CHECKSUM" in [t for t, _cb in ui.clicks]


def test_an_attached_pipeline_tells_validation_cut_over_needs_a_full_checksum(monkeypatch) -> None:
    """Validation said a green "Ready" while Cut over held on a history only a full
    CHECKSUM run can clear."""
    ui = _TimerUi()
    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=(), ui=ui, cdc=True)
    s.mstate.set_cdc_connector_names(["sink"])  # attached: the CDC start is unknown
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.content(lambda: None)
    assert "Cut over also needs one CHECKSUM run of every table" in ui.body()
    s.run()
    assert "; cut over held: the CDC dead-letter history can't be confirmed" in _g1_detail(
        s.logged, "validation completed"
    )
    ui.texts.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" not in ui.texts
    assert "Tables match — cut over waits for one CHECKSUM run of every table" in ui.texts
    # With CHECKSUM picked (and Fast sweep off) the hint has nothing to add.
    s.vstate.mode = ValidationMode.CHECKSUM
    ui.texts.clear()
    s.content(lambda: None)
    assert "Cut over also needs one CHECKSUM run of every table" not in ui.body()


# ---------------------------------------------------------------------------
# G2: re-keyed PostgreSQL tables whose REPLICA IDENTITY dropped below FULL
# ---------------------------------------------------------------------------


def _g2_finding(*, first=None, restored=None, key=("tenant_id", "id"), pk=("id",)):
    from datetime import timedelta

    from dsql_migrator.core.models import CdcReplicaIdentityFinding

    now = datetime.now(timezone.utc)
    return CdcReplicaIdentityFinding(
        key_columns=list(key), primary_key=list(pk), identity="d",
        first_weak_at=first or now - timedelta(hours=4),
        restored_at=restored, restored_by="full" if restored is not None else None,
    )


def _g2_probe(tables, *, identity="f", ago=None, ok=True, error_class=None):
    from datetime import timedelta

    from dsql_migrator.core.cdc_pg_slot import RekeyedIdentityRead
    from dsql_migrator.ui.cdc_replica_identity_gate import CdcReplicaIdentityProbe

    started = datetime.now(timezone.utc) - (ago if ago is not None else timedelta(seconds=1))
    return CdcReplicaIdentityProbe(
        started_at=started, finished_at=started + timedelta(seconds=1), ok=ok,
        problem=None if ok else "read-failed", error_class=error_class,
        scope={t: ("tenant_id", "id") for t in tables},
        reads={t: RekeyedIdentityRead(identity, ("id",), 0, ()) for t in tables} if ok else {},
    )


class _G2Cutover:
    """G1's real cut-over harness with a PostgreSQL source and a re-keyed table."""

    def __init__(self, monkeypatch, *, password=True, mtype="FULL_LOAD_AND_CDC", cdc=True,
                 pg=True, keys=None):
        from dsql_migrator.core.models import SourceConnectionConfig, SourceType
        import dsql_migrator.ui.data_migration._cdc_status as status

        from tests.test_cdc_dlq_gate import _Cutover

        self.c = _Cutover(monkeypatch, cdc=cdc, mtype=mtype)
        self.c.session.set_source(
            SourceConnectionConfig(
                source_type=SourceType.POSTGRES if pg else SourceType.MYSQL,
                host="src.example", port=5432 if pg else 3306, database="app", username="u",
            ),
            SecretValue("pw") if password else None,
        )
        self.c.ms.cdc_deployed_message_key_columns = (
            {"app.t": ["tenant_id", "id"]} if keys is None else keys
        )
        self.ri_reads: list = []
        self.next_ri = None

        def _once(_session, scope):
            self.ri_reads.append(dict(scope))
            return self.next_ri

        monkeypatch.setattr(status, "read_cdc_replica_identity_once", _once)

    def __getattr__(self, name):
        return getattr(self.c, name)

    def ri_timers(self):
        return [cb for cb in self.c.ui.timers
                if "schedule_replica_identity_probe" in getattr(cb, "__qualname__", "")]

    def ready(self, *, ri=True, validated_ago=None):
        """A clean CHECKSUM report, a fresh dead-letter read and (optionally) a fresh
        REPLICA IDENTITY read, all after the validation."""
        from tests.test_cdc_dlq_gate import _item

        self.c.validate(_item(), mode=ValidationMode.CHECKSUM)
        self.c.landed()
        if ri:
            self.c.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"])


def test_cutover_held_while_rekeyed_replica_identity_below_full(monkeypatch) -> None:
    """The gap: a clean CHECKSUM report released cut over while a re-keyed table's REPLICA
    IDENTITY was DEFAULT -- every DELETE on it silently missing Aurora DSQL."""
    s = _G2Cutover(monkeypatch)
    s.ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    s.ready()
    s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"], identity="d")
    s.render()
    assert "Source REPLICA IDENTITY check" in s.ui.texts
    assert "I've cut over to DSQL" not in s.ui.texts
    (weak,) = [n for n in s.notices if n["header"].startswith("Cut over is held: deletes on")]
    assert weak["tone"] == "error" and "app.t (REPLICA IDENTITY DEFAULT)" in weak["body"]
    assert "ALTER TABLE <table> REPLICA IDENTITY FULL" in weak["body"]
    assert "Check again" in s.ui.texts and not s.button("Check again").disabled
    assert "Continue without this check" not in s.ui.texts  # never waivable
    # Check again forces ONE read (scheduled, not run on the click).
    s.click("Check again")
    assert len(s.ri_timers()) == 1 and s.button("Check again").disabled


def test_a_restored_table_releases_only_after_a_checksum_started_after_the_fix(monkeypatch) -> None:
    from datetime import timedelta

    from tests.test_cdc_dlq_gate import _item

    s = _G2Cutover(monkeypatch)
    now = datetime.now(timezone.utc)
    # Restored 2 h ago; the validation started 90 min ago -> after the fix: released.
    s.ms.cdc_replica_identity_findings = {"app.t": _g2_finding(restored=now - timedelta(hours=2))}
    s.ready()
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    assert "Source REPLICA IDENTITY check" not in s.ui.texts
    s.click("I've cut over to DSQL")
    (ack,) = s.acknowledged()
    assert (
        "; re-keyed tables' REPLICA IDENTITY: below FULL earlier on app.t, each cleared by a "
        "CHECKSUM match after the fix" in ack["detail"]
    )
    # Restored AFTER the comparison started: held, re-check by CHECKSUM.
    late = _G2Cutover(monkeypatch)
    late.ms.cdc_replica_identity_findings = {
        "app.t": _g2_finding(restored=now - timedelta(minutes=89, seconds=30))
    }
    late.ready()
    late.render()
    assert "I've cut over to DSQL" not in late.ui.texts
    assert "Re-check 1 re-keyed table(s) with CHECKSUM before cutting over" in late.body()
    assert "Drop & reload" in late.body()
    # A row-count-only comparison never proves it.
    counted = _G2Cutover(monkeypatch)
    counted.ms.cdc_replica_identity_findings = {"app.t": _g2_finding(restored=now - timedelta(hours=2))}
    counted.c.validate(_item(checksum=None))
    counted.c.landed()
    counted.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"])
    counted.render()
    assert "I've cut over to DSQL" not in counted.ui.texts


def test_a_table_left_out_of_the_report_can_be_waived_once_and_releases(monkeypatch) -> None:
    from datetime import timedelta

    from dsql_migrator.core.activity_log import ActivityStatus

    s = _G2Cutover(monkeypatch)
    restored = datetime.now(timezone.utc) - timedelta(hours=2)
    s.ms.cdc_replica_identity_findings = {"app.gone": _g2_finding(restored=restored)}
    s.ready()
    s.render()
    assert "1 re-keyed table(s) have no CHECKSUM proof since REPLICA IDENTITY was restored" in s.body()
    assert "I've cut over to DSQL" not in s.ui.texts
    s.click("Continue without this check")
    (waived,) = [kw for action, kw in s.logged
                 if action == "REPLICA IDENTITY CHECKSUM proof waived at cut over"]
    assert waived["status"] is ActivityStatus.WARNING and "app.gone" in waived["detail"]
    assert s.vs.cutover_replica_identity_waiver.tables == {"app.gone": restored}
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    assert "Cutting over without CHECKSUM proof for re-keyed tables" in s.body()
    s.click("I've cut over to DSQL")
    assert "; REPLICA IDENTITY check WAIVED (CHECKSUM proof for app.gone)" in s.acknowledged()[-1]["detail"]
    # A restored table a CHECKSUM CAN re-check is never offered the waiver.
    must = _G2Cutover(monkeypatch)
    must.ms.cdc_replica_identity_findings = {
        "app.t": _g2_finding(restored=datetime.now(timezone.utc) - timedelta(minutes=10))
    }
    must.ready()
    must.render()
    assert "Continue without this check" not in must.ui.texts


def test_cut_over_waits_for_one_fresh_read_and_then_releases(monkeypatch) -> None:
    s = _G2Cutover(monkeypatch)
    s.ready(ri=False)  # no REPLICA IDENTITY read since the validation
    s.render()
    assert "Re-reading REPLICA IDENTITY on the source" in s.body()
    assert [n["tone"] for n in s.notices if n["header"] == "Re-reading REPLICA IDENTITY on the source"] == ["info"]
    assert "I've cut over to DSQL" not in s.ui.texts
    assert s.ri_reads == [] and len(s.ri_timers()) == 1  # armed, never read on the render
    s.next_ri = _g2_probe(["app.t"])
    s.run(s.ri_timers()[0])
    assert s.ri_reads == [{"app.t": ["tenant_id", "id"]}] and s.refreshes == [1]
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts and s.ri_timers() == []
    s.click("I've cut over to DSQL")
    assert "; re-keyed tables' REPLICA IDENTITY: FULL at" in s.acknowledged()[-1]["detail"]


def test_without_the_password_cut_over_warns_and_logs_rather_than_holds(monkeypatch) -> None:
    s = _G2Cutover(monkeypatch, password=False)
    s.ready(ri=False)
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts  # FAIL-OPEN by design
    (warn,) = [n for n in s.notices
               if n["header"] == "Cut over could not re-read REPLICA IDENTITY on the source"]
    assert warn["tone"] == "warning" and "reconnect the source on the Connect step" in warn["body"]
    assert s.ri_timers() == []
    s.click("I've cut over to DSQL")
    assert (
        "; re-keyed tables' REPLICA IDENTITY: not re-checked (source password not in memory)"
        in s.acknowledged()[-1]["detail"]
    )
    # ...but a RECORDED open finding still holds without a password.
    held = _G2Cutover(monkeypatch, password=False)
    held.ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    held.ready(ri=False)
    held.render()
    assert "I've cut over to DSQL" not in held.ui.texts
    assert held.button("Check again").disabled
    assert "reconnect the source on the Connect step" in held.body()


def test_dead_letter_and_replica_identity_holds_render_together(monkeypatch) -> None:
    from tests.test_cdc_dlq_gate import _item

    s = _G2Cutover(monkeypatch)
    s.c.dead_letter("app.t")
    s.ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    s.c.validate(_item(checksum=None))
    s.c.landed()
    s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"], identity="d")
    s.render()
    assert "CDC dead-letter check" in s.ui.texts
    assert "Source REPLICA IDENTITY check" in s.ui.texts
    assert "I've cut over to DSQL" not in s.ui.texts


@pytest.mark.parametrize("kind", ["mysql", "full-load-only"])
def test_mysql_and_full_load_only_cut_over_is_unchanged(monkeypatch, kind) -> None:
    def _render(with_keys):
        s = _G2Cutover(
            # MySQL: never re-keyed-PG; Full load only: a PG source, but no CDC in use.
            monkeypatch, pg=(kind == "full-load-only"),
            cdc=(kind != "full-load-only"),
            mtype="FULL_LOAD_ONLY" if kind == "full-load-only" else "FULL_LOAD_AND_CDC",
            keys={"app.t": ["tenant_id", "id"]} if with_keys else {},
        )
        s.ready(ri=False)
        s.render()
        s.click("I've cut over to DSQL")
        return s

    plain, keyed = _render(False), _render(True)
    assert keyed.ui.texts == plain.ui.texts
    assert keyed.ri_timers() == [] and keyed.ri_reads == []
    assert "REPLICA IDENTITY" not in keyed.acknowledged()[-1]["detail"]


def _g2_gate(findings, report, *, run_start, scope=None):
    from dsql_migrator.ui.cdc_replica_identity_gate import cdc_replica_identity_cutover_gate

    return cdc_replica_identity_cutover_gate(
        findings=findings, scope=scope or {}, cdc_in_use=True, cdc_evidence=True, is_pg=True,
        check_probe=False, report=report, release="clean", compared_run_start=run_start,
    )


def test_the_verdict_is_not_ready_while_replica_identity_is_or_was_below_full(monkeypatch) -> None:
    from datetime import timedelta

    import dsql_migrator.ui.validation as uiv

    tones: list = []
    real = uiv.render_notice
    monkeypatch.setattr(uiv, "render_notice", lambda ui, **kw: (tones.append((kw["tone"], kw["header"])), real(ui, **kw)))
    report = _g1_match_report(checksum=True)
    now = datetime.now(timezone.utc)
    weak = _g2_gate({"orders": _g2_finding()}, report, run_start=now,
                    scope={"orders": ("tenant_id", "id")})
    picked: list = []
    ui = _g1_render(report, None, replica_identity_gate=weak, recheck_provider=picked.append)
    assert "Ready for cut-over" not in ui.texts
    assert ("error", "Tables match — cut over is held: REPLICA IDENTITY on 1 re-keyed table(s) is "
            "below FULL") in tones
    assert not any(t.startswith("Re-check") for t, _cb in ui.clicks)  # never offered
    tones.clear()
    restored = _g2_gate({"orders": _g2_finding(restored=now - timedelta(seconds=30))}, report,
                        run_start=now)
    ui = _g1_render(report, None, replica_identity_gate=restored, recheck_provider=picked.append)
    assert ("warning", "Tables match — cut over waits for a CHECKSUM re-check of 1 re-keyed "
            "table(s)") in tones
    (click,) = [cb for text, cb in ui.clicks if text == "Re-check 1 table(s) with CHECKSUM"]
    click()
    assert picked == [["orders"]]
    # Proven after the fix: green, exactly as before.
    proven = _g2_gate({"orders": _g2_finding(restored=now - timedelta(minutes=5))}, report,
                      run_start=now)
    assert "Ready for cut-over" in _g1_render(report, None, replica_identity_gate=proven).texts


def _g2_findings_screen(monkeypatch, validator, **kw):
    from datetime import timedelta

    s = _g1_screen(monkeypatch, validator, ledger_tables=(), **kw)
    s.mstate.cdc_replica_identity_findings = {
        "orders": _g2_finding(restored=datetime.now(timezone.utc) - timedelta(hours=1))
    }
    return s


def test_a_row_count_run_also_checksums_a_table_with_a_replica_identity_finding(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g2_findings_screen(monkeypatch, fake)
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    assert [c["mode"] for c in fake.calls] == [ValidationMode.ROW_COUNT, ValidationMode.CHECKSUM]
    assert fake.calls[1]["tables"] == ["orders"]
    started = _g1_detail(s.logged, "validation started")
    assert "tables whose REPLICA IDENTITY dropped below FULL are also compared by CHECKSUM: orders" in started
    assert "dead-lettered" not in started
    completed = _g1_detail(s.logged, "validation completed")
    assert "CHECKSUM pass for tables whose REPLICA IDENTITY dropped below FULL: orders" in completed


def test_the_recheck_split_upgrades_a_finding_table_to_checksum(monkeypatch) -> None:
    fake = _ModeAwareValidator()
    s = _g2_findings_screen(monkeypatch, fake)
    s.vstate.set_result(ValidationReport.build(
        mode=ValidationMode.ROW_COUNT,
        items=[TableValidationResult(table=n, source_row_count=1, target_row_count=2,
                                     row_count_match=False, matched=False)
               for n in ("orders", "customers")],
    ))
    _recheck_closure(s.content)(["orders", "customers"])
    assert s.manager.wait(s.vstate.job_id, timeout=5.0) is True
    assert [(c["tables"], c["mode"]) for c in fake.calls] == [
        (["orders"], ValidationMode.CHECKSUM),
        (["customers"], ValidationMode.ROW_COUNT),
    ]


def test_the_options_hint_names_finding_tables() -> None:
    from dsql_migrator.ui.validation import _render_options

    ui = _ScreenUi()
    _render_options(ui, ValidationState(), StepStatus.DONE,
                    replica_identity_checksum_tables=("orders",))
    assert any("REPLICA IDENTITY on the source was below FULL while CDC ran for 1 re-keyed "
               "table(s) (orders)" in t for t in ui.texts)
    quiet = _ScreenUi()
    _render_options(quiet, ValidationState(), StepStatus.DONE)
    assert not any("REPLICA IDENTITY" in t for t in quiet.texts)


def test_a_held_finding_replaces_ready_in_the_completed_log(monkeypatch) -> None:
    from datetime import timedelta

    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=(), cdc=True)
    s.mstate.cdc_replica_identity_findings = {"orders": _g2_finding()}
    s.run()
    completed = _g1_detail(s.logged, "validation completed")
    assert "; cut over held: REPLICA IDENTITY below FULL on orders" in completed
    assert "; ready for cut-over" not in completed
    s.mstate.cdc_replica_identity_findings = {
        "orders": _g2_finding(restored=datetime.now(timezone.utc) + timedelta(minutes=5))
    }
    s.logged.clear()
    s.run()
    assert "re-keyed table(s) lack a CHECKSUM match after REPLICA IDENTITY was restored: orders" in (
        _g1_detail(s.logged, "validation completed")
    )


def test_the_extra_rows_notice_no_longer_claims_a_null_key() -> None:
    from dsql_migrator.ui.validation import _render_recovery_section

    ui = _CopyUi()
    _render_recovery_section(ui, _release_summary(is_match=False, mismatched=1, extra=1), _drift_na())
    body = ui.body()
    assert "a delete never landed" in body
    assert "arrives NULL" not in body
    # G15: on CDC infrastructure with sink plugin v51+ such a delete lands once the source-key
    # unique index is valid, so it CAN remove nothing (it is not certain to).
    assert "does not carry the added key column and can remove nothing" in body
    assert "a table with a composite key (Schema Conversion's Composite key)" in body
    assert "Check that table's REPLICA IDENTITY on the source" in body


# --- G2 review fixes -------------------------------------------------------------------


def test_cut_over_names_a_failed_re_read_while_a_finding_holds_it(monkeypatch) -> None:
    """Held (fail-closed) on an open finding, but the last re-read failed: the held section
    must say so -- otherwise Check again looks like it does nothing."""
    s = _G2Cutover(monkeypatch)
    s.ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    s.ready(ri=False)
    s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"], ok=False,
                                                     error_class="OperationalError")
    s.render()
    assert "I've cut over to DSQL" not in s.ui.texts
    (weak,) = [n for n in s.notices if n["header"].startswith("Cut over is held: deletes on")]
    assert "failed (OperationalError)" in weak["body"]
    assert "reconnect the source on the Connect step, then choose Check again" in weak["body"]
    assert not s.button("Check again").disabled


@pytest.mark.parametrize("ok", [True, False])
def test_a_pending_cut_over_is_not_stranded_by_a_read_that_started_before_the_validation(
    monkeypatch, ok
) -> None:
    """Another read (the CDC poll's, another tab's) was in flight when the validation
    finished. The page waited for it, saw no change (it also started before the validation)
    and never refreshed: 'Re-reading ... a few seconds' forever, with no button."""
    import asyncio
    from datetime import timedelta

    s = _G2Cutover(monkeypatch)
    s.ready(ri=False)
    evidence = s.vs.completed_at
    s.ms.cdc_replica_identity_last_probe = _g2_probe(
        ["app.t"], ago=timedelta(minutes=85), ok=ok, error_class=None if ok else "OperationalError"
    )
    assert s.ms.begin_cdc_replica_identity_probe()  # the other read is in flight
    s.render()
    assert "Re-reading REPLICA IDENTITY on the source" in s.body()
    (timer,) = s.ri_timers()

    async def _scenario():
        async def _other_read_lands():
            await asyncio.sleep(0.1)
            landed = _g2_probe(["app.t"], ago=timedelta(minutes=81), ok=ok,
                               error_class=None if ok else "OperationalError")
            assert landed.started_at <= evidence  # it too predates the validation
            s.ms.apply_cdc_replica_identity_probe(landed)
            s.ms.finish_cdc_replica_identity_probe()

        await asyncio.gather(timer(), _other_read_lands())

    asyncio.run(_scenario())
    assert s.refreshes == [1] and s.ri_reads == []
    s.render()  # the refresh re-arms ONE read of its own, which now can take the claim
    (again,) = s.ri_timers()
    s.next_ri = _g2_probe(["app.t"])
    s.run(again)
    assert len(s.ri_reads) == 1 and s.refreshes == [1, 1]
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts


def test_cut_over_never_quotes_a_recheck_button_count_validation_does_not_draw(monkeypatch) -> None:
    """Both gates hold one table each; Validation draws ONE button for both ("Re-check 2
    table(s) with CHECKSUM"), so neither Cut over notice may quote "Re-check 1 ...")."""
    from datetime import timedelta

    from tests.test_cdc_dlq_gate import _item

    s = _G2Cutover(monkeypatch)
    s.c.dead_letter("app.t")
    s.ms.cdc_replica_identity_findings = {
        "app.u": _g2_finding(restored=datetime.now(timezone.utc) - timedelta(hours=2))
    }
    s.c.validate(_item("app.t", checksum=None), _item("app.u", checksum=None))
    s.c.landed()
    s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.u"])
    s.render()
    assert "CDC dead-letter check" in s.ui.texts and "Source REPLICA IDENTITY check" in s.ui.texts
    bodies = [n["body"] for n in s.notices]
    assert not any("'Re-check 1 table(s) with CHECKSUM'" in b for b in bodies)
    assert sum("re-check them with CHECKSUM (one button there re-checks every table that "
               "needs it)" in b for b in bodies) == 2
    # ...and Validation's one button covers both.
    report = ValidationReport.build(mode=ValidationMode.ROW_COUNT, items=[
        TableValidationResult(table=n, source_row_count=1, target_row_count=1,
                              row_count_match=True, matched=True)
        for n in ("orders", "customers")
    ])
    ri = _g2_gate({"customers": _g2_finding(restored=datetime.now(timezone.utc) - timedelta(hours=2))},
                  report, run_start=datetime.now(timezone.utc))
    ui = _g1_render(report, _g1_gate(report), replica_identity_gate=ri,
                    recheck_provider=lambda _t: None)
    assert "Re-check 2 table(s) with CHECKSUM" in [t for t, _cb in ui.clicks]


def test_the_verdict_names_every_held_re_keyed_table(monkeypatch) -> None:
    from datetime import timedelta

    report = _g1_match_report(checksum=True)
    now = datetime.now(timezone.utc)
    # (a) orders still below FULL, customers restored too late: the button under the red
    # verdict re-checks customers, so the verdict must name it (and never orders).
    gate = _g2_gate({"orders": _g2_finding(),
                     "customers": _g2_finding(restored=now - timedelta(seconds=30))},
                    report, run_start=now, scope={"orders": ("tenant_id", "id")})
    picked: list = []
    ui = _g1_render(report, None, replica_identity_gate=gate, recheck_provider=picked.append)
    body = ui.body()
    assert "customers" in body and "re-check them below" in body
    (click,) = [cb for text, cb in ui.clicks if text == "Re-check 1 table(s) with CHECKSUM"]
    click()
    assert picked == [["customers"]]
    # (b) a re-check plus a table not in the report: both named.
    gate = _g2_gate({"orders": _g2_finding(restored=now - timedelta(seconds=30)),
                     "app.gone": _g2_finding(restored=now - timedelta(hours=1))},
                    report, run_start=now)
    body = _g1_render(report, None, replica_identity_gate=gate).body()
    assert "app.gone" in body and "acknowledge them on the Cut over step" in body
    # (c) only a table not in the report: the warning hold, never a green "Ready".
    gate = _g2_gate({"app.gone": _g2_finding(restored=now - timedelta(hours=1))}, report,
                    run_start=now)
    assert [i.reason for i in gate.issues] == ["not-validated"]
    ui = _g1_render(report, None, replica_identity_gate=gate)
    assert "Ready for cut-over" not in ui.texts
    assert ("Tables match — 1 re-keyed table(s) whose REPLICA IDENTITY was below FULL are not "
            "in this report") in ui.body()


def test_a_weak_finding_that_lands_after_the_render_stops_the_acknowledgement(monkeypatch) -> None:
    s = _G2Cutover(monkeypatch)
    s.ready()
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    # The CDC poll (or another tab) records a weak finding after this page was drawn.
    s.ms.cdc_replica_identity_findings = {"app.t": _g2_finding()}
    s.click("I've cut over to DSQL")
    assert s.acknowledged() == []
    assert s.ui.notes and s.ui.notes[-1][1] == "warning"
    assert s.refreshes == [1]


def test_acknowledging_while_a_replica_identity_read_runs_waits_for_it(monkeypatch) -> None:
    s = _G2Cutover(monkeypatch)
    s.ready()
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    assert s.ms.begin_cdc_replica_identity_probe() is True
    s.click("I've cut over to DSQL")
    assert s.acknowledged() == []
    assert s.ui.notes and s.ui.notes[-1][1] == "info"
    s.ms.finish_cdc_replica_identity_probe()
    s.click("I've cut over to DSQL")  # control: a released click acknowledges once
    assert len(s.acknowledged()) == 1


def test_the_validation_screen_wires_the_replica_identity_gate(monkeypatch) -> None:
    """End to end through ``content``: the one background REPLICA IDENTITY read is armed and
    an open finding replaces the green "Ready" verdict with the error hold."""
    from dsql_migrator.core.models import SourceType

    ui = _TimerUi()
    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=(), ui=ui, cdc=True)
    s.session.set_source(
        SourceConnectionConfig(source_type=SourceType.POSTGRES, host="db", port=5432,
                               database="app", username="u"),
        SecretValue("pw"),
    )
    s.mstate.cdc_deployed_message_key_columns = {"orders": ["tenant_id", "id"]}
    s.mstate.set_cdc_ops_window_start(datetime.now(timezone.utc))
    s.mstate.cdc_replica_identity_findings = {"orders": _g2_finding()}
    s.content(lambda: None)
    assert len([cb for cb in ui.timers
                if "schedule_replica_identity_probe" in getattr(cb, "__qualname__", "")]) == 1
    s.run()
    ui.texts.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" not in ui.texts
    assert ("Tables match — cut over is held: REPLICA IDENTITY on 1 re-keyed table(s) is "
            "below FULL") in ui.texts


def test_a_read_inside_the_ttl_but_before_the_latest_validation_is_read_again(monkeypatch) -> None:
    """The common path: the CDC poll read 60 s ago (inside the TTL), but Validation finished
    30 s ago -- Cut over arms a read anyway and the landed read refreshes the page."""
    from datetime import timedelta

    from tests.test_cdc_dlq_gate import _item

    s = _G2Cutover(monkeypatch)
    s.c.validate(_item(), mode=ValidationMode.CHECKSUM, started_ago=timedelta(minutes=5),
                 finished_ago=timedelta(seconds=30))
    s.c.landed()
    s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"], ago=timedelta(seconds=60))
    s.render()
    assert "Re-reading REPLICA IDENTITY on the source" in s.body()
    assert "I've cut over to DSQL" not in s.ui.texts
    assert s.ri_reads == [] and len(s.ri_timers()) == 1  # armed despite the TTL
    s.next_ri = _g2_probe(["app.t"])
    s.run(s.ri_timers()[0])
    assert len(s.ri_reads) == 1 and s.refreshes == [1]
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts


@pytest.mark.parametrize("kind", ["failed", "not-found"])
def test_cut_over_warns_when_the_re_read_failed_or_missed_a_table(monkeypatch, kind) -> None:
    from dsql_migrator.ui.cdc_replica_identity_gate import CdcReplicaIdentityProbe

    s = _G2Cutover(monkeypatch)
    s.ready()
    if kind == "failed":
        s.ms.cdc_replica_identity_last_probe = _g2_probe(["app.t"], ok=False,
                                                         error_class="OperationalError")
        expect = "failed (OperationalError); choose Check again"
    else:
        started = datetime.now(timezone.utc)
        s.ms.cdc_replica_identity_last_probe = CdcReplicaIdentityProbe(
            started_at=started, finished_at=started, ok=True,
            scope={"app.t": ("tenant_id", "id")}, reads={},
        )
        expect = "app.t were not found on the source"
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts  # fail-open by design, but never silent
    (warn,) = [n for n in s.notices
               if n["header"] == "Cut over could not re-read REPLICA IDENTITY on the source"]
    assert warn["tone"] == "warning" and expect in warn["body"]


# ---------------------------------------------------------------------------
# G4: tables whose source schema changed while CDC ran
# ---------------------------------------------------------------------------


def _g4_finding(*, first=None, resolved=None, by="matched", kinds=("drop-column",)):
    from datetime import timedelta

    from dsql_migrator.core.models import CdcCatalogDriftChange, CdcCatalogDriftFinding

    now = datetime.now(timezone.utc)
    return CdcCatalogDriftFinding(
        kinds=list(kinds),
        changes=[CdcCatalogDriftChange(kind=kinds[0], column="notes")]
        if kinds[0] != "source-table-missing" else [],
        first_seen_at=first or now - timedelta(hours=4),
        resolved_at=resolved, resolved_by=by if resolved is not None else None,
    )


def _g4_inventory(*, notes=True, name="app.t"):
    from dsql_migrator.core.models import ColumnDef, TableDef

    cols = [ColumnDef(name="id", mysql_type="int", nullable=False)]
    if notes:
        cols.append(ColumnDef(name="notes", mysql_type="text", nullable=True))
    return SourceInventory(tables=[TableDef(name=name, columns=cols, primary_key=["id"])])


class _G4Cutover:
    """G1's real cut-over harness with a MySQL source, the source-schema baseline handle and
    the blocking read doubled (``live`` is what the source catalog holds now)."""

    def __init__(self, monkeypatch, *, password=True, mtype="FULL_LOAD_AND_CDC", cdc=True,
                 real_factory_rows=None):
        import dsql_migrator.ui.data_migration._cdc_status as status
        from dsql_migrator.core.cdc_catalog_drift import LiveColumn, LiveTable
        from dsql_migrator.core.models import SourceConnectionConfig, SourceType
        from dsql_migrator.ui.cdc_catalog_drift_gate import (
            CatalogBaseline,
            build_catalog_drift_probe,
        )

        from tests.test_cdc_dlq_gate import _Cutover

        self.c = _Cutover(monkeypatch, cdc=cdc, mtype=mtype)
        self.c.session.set_source(
            SourceConnectionConfig(host="src.example", port=3306, database="app",
                                   username="u"),
            SecretValue("pw") if password else None,
        )
        self.holder = {"inv": _g4_inventory()}

        def _baseline():
            inv = self.holder["inv"]
            return CatalogBaseline(
                inventory=inv, captured=tuple(inv.tables),
                capture_names=frozenset(t.name for t in inv.tables),
                source_type=SourceType.MYSQL,
            )

        self.c.ms.cdc_catalog_baseline = _baseline
        self.reads: list = []
        self.live = {"app.t": LiveTable(
            columns=(LiveColumn("id", "int", False, False, 0),
                     LiveColumn("notes", "text", True, False, 1)),
            primary_key=frozenset({"id"}),
        )}
        if real_factory_rows is None:
            def _once(_session, request):
                self.reads.append([t.name for t in request.tables])
                now = datetime.now(timezone.utc)
                return build_catalog_drift_probe(request, self.live, started=now, finished=now)

            monkeypatch.setattr(status, "read_cdc_catalog_drift_once", _once)
        else:
            calls: list = []

            class _Conn:
                def execute(self, statement, params=None):
                    calls.append(str(statement))
                    return type("R", (), {"fetchall": lambda _s: list(real_factory_rows)})()

                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    return False

            class _Engine:
                def connect(self):
                    return _Conn()

                def dispose(self):
                    return None

            monkeypatch.setattr(status, "make_source_engine_factory",
                                lambda *_a, **_k: (lambda _config: _Engine()))
            self.reads = calls

    def __getattr__(self, name):
        return getattr(self.c, name)

    def g4_timers(self):
        return [cb for cb in self.c.ui.timers
                if "schedule_catalog_drift_probe" in getattr(cb, "__qualname__", "")]

    def fresh_probe(self):
        """A successful read after the validation, against the current baseline."""
        from dsql_migrator.ui import cdc_catalog_drift_gate as g4

        ms = self.c.ms
        baseline = g4.catalog_drift_baseline(ms)
        request = g4.catalog_drift_request(ms, baseline)
        now = datetime.now(timezone.utc)
        return g4.build_catalog_drift_probe(request, self.live, started=now, finished=now)

    def ready(self, *, g4=True):
        from tests.test_cdc_dlq_gate import _item

        self.c.validate(_item(), mode=ValidationMode.CHECKSUM)
        self.c.landed()
        if g4:
            self.c.ms.apply_cdc_catalog_drift_probe(self.fresh_probe())


def test_a_dropped_nullable_column_with_an_empty_dead_letter_queue_holds_cut_over(
    monkeypatch,
) -> None:
    """The gap (3a): a clean CHECKSUM report and an EMPTY dead-letter queue released cut over
    while the source had dropped a nullable column -- CDC storing NULL / keeping old values
    with no rejected row. Cut over now re-reads the source catalog and holds."""
    rows = [("c", "app", "t", "id", 1, "int", "NO", ""),
            ("k", "app", "t", "id", 1, None, None, None)]  # notes is gone
    s = _G4Cutover(monkeypatch, real_factory_rows=rows)
    s.ready(g4=False)
    s.render()
    assert "Re-reading the source schema" in s.body()  # waits for one fresh read
    assert "I've cut over to DSQL" not in s.ui.texts
    (timer,) = s.g4_timers()
    s.run(timer)
    assert len(s.reads) == 1 and s.refreshes == [1]
    s.render()
    assert "Source schema check" in s.ui.texts
    (held,) = [n for n in s.notices
               if n["header"] == "Cut over is held: the source schema changed on 1 table(s)"]
    assert held["tone"] == "error" and "app.t (column dropped at the source)" in held["body"]
    assert "I've cut over to DSQL" not in s.ui.texts
    # Nothing here is waivable; the guard itself: ..._is_not_drawn_while_a_change_is_open.
    assert "Continue without this check" not in s.ui.texts
    assert "Check again" in s.ui.texts and not s.button("Check again").disabled


def test_cut_over_waits_for_one_fresh_schema_read_then_releases(monkeypatch) -> None:
    s = _G4Cutover(monkeypatch)
    s.ready(g4=False)
    s.render()
    (pending,) = [n for n in s.notices if n["header"] == "Re-reading the source schema"]
    assert pending["tone"] == "info" and "1 captured table(s)" in pending["body"]
    assert s.reads == [] and len(s.g4_timers()) == 1  # armed, never read on the render
    s.run(s.g4_timers()[0])
    assert s.reads == [["app.t"]] and s.refreshes == [1]
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts and s.g4_timers() == []
    s.click("I've cut over to DSQL")
    assert "; source schema: matched the Step 1 inventory at" in s.acknowledged()[-1]["detail"]
    # A Step 1 re-run (a new inventory object) makes Cut over wait for a read again.
    s.holder["inv"] = _g4_inventory()
    s.render()
    assert "Re-reading the source schema" in s.body()


@pytest.mark.parametrize("read_age", ["within-ttl", "past-ttl"])
def test_cut_over_waits_for_a_schema_read_newer_than_the_latest_validation(
    monkeypatch, read_age
) -> None:
    """A read (full scope, current baseline) that started BEFORE the latest validation
    cannot show the source that validation compared: Cut over waits for a newer one, arms
    exactly one read even within the 5-minute TTL, and redraws once it lands."""
    from dataclasses import replace
    from datetime import timedelta

    from tests.test_cdc_dlq_gate import _item

    s = _G4Cutover(monkeypatch)
    if read_age == "within-ttl":
        s.c.validate(_item(), mode=ValidationMode.CHECKSUM, started_ago=timedelta(minutes=3),
                     finished_ago=timedelta(minutes=1))
        s.c.landed()
        started = datetime.now(timezone.utc) - timedelta(minutes=2)
    else:
        s.ready(g4=False)  # validated 80 minutes ago
        started = s.vs.completed_at - timedelta(minutes=1)
    s.ms.apply_cdc_catalog_drift_probe(
        replace(s.fresh_probe(), started_at=started, finished_at=started)
    )
    s.render()
    (pending,) = [n for n in s.notices if n["header"] == "Re-reading the source schema"]
    assert pending["tone"] == "info"
    assert "I've cut over to DSQL" not in s.ui.texts
    assert s.reads == [] and len(s.g4_timers()) == 1
    s.run(s.g4_timers()[0])
    assert s.reads == [["app.t"]] and s.refreshes == [1]
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts and s.g4_timers() == []


def test_check_again_on_cut_over_re_reads_a_fresh_held_finding(monkeypatch) -> None:
    """The source was realigned within 5 minutes of the read that found the change: Check
    again must read again (and redraw), not wait for the TTL."""
    from dsql_migrator.core.cdc_catalog_drift import LiveColumn, LiveTable

    s = _G4Cutover(monkeypatch)
    s.live["app.t"] = LiveTable(columns=(LiveColumn("id", "int", False, False, 0),),
                                primary_key=frozenset({"id"}))  # notes dropped
    s.ready()
    s.render()
    held = "Cut over is held: the source schema changed on 1 table(s)"
    assert held in s.body() and s.g4_timers() == []  # fresh: nothing armed on the render
    s.live["app.t"] = LiveTable(columns=(LiveColumn("id", "int", False, False, 0),
                                         LiveColumn("notes", "text", True, False, 1)),
                                primary_key=frozenset({"id"}))  # the column is back
    s.click("Check again")
    assert s.button("Check again").disabled
    (timer,) = s.g4_timers()
    s.run(timer)
    assert s.reads == [["app.t"]] and s.refreshes == [1]
    assert s.ms.cdc_catalog_drift_findings["app.t"].resolved_by == "matched"
    s.render()
    assert held not in s.body()


def test_a_schema_read_that_landed_before_the_timer_fired_still_redraws_cut_over(
    monkeypatch,
) -> None:
    s = _G4Cutover(monkeypatch)
    s.ready(g4=False)
    s.render()
    assert "Re-reading the source schema" in s.body()
    (timer,) = s.g4_timers()
    s.ms.apply_cdc_catalog_drift_probe(s.fresh_probe())  # the CDC poll's read lands first
    s.run(timer)
    assert s.reads == [] and s.refreshes == [1]


def test_continue_without_this_check_is_not_drawn_while_a_change_is_open(monkeypatch) -> None:
    from datetime import timedelta

    from dsql_migrator.core.cdc_catalog_drift import LiveColumn, LiveTable

    s = _G4Cutover(monkeypatch)
    s.live = {"app.t": LiveTable(columns=(LiveColumn("id", "int", False, False, 0),),
                                 primary_key=frozenset({"id"}))}  # notes still dropped
    s.ms.cdc_catalog_drift_findings = {
        "app.t": _g4_finding(),  # open
        "app.gone": _g4_finding(resolved=datetime.now(timezone.utc) - timedelta(hours=2),
                                by="not-in-inventory", kinds=("source-table-missing",)),
    }
    s.ready()
    s.render()
    body = s.body()
    assert "Cut over is held: the source schema changed on 1 table(s)" in body
    assert "1 table(s) whose source schema changed have no CHECKSUM proof" in body
    assert "Once the tables above match the Step 1 inventory again" in body
    assert "Continue without this check" not in s.ui.texts


def test_a_resolved_change_needs_a_checksum_started_after_it(monkeypatch) -> None:
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    s = _G4Cutover(monkeypatch)
    # Resolved 89.5 min ago; the validation started 90 min ago -> before: held.
    s.ms.cdc_catalog_drift_findings = {
        "app.t": _g4_finding(resolved=now - timedelta(minutes=89, seconds=30))
    }
    s.ready()
    s.render()
    assert "I've cut over to DSQL" not in s.ui.texts
    (must,) = [n for n in s.notices if n["header"] == (
        "Re-check 1 schema-changed table(s) with CHECKSUM before cutting over")]
    assert must["tone"] == "warning" and "Drop & reload" in must["body"]
    # Resolved 2 h ago: the comparison started after it -> released.
    ok = _G4Cutover(monkeypatch)
    ok.ms.cdc_catalog_drift_findings = {"app.t": _g4_finding(resolved=now - timedelta(hours=2))}
    ok.ready()
    ok.render()
    assert "I've cut over to DSQL" in ok.ui.texts
    ok.click("I've cut over to DSQL")
    assert (
        "; source schema: changed earlier on app.t, each cleared by a CHECKSUM match after it "
        "matched the Step 1 inventory again" in ok.acknowledged()[-1]["detail"]
    )


def test_a_table_gone_from_the_inventory_can_be_waived_once(monkeypatch) -> None:
    from datetime import timedelta

    from dsql_migrator.core.activity_log import ActivityStatus

    s = _G4Cutover(monkeypatch)
    resolved = datetime.now(timezone.utc) - timedelta(hours=2)
    s.ms.cdc_catalog_drift_findings = {
        "app.gone": _g4_finding(resolved=resolved, by="not-in-inventory",
                                kinds=("source-table-missing",))
    }
    s.ready()
    s.render()
    assert "1 table(s) whose source schema changed have no CHECKSUM proof" in s.body()
    assert "I've cut over to DSQL" not in s.ui.texts
    s.click("Continue without this check")
    (waived,) = [kw for action, kw in s.logged
                 if action == "source schema CHECKSUM proof waived at cut over"]
    assert waived["status"] is ActivityStatus.WARNING and "app.gone" in waived["detail"]
    assert s.vs.cutover_catalog_drift_waiver.tables == {"app.gone": resolved}
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    assert "Cutting over without CHECKSUM proof for tables whose source schema changed" in s.body()
    s.click("I've cut over to DSQL")
    assert "; source schema check WAIVED (CHECKSUM proof for app.gone)" in (
        s.acknowledged()[-1]["detail"]
    )
    # A new verdict drops the waiver.
    from tests.test_cdc_dlq_gate import _item

    s.c.validate(_item(), mode=ValidationMode.CHECKSUM)
    assert s.vs.cutover_catalog_drift_waiver is None


def test_without_the_password_cut_over_warns_but_an_open_change_still_holds(monkeypatch) -> None:
    s = _G4Cutover(monkeypatch, password=False)
    s.ready(g4=False)
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts  # FAIL-OPEN by design
    (warn,) = [n for n in s.notices if n["header"] == "Cut over could not re-read the source schema"]
    assert warn["tone"] == "warning" and "reconnect the source on the Connect step" in warn["body"]
    assert s.g4_timers() == []
    s.click("I've cut over to DSQL")
    assert "; source schema: not re-checked (source password not in memory)" in (
        s.acknowledged()[-1]["detail"]
    )
    held = _G4Cutover(monkeypatch, password=False)
    held.ms.cdc_catalog_drift_findings = {"app.t": _g4_finding()}
    held.ready(g4=False)
    held.render()
    assert "I've cut over to DSQL" not in held.ui.texts
    assert held.button("Check again").disabled
    assert "reconnect the source on the Connect step" in held.body()


def test_acknowledging_waits_for_a_schema_read_and_stops_on_a_late_change(monkeypatch) -> None:
    s = _G4Cutover(monkeypatch)
    s.ready()
    s.render()
    assert "I've cut over to DSQL" in s.ui.texts
    assert s.ms.begin_cdc_catalog_drift_probe() is True
    s.click("I've cut over to DSQL")
    assert s.acknowledged() == [] and s.ui.notes[-1][1] == "info"
    s.ms.finish_cdc_catalog_drift_probe()
    # The CDC poll records a change after this page was drawn.
    s.ms.cdc_catalog_drift_findings = {"app.t": _g4_finding()}
    s.click("I've cut over to DSQL")
    assert s.acknowledged() == [] and s.ui.notes[-1][1] == "warning" and s.refreshes == [1]


def test_full_load_only_cut_over_is_unchanged_by_the_schema_check(monkeypatch) -> None:
    def _render(with_handle):
        s = _G4Cutover(monkeypatch, cdc=False, mtype="FULL_LOAD_ONLY")
        if not with_handle:
            s.ms.cdc_catalog_baseline = None
        s.ready(g4=False)
        s.render()
        s.click("I've cut over to DSQL")
        return s

    plain, wired = _render(False), _render(True)
    assert wired.ui.texts == plain.ui.texts and wired.g4_timers() == [] and wired.reads == []
    assert "source schema" not in wired.acknowledged()[-1]["detail"]


def _g4_gate(findings, report, *, run_start):
    from dsql_migrator.ui.cdc_catalog_drift_gate import cdc_catalog_drift_cutover_gate

    return cdc_catalog_drift_cutover_gate(
        findings=findings, scope=tuple(findings), cdc_in_use=True, cdc_evidence=True,
        registered=True, baseline_known=True, check_probe=False, report=report,
        release="clean", inventory_names={"orders", "customers"},
        compared_run_start=run_start, has_source_connection=True,
    )


def test_the_verdict_holds_while_a_source_schema_changed(monkeypatch) -> None:
    from datetime import timedelta

    import dsql_migrator.ui.validation as uiv

    tones: list = []
    real = uiv.render_notice
    monkeypatch.setattr(uiv, "render_notice", lambda ui, **kw: (tones.append((kw["tone"], kw["header"])), real(ui, **kw)))
    report = _g1_match_report(checksum=True)
    now = datetime.now(timezone.utc)
    picked: list = []
    opened = _g4_gate({"orders": _g4_finding()}, report, run_start=now)
    ui = _g1_render(report, None, catalog_drift_gate=opened, recheck_provider=picked.append)
    assert "Ready for cut-over" not in ui.texts
    assert ("error", "Tables match — cut over is held: the source schema changed on 1 "
            "table(s)") in tones
    assert "a TINYINT(1) widened to INT still compares as true or false" in ui.body()
    assert not any(t.startswith("Re-check") for t, _cb in ui.clicks)
    tones.clear()
    must = _g4_gate({"orders": _g4_finding(resolved=now - timedelta(seconds=30))}, report,
                    run_start=now)
    ui = _g1_render(report, None, catalog_drift_gate=must, recheck_provider=picked.append)
    assert ("warning", "Tables match — cut over waits for a CHECKSUM re-check of 1 table(s) "
            "whose source schema changed") in tones
    (click,) = [cb for text, cb in ui.clicks if text == "Re-check 1 table(s) with CHECKSUM"]
    click()
    assert picked == [["orders"]]
    tones.clear()
    gone = _g4_gate({"app.gone": _g4_finding(resolved=now - timedelta(hours=1))}, report,
                    run_start=now)
    ui = _g1_render(report, None, catalog_drift_gate=gone)
    assert ("warning", "Tables match — 1 table(s) whose source schema changed are not in this "
            "report") in tones
    proven = _g4_gate({"orders": _g4_finding(resolved=now - timedelta(minutes=5))}, report,
                      run_start=now)
    assert "Ready for cut-over" in _g1_render(report, None, catalog_drift_gate=proven).texts


def test_the_recheck_button_covers_every_gate_at_once() -> None:
    from datetime import timedelta

    report = ValidationReport.build(mode=ValidationMode.ROW_COUNT, items=[
        TableValidationResult(table=n, source_row_count=1, target_row_count=1,
                              row_count_match=True, matched=True)
        for n in ("orders", "customers")
    ])
    now = datetime.now(timezone.utc)
    g4 = _g4_gate({"customers": _g4_finding(resolved=now - timedelta(hours=2))}, report,
                  run_start=now)
    ui = _g1_render(report, _g1_gate(report), catalog_drift_gate=g4,
                    recheck_provider=lambda _t: None)
    assert "Re-check 2 table(s) with CHECKSUM" in [t for t, _cb in ui.clicks]


def test_the_options_hint_names_tables_whose_source_schema_changed() -> None:
    from dsql_migrator.ui.validation import _render_options

    ui = _ScreenUi()
    _render_options(ui, ValidationState(), StepStatus.DONE,
                    catalog_drift_checksum_tables=("orders",))
    assert any("The source schema of 1 table(s) changed while CDC ran (orders): whatever "
               "mode you pick, this run also compares them by CHECKSUM." in t for t in ui.texts)


def test_a_row_count_run_also_checksums_a_table_whose_source_schema_changed(monkeypatch) -> None:
    from datetime import timedelta

    fake = _ModeAwareValidator()
    s = _g1_screen(monkeypatch, fake, ledger_tables=())
    s.mstate.cdc_catalog_drift_findings = {
        "orders": _g4_finding(resolved=datetime.now(timezone.utc) - timedelta(hours=1))
    }
    s.vstate.mode = ValidationMode.ROW_COUNT
    s.run()
    assert [c["mode"] for c in fake.calls] == [ValidationMode.ROW_COUNT, ValidationMode.CHECKSUM]
    assert fake.calls[1]["tables"] == ["orders"]
    started = _g1_detail(s.logged, "validation started")
    assert "tables whose source schema changed are also compared by CHECKSUM: orders" in started
    assert "REPLICA IDENTITY" not in started and "dead-lettered" not in started
    completed = _g1_detail(s.logged, "validation completed")
    assert "CHECKSUM pass for tables whose source schema changed: orders" in completed
    assert "REPLICA IDENTITY" not in completed
    # ...and an open change replaces "ready for cut-over" in the completed line.
    s.mstate.cdc_catalog_drift_findings = {"orders": _g4_finding()}
    s.logged.clear()
    s.run()
    completed = _g1_detail(s.logged, "validation completed")
    assert "; cut over held: source schema changed on orders" in completed


def test_the_validation_screen_wires_the_source_schema_gate(monkeypatch) -> None:
    """End to end through ``content`` with the baseline handle registered: one background
    source-schema read is armed on the Options render, the hint names the table, and an open
    change replaces the green verdict with the error hold."""
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.cdc_catalog_drift_gate import CatalogBaseline

    ui = _TimerUi()
    s = _g1_screen(monkeypatch, _ModeAwareValidator(), ledger_tables=(), ui=ui, cdc=True)
    s.mstate.set_cdc_ops_window_start(datetime.now(timezone.utc))
    # Only QUALIFIED names are ever read (the screen's own inventory here is bare).
    inv = _g4_inventory(name="app.orders")
    s.mstate.cdc_catalog_baseline = lambda: CatalogBaseline(
        inventory=inv, captured=tuple(inv.tables), capture_names=frozenset(),
        source_type=SourceType.MYSQL,
    )
    s.mstate.cdc_catalog_drift_findings = {"orders": _g4_finding()}
    s.content(lambda: None)
    assert len([cb for cb in ui.timers
                if "schedule_catalog_drift_probe" in getattr(cb, "__qualname__", "")]) == 1
    assert "The source schema of 1 table(s) changed while CDC ran (orders)" in ui.body()
    s.run()
    ui.texts.clear()
    s.content(lambda: None)
    assert "Ready for cut-over" not in ui.texts
    assert "Tables match — cut over is held: the source schema changed on 1 table(s)" in ui.texts


def test_a_checksum_after_a_step_1_refresh_renders_the_new_type_4b_4c() -> None:
    """Why "resolved" waits for the live source to match the CURRENT inventory: CHECKSUM
    renders from the Step 1 type. Stale, a tinyint(1) column renders as true/false (so a
    widened 2 false-matches a stored true) and a decimal at its old scale; refreshed, it
    renders the integer text and the new scale, which then MISMATCH what CDC stored."""
    from dsql_migrator.core.models import ColumnDef
    from dsql_migrator.core.validation_sql import _mysql_checksum_expr

    stale = _mysql_checksum_expr(ColumnDef(name="flag", mysql_type="tinyint(1)",
                                           target_type="boolean"))
    assert stale.startswith("CASE WHEN")
    fresh = _mysql_checksum_expr(ColumnDef(name="flag", mysql_type="int", target_type="integer"))
    assert "CASE WHEN" not in fresh and fresh == "CAST(`flag` AS CHAR)"
    scale = _mysql_checksum_expr(ColumnDef(name="amt", mysql_type="decimal(12,4)",
                                           target_type="numeric(12,4)"))
    assert scale == "CAST(`amt` AS DECIMAL(65, 4))"


def test_postgres_drift_explains_why_it_is_not_compared() -> None:
    """Live PG E2E (2026-10-09): a PostgreSQL run said the source "did not report ... a
    PostgreSQL WAL LSN", which reads as a malfunction. Drift by LSN is deliberately not
    computed (an idle PostgreSQL source advances its LSN), so the screen says that."""
    import inspect

    from dsql_migrator.core.models import ValidationReport
    from dsql_migrator.core.validator import _build_drift
    from dsql_migrator.ui import validation as v

    class _Wm:
        gtid_executed = None
        binlog_file = None
        binlog_position = None

    report = ValidationReport.model_construct(drift=_build_drift(_Wm(), None, source_is_postgres=True))
    display = v.format_drift(report, postgres_source=True)
    assert display.postgres_source is True and display.determinable is False
    assert "PostgreSQL" in display.summary and "did not report" not in display.summary
    tone, _header, body = v.drift_verdict(display, cdc=CdcShown.STREAMING)
    assert tone == "info"
    assert "advances its WAL LSN on its own" in body
    assert "did not report" not in body
    # Both screens hand the session's engine in (the persisted report has no engine field):
    # Validation's (ui/validation.py) and Cut over's (ui/cutover.py).
    from dsql_migrator.ui import cutover

    src = inspect.getsource(v) + inspect.getsource(cutover)
    assert 'postgres_source=_source_engine_word(session) == "PostgreSQL"' in src
    assert 'format_drift(report, postgres_source=engine == "PostgreSQL")' in src


def test_mysql_undeterminable_drift_no_longer_mentions_a_wal_lsn() -> None:
    from dsql_migrator.ui.validation import drift_verdict

    _tone, _header, body = drift_verdict(
        _drifted_display(determinable=False), cdc=None
    )
    assert "WAL LSN" not in body
    assert "GTID or binlog position" in body
