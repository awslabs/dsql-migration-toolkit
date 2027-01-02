# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Step 4 (Validation) screen of the five-step migration workflow.

The Validation screen drives the consistency check the design maps to this step
(design.md "6. Validator"). From the source inventory produced by Step 1
(Evaluation), the configured source/target connections, and the export watermark
persisted by Step 3 (Data Migration), it:

1. runs validation (Requirement 8.2),
2. displays the consistency/validation report -- per-table row-count (and, in
   CHECKSUM mode, checksum) matches and mismatches, the overall verdict, and any
   orphan findings (Requirement 6.4) -- together with the drift report: the data
   is compared as-of the watermark consistency point, and the current source
   GTID is compared to the watermark's GTID to surface changes that occurred on
   the source since the snapshot (Requirement 6.5 / Property 11), and
3. lets the user export (download) the validation report as JSON or text
   (Requirement 8.4).

Because validation can be long-running (per-table counts/checksums against both
engines), the run executes on a background job via
:class:`~dsql_migrator.core.job_manager.JobManager` so the NiceGUI event loop is
never blocked (Requirement 9.3); the screen polls the job with a ``ui.timer`` and
updates the Validation step status in the per-session
:class:`~dsql_migrator.core.models.WorkflowState` (NOT_STARTED -> IN_PROGRESS ->
DONE/FAILED) through the workflow helpers.

Engine wiring. The actual comparison is the implemented Task 9
:class:`~dsql_migrator.core.validator.Validator`. It is reached through a small,
injectable factory seam so the run orchestration and the UI can be unit tested
with a fake validator (no real MySQL / DSQL). The export watermark is read
straight from the Step 3 migration job snapshot, so validation always compares
as-of the exact consistency point the data was exported at (Property 11).

As with the sibling step screens, the run orchestration, report assembly /
serialization, and drift/as-of presentation below are independent of NiceGUI so
they can be unit tested directly; only :func:`build_validation_screen` and its
render helpers touch NiceGUI.

Step 5 (Cut over), which the last verdict here releases or holds, is
:mod:`dsql_migrator.ui.cutover`. It reads this module's per-session
:class:`ValidationState` and the helpers both steps share (the verdict summary,
the CDC gate builder, the identity-sync scope); this module re-exports every
name it defines, private ones too, so ``from dsql_migrator.ui.validation import
build_cutover_screen`` keeps resolving. A re-export does not carry a
monkeypatch: a test patches a name Cut over reads on ``dsql_migrator.ui.cutover``.
"""

from __future__ import annotations

import threading
import contextlib
import dataclasses
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import (
    Any,
    Callable,
    Collection,
    Iterable,
    Mapping,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
)

from dsql_migrator.config import SecretValue, load_config
from dsql_migrator.core.activity_log import (
    ActivityCategory,
    ActivityStatus,
    log_activity,
)
from dsql_migrator.core.assessment_strategist import AssessmentStrategist
from dsql_migrator.core.dsql_metadata import parse_dsql_cluster_id
from dsql_migrator.core.job_manager import JobManager, JobNotFoundError
from dsql_migrator.core.models import (
    AiAssistConfig,
    DriftReport,
    OrphanFinding,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TableSelection,
    TableValidationResult,
    TargetConnectionConfig,
    UncheckedForeignKey,
    ValidationMode,
    ValidationReport,
    Watermark,
    WorkflowState,
    drift_is_determinable,
)
from dsql_migrator.core.table_selection import TableSelectionError, TableSelector
from dsql_migrator.core.target_introspector import (
    IDENTITY_SYNC_STOPPED_REASON,
    TargetTrigger,
)
from dsql_migrator.core.validator import (
    EndpointUnreachable,
    ValidationCancelled,
    Validator,
    proof_reason_text,
    with_migration_excluded_columns,
    with_null_proof_metadata,
)
from dsql_migrator.core.validator import export_report as export_validation_report
from dsql_migrator.ui.ai_assist import ai_is_usable
from dsql_migrator.ui.cdc_dlq_gate import (
    REASON_NOT_MATCHED,
    bounded_table_names,
    cdc_dlq_gate_for,
    held_log_clause,
    history_options_hint,
    schedule_cdc_dlq_check,
    value_verified,
    verdict_hold,
    verdict_resolved_suffix,
)
from dsql_migrator.ui.cdc_catalog_drift_gate import (
    catalog_drift_gate_for,
    catalog_drift_held_log_clause,
    catalog_drift_options_hint,
    catalog_drift_start_log_clause,
    catalog_drift_verdict_hold,
    schedule_catalog_drift_probe,
)
from dsql_migrator.ui.cdc_now import cdc_ran_before, cdc_state_note
from dsql_migrator.ui.cdc_replica_identity_gate import (
    cdc_checksum_forced_tables,
    cdc_evidence,
    replica_identity_gate_for,
    replica_identity_held_log_clause,
    replica_identity_options_hint,
    replica_identity_start_log_clause,
    replica_identity_verdict_hold,
    schedule_replica_identity_probe,
)
from dsql_migrator.ui.conversion_memo import conversion_pending, render_conversion_wait
from dsql_migrator.ui.cutover_defaults import (
    CutoverDefaultsSnapshot,
    CutoverRestoreOutcome,
)
from dsql_migrator.ui.cutover_indexes import CutoverIndexCheck
from dsql_migrator.ui.cutover_objects import CutoverObjectsCheck
from dsql_migrator.ui.connect import make_source_engine_factory
from dsql_migrator.ui.data_migration import DataMigrationStore
from dsql_migrator.ui.data_migration._cdc_state import (
    CdcShown,
    cdc_running_connectors,
    cdc_shown_state,
)
from dsql_migrator.ui.data_migration._foreign_keys import foreign_keys_in_scope
from dsql_migrator.ui.data_migration._models import (
    _CDC_MIGRATION_TYPES,
    MigrationType,
    effective_lob_exclusions,
    session_applied_conversions,
    session_source_type,
)
from dsql_migrator.ui.design import (
    FIT_TABLE_CLASS,
    STATE_TONES,
    badge_classes,
    fit_table_css,
    inline_hint,
    radio_card,
    radio_group_props,
    render_notice,
    section_header,
)
from dsql_migrator.ui.trigger_notices import checksum_trigger_reason

# Builds the AI strategist for on-demand validation-mismatch guidance (the AI
# chat drawer). Shares the one global AWS profile / credential context; the
# Bedrock client is built lazily, so constructing it performs no network call.
StrategistFactory = Callable[[AiAssistConfig, Optional[str]], AssessmentStrategist]


def _default_strategist_factory(
    config: AiAssistConfig, aws_profile: Optional[str]
) -> AssessmentStrategist:
    """Build the default Bedrock-backed strategist for the validation AI drawer."""
    return AssessmentStrategist(config, aws_profile=aws_profile)
from dsql_migrator.ui.evaluation import EvaluationStore
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.workflow import (
    FINISHED_UNSEEN,
    StepView,
    WorkflowStep,
    get_status,
    is_prerequisite_met,
    with_status,
)

# Text shown when a replication coordinate (GTID or binlog file:pos) is absent.
_UNAVAILABLE = "unavailable"


# ---------------------------------------------------------------------------
# Validator seam (Protocol keeps run orchestration testable with fakes)
# ---------------------------------------------------------------------------


class _ValidationRunner(Protocol):
    """Minimal contract used by :func:`run_validation` (read-only comparison)."""

    def validate(
        self,
        source: SourceConnectionConfig,
        target: TargetConnectionConfig,
        tables: list[TableDef],
        mode: ValidationMode = ...,
        *,
        watermark: Optional[Watermark] = ...,
        check_orphans: bool = ...,
        reconcile: bool = ...,
        should_cancel: Optional[Callable[[], bool]] = ...,
    ) -> ValidationReport: ...


# ---------------------------------------------------------------------------
# Run orchestration (NiceGUI-agnostic)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ValidationInputs:
    """Everything needed to run a validation for one session.

    ``inventory`` is the Step 1 (Evaluation) inventory, so the source schema is
    not re-introspected. ``watermark`` is the Step 3 (Data Migration) export
    watermark: when present, per-table source counts are taken as-of that
    consistency point and drift since the snapshot is reported (Property 11);
    when ``None``, validation runs against the live source and drift is not
    available.
    """

    source_config: SourceConnectionConfig
    source_password: Optional[SecretValue]
    target_config: TargetConnectionConfig
    inventory: SourceInventory
    mode: ValidationMode = ValidationMode.ROW_COUNT
    check_orphans: bool = False
    watermark: Optional[Watermark] = None
    # Full PK-set reconciliation (the pre-cut-over "no mismatched records" check):
    # stream every PK from both sides and report the exact missing/extra rows.
    # Defaults on -- Step 4 exists to verify cut-over readiness (Usability-first:
    # infer the thorough check rather than make the user opt in).
    reconcile: bool = True
    # Fast pre-cut-over sweep: run the expensive checksum/reconciliation only for
    # tables whose row counts differ. On a healthy migration (most tables match)
    # this skips the per-row scans on the tables that need them least. Off by
    # default so the thorough check stays the default; a count-matched table is
    # then reported as verified-by-count (deep checks not run), never a false match.
    deep_only_on_count_mismatch: bool = False
    # Columns EXCLUDED from the migration (per-table column names, e.g. the CDC
    # oversized-LOB exclusion) must be skipped by the checksum: they are not written
    # to the target, so comparing them would always "differ" (a false failure). Maps
    # table name -> set of excluded column names; empty (default) validates every
    # column. run_validation drops these from each table's column list before the
    # checksum builds its per-row concatenation.
    excluded_columns: dict[str, set[str]] = field(default_factory=dict)
    # Rows the migration PERMANENTLY DROPPED, per table (Full Load per-row quarantine).
    # Passed through so a target deficit can be attributed to a known drop instead of
    # leaving the operator to cross-check the error log by hand. Never changes a
    # verdict -- the rows really are missing -- it only explains the shortfall.
    quarantined_by_table: dict[str, int] = field(default_factory=dict)
    # Applied DSQL target types per table ({table: {column: target_type}}) in the
    # converter's postgres vocabulary (checksum_target_types of the APPLIED DDL).
    # Set from the Schema-Conversion result so the CHECKSUM renders each column by how
    # it was actually STORED -- honoring a target-type remap (e.g. TINYINT(1) kept as
    # smallint). Empty (default) uses the source-derived default mapping. run_validation
    # stamps these onto each column's ``target_type`` before comparing.
    target_types: dict[str, dict[str, str]] = field(default_factory=dict)
    # The column-exclusion NULL proof (TARGET ONLY), from ONE live catalog read in the
    # job (see :func:`live_proof_columns`): the excluded columns the tool writes as NULL
    # and the legacy entries (rows take the target DEFAULT) that exist on the target and
    # are not computed there. The target pass that produces each row count also counts
    # the rows holding a value in them. ``null_proof_blocks_match``: a value in a NULL
    # column makes the table not matched (see :func:`proof_blocks_match`).
    null_proof_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)
    legacy_proof_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)
    null_proof_blocks_match: bool = False
    # Excluded columns not on the Aurora DSQL table, and tables whose catalog could not
    # be read -- stamped on the report, never named in any SQL.
    proof_absent_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)
    proof_unknown_tables: frozenset[str] = frozenset()


# Builds a :class:`_ValidationRunner` bound to the run's inputs.
ValidatorFactory = Callable[[ValidationInputs], _ValidationRunner]


def _default_validator_factory(inputs: ValidationInputs) -> _ValidationRunner:
    """Build the default :class:`Validator` for ``inputs``.

    The source is reached through the read-only-guarded engine factory with the
    in-memory password injected (Property 1 / Property 7); the target uses the
    default IAM-authenticated DSQL connector. The dev-only row-level diff sample
    size is read from config (default 0 == off), so a developer can enable it via
    ``DSQL_MIGRATOR_VALIDATE_ROW_DIFF_SAMPLE_SIZE`` without any code change.

    The operator's migration-excluded columns are handed over too: the strip below
    removes them from every ``TableDef``, so without this the stale-inventory gate would
    see a deliberately omitted column as one the inventory never knew about and grade an
    otherwise-clean table unverified.
    """
    return Validator(
        source_engine_factory=make_source_engine_factory(inputs.source_password),
        row_diff_sample_size=load_config().validate_row_diff_sample_size,
        migration_excluded_columns=inputs.excluded_columns,
        null_proof_columns=inputs.null_proof_columns,
        legacy_proof_columns=inputs.legacy_proof_columns,
        null_proof_blocks_match=inputs.null_proof_blocks_match,
    )


def live_proof_columns(
    overlay: "Mapping[str, Iterable[str]]",
    legacy: "Mapping[str, Iterable[str]]",
    facts: "Mapping[str, Any]",
) -> "tuple[dict[str, tuple[str, ...]], dict[str, tuple[str, ...]], dict[str, tuple[str, ...]], frozenset[str]]":
    """Split the proof candidates by what the live Aurora DSQL catalog holds. Pure.

    Returns ``(null_proof, legacy_proof, absent, unknown)``. A table whose facts are
    unknown (``None``, or missing) never enters SQL; a table that does not exist makes
    every candidate absent, as does a column the table lacks ("not on the Aurora DSQL
    table"); a column Aurora DSQL computes (generated / identity) is omit-only and is
    dropped. Everything else goes to its set.
    """
    null_proof: dict[str, tuple[str, ...]] = {}
    legacy_proof: dict[str, tuple[str, ...]] = {}
    absent: dict[str, tuple[str, ...]] = {}
    unknown: set[str] = set()
    for table in sorted(set(overlay) | set(legacy)):
        wanted = {"overlay": set(overlay.get(table, ()) or ()),
                  "legacy": set(legacy.get(table, ()) or ()) - set(overlay.get(table, ()) or ())}
        if not wanted["overlay"] and not wanted["legacy"]:
            continue
        table_facts = facts.get(table)
        if table_facts is None:
            unknown.add(table)
            continue
        gone: list[str] = []
        for kind, target in (("overlay", null_proof), ("legacy", legacy_proof)):
            kept: list[str] = []
            for column in sorted(wanted[kind]):
                column_facts = (
                    table_facts.columns.get(column) if table_facts.exists else None
                )
                if column_facts is None:
                    gone.append(column)
                elif not column_facts.computed:
                    kept.append(column)
            if kept:
                target[table] = tuple(kept)
        if gone:
            absent[table] = tuple(sorted(gone))
    return null_proof, legacy_proof, absent, frozenset(unknown)


def proof_blocks_match(migration_state) -> bool:
    """Whether a value in an excluded NULL column makes a table NOT matched. Pure.

    True for a Full Load type, and for a CDC-only session in which a Full Load ran
    anyway (``job_id`` set: the tool wrote rows there). A CDC-only migration onto a
    pre-populated target only warns: rows that were on Aurora DSQL before CDC started
    keep their values, because CDC never writes an excluded column.
    """
    from dsql_migrator.ui.data_migration import MigrationType

    if getattr(migration_state, "migration_type", None) is not MigrationType.CDC_ONLY:
        return True
    return getattr(migration_state, "job_id", None) is not None


def _apply_column_exclusions(
    tables: "list[TableDef]", excluded: "dict[str, set[str]]"
) -> "list[TableDef]":
    """Return ``tables`` with each table's migration-excluded columns dropped.

    ``excluded`` maps table name -> excluded column names (the CDC oversized-LOB
    exclusion / ColumnExcludeList). Those columns are not written to the target, so
    the checksum must not compare them. Pure: returns model copies, leaves the input
    untouched, and never drops a primary-key column (PKs are never excludable and
    the checksum needs them to anchor each row).
    """
    if not excluded:
        return tables
    out: list[TableDef] = []
    for table in tables:
        drop = excluded.get(table.name)
        if not drop:
            out.append(table)
            continue
        pk = set(table.primary_key)
        kept = [c for c in table.columns if c.name not in drop or c.name in pk]
        out.append(table.model_copy(update={"columns": kept}) if len(kept) != len(table.columns) else table)
    return out


def _apply_target_types(
    tables: "list[TableDef]", target_types: "dict[str, dict[str, str]]"
) -> "list[TableDef]":
    """Stamp each column's APPLIED DSQL target type onto the TableDef (model copies).

    ``target_types`` maps table -> {column: applied_target_type} (converter postgres
    vocabulary, from checksum_target_types of the applied DDL). The Validator's
    CHECKSUM render prefers ``column.target_type``, so a Schema-Conversion target-type
    remap (e.g. TINYINT(1) kept as smallint) is compared by how the value was STORED
    instead of the default source-derived mapping -- which would else false-mismatch
    every row. Pure; tables/columns absent from the map are returned unchanged.
    """
    if not target_types:
        return tables
    out: list[TableDef] = []
    for table in tables:
        types = target_types.get(table.name)
        if not types:
            out.append(table)
            continue
        cols = [
            c.model_copy(update={"target_type": types[c.name]}) if c.name in types else c
            for c in table.columns
        ]
        out.append(table.model_copy(update={"columns": cols}))
    return out


def run_validation(
    inputs: ValidationInputs,
    *,
    validator_factory: ValidatorFactory = _default_validator_factory,
    should_cancel: Optional[Callable[[], bool]] = None,
    on_progress: Optional[Callable[[str, int, int], None]] = None,
    # Called once per BOUNDED PAGE of a scan (count, checksum, PK reconcile, orphan
    # count), so a caller can report job liveness and stop DURING one very large table.
    # ``on_progress`` fires only between tables, and a single 10M-row CHECKSUM table is
    # thousands of paged round trips -- far past the job watchdog's window on its own.
    on_page: Optional[Callable[[], None]] = None,
    max_workers: Optional[int] = None,
    deep_only_on_count_mismatch: bool = False,
) -> ValidationReport:
    """Compare the migrated target against the source and return a report.

    Per-table row counts are compared (and, in CHECKSUM mode, checksums); when a
    watermark is supplied the comparison is as-of the snapshot and drift since
    the snapshot is reported (Requirement 6.5 / Property 11). The validator is
    injectable so this orchestration can be unit tested without a database.
    ``should_cancel`` (polled between tables and once per page of a table's scans) lets
    a caller cooperatively stop a long run; the validator raises
    :class:`~dsql_migrator.core.validator.ValidationCancelled` rather than
    returning a partial report. ``on_progress(table, index, total)`` (when given)
    is invoked before each table so a caller can surface live progress.
    ``max_workers`` bounds table-level parallelism; ``None`` (default) reads the
    configured ``validate_max_workers`` so the whole app shares one tuning knob.
    ``deep_only_on_count_mismatch`` runs the expensive checksum/reconciliation only
    for tables whose row counts differ (a fast pre-cut-over sweep).
    """
    workers = max_workers if max_workers is not None else load_config().validate_max_workers
    validator = validator_factory(inputs)
    # Set on the instance rather than threaded through validate/_validate_table/
    # _compare_table and six paging helpers. Optional and best-effort: an injected
    # validator double that does not know the attribute is unaffected.
    if on_page is not None:
        try:
            validator.set_page_hook(on_page)
        except AttributeError:
            pass
    # Drop migration-excluded columns (e.g. oversized-LOB exclusion) so the checksum
    # never compares a column that was never written to the target -> no false "data
    # differs". Row counts + every other column are still validated.
    tables = _apply_column_exclusions(
        list(inputs.inventory.tables), inputs.excluded_columns
    )
    # Stamp the applied DSQL target types so the CHECKSUM honors a target-type remap
    # (no-op when target_types is empty / mode is ROW_COUNT).
    tables = _apply_target_types(tables, inputs.target_types)
    # Stamp the exclusion back onto the finished report. The strip above is what makes
    # the comparison correct, but it also erases the only evidence that a column was
    # left behind, so without this the report claims "Data identical: yes" with no
    # mention of a column that holds no target data at all.
    return with_null_proof_metadata(
        with_migration_excluded_columns(
            validator.validate(
                inputs.source_config,
                inputs.target_config,
                tables,
                inputs.mode,
                watermark=inputs.watermark,
                check_orphans=inputs.check_orphans,
                reconcile=inputs.reconcile,
                should_cancel=should_cancel,
                on_progress=on_progress,
                max_workers=workers,
                deep_only_on_count_mismatch=deep_only_on_count_mismatch,
                quarantined_by_table=inputs.quarantined_by_table,
            ),
            inputs.excluded_columns,
        ),
        absent=inputs.proof_absent_columns,
        unknown=inputs.proof_unknown_tables,
    )


_IDENTITY_DEFER_TABLE_SAMPLE = 5

# How the identity-sequence sync of the last full run stands while it is NOT done and clean
# (ValidationState.identity_sync_open). Only then may a match read as ready for cut over.
IDENTITY_SYNC_RUNNING = "running"
# The report shows the target behind the source, or a table was not compared: not run.
IDENTITY_SYNC_DEFERRED = "deferred"
IDENTITY_SYNC_FAILED = "failed"
# Stopped, or the app restarted while it ran: which sequences it advanced is not known.
IDENTITY_SYNC_UNFINISHED = "unfinished"

# Every way to repeat it; each is safe, a sequence never moves backwards.
_IDENTITY_SYNC_AGAIN = (
    "Click Re-run validation, or use Sync identity sequences on the Cut over step (it is "
    "there when a migrated table has an identity key)."
)


def identity_sync_sentence(validation_state: "ValidationState") -> str:
    """What is left of the last run's identity-sequence sync, in one line for a reader that
    sees only the verdict (the AI tools); ``""`` when nothing is. Pure."""
    return _identity_open_sentence(
        validation_state.identity_sync_open, validation_state.identity_sync_progress
    )


def _identity_open_sentence(
    phase: str, progress: "Optional[tuple[int, int]]" = None
) -> str:
    """:func:`identity_sync_sentence` for a ``phase`` (``ValidationState.identity_sync_open``)."""
    if phase == IDENTITY_SYNC_RUNNING:
        return (
            _identity_sync_label(progress) + ". Not ready for cut over until this is done."
        )
    return {
        IDENTITY_SYNC_DEFERRED: "The identity sequences are not updated yet. ",
        IDENTITY_SYNC_FAILED: "Some identity sequences could not be updated. ",
        IDENTITY_SYNC_UNFINISHED: "The update of the identity sequences did not finish. ",
    }[phase] + _IDENTITY_SYNC_AGAIN if phase else ""


def _identity_sync_label(progress: "Optional[tuple[int, int]]") -> str:
    """The line on the page while the sync runs: ``progress`` is ``(checked, total)``."""
    if progress is None:
        return "Updating identity sequences"
    return f"Updating identity sequences: {progress[0]:,} of {progress[1]:,} tables"


def identity_sync_deferred_tables(report: "ValidationReport") -> tuple[str, ...]:
    """Tables this report PROVES the target is behind on, in report order.

    ``resync_identity_sequences`` sets each sequence to the TARGET's ``MAX(pk) + 1``,
    and its whole correctness argument is its documented precondition: it runs "once
    CDC has drained and the source is frozen". When the target is BEHIND, that value
    is an id the source has ALREADY used and CDC is still going to deliver -- so the
    sync hands the application the very duplicate key it exists to prevent.

    Live-observed: a run with the writer still going and CDC stopped logged SUCCESS
    while advancing ``orders`` to ``RESTART WITH 521`` in the same report that listed
    ``missing on target: 521, 522, 523, 524``. The evidence was already computed and
    simply not consulted.

    "Behind" is deliberately the narrow, POSITIVE evidence rather than
    ``not summary.is_match``: a checksum-only divergence (equal counts, no missing
    rows) leaves ``MAX(pk)`` correct, so the sync is still right there and skipping it
    would lose a real safeguard. Two signals, either sufficient:

    * ``reconcile.missing_on_target > 0`` -- rows exist on the source and not the
      target. Exact, but only available when reconciliation ran.
    * ``source_row_count > target_row_count`` -- the count-only signal, so ROW_COUNT
      mode (no reconciliation) is covered too.

    Returns ``()`` when nothing shows the target behind, i.e. the sync may run. Pure;
    value-free (table names and counts only, never rows).
    """
    behind: list[str] = []
    for item in getattr(report, "items", ()) or ():
        rec = getattr(item, "reconcile", None)
        missing = int(getattr(rec, "missing_on_target", 0) or 0) if rec else 0
        if missing > 0 or item.source_row_count > item.target_row_count:
            behind.append(item.table)
    return tuple(behind)


def resync_identity_sequences(
    target_config: TargetConnectionConfig,
    table_names: "Sequence[str]",
    *,
    aws_profile: Optional[str] = None,
    sync: "Optional[Callable[..., dict]]" = None,
    extras: "Optional[Mapping[str, object]]" = None,
    heartbeat: "Optional[Callable[[], None]]" = None,
    should_stop: "Optional[Callable[[], bool]]" = None,
) -> tuple[dict[str, int], dict[str, str]]:
    """Advance target identity sequences past the CURRENT ``MAX(pk)``. Best-effort.

    Run right after a full validation -- the step the operator reaches just before
    cut-over, once CDC has drained and the source is frozen -- to close a gap the
    Full Load's own post-load sync cannot: with ``GENERATED BY DEFAULT AS IDENTITY``,
    Full Load and CDC both insert EXPLICIT ids, and an explicit id does NOT advance
    the identity sequence. Full Load fixes this at load time, but CDC keeps inserting
    afterwards, so by cut-over the sequence again lags the real MAX -- and the
    application's first auto-insert after cut-over would hit a duplicate key. This is
    the worst failure shape (counts/checksums MATCH, Validation passes, it only
    surfaces post-cut-over), so re-running the idempotent ``RESTART WITH max+1`` here,
    where the tool knows the target and the load has settled, closes it.

    Returns ``(advanced, failed)``: ``advanced`` = ``{table: restart_value}`` for the
    identity tables actually advanced (empty when none are identity / all already
    correct); ``failed`` = ``{table: reason}`` for tables whose sync errored (empty when
    none did). A setup/connection failure (the sync could not even run) is reported as a
    single ``{"<connection>": reason}`` entry -- NOT an empty ``failed``, which would be
    indistinguishable from "nothing to advance" and paint the failure green. Never
    raises: this is a follow-up to a completed comparison and must not turn a good report
    into an error -- but a FAILED sync must be surfaced by the caller (a swallowed one is
    a silent post-cut-over duplicate-key outage, audit finding D2), which the separate
    ``failed`` map makes possible. ``sync`` is an
    injectable seam (tests pass a fake; production uses the introspector over a DSQL
    connection). ``heartbeat`` (the job's liveness reporter) is called per table, and
    ``should_stop`` (its stop) asked: the tables after a stop are in ``failed``.
    """
    if not table_names:
        return {}, {}
    try:
        if sync is None:
            from dsql_migrator.core.target_introspector import (
                sync_identity_sequences as sync,
            )
        from dsql_migrator.core.target_connection import DsqlConnector

        def _factory():
            return DsqlConnector(target_config, aws_profile=aws_profile).connect()

        # ``extras``: the source counters and the tables the conversion makes an identity
        # (see identity_sync_extras); only keys that carry something are passed.
        kwargs = dict(extras or {})
        if heartbeat is not None:
            kwargs["heartbeat"] = heartbeat
        if should_stop is not None:
            kwargs["should_stop"] = should_stop
        result = sync(list(table_names), connection_factory=_factory, **kwargs) or {}
    except Exception as exc:  # noqa: BLE001 - never fail a completed validation on this
        # A setup/connection failure is NOT a no-op. Collapsing it into an empty
        # (advanced, failed) pair is indistinguishable from a genuine "nothing to
        # advance", so it paints a connection failure GREEN -- and the application's
        # first insert after cut-over then hits a duplicate key (audit finding D2).
        # Surface it as a distinct FAILED marker (value-free reason, Property 7) so
        # the runbook renders the red do-not-cut-over notice.
        _head = (str(exc).strip().splitlines() or [""])[0].strip()
        _reason = f"{type(exc).__name__}: {_head}" if _head else type(exc).__name__
        return {}, {"<connection>": _reason}
    # Split advanced (int) from failed (str); None no-ops (no identity column / empty /
    # unreadable) belong to neither. This is the one place the raw result is classified.
    from dsql_migrator.core.target_introspector import partition_identity_sync

    return partition_identity_sync(result)


def settle_moved_identities(
    job_manager: object, migration_state: object, tables: "Sequence[str]",
    failed: "Mapping[str, str]",
) -> None:
    """Take the tables this update covered and did not fail out of the Full Load's own list of
    sequences it could not move, so that step stops asking for a Validation."""
    from dsql_migrator.ui.data_migration._full_load_engine import settle_identity_failures

    if "<connection>" in failed:
        return  # it did not run
    # A key that is no identity has no sequence to wait for; Validation reports it.
    real_failed, _not_identity = _split_not_identity(failed)
    settle_identity_failures(
        job_manager, getattr(migration_state, "job_id", None),
        [name for name in tables if name not in real_failed],
    )


def _connection_prerequisite_notices(
    session: object, *, inventory_ready: bool
) -> "list[tuple[str, str, str]]":
    """Return ALL unmet prerequisites to show before validation can run.

    Validation reads BOTH ends live, so it needs the source inventory plus a
    CURRENT, verified connection to the source AND the target -- the same bar the
    runner enforces. This surfaces EVERY unmet prerequisite UPFRONT (each a
    ``(tone, header, body)``) so the user fixes them in one trip to Connect rather
    than discovering target only after fixing source (or hitting a post-click
    error). The target is treated symmetrically with the source. Inventory-missing
    is returned alone (the source schema is unknown until Step 1 runs). Returns an
    empty list when everything is ready. Pure (no NiceGUI), so it is unit-testable.
    """
    if not inventory_ready:
        return [
            (
                "warning",
                "Run Step 1 first",
                "No source inventory yet. Run Step 1 (Evaluation) to introspect "
                "the source schema.",
            )
        ]
    notices: list[tuple[str, str, str]] = []
    has_source = bool(getattr(session, "has_source", lambda: False)())
    source_verified = bool(getattr(session, "source_verified", False))
    if not has_source or not source_verified:
        notices.append(
            (
                "warning",
                "Source connection needed",
                "Validation reads the source live, so it needs a verified source "
                "connection. "
                + (
                    "Set up the source in the Connect section above, then test it."
                    if not has_source
                    else "Test the source connection on the Connect screen to "
                    "(re)connect, then run validation."
                ),
            )
        )
    has_target = bool(getattr(session, "has_target", lambda: False)())
    target_verified = bool(getattr(session, "target_verified", False))
    if not has_target or not target_verified:
        notices.append(
            (
                "warning",
                "Target connection needed",
                "Validation reads the target (Aurora DSQL) live and its access "
                "token is short-lived, so it needs a verified target connection. "
                + (
                    "Set up the target in the Connect section above, then test it."
                    if not has_target
                    else "Test the target connection on the Connect screen to "
                    "(re)connect, then run validation."
                ),
            )
        )
    return notices


def job_status_to_step_status(job_status: str) -> Optional[StepStatus]:
    """Map a :class:`JobManager` job status to the Validation step status.

    Returns ``DONE``/``FAILED`` for those terminal states, ``NOT_STARTED`` for
    ``CANCELLED`` (a cancelled run produced no report, so the step reads as "not
    run" and can be re-run — it is not a failure), and ``None`` while the job is
    still ``PENDING``/``RUNNING`` (the step stays ``IN_PROGRESS``).
    """
    if job_status == "DONE":
        return StepStatus.DONE
    if job_status == "FAILED":
        return StepStatus.FAILED
    if job_status == "CANCELLED":
        return StepStatus.NOT_STARTED
    return None


# ---------------------------------------------------------------------------
# Report summary + drift presentation (NiceGUI-agnostic)
# ---------------------------------------------------------------------------


def cdc_active_connector_names(migration_state: object) -> tuple[str, ...]:
    """Return the CDC connectors believed to be RUNNING right now (best-effort).

    Used by the Validation screen to warn that a non-zero source/target count
    difference may just be CDC lag (the target is a moving target while the stream
    flows), not data loss -- so a confirmatory cut-over check should run with the
    source quiesced. Reads what the Data Migration screen's read-only poll last
    recorded, a connector whose task stopped left out; it can be stale on this screen
    (we do not poll MSK here), which is acceptable for an advisory banner. Pure: no AWS,
    no NiceGUI.
    """
    return tuple(n for n in cdc_running_connectors(migration_state) if n)


@dataclass(frozen=True)
class ValidationSummary:
    """A snapshot summary of a validation report for display (Requirement 6.4).

    Beyond the per-table match counts, this carries the three pre-cut-over
    readiness checks the Validation report is built around: the data is identical
    (counts/checksum), there are no mismatched records (full PK reconciliation),
    and no table errored. ``ready_for_cutover`` is ``True`` only when all three
    pass, so a reviewer gets one clear go/no-go verdict.
    """

    total_tables: int
    matched_tables: int
    mismatched_tables: int
    orphan_count: int
    is_match: bool
    mode: str
    as_of: str
    # Pre-cut-over readiness checks.
    reconcile_performed: bool
    reconciled_tables: int
    inconsistent_tables: int
    missing_on_target: int
    extra_on_target: int
    errored_tables: int
    ready_for_cutover: bool
    # Names of the tables that did NOT pass (mismatch or error), in report order,
    # so the UI can list/jump to exactly the tables needing attention.
    failed_tables: tuple[str, ...] = ()
    # Tables whose ENTIRE shortfall is rows the migration is known to have dropped
    # (quarantined), i.e. deficit == rows_quarantined exactly. Already-explained
    # findings, not new data loss -- so the readiness panel can say so instead of
    # reporting them as unexplained mismatches beside a per-table blurb that says the
    # opposite. A table with any unaccounted-for shortfall is deliberately NOT here.
    quarantine_explained_tables: tuple[str, ...] = ()
    # Rows dropped across those tables (the size of the explained shortfall).
    quarantine_explained_rows: int = 0
    # Per-table columns the CHECKSUM could NOT value-compare (FLOAT/DOUBLE/JSON -- no
    # byte-identical cross-engine form). Surfaced so a "Data identical" verdict is read
    # as "every column EXCEPT these", not "every column verified" (a non-key value diff
    # confined to such a column is undetected by any mode). Empty outside CHECKSUM mode.
    checksum_excluded_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)
    # Per-table columns the OPERATOR excluded from the migration, so they hold no data on
    # the target and were not validated either. A permanent data gap rather than a
    # rendering limit, so it is surfaced in every mode -- see
    # ``TableValidationResult.migration_excluded_columns``.
    migration_excluded_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)
    # Whether the run REQUESTED record-level reconciliation (regardless of eligibility).
    # Distinguishes "turned off" from "requested but no eligible table" so the latter is
    # never presented as a clean pass -- in the DEFAULT ROW_COUNT mode a same-count-but-
    # different-rows divergence would otherwise release cut over as a silent false MATCH.
    reconcile_requested: bool = False
    # Tables reconciliation was REQUESTED for but could NOT cover (composite/non-integer
    # PK), compared by count/checksum only (== ``reconcile_skipped_tables(report)``).
    reconcile_inapplicable_tables: tuple[str, ...] = ()
    # The column-exclusion NULL proof (see ``TableValidationResult.excluded_nonnull_counts``):
    # tables whose excluded columns are proven NULL in every row; values found where a
    # Full Load type makes that a mismatch (``excluded_values``) or where it only warns
    # (CDC only, ``excluded_values_warned``); proofs not determined (table -> reason);
    # legacy entries (rows take the target DEFAULT) with their non-NULL counts; and
    # excluded columns not on the Aurora DSQL table.
    null_proven: dict[str, tuple[str, ...]] = field(default_factory=dict)
    excluded_values: dict[str, dict[str, int]] = field(default_factory=dict)
    excluded_values_warned: dict[str, dict[str, int]] = field(default_factory=dict)
    proof_not_determined: dict[str, str] = field(default_factory=dict)
    legacy_values: dict[str, dict[str, int]] = field(default_factory=dict)
    # Legacy (omit-only) columns whose count is 0: NULL in every row, nothing to convert.
    legacy_null: dict[str, tuple[str, ...]] = field(default_factory=dict)
    proof_absent: dict[str, tuple[str, ...]] = field(default_factory=dict)
    # Tables that failed ONLY because an excluded column holds values (every other check
    # passed): the reload runbook's "backfill" cannot fix them.
    excluded_values_only_tables: tuple[str, ...] = ()
    # Tables whose orphan check could not run (``orphan_check_error``, G140), and of those
    # the ones not matched ONLY because of it (G141, ``TableValidationResult.
    # orphan_check_only``): their data matched, so they are no data mismatch, and no reload
    # backfills them -- Orphan records says what to fix.
    orphan_check_failed_tables: tuple[str, ...] = ()
    orphan_check_only_tables: tuple[str, ...] = ()
    # Whether every one of those had its CHECKSUM compared (and matched): a fast sweep skips
    # it for a table whose row counts agree, so the recovery notice names only what ran.
    orphan_check_only_checksummed: bool = False
    # Tables compared whose row counts match and whose CHECKSUM differs: rows on the target
    # hold other values than the source's, which an append (it adds missing rows and keeps
    # every row already there) cannot repair -- a Drop & reload of the table does.
    checksum_only_tables: tuple[str, ...] = ()
    # Tables whose comparison failed (``error``): nothing was found to differ in them.
    errored_table_names: tuple[str, ...] = ()
    # The foreign keys with orphan rows, as "table.key -> parent (N row(s))".
    orphan_keys: tuple[str, ...] = ()
    #: Those of :attr:`orphan_keys` whose parent table is short by rows the load dropped: the
    #: source can hold the parents, so its child rows are not what to correct.
    dropped_parent_orphan_keys: tuple[str, ...] = ()
    #: Tables that Fast sweep compared by row count only, also in a CHECKSUM run.
    count_only_tables: tuple[str, ...] = ()

    @property
    def row_counts_only(self) -> bool:
        """The run did not compare the values of every table: a match says that the row
        counts agree, and does not show an UPDATE that never arrived."""
        return not str(self.mode).upper().endswith("CHECKSUM") or bool(self.count_only_tables)

    @property
    def uncompared_tables(self) -> tuple[str, ...]:
        """Failed tables in which nothing was found to differ: their comparison, or only
        their orphan check, could not finish."""
        return tuple(
            t for t in self.failed_tables
            if t in self.errored_table_names or t in self.orphan_check_only_tables
        )

    @property
    def differing_tables(self) -> tuple[str, ...]:
        """Failed tables in which the comparison found a difference that the load did not
        report: those with "Differs" in the result table (:func:`_table_result`)."""
        others = {*self.uncompared_tables, *self.quarantine_explained_tables}
        return tuple(t for t in self.failed_tables if t not in others)

    @property
    def reconcile_inapplicable_for_all(self) -> bool:
        """Reconciliation was requested but NO table was eligible (all inapplicable).

        The dangerous state: record-level verification could not run for a single table,
        so a row-count match does NOT prove the record sets match. Callers use this to
        keep such a run from reading as a clean, record-verified pass.
        """
        return (
            self.reconcile_requested
            and self.reconciled_tables == 0
            and bool(self.reconcile_inapplicable_tables)
        )

    @property
    def has_extra_target_rows(self) -> bool:
        """Does the target hold rows the source does not? Pure.

        The signature of a DELETE that never applied -- the one difference profile the
        idempotent-reload runbook CANNOT fix. ``INSERT ... ON CONFLICT`` only fills missing
        rows; it never removes one, so telling an operator to "re-run Full Load + CDC to
        backfill the gap" for an extra row sends them through ~30 minutes of reload to
        arrive at the identical mismatch. Clearing an extra row needs the target table
        dropped and reloaded (or the row deleted), which is a different runbook.
        """
        return self.extra_on_target > 0

    @property
    def unexplained_mismatched_tables(self) -> int:
        """Mismatched tables whose shortfall is NOT fully explained by dropped rows.

        This is the number a reviewer must actually investigate. ``mismatched_tables``
        counts every non-matching table, so on a run whose only finding is a known
        quarantine it reported work that does not exist.
        """
        return max(0, self.mismatched_tables - len(self.quarantine_explained_tables))


def _sign_off_scope(report: ValidationReport) -> "tuple[dict[str, int], set]":
    """What accepting the gap signs off: ``{table: dropped rows}`` of the tables whose whole
    shortfall is explained, and the orphan rows of each foreign key."""
    return (
        {
            item.table: item.rows_quarantined
            for item in report.items
            if item.deficit_explained_by_quarantine
        },
        {(f.table, f.foreign_key, f.orphan_count) for f in report.orphan_findings},
    )


def explained_gap_unproven(tables: "Sequence[str]") -> str:
    """What an explained row gap leaves open, in the words both screens use: a table with a
    dropped row can never match by checksum, and a row count reads no value."""
    return (
        "This validation did not prove the values of the other rows in "
        f"{bounded_table_names(list(tables))}: a row count does not compare values, and a "
        "checksum always differs while a row is missing."
    )


def orphan_sign_off(summary: "ValidationSummary") -> str:
    """The orphan rows that accepting an explained gap leaves on Aurora DSQL, and what they
    mean for their foreign keys; ``""`` when there are none. Starts with a space."""
    if not summary.orphan_keys:
        return ""
    return (
        " The orphan check also found child rows with no parent row: "
        f"{bounded_table_names(summary.orphan_keys)}. "
        + (
            "A parent row that the load dropped leaves its child rows like this. "
            if summary.dropped_parent_orphan_keys
            else ""
        )
        + "Once added, these foreign keys refuse every new row without a parent, but Aurora "
        "DSQL's check of the rows already loaded fails for them while these rows stay."
    )


def cutover_release_state(
    summary: "Optional[ValidationSummary]", *, gap_accepted: bool = False
) -> str:
    """Whether the cut-over runbook is released, and if not, why. Pure.

    Returns one of:

    * ``"clean"``     -- validation matched outright; nothing to acknowledge.
    * ``"unverified"`` -- row counts match but record-level reconciliation was REQUESTED
      and ran on NO table (all composite/non-integer PK), in a non-CHECKSUM mode: a
      same-count-but-different-rows divergence is undetected, so this must NOT release
      cut-over as clean. A soft-block: re-run in CHECKSUM (it value-compares every row)
      to clear it. CHECKSUM mode never reaches here (it verifies the records itself).
    * ``"accepted"``  -- the only remaining differences are rows the migration already
      reported dropping, AND the operator has explicitly accepted that gap.
    * ``"acceptable"`` -- same difference profile, but not yet accepted: offer the
      acknowledgement rather than a dead end.
    * ``"blocked"``   -- something is unexplained (or there is no result yet), so
      cut-over must stay shut.

    Why ``"acceptable"`` has to exist: the gate previously released on ``is_match``
    alone, while its own copy promised cut-over was possible when "every difference is
    explained". No such path existed, so a run whose sole finding was a permanently
    quarantined row could never reach cut-over -- and reloading cannot fix it, because
    the value is one DSQL is unable to store. That made the step unreachable by design
    rather than by any operator decision.

    The acknowledgement is still required (never auto-released): rows really are absent
    from the target, and that is a call the operator owns. ``gap_accepted`` is ignored
    unless the difference profile genuinely qualifies, so an old acceptance cannot leak
    onto a later run that has a real mismatch.
    """
    if summary is None:
        return "blocked"
    # Row counts match but record-level reconciliation was REQUESTED and covered NO
    # table (all composite/non-integer PK) in a non-CHECKSUM mode: the record sets are
    # UNVERIFIED, so this must not read as a clean, record-verified pass (the v0.1.435
    # verdict warning must reach the cut-over gate, not only the results screen).
    # Mirrors _render_verdict's own ``reconcile_inapplicable_for_all and not
    # _is_checksum`` guard. CHECKSUM mode value-compares every row, so it stays clean.
    _is_checksum = str(summary.mode).upper().endswith("CHECKSUM")
    if (
        summary.ready_for_cutover
        and summary.reconcile_inapplicable_for_all
        and not _is_checksum
    ):
        return "unverified"
    if summary.ready_for_cutover:
        return "clean"
    # Nothing acknowledged-able: there must be a KNOWN gap to sign off on. Strictly this
    # is implied by the unexplained/errored test below (with no explained tables, every
    # mismatch is unexplained), but it is kept as the explicit statement of the
    # precondition -- "acceptable" is only ever about rows the migration already reported
    # dropping, never about a difference nobody has accounted for.
    if not summary.quarantine_explained_tables:
        return "blocked"
    if summary.unexplained_mismatched_tables or summary.errored_tables:
        return "blocked"
    return "accepted" if gap_accepted else "acceptable"


def validation_step_view(
    session: object,
    validation_state: "ValidationState",
    migration_state: object,
    job_manager: JobManager,
    inventory: "Optional[SourceInventory]",
) -> Optional[StepView]:
    """What the Validation step shows next to its title, in the sidebar and in the step bar;
    ``None`` to show its status. The status is DONE once a validation ran, whatever it found,
    so a finished run shows its verdict: the one in the box below the page title."""
    report = validation_state.result
    status = get_status(session.workflow, WorkflowStep.VALIDATION)  # type: ignore[attr-defined]
    if (
        status is StepStatus.IN_PROGRESS
        and validation_state.job_id is not None
        and not _running_job_alive(job_manager, validation_state)
    ):
        return FINISHED_UNSEEN
    if (
        status is StepStatus.IN_PROGRESS
        and report is not None
        and _running_job_alive(job_manager, validation_state)
    ):
        return StepView("Updating identity sequences", "active")
    if report is None or status is not StepStatus.DONE:
        return None
    rechecking = len(validation_state.recheck_tables)
    if rechecking and _running_job_alive(job_manager, validation_state):
        return StepView(f"Re-checking {_tables(rechecking)}", "active")
    inputs = _verdict_inputs(
        session, validation_state, migration_state, job_manager, inventory
    )
    del inputs["scope_extra"]  # a note below the verdict, not part of it
    verdict = report_verdict(
        summarize_validation(report),
        format_drift(report),
        restored=validation_state.restored,
        **inputs,
    )
    return StepView(verdict.label, verdict.tone)


def _tables(count: int) -> str:
    return f"{count:,} table" + ("" if count == 1 else "s")


def _verdict_inputs(
    session: object,
    validation_state: "ValidationState",
    migration_state: object,
    job_manager: JobManager,
    inventory: "Optional[SourceInventory]",
) -> dict:
    """What holds a report besides its own content, as arguments of :func:`_render_result`.
    No I/O: the page and the step's state are drawn from it."""
    report = validation_state.result
    # After a table-set change (Full load only, G12; Full load + CDC, G17): a report from
    # before the change does not cover the tables selected since.
    missing, extra = validation_scope_gap(
        report, inventory, migration_state, validation_state.table_exclude,
        covered=full_load_covered_tables(migration_state, job_manager),
    )
    # The gates as Validation shows them: per table, without the state of a read or a probe.
    # One that cannot be built is None, and the report is shown without it.
    dlq, replica_identity, catalog_drift = _cdc_gates(
        migration_state, validation_state, session,
        summary=summarize_validation(report),  # type: ignore[arg-type]
        check=False, isolated=True,
    )
    return {
        "scope_missing": missing,
        "scope_extra": extra,
        "stale": validation_stale_tables(
            validation_state, migration_state, job_manager,
            session.workflow,  # type: ignore[attr-defined]
        ),
        "cdc_gate": dlq,
        "replica_identity_gate": replica_identity,
        "catalog_drift_gate": catalog_drift,
        "identity_open": validation_state.identity_sync_open,
    }


def summarize_validation(report: ValidationReport) -> ValidationSummary:
    """Summarize ``report`` into match counts and the three readiness checks."""
    matched = sum(1 for item in report.items if item.matched)
    as_of = humanize_as_of(report.snapshot_timestamp)
    reconciled = [item for item in report.items if item.reconcile is not None]
    inconsistent = [
        item for item in reconciled if not item.reconcile.consistent  # type: ignore[union-attr]
    ]
    errored = [item for item in report.items if item.error is not None]
    missing = sum(item.reconcile.missing_on_target for item in reconciled)  # type: ignore[union-attr]
    extra = sum(item.reconcile.extra_on_target for item in reconciled)  # type: ignore[union-attr]
    # Tables whose whole shortfall is rows the migration already reported as dropped.
    # ``deficit_explained_by_quarantine`` requires an EXACT match (deficit ==
    # rows_quarantined), so a table 4 rows short having dropped 1 stays unexplained --
    # that strictness is what keeps a real loss from hiding behind a known one.
    quarantine_explained = tuple(
        item.table for item in report.items if item.deficit_explained_by_quarantine
    )
    quarantine_rows = sum(
        item.rows_quarantined
        for item in report.items
        if item.deficit_explained_by_quarantine
    )
    orphan_only = [item for item in report.items if item.orphan_check_only]

    def _orphan_keys(findings: "Iterable[OrphanFinding]") -> "tuple[str, ...]":
        return tuple(
            f"{f.table}.{f.foreign_key} -> {f.referenced_table} ({f.orphan_count:,} row(s))"
            for f in findings
        )

    return ValidationSummary(
        total_tables=len(report.items),
        matched_tables=matched,
        mismatched_tables=len(report.items) - matched,
        orphan_count=len(report.orphan_findings),
        is_match=report.is_match,
        mode=report.mode.value,
        as_of=as_of,
        reconcile_performed=bool(reconciled),
        reconciled_tables=len(reconciled),
        inconsistent_tables=len(inconsistent),
        missing_on_target=missing,
        extra_on_target=extra,
        errored_tables=len(errored),
        # Cut-over readiness == the overall sound verdict (which already folds in
        # reconciliation + per-table errors via ``matched``); named explicitly so
        # the report can phrase it as a go/no-go for cut-over.
        ready_for_cutover=report.is_match,
        failed_tables=failed_table_names(report),
        quarantine_explained_tables=quarantine_explained,
        quarantine_explained_rows=quarantine_rows,
        checksum_excluded_columns={
            item.table: tuple(item.checksum_excluded_columns)
            for item in report.items
            if item.checksum_excluded_columns
        },
        migration_excluded_columns={
            item.table: tuple(item.migration_excluded_columns)
            for item in report.items
            if item.migration_excluded_columns
        },
        reconcile_requested=_reconcile_was_requested(report),
        reconcile_inapplicable_tables=reconcile_skipped_tables(report),
        orphan_check_failed_tables=tuple(
            item.table for item in report.items if item.orphan_check_error
        ),
        orphan_check_only_tables=tuple(item.table for item in orphan_only),
        orphan_check_only_checksummed=bool(orphan_only)
        and all(item.checksum_match for item in orphan_only),
        checksum_only_tables=tuple(
            item.table
            for item in report.items
            if item.error is None and item.row_count_match and item.checksum_match is False
        ),
        errored_table_names=tuple(item.table for item in errored),
        orphan_keys=_orphan_keys(report.orphan_findings),
        dropped_parent_orphan_keys=_orphan_keys(
            f for f in report.orphan_findings if f.referenced_table in quarantine_explained
        ),
        count_only_tables=count_verified_tables(report),
        **_proof_summary(report),
    )


def _proof_summary(report: ValidationReport) -> dict:
    """The NULL-proof roll-up of ``report`` for :class:`ValidationSummary`. Pure."""
    null_proven: dict[str, tuple[str, ...]] = {}
    blocking: dict[str, dict[str, int]] = {}
    warned: dict[str, dict[str, int]] = {}
    undetermined: dict[str, str] = {}
    legacy: dict[str, dict[str, int]] = {}
    legacy_null: dict[str, tuple[str, ...]] = {}
    absent: dict[str, tuple[str, ...]] = {}
    only: list[str] = []
    for item in report.items:
        if item.proof_absent_columns:
            absent[item.table] = tuple(item.proof_absent_columns)
        if item.proof_state == "not_determined":
            undetermined[item.table] = item.proof_reason or ""
            continue
        if item.proof_state != "complete":
            continue
        values = {c: n for c, n in item.excluded_nonnull_counts.items() if n}
        if values and item.excluded_values_block:
            blocking[item.table] = values
            if (
                item.error is None
                and not item.orphan_check_error
                and item.row_count_match
                and item.checksum_match is not False
                and (item.reconcile is None or item.reconcile.consistent)
            ):
                only.append(item.table)
        elif values:
            warned[item.table] = values
        elif item.excluded_nonnull_counts:
            null_proven[item.table] = tuple(sorted(item.excluded_nonnull_counts))
        kept = {c: n for c, n in item.legacy_nonnull_counts.items() if n}
        if kept:
            legacy[item.table] = kept
        null_legacy = tuple(sorted(c for c, n in item.legacy_nonnull_counts.items() if not n))
        if null_legacy:
            legacy_null[item.table] = null_legacy
    return {
        "null_proven": null_proven,
        "excluded_values": blocking,
        "excluded_values_warned": warned,
        "proof_not_determined": undetermined,
        "legacy_values": legacy,
        "legacy_null": legacy_null,
        "proof_absent": absent,
        "excluded_values_only_tables": tuple(only),
    }


def legacy_values_remedy(migration_state, job_manager) -> str:
    """How an omit-only entry becomes NULL in THIS session, built from the same lock state
    so it never names a step the lock forbids.

    The rows only become NULL when the table is dropped and reloaded. Change & reload does
    that while the Full Load's job record exists (on a Full Load type: CDC only switches
    first); otherwise Start over and a Full Load that drops and recreates the table. A
    stack must be deleted first in both cases -- a fresh session would find it and adopt
    the same omit-only column again -- and a running create or delete must finish."""
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.data_migration._table_set_lock import _stop_then, exclusion_lock_state
    from dsql_migrator.ui.data_migration._cdc_state import cdc_streaming_started
    from dsql_migrator.ui.data_migration._models import MigrationType

    lock = exclusion_lock_state(migration_state, job_manager)
    migration_type = getattr(migration_state, "migration_type", None)
    cdc_only = migration_type is MigrationType.CDC_ONLY
    job_id = getattr(migration_state, "job_id", None)
    if job_id is not None and _current_job(job_manager, job_id) is not None:
        then = (
            "switch the migration type to Full load + CDC and use Change & reload in "
            "Exclude tables & columns there (tick the table)"
            if cdc_only
            else "use Change & reload in Exclude tables & columns and tick the table"
        )
    else:
        # Locked or not: only Start over clears the omit-only mark (a plain Full Load
        # would omit the column again, so its rows would take the DEFAULT again).
        then = (
            ("Start over, choose Full load + CDC (CDC only never rewrites rows already on "
             "Aurora DSQL), exclude it again" if cdc_only
             else "Start over, exclude it again")
            + ", and choose to drop and recreate the table in the Start Full Load dialog"
        )
    delete = (
        "switch the migration type to Full load + CDC and delete the CDC infrastructure on "
        "its CDC step"
        if migration_type is MigrationType.FULL_LOAD_ONLY
        else "delete the CDC infrastructure on the CDC step"
    )
    if lock.tier == 0:
        steps = f"wait for the CDC infrastructure deletion to finish, then {then}"
    elif lock.tier == 1:
        steps = f"wait for the CDC infrastructure create to finish, {delete}, then {then}"
    elif lock.cell in ("R1", "R1b", "R2", "R3"):
        if cdc_streaming_started(migration_state, job_manager):
            delete = _stop_then(migration_state, job_manager) + delete
        steps = f"{delete}, then {then}"
    else:
        steps = then
    return f"To load it as NULL, {steps}."


def adopted_exclusions(migration_state) -> "frozenset[tuple[str, str]]":
    """The ``(table, column)`` entries whose saved rule line says it was adopted from an
    attached stack (``# adopted from <stack>``)."""
    from dsql_migrator.core.exclusion_rules import parse_rules

    text = getattr(migration_state, "exclusion_rules_text", lambda: None)() or ""
    rules, _errors = parse_rules(text)
    found = set()
    for rule in rules.values():
        if (rule.kind == "column" and "adopted from" in rule.comment
                and not any(p.wildcard for p in rule.parts)):
            schema, table, column = (p.text for p in rule.parts)
            found.add((f"{schema}.{table}", column))
    return frozenset(found)


def excluded_values_remedy(migration_state, job_manager) -> str:
    """How to clear values found in an excluded NULL column, for THIS session. Pure-ish
    (reads the job record). Names only actions the tool offers today."""
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.data_migration._cdc_state import cdc_streaming_started

    job_id = getattr(migration_state, "job_id", None)
    cdc_only = getattr(migration_state, "migration_type", None) is MigrationType.CDC_ONLY
    if cdc_only and job_id is None:
        # G25 (decision A): CDC wrote these rows, so this CDC stack has streamed, and a Full
        # load + CDC Full Load there is a new start point -- refused until new CDC topics.
        return (
            "Rows that were on Aurora DSQL before CDC started keep their values: CDC "
            "never writes an excluded column. To hold NULL there, Delete CDC "
            "infrastructure and deploy it again (a new Full Load start point needs new CDC "
            "topics), then switch the migration type to Full load + CDC, run its Full Load "
            "choosing Drop & reload for it, and Start CDC."
        )
    if job_id is not None:
        from dsql_migrator.core.job_manager import JobNotFoundError

        try:
            job_manager.get_status(job_id)
        except JobNotFoundError:
            return (
                "The Full Load job record is gone, so the table cannot be reloaded from "
                "this session: Start over, then migrate it again."
            )
        except Exception:  # noqa: BLE001 - fall through to the usual path
            pass
    try:
        streaming = bool(cdc_streaming_started(migration_state, job_manager))
    except Exception:  # noqa: BLE001 - unknown: name the safe order
        streaming = True
    # The Full Load step exists only for a Full load type; CDC-only reaches it by a type
    # switch (the type is locked while CDC streams, so after Stop CDC).
    switch = (
        "set Migration type to Full load + CDC at the top of the Data Migration step, "
        if cdc_only
        else ""
    )
    reload = (
        "reload the table on the Full Load step ('Reload specific tables…') and choose "
        "Drop & reload (an append keeps the stored values)"
    )
    if streaming:
        from dsql_migrator.ui.data_migration._table_set_lock import _stop_then

        return (
            "A table cannot be dropped while CDC streams to it: "
            + _stop_then(migration_state, job_manager)
            + switch
            + reload
            + ", then Start CDC again (the excluded columns are unchanged, so the CDC "
            "infrastructure stays)."
        )
    text = switch + reload + "."
    return text[0].upper() + text[1:]


# Sentinel string shown for the as-of when validation ran against the live source.
_LIVE_SOURCE_AS_OF = "live source (no watermark)"


def humanize_as_of(snapshot_timestamp: object) -> str:
    """Format the as-of consistency point for display (human-readable UTC).

    Renders a watermark timestamp as e.g. ``"2026-01-02 03:04 UTC"`` (minute
    precision is enough for a consistency point) instead of a raw ISO-8601 string
    with microseconds/offset. Returns the live-source sentinel when there is no
    watermark. Accepts any object exposing ``strftime`` (a ``datetime``); anything
    else degrades to ``str`` so the UI never breaks on an unexpected value.
    """
    if snapshot_timestamp is None:
        return _LIVE_SOURCE_AS_OF
    strftime = getattr(snapshot_timestamp, "strftime", None)
    if callable(strftime):
        return strftime("%Y-%m-%d %H:%M UTC")
    return str(snapshot_timestamp)


def failed_table_names(report: ValidationReport) -> tuple[str, ...]:
    """Return the names of tables that did not pass, in report order.

    A table "failed" when it errored or did not match (count/checksum/record
    divergence). Used to list and jump to exactly the tables needing attention.
    """
    return tuple(
        item.table
        for item in report.items
        if item.error is not None or not item.matched
    )


def _reconcile_was_requested(report: ValidationReport) -> bool:
    """Whether the run asked for record-level reconciliation.

    Prefers the explicit ``reconcile_requested`` flag (set by the validator), falling
    back to "at least one table reconciled" for a legacy report written before the flag
    existed. The fallback matters because ``report_run_options`` / a re-hydrated snapshot
    must still recover the right answer.
    """
    return report.reconcile_requested or any(
        item.reconcile is not None for item in report.items
    )


def reconcile_skipped_tables(report: ValidationReport) -> tuple[str, ...]:
    """Return tables that reconciliation was REQUESTED for but could not cover.

    When reconciliation was requested, a table with no :class:`ReconcileResult` (and no
    error, not a fast-sweep count-verified skip) was skipped because its primary key is
    composite/non-integer, so it was compared by count/checksum only. This now fires even
    when ZERO tables reconciled (e.g. an all-UUID/composite-PK schema): the earlier
    ``if not any_reconciled: return ()`` short-circuit hid exactly that case, so an
    all-inapplicable run was misreported as "reconciliation turned off". Fast-sweep
    "verified by count" tables are EXCLUDED here (they have their own honest label via
    :func:`count_verified_tables`). Empty when reconciliation was not requested -- the UI
    explains the global off state separately.
    """
    if not _reconcile_was_requested(report):
        return ()
    return tuple(
        item.table
        for item in report.items
        if item.reconcile is None
        and item.error is None
        and not item.deep_checks_skipped
    )


def _split_schema(table_name: str) -> tuple[str, str]:
    """Split a ``schema.table`` name into ``(schema, table)``.

    Falls back to a ``"(default)"`` schema when the name is not dotted, so a chip
    always has a stable group key. Only the FIRST dot splits, so a dotted table
    name keeps its remainder intact.
    """
    schema, separator, obj = table_name.partition(".")
    if separator and schema and obj:
        return schema, obj
    return "(default)", table_name


def group_objects_by_schema(
    table_names: "Sequence[str]",
) -> "list[tuple[str, list[str]]]":
    """Group fully-qualified table names by schema for the object picker.

    Returns ``[(schema, [full_name, ...]), ...]`` sorted by schema then name, so
    the validation object picker can render schema-colored, clickable chips in a
    stable order. Pure (no NiceGUI), so the grouping is unit-testable.
    """
    buckets: dict[str, list[str]] = {}
    for name in table_names:
        schema, _obj = _split_schema(name)
        buckets.setdefault(schema, []).append(name)
    return [(schema, sorted(buckets[schema])) for schema in sorted(buckets)]


def count_verified_tables(report: ValidationReport) -> tuple[str, ...]:
    """Return tables the fast sweep verified by ROW COUNT only (deep checks skipped).

    These had equal counts, so the fast sweep (deep-check-only-on-count-mismatch)
    skipped their checksum/reconciliation. Surfaced so the UI can state honestly
    that they were verified by count -- a count match, not a proven row-identical
    match -- distinct from a composite-PK reconcile skip.
    """
    return tuple(
        item.table
        for item in report.items
        if item.deep_checks_skipped and item.error is None
    )


def _bounded_names(names: "Sequence[str]", limit: int = 6) -> str:
    """Join table names for a log detail, capped so the 500-char limit is never hit."""
    shown = ", ".join(names[:limit])
    return shown + (f" (+{len(names) - limit} more)" if len(names) > limit else "")


def _proof_clause(summary: "ValidationSummary") -> str:
    """The NULL-proof state in a few words, for the bounded log caveat."""
    parts = []
    if summary.excluded_values:
        parts.append(f"VALUES found in {len(summary.excluded_values)} table(s)")
    if summary.excluded_values_warned:
        parts.append(f"values from before CDC in {len(summary.excluded_values_warned)} table(s)")
    if summary.proof_not_determined:
        parts.append(f"NULL not determined for {len(summary.proof_not_determined)} table(s)")
    if summary.legacy_values:
        parts.append(f"{len(summary.legacy_values)} table(s) keep the target DEFAULT (omit-only)")
    if summary.legacy_null:
        parts.append(f"NULL in every row (omit-only) in {len(summary.legacy_null)} table(s)")
    if summary.null_proven:
        parts.append(f"NULL proven in {len(summary.null_proven)} table(s)")
    return ", ".join(parts) if parts else "NULL not proven"


def verdict_evidence_caveats(
    summary: "ValidationSummary", report: ValidationReport
) -> str:
    """Every reason the verdict is WEAKER than "MATCH … ready for cut-over" reads.

    The activity log is the artifact an auditor attaches to a change ticket, and its
    strongest line was not falsifiable from the log itself: the verdict names the
    REQUESTED mode and a reconcile clause that fires as soon as ONE table reconciled,
    so a fast sweep that compared 10 of 11 tables by ``COUNT(*)`` alone, a schema where
    only one table had a reconcilable primary key, and a fully value-compared run all
    produced the identical line. A column the operator excluded from the migration --
    which holds no data on the target and is dropped from the checksum -- was likewise
    invisible: v0.1.491 disclosed it in the text/JSON report and the readiness panel,
    but never in the log.

    The report and the panel already say all of this (``render_validation_report``,
    the readiness notices); this is the same disclosure compressed to one log clause,
    so the three surfaces cannot disagree. Returns ``""`` when the verdict really is as
    strong as it reads.

    Pure: counts and identifiers only, never a row value (Property 7). Bounded: table
    lists are capped, because ``log_activity`` truncates a detail at 500 characters and
    a silent truncation would itself be a false reassurance.
    """
    parts: list[str] = []
    # Worst first: a column that was never written to the target at all. "Excluded"
    # rather than "not compared" -- there is nothing on the target to compare.
    if summary.migration_excluded_columns:
        detail = "; ".join(
            f"{table} ({', '.join(cols)})"
            for table, cols in list(summary.migration_excluded_columns.items())[:4]
        )
        more = len(summary.migration_excluded_columns) - 4
        parts.append(
            "columns EXCLUDED from the migration (not written, so not value-compared; "
            f"{_proof_clause(summary)}): {detail}"
            + (f" (+{more} more table(s))" if more > 0 else "")
        )
    # Fast sweep: equal counts meant the checksum/reconcile never ran for these tables,
    # so the verdict's own mode label over-states what was actually compared.
    count_only = count_verified_tables(report)
    if count_only:
        parts.append(
            f"{len(count_only)}/{summary.total_tables} table(s) compared by ROW COUNT "
            "only -- fast sweep skipped their deep check: "
            f"{_bounded_names(count_only)}"
        )
    # Reconcile coverage: "0 missing / 0 extra" is true of the tables it covered, which
    # is not necessarily the tables in the verdict.
    if summary.reconcile_requested:
        inapplicable = summary.reconcile_inapplicable_tables
        if not summary.reconcile_performed:
            parts.append(
                "record-level reconcile ran for NO table (composite / non-integer "
                f"primary key): {_bounded_names(inapplicable)}"
                if inapplicable
                else "record-level reconcile ran for no table"
            )
        elif inapplicable:
            parts.append(
                f"record reconcile covered {summary.reconciled_tables}/"
                f"{summary.total_tables} table(s); not reconciled (composite / "
                f"non-integer primary key): {_bounded_names(inapplicable)}"
            )
    return "; ".join(parts)


# ---------------------------------------------------------------------------
# Re-checking individual tables (merge a fresh comparison into a prior report)
# ---------------------------------------------------------------------------


def merge_revalidated(
    report: ValidationReport,
    new_items: "Sequence[TableValidationResult]",
    *,
    orphan_findings: "Optional[Sequence[OrphanFinding]]" = None,
    orphan_unchecked: "Optional[Sequence[UncheckedForeignKey]]" = None,
) -> ValidationReport:
    """Return ``report`` with the re-checked tables' results replaced.

    Backs the per-table "Re-check" action: after a mismatch is investigated and
    fixed, the user re-validates JUST that table instead of re-running the whole
    (potentially hour-long) comparison, and the WHOLE report -- every other
    table's verdict and the overall cut-over go/no-go -- is kept.

    The merge is deliberately narrow and sound:

    - Item ORDER is preserved (the report must read deterministically), so a
      replaced item stays in its original row; nothing is appended or reordered.
    - ``is_match`` is RECOMPUTED by :meth:`ValidationReport.build`, never carried
      over, so the verdict always reflects the current item set (Property 9). If
      the last failing table now passes, the verdict flips to a clean match on its
      own; if a previously-passing table now fails, it flips the other way.
    - A ``new_items`` entry naming a table NOT in ``report`` is IGNORED rather
      than appended: it can only come from a stale scope (e.g. the migration
      selection changed under a queued re-check), and silently widening the
      report's scope would change what "all tables match" means.
    - ``mode``, ``orphan_check_performed`` and ``snapshot_timestamp`` are carried
      over unchanged -- they describe the RUN, and a re-check is required to use
      the same options, so they still hold. The one exception is a CDC
      dead-lettered table, which a re-check (and the run's own extra pass) compares
      by CHECKSUM: its item carries that checksum evidence itself, and the run-level
      mode label can then only understate it, never overstate it.
    - ``drift`` is carried over as-is. It is a whole-source signal that a
      single-table re-check does not re-measure, so overwriting it with a fresh
      reading would silently re-date the report's drift verdict.
    - ``orphan_findings`` (when given) REPLACE the findings for the re-checked
      tables only: findings for those tables are dropped and the new ones added,
      so a table whose orphans were fixed correctly loses its finding, while every
      other table's findings survive. Passing ``None`` leaves the findings alone
      (the re-check did not re-run the orphan check). ``orphan_unchecked`` (the foreign
      keys the orphan check could not count) is replaced the same way.

    Pure: builds a new report and leaves ``report`` untouched, so it is unit
    testable without NiceGUI or a database.
    """
    replacements = {item.table: item for item in new_items}
    known = {item.table for item in report.items}
    # Only tables actually present in the report can be replaced (see docstring).
    rechecked = {name for name in replacements if name in known}
    merged_items = [
        replacements[item.table] if item.table in rechecked else item
        for item in report.items
    ]

    findings = list(report.orphan_findings)
    if orphan_findings is not None:
        # Drop the re-checked tables' old findings, then add the fresh ones (a
        # table whose orphans are gone correctly ends up with no finding).
        findings = [f for f in findings if f.table not in rechecked]
        findings.extend(f for f in orphan_findings if f.table in rechecked)
    unchecked = list(report.orphan_unchecked)
    if orphan_unchecked is not None:
        unchecked = [f for f in unchecked if f.table not in rechecked]
        unchecked.extend(f for f in orphan_unchecked if f.table in rechecked)

    return ValidationReport.build(
        mode=report.mode,
        items=merged_items,
        orphan_findings=findings,
        orphan_check_performed=report.orphan_check_performed,
        drift=report.drift,
        snapshot_timestamp=report.snapshot_timestamp,
        # Carry the run's reconcile-requested state so the merged report keeps
        # distinguishing "requested but no eligible table" from "turned off".
        reconcile_requested=report.reconcile_requested,
        orphan_unchecked=unchecked,
    )


@dataclass(frozen=True)
class RunOptions:
    """The comparison options a validation run used (mode + which checks ran)."""

    mode: ValidationMode
    reconcile: bool
    check_orphans: bool


def report_run_options(report: ValidationReport) -> RunOptions:
    """Recover the options a report was produced with, FROM the report itself.

    A re-check must compare the table the same way the original run did, or the
    merged report's derived summaries stop being truthful (e.g. splicing a
    reconciled item into a report where reconciliation never ran would make
    :func:`reconcile_skipped_tables` mislabel every OTHER table as composite-PK).

    The options are derived rather than remembered on purpose:

    - the live option toggles cannot be used -- the user may have changed them on
      screen after the run, and they describe the NEXT run, not this report;
    - a restored report (re-hydrated from a session snapshot) has no remembered
      options at all, yet must still be re-checkable.

    (A re-check of a table CDC dead-lettered a change for upgrades ``mode`` to CHECKSUM
    on top of these -- see ``_recheck``.)

    ``reconcile`` is taken from the report's ``reconcile_requested`` flag (falling back to
    "at least one item carries a reconciliation result" for a legacy report) -- so a
    re-check reproduces the checks the run requested, even when zero tables were eligible
    (an all-composite/UUID-PK run requested reconciliation but reconciled nothing, and a
    re-check must still request it to stay self-consistent).
    """
    return RunOptions(
        mode=report.mode,
        reconcile=_reconcile_was_requested(report),
        check_orphans=report.orphan_check_performed,
    )


def deep_recheck_adds_checks(report: ValidationReport) -> bool:
    """Whether re-checking a count-only table would actually run MORE checks.

    Gates the "verified by row count only" (fast sweep) re-check action. Those
    tables skipped their deep checks because their counts agreed, so re-checking
    them is only worth offering when a deep check EXISTS to run: a checksum (this
    report is in CHECKSUM mode) or a record reconciliation (this report shows
    reconciliation ran). In a ROW_COUNT-mode report with no reconciliation there is
    nothing deeper to do -- the re-check would repeat the identical count
    comparison -- so the action is withheld rather than offered as a no-op.
    """
    options = report_run_options(report)
    return options.mode is ValidationMode.CHECKSUM or options.reconcile


# ---------------------------------------------------------------------------
# Validation scope: WHAT is being validated (NiceGUI-agnostic)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResolvedScope:
    """The concrete set of tables a validation run will compare.

    ``tables`` is the resolved list (inventory order). ``is_subset`` is ``True``
    when the Data Migration table selection narrowed the inventory (a partial
    migration), so the UI can say "selected N of M" rather than implying the whole
    schema is validated. ``total_in_inventory`` is the full inventory size for
    that "N of M" phrasing.
    """

    tables: tuple[TableDef, ...]
    total_in_inventory: int
    is_subset: bool


def resolve_validation_tables(
    inventory: SourceInventory, selection: TableSelection
) -> ResolvedScope:
    """Resolve which tables to validate from the inventory + migration selection.

    Validation must cover exactly what was migrated: the Data Migration step lets
    the user pick a subset of tables (an empty selection means "all"), and the
    export watermark is captured for that subset. Validating the whole inventory
    would flag every un-migrated table as "missing on target", so this narrows the
    inventory to the migration selection using the SAME
    :class:`~dsql_migrator.core.table_selection.TableSelector` semantics the
    migration used (empty => all; inventory order preserved). A selection that
    references names no longer in the inventory degrades to "all" rather than
    raising, so a stale selection never blocks validation.
    """
    selector = TableSelector()
    try:
        resolved = selector.resolve(inventory, selection)
    except TableSelectionError:
        resolved = list(inventory.tables)
    total = len(inventory.tables)
    is_subset = len(resolved) < total
    return ResolvedScope(
        tables=tuple(resolved),
        total_in_inventory=total,
        is_subset=is_subset,
    )


def apply_table_filter(
    scope_tables: "tuple[TableDef, ...] | list[TableDef]",
    table_filter: "set[str] | frozenset[str]",
) -> tuple[TableDef, ...]:
    """Narrow the migration-scope tables to a user-chosen object filter.

    The Validation step lets the user further filter the migration scope down to
    specific objects. ``table_filter`` is a set of table names to keep; an empty
    filter means "all in-scope tables" (the inferred default, so the common case
    needs no clicks). Names in the filter that are not in ``scope_tables`` are
    ignored (a stale filter never drops the scope), and the original scope order
    is preserved. When the filter would select nothing (only unknown names), it
    degrades to the full scope rather than an empty run.
    """
    if not table_filter:
        return tuple(scope_tables)
    kept = tuple(t for t in scope_tables if t.name in table_filter)
    return kept or tuple(scope_tables)


def included_from_exclusions(
    scope_table_names: "Sequence[str]", excluded: "set[str] | frozenset[str]"
) -> set[str]:
    """Convert the picker's EXCLUSION set into an include-set over the scope.

    The object picker stores which tables are turned OFF (``excluded``); the run
    path and scope summary still speak the include-set language of
    :func:`apply_table_filter` / :func:`build_validation_scope` (a set of names to
    KEEP, empty == all). This maps one to the other: keep every in-scope name not
    excluded. When nothing is excluded it returns an EMPTY set (the "all" sentinel,
    so no false "filtered" badge); when everything would be excluded it also falls
    back to empty (all), since validating nothing is never the intent. Pure.
    """
    names = [n for n in scope_table_names]
    kept = {n for n in names if n not in excluded}
    if not excluded or not kept or kept == set(names):
        return set()  # nothing excluded (or all/none) -> the "validate all" sentinel
    return kept


def _filtered_scope(
    scope: ResolvedScope, table_exclude: "set[str] | frozenset[str]"
) -> "tuple[TableDef, ...]":
    """The run's tables: the migration scope minus the chips turned off under Objects to
    validate (excluding everything degrades to the full scope). Pure."""
    include = included_from_exclusions([t.name for t in scope.tables], table_exclude or set())
    return apply_table_filter(scope.tables, include)


def validation_scope_names(
    inventory: SourceInventory,
    selection: TableSelection,
    table_exclude: "set[str] | frozenset[str]" = frozenset(),
) -> list[str]:
    """The tables a validation run covers -- EXACTLY the runner's formula (the migration
    selection, then the object filter). Pure."""
    return [t.name for t in _filtered_scope(
        resolve_validation_tables(inventory, selection), table_exclude)]


def validation_scope_gap(
    report: "Optional[ValidationReport]",
    inventory: "Optional[SourceInventory]",
    migration_state: object,
    table_exclude: "set[str] | frozenset[str]" = frozenset(),
    covered: "Optional[Collection[str]]" = None,
) -> "tuple[list[str], list[str]]":
    """``(missing, extra)`` between a report and the CURRENT validation scope. Pure.

    ``missing``: tables the scope covers that the report has no row for -- a table set can
    grow after a Full Load (Full load only, G12; Full load + CDC before CDC starts, G17), and
    a report from before must not release cut over for a table it never compared.
    ``extra``: report rows for tables no longer selected (left as is on Aurora DSQL), Full
    load only alone. Both empty unless the migration has a recorded Full Load and an
    explicit selection.

    ``covered`` (the Full Load watermark's ORIGINAL tables -- the set that load started
    with, never a later addition, even one CDC captures) narrows ``missing`` to the tables
    selected SINCE that load: a table the load covered and the report lacks was left out by
    a chip (chips are not kept across a restart, so it would otherwise hold a restored,
    unchanged session). In Full load only, ``None`` (no record or no per-table counts) holds
    on every missing table -- the safe side; in a CDC type it changes nothing, as before
    (nothing can have been added there without a recorded Full Load). ``extra`` stays empty
    in a CDC type: the report simply covers the tables still selected (G16).
    """
    from dsql_migrator.ui.data_migration._models import MigrationType

    if report is None or inventory is None or migration_state is None:
        return [], []
    mtype = getattr(migration_state, "migration_type", None)
    if mtype not in (
        MigrationType.FULL_LOAD_ONLY,
        MigrationType.FULL_LOAD_AND_CDC,
        MigrationType.CDC_ONLY,
    ):
        return [], []
    cdc = mtype is not MigrationType.FULL_LOAD_ONLY
    if cdc and not covered:
        return [], []
    if getattr(migration_state, "job_id", None) is None:
        return [], []
    selection = getattr(migration_state, "selection", None)
    if selection is None or not getattr(selection, "selected_tables", None):
        return [], []
    compared = [item.table for item in report.items]
    compared_set = set(compared)
    loaded = set(covered) if covered else set()
    missing = [
        n for n in validation_scope_names(inventory, selection, table_exclude)
        if n not in compared_set and n not in loaded
    ]
    if cdc:
        return missing, []
    in_scope = {t.name for t in resolve_validation_tables(inventory, selection).tables}
    extra = [t for t in dict.fromkeys(compared) if t not in in_scope]
    return missing, extra


@dataclass(frozen=True)
class StaleTables:
    """Tables of the current report whose Aurora DSQL copy changed after they were compared
    (:func:`validation_stale_tables`). False when there is none."""

    loading: bool = False
    record_lost: bool = False
    unfinished: tuple[str, ...] = ()
    recreated: tuple[str, ...] = ()
    reloaded: tuple[str, ...] = ()

    def __bool__(self) -> bool:
        return bool(
            self.loading or self.record_lost or self.unfinished or self.recreated
            or self.reloaded
        )


def validation_stale_tables(
    validation_state: "ValidationState",
    migration_state: object,
    job_manager: object,
    workflow: Optional[WorkflowState] = None,
) -> StaleTables:
    """What changed on Aurora DSQL since the current report compared it: the report must not
    release cut over for rows it never read. One job read, no other I/O.

    ``loading``: a retry or a reload writes rows now (one that only submits indexes keeps
    every table loaded, so it does not count). ``record_lost``: the Full Load step
    (``workflow``) did not finish, and nothing says which tables it changed. ``unfinished``:
    the last load did not complete the table. ``recreated``: a schema REPLACE ran on it -- one that failed may have
    left it as it was -- and nothing loaded it since. ``reloaded``: its last load ended after
    its comparison started, so a re-check is all it needs. A table no longer selected is left
    out. A report saved without its compare times is dated by when it finished. (A NEW Full
    Load discards the report instead.)
    """
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.data_migration._models import _utc
    from dsql_migrator.ui.data_migration._table_set_lock import fk_apply_running

    report = validation_state.result
    if report is None:
        return StaleTables()
    job = (
        _current_job(job_manager, getattr(migration_state, "job_id", None))  # type: ignore[arg-type]
        if job_manager is not None
        else None
    )
    if (
        job is None
        and job_manager is not None
        and workflow is not None
        and getattr(migration_state, "job_id", None) is not None
        # A finished load's record is pruned after a while, and its tables did not change.
        and get_status(workflow, WorkflowStep.FULL_LOAD)
        in (StepStatus.IN_PROGRESS, StepStatus.FAILED)
        and not fk_apply_running(migration_state, job_manager)
    ):
        return StaleTables(record_lost=True)
    chunks = {c.chunk_id: c for c in getattr(job, "chunks", None) or ()}
    if getattr(job, "status", None) in ("PENDING", "RUNNING") and (
        not chunks or any(c.status != "DONE" for c in chunks.values())
    ):
        return StaleTables(loading=True)
    selected = _migrated_tables(migration_state)
    scope = None if selected is None else set(selected)
    recreated_at = validation_state.tables_recreated_at
    unfinished: list[str] = []
    recreated: list[str] = []
    reloaded: list[str] = []
    for name in dict.fromkeys(item.table for item in report.items):
        if scope is not None and name not in scope:
            continue
        chunk = chunks.get(name)
        if chunk is not None and chunk.status != "DONE":
            unfinished.append(name)
            continue
        compared = validation_state.compared_from(name) or validation_state.completed_at
        if compared is None:
            continue
        compared = _utc(compared)
        loaded = getattr(chunk, "finished_at", None)
        loaded = _utc(loaded) if loaded is not None else None
        emptied = recreated_at.get(name)
        if emptied is not None and _utc(emptied) > compared and (
            loaded is None or loaded <= _utc(emptied)
        ):
            recreated.append(name)
        elif loaded is not None and loaded > compared:
            reloaded.append(name)
    return StaleTables(
        unfinished=tuple(unfinished), recreated=tuple(recreated), reloaded=tuple(reloaded)
    )


def stale_tables_hold(
    stale: StaleTables, *, where: str = "on the Validation step"
) -> "tuple[str, str, str]":
    """``(tone, header, body)`` of the hold on ``stale`` (true), the same on Validation and
    Cut over. ``where``: where the reader finds the re-check."""
    if stale.loading:
        return (
            "info",
            "A Full Load is running — cut over waits until it finishes",
            "It changes tables this validation compared. When it finishes, re-check the "
            f"tables it loaded {where}.",
        )
    if stale.record_lost:
        return (
            "warning",
            "Tables may have changed after they were validated — cut over waits",
            "The record of the last Full Load was lost, so the tool cannot tell which tables "
            "it changed after this validation. Start a new Full Load on the Data Migration "
            "step, then run Validation again.",
        )
    parts: list[str] = []
    if stale.unfinished:
        listed, one = _scope_missing_names(stale.unfinished)
        parts.append(
            f"{listed} {'is' if one else 'are'} not completely loaded: choose Retry "
            "unfinished tables on the Data Migration step."
        )
    if stale.recreated:
        listed, one = _scope_missing_names(stale.recreated)
        # Conditional: a Replace that failed may have dropped nothing.
        parts.append(
            f"Schema Conversion ran Replace on {listed} after this validation. "
            + (
                "If that recreated the table, its rows are gone: load it again "
                if one
                else "The tables that it recreated have lost their rows: load them again "
            )
            + "on the Data Migration step (Reload specific tables)."
        )
    if stale.reloaded:
        listed, one = _scope_missing_names(stale.reloaded)
        parts.append(
            f"{listed} {'was' if one else 'were'} loaded again after this validation."
        )
    one = len(stale.unfinished) + len(stale.recreated) + len(stale.reloaded) == 1
    lead = "Then re-check" if stale.unfinished or stale.recreated else "Re-check"
    parts.append(f"{lead} {'it' if one else 'them'} {where}.")
    return (
        "warning",
        "Tables may have changed after they were validated — cut over waits",
        " ".join(parts),
    )


def _scope_missing_names(missing: "Sequence[str]") -> "tuple[str, bool]":
    """``(listed, one)`` for the scope-gap copy."""
    return bounded_table_names(list(missing)), len(missing) == 1


def full_load_covered_tables(
    migration_state: object, job_manager: object
) -> "Optional[frozenset[str]]":
    """The tables the recorded Full Load's watermark covered when that load started -- its
    ORIGINAL per-table count keys, never a Full load + CDC addition recorded since (G17) --
    for :func:`validation_scope_gap`'s ``covered``; ``None`` without a record or per-table
    counts. One job read, no other I/O."""
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.data_migration._models import MigrationType

    if migration_state is None or job_manager is None:
        return None
    if getattr(migration_state, "migration_type", None) not in (
        MigrationType.FULL_LOAD_ONLY,
        MigrationType.FULL_LOAD_AND_CDC,
        MigrationType.CDC_ONLY,
    ):
        return None

    job = _current_job(job_manager, getattr(migration_state, "job_id", None))
    counts = getattr(getattr(job, "watermark", None), "table_row_counts", None)
    return frozenset(counts) if counts else None


def clear_proven_split_tables(
    migration_state: object,
    job_manager: object,
    validation_state: "ValidationState",
    items: "Iterable[TableValidationResult]",
) -> "list[str]":
    """G137: end the wait for CDC's replay of each table a MySQL Full Load read in parts (each
    part from its own snapshot) that ``items`` -- a run's or a re-check's results, already in
    ``validation_state`` -- matched by CHECKSUM (:func:`value_verified`). A CHECKSUM match
    proves the copy equals the source, so the tear is repaired, and the routes that waited
    for the replay (Full load only, a CDC start point later than the Full Load's) open again;
    an untick opens only while CDC never started (its first Start fixes the table set, so the
    log line does not offer it). A row-count match, a skipped deep check, a mismatch or a table
    not compared leaves the mark. Cleared on the Full Load job the way the engine writes the
    mark (``JobManager.apply_update``, persisted), and only for a comparison that started
    after the table's last load ended (``_models.clear_proven_split_records``); logged.
    Returns the tables cleared. Never raises: an unreadable record keeps every mark."""
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.data_migration._models import (
        clear_proven_split_records,
        split_read_tables,
    )

    job_id = getattr(migration_state, "job_id", None)
    if job_id is None or job_manager is None:
        return []
    split = set(split_read_tables(_current_job(job_manager, job_id)))
    proven = {
        item.table: validation_state.compared_from(item.table)
        for item in items or ()
        if item.table in split and value_verified(item)
    }
    proven = {name: at for name, at in proven.items() if at is not None}
    if not proven:
        return []
    cleared: list[str] = []
    try:
        job_manager.apply_update(
            job_id, lambda job: cleared.extend(clear_proven_split_records(job, proven))
        )
    except Exception:  # noqa: BLE001 - the marks stay (the safe side); the report stands
        return []
    if cleared:
        log_activity(
            ActivityCategory.VALIDATION,
            "tables read in parts proven",
            status=ActivityStatus.SUCCESS,
            detail=(
                f"{bounded_table_names(cleared)} matched by CHECKSUM: the copy the Full Load "
                "read in parts equals the source, so Full load only and a CDC start point "
                "later than the Full Load's are no longer refused"
            ),
        )
    return cleared


def clear_proven_sink_stall(
    migration_state: object, job_manager: object, validation_state: "ValidationState"
) -> bool:
    """End a sink stall that only went quiet (``CdcActivitySummary.sink_stall_unresolved``)
    once a CHECKSUM started after that matches EVERY captured table: nothing is waiting any
    more. A stall still measured, a table without that proof or a failed look-up keeps it.
    Logged. Never raises."""
    from dsql_migrator.ui.data_migration._cdc_status import _migration_status_tables

    try:
        report = validation_state.result
        items = {item.table: item for item in report.items} if report is not None else {}
        tables = _migration_status_tables(migration_state, job_manager)
        starts = [
            validation_state.compared_from(table)
            for table in tables
            if value_verified(items.get(table))
        ]
        if not starts or len(starts) < len(tables) or None in starts:
            return False
        cleared = migration_state.clear_sink_stall(min(starts))  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001 - the warning stays (the safe side)
        return False
    if cleared:
        log_activity(
            ActivityCategory.CDC,
            "sink stall ended",
            status=ActivityStatus.SUCCESS,
            detail=(
                "Every captured table matched by CHECKSUM in a comparison that started after "
                "the source went quiet, so no change is waiting for the sink"
            ),
        )
    return cleared


@dataclass(frozen=True)
class ValidationScope:
    """Human-facing description of WHAT a validation run covers (for the UI).

    Surfaces the run's identity before/independently of results: the source and
    target endpoints, the table scope (count + whether it is a migration-selected
    subset + a short name sample), and the as-of consistency point. Migration type
    is deliberately NOT here: validation is a pure source-vs-target comparison that
    behaves identically however the rows arrived (Full Load vs CDC), and a session
    only records the LAST-chosen type, so showing it here (e.g. "CDC only" after a
    Full Load → CDC run) was both irrelevant and misleading. All fields are display
    strings/derived counts so the render helper stays trivial.
    """

    source_label: str
    source_detail: str
    target_label: str
    target_detail: str
    table_count: int
    total_in_inventory: int
    is_subset: bool
    table_sample: tuple[str, ...]
    sample_overflow: int
    as_of: str
    # Object filter (a subset of the migration scope chosen on this screen).
    is_filtered: bool = False
    scope_count: int = 0  # tables in the migration scope (before the filter)


# How many table names to show inline as chips before collapsing to "+N more".
_SCOPE_SAMPLE_LIMIT = 8


def build_validation_scope(
    *,
    source_config: Optional[SourceConnectionConfig],
    target_config: Optional[TargetConnectionConfig],
    target_cluster_name: Optional[str],
    scope: ResolvedScope,
    watermark: Optional[Watermark],
    table_filter: "set[str] | frozenset[str] | None" = None,
) -> ValidationScope:
    """Build the :class:`ValidationScope` shown in the "Validating" context card.

    Labels are derived from the (non-secret) connection configs and the resolved
    scope; the as-of point is the watermark snapshot time (humanized) or the
    live-source sentinel. ``table_filter`` (when non-empty) narrows the migration
    scope to the user-chosen objects; the card then reports the filtered count and
    sample. Pure/derivation-only so it is unit-testable without NiceGUI or a
    database.
    """
    scope_count = len(scope.tables)
    effective = apply_table_filter(scope.tables, table_filter or set())
    is_filtered = bool(table_filter) and len(effective) < scope_count

    names = [table.name for table in effective]
    sample = tuple(names[:_SCOPE_SAMPLE_LIMIT])
    overflow = max(0, len(names) - len(sample))

    if source_config is not None:
        database = source_config.database or "—"
        source_label = f"Source · {database}"
        source_detail = source_config.host
    else:
        # Engine-neutral: with no source connected we can't know MySQL vs PostgreSQL,
        # so mirror the sibling "Target Aurora DSQL" fallback and just say "Source".
        source_label = "Source"
        source_detail = "not connected"

    if target_config is not None:
        cluster = (
            target_cluster_name
            or parse_dsql_cluster_id(target_config.cluster_endpoint)
            or "Aurora DSQL"
        )
        target_label = f"Target · {cluster}"
        target_detail = f"Aurora DSQL · {target_config.region}"
    else:
        target_label = "Target Aurora DSQL"
        target_detail = "not connected"

    return ValidationScope(
        source_label=source_label,
        source_detail=source_detail,
        target_label=target_label,
        target_detail=target_detail,
        table_count=len(names),
        total_in_inventory=scope.total_in_inventory,
        is_subset=scope.is_subset,
        table_sample=sample,
        sample_overflow=overflow,
        as_of=humanize_as_of(watermark.snapshot_timestamp if watermark else None),
        is_filtered=is_filtered,
        scope_count=scope_count,
    )


def _cdc_in_use(session: object) -> bool:
    """Return whether the chosen migration path includes streaming CDC.

    Branches the cut-over runbook (:func:`_render_cutover_section`): a CDC path
    needs a "let it drain" step before the final check, whereas a
    Full-Load-only path just needs a source write-freeze. Degrades to ``False``
    (the simpler Full-Load-only runbook) if the type cannot be resolved, so the
    guidance is never wrong about a drain the user doesn't have.
    """
    try:
        from dsql_migrator.ui.data_migration import MigrationType

        return getattr(session, "migration_type", None) in (
            MigrationType.CDC_ONLY,
            MigrationType.FULL_LOAD_AND_CDC,
        )
    except Exception:  # noqa: BLE001 - decorative; never break the page
        return False


# The three CDC cut-over gates, in the order every caller builds and names them: dead-letter
# (G1, ui/cdc_dlq_gate.py), REPLICA IDENTITY (G2, ui/cdc_replica_identity_gate.py), source
# schema (G4, ui/cdc_catalog_drift_gate.py).
_CDC_GATE_KINDS = ("dlq", "ri", "g4")


def _cdc_gates(
    migration_state: object,
    validation_state: object,
    session: object,
    *,
    summary: "Optional[ValidationSummary]",
    release: Optional[str] = None,
    check: bool = True,
    kinds: "Sequence[str]" = _CDC_GATE_KINDS,
    isolated: bool = False,
) -> tuple:
    """The CDC cut-over gates of ``kinds`` (``"dlq"``, ``"ri"``, ``"g4"``) for this state, in
    that order. No I/O (the gate modules' ``*_gate_for``, signatures unchanged).

    Each gate is built on its own, as the callers did: ``cdc_in_use`` read, then ``release``
    -- the one given, or (``None``) the release state of ``summary`` as cut over gates on it
    (:func:`cutover_release_state` with the session's accepted gap) -- then the gate, with
    ``check`` as its ``check_reads`` / ``check_probe``. ``isolated``: a gate that cannot be
    built is ``None`` and the others are still built (the report and the verdict line render
    without it); otherwise the error is raised.
    """
    def _build(kind: str) -> object:
        cdc_in_use = _cdc_in_use(session)
        gate_release = (
            cutover_release_state(summary, gap_accepted=validation_state.accept_explained_gap)
            if release is None
            else release
        )
        if kind == "dlq":
            return cdc_dlq_gate_for(
                migration_state, validation_state,
                cdc_in_use=cdc_in_use, release=gate_release, summary=summary,
                check_reads=check,
            )
        if kind == "ri":
            build = replica_identity_gate_for
        elif kind == "g4":
            build = catalog_drift_gate_for
        else:
            raise ValueError(f"unknown CDC gate {kind!r}")
        return build(
            migration_state, validation_state, session,
            cdc_in_use=cdc_in_use, release=gate_release, summary=summary, check_probe=check,
        )

    gates: list = []
    for kind in kinds:
        if not isolated:
            gates.append(_build(kind))
            continue
        try:
            gates.append(_build(kind))
        except Exception:  # noqa: BLE001 - the caller renders / logs without this gate
            gates.append(None)
    return tuple(gates)


def _forced_checksum_snapshot(migration_state: object) -> "tuple[Mapping, Mapping, Mapping]":
    """What forces a CHECKSUM, as the state holds it now: ``(dead-letter ledger, REPLICA
    IDENTITY findings, source-schema findings)``, each keyed by table name (copy-on-write, so
    a consistent view)."""
    return (
        getattr(migration_state, "cdc_dlq_ledger", None) or {},
        getattr(migration_state, "cdc_replica_identity_findings", None) or {},
        getattr(migration_state, "cdc_catalog_drift_findings", None) or {},
    )


def forced_checksum_partition(
    names: "Iterable[str]", snapshot: "tuple[Mapping, Mapping, Mapping]"
) -> "tuple[list[str], list[str], list[str]]":
    """``names`` a CHECKSUM is forced for, split by reason, each name under one reason only:
    dead-lettered first, then REPLICA IDENTITY, then a source schema change. ``snapshot`` is
    :func:`_forced_checksum_snapshot`'s -- the one a run takes when it starts, for its start
    line, or the state as of the call. Each part keeps the order of ``names``. Pure."""
    ledger, replica_identity, catalog_drift = snapshot
    names = list(names)
    return (
        [n for n in names if n in ledger],
        [n for n in names if n not in ledger and n in replica_identity],
        [
            n for n in names
            if n not in ledger and n not in replica_identity and n in catalog_drift
        ],
    )


def _cdc_stack_streamed(migration_state: object) -> bool:
    """Whether this migration's CDC stack has streamed, or rolled back a Start (G25), whatever
    the migration type -- a CDC only migration's too: a backfill on it (a Full Load with a new
    start point, after a switch to Full load + CDC with CDC only) then needs new CDC topics
    first, so the recovery runbook names Delete CDC infrastructure and deploy it again before
    the re-run (:func:`_render_recovery_section`). Read from the stack-phase probe's cache
    (:func:`~dsql_migrator.ui.data_migration._cdc_status.cdc_stack_has_streamed`); ``False``
    when it cannot be read. Whether that cache was read at all is :func:`_cdc_state_unread`."""
    try:
        from dsql_migrator.ui.data_migration._cdc_status import cdc_stack_has_streamed

        return bool(cdc_stack_has_streamed(migration_state))
    except Exception:  # noqa: BLE001 - decorative; never break the page
        return False


def _cdc_state_unread(migration_state: object) -> bool:
    """Whether this migration's CDC state is not read yet, or could not be (G25:
    ``cdc_stack_phase_checked`` False -- e.g. a session restored after an app restart, until
    the Data Migration step's probe reads it). The recovery runbook then gives a CDC type the
    order of a stack that has streamed, never the shorter one: the Full Load step holds a new
    start point until the state is read
    (:func:`~dsql_migrator.ui.data_migration._full_load_engine.new_start_point_block`)."""
    return not bool(getattr(migration_state, "cdc_stack_phase_checked", False))


def _has_full_load_record(migration_state: object, job_manager: object) -> bool:
    """Whether this session holds a Full Load job record (G25): the Full Load step offers
    Reload specific tables only for a record's loaded tables, so a CDC only migration without
    one (the target loaded outside the tool) has no table to reload on its own
    (:func:`_render_recovery_section`). One job read; an unexpected read error keeps the usual
    remedy, as :func:`excluded_values_remedy` does."""
    from dsql_migrator.ui.data_migration._cdc_status import _current_job

    job_id = getattr(migration_state, "job_id", None)
    if job_id is None:
        return False
    try:
        return _current_job(job_manager, job_id) is not None
    except Exception:  # noqa: BLE001 - decorative; never break the page
        return True


def _source_engine_word(session: object) -> str:
    """Return the source engine's display word ("PostgreSQL" / "MySQL").

    The cut-over runbook names the source engine ("your app stops writing to
    MySQL", "keep the MySQL source frozen") — copy that is wrong for a PostgreSQL
    source. Derive the word from the session's engine (``session_source_type``: the
    live source config, else the engine a restore recorded without one); default to
    "MySQL" (the original/most common source, matching :class:`SourceType`'s own
    default) if the source type cannot be resolved, so the runbook is never left blank.
    """
    try:
        if session_source_type(session) is SourceType.POSTGRES:
            return "PostgreSQL"
    except Exception:  # noqa: BLE001 - decorative; never break the page
        pass
    return "MySQL"


@dataclass(frozen=True)
class DriftDisplay:
    """The source-changes-since-snapshot report formatted for display (Req 6.5).

    ``available`` is ``False`` when validation ran without a watermark (drift is
    undefined). ``determinable`` is ``False`` when a watermark exists but NEITHER
    coordinate could be compared; the optional coordinate fields degrade to
    ``"unavailable"`` so the UI always renders a valid panel.

    ``basis`` records WHICH coordinate answered the question -- ``"gtid"``,
    ``"binlog"``, or ``""`` when undeterminable -- so the panel can name its evidence
    instead of always speaking of GTIDs. That matters because the primary supported
    source (RDS MySQL 8.0) cannot enable GTID, making ``"binlog"`` the normal basis.
    """

    available: bool
    determinable: bool
    drifted: bool
    watermark_gtid: str
    current_gtid: str
    detail: str
    summary: str
    basis: str = ""
    watermark_binlog: str = _UNAVAILABLE
    current_binlog: str = _UNAVAILABLE
    # Drift deliberately not computed for a PostgreSQL source (see DriftReport).
    postgres_source: bool = False


def format_drift(report: ValidationReport, *, postgres_source: bool = False) -> DriftDisplay:
    """Format ``report``'s source-change section for display (Requirement 6.5).

    Surfaces whether the source changed after the snapshot (Property 11), judged by
    GTID when both sides have one and otherwise by binlog ``file:position``. When no
    watermark was used, or neither coordinate is comparable, the panel says so rather
    than implying a clean or dirty result. ``postgres_source`` (the session's source engine)
    words an undeterminable verdict: drift by WAL LSN is deliberately not computed (see
    ``core.validator._build_drift``), which is not the source failing to report one.
    """
    drift: Optional[DriftReport] = report.drift
    if drift is None:
        return DriftDisplay(
            available=False,
            determinable=False,
            drifted=False,
            watermark_gtid=_UNAVAILABLE,
            current_gtid=_UNAVAILABLE,
            detail=(
                "Validation ran without an export watermark, so changes since a "
                "snapshot cannot be reported."
            ),
            summary="Source changes since snapshot: not available (no watermark).",
            basis="",
            postgres_source=postgres_source,
        )

    basis = getattr(drift, "basis", "") or ""
    # Determinability follows the BASIS the core actually used, so a GTID-less source
    # that was compared by binlog position is (correctly) determinable. Older reports
    # predate `basis`; fall back to the GTID pair so they still render as before.
    determinable = drift_is_determinable(drift)
    if not determinable and postgres_source:
        summary = (
            "Source changes since the snapshot are not determined on a PostgreSQL "
            "source (its WAL LSN advances even when nobody writes)."
        )
    elif not determinable:
        summary = (
            "Source changes since the snapshot could not be determined "
            "(no comparable MySQL GTID or binlog position)."
        )
    elif drift.drifted:
        evidence = "binlog position moved" if basis == "binlog" else "GTID changed"
        summary = f"Source has changed since the snapshot ({evidence})."
    else:
        summary = "No source changes since the snapshot."

    return DriftDisplay(
        available=True,
        determinable=determinable,
        drifted=drift.drifted,
        watermark_gtid=drift.watermark_gtid or _UNAVAILABLE,
        current_gtid=drift.current_gtid or _UNAVAILABLE,
        detail=drift.detail,
        summary=summary,
        basis=basis,
        watermark_binlog=getattr(drift, "watermark_binlog", None) or _UNAVAILABLE,
        current_binlog=getattr(drift, "current_binlog", None) or _UNAVAILABLE,
        postgres_source=postgres_source,
    )


# ---------------------------------------------------------------------------
# Report export serialization (NiceGUI-agnostic) -- Requirement 8.4
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReportDownload:
    """A serialized report ready to be downloaded: name, content, media type."""

    filename: str
    content: str
    media_type: str


_MEDIA_TYPES: dict[str, str] = {"json": "application/json", "text": "text/plain"}
_EXTENSIONS: dict[str, str] = {"json": "json", "text": "txt"}


def _download_parts(stem: str, fmt: str) -> tuple[str, str]:
    """Return the ``(filename, media_type)`` for ``stem`` in ``fmt``."""
    normalized = fmt.lower()
    if normalized not in _MEDIA_TYPES:
        raise ValueError(f"unsupported report format: {fmt!r} (use 'json' or 'text')")
    return f"{stem}.{_EXTENSIONS[normalized]}", _MEDIA_TYPES[normalized]


def validation_download(report: ValidationReport, fmt: str = "json") -> ReportDownload:
    """Serialize the validation report (incl. drift) for download (Req 8.4)."""
    content = export_validation_report(report, fmt)
    filename, media_type = _download_parts("validation_report", fmt)
    return ReportDownload(filename=filename, content=content, media_type=media_type)


# ---------------------------------------------------------------------------
# Per-session validation state
# ---------------------------------------------------------------------------


class ValidationState:
    """Per-session validation options/outputs and the running job id.

    ``mode``/``check_orphans`` are read/written only on the UI thread, while
    ``result``/``error`` are produced by a background worker and read by the UI
    poller, so those two are guarded by a lock to make the cross-thread handoff
    safe (mirroring the sibling step screens).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.mode: ValidationMode = ValidationMode.ROW_COUNT
        self.check_orphans: bool = False
        # Full PK-set reconciliation (the "no mismatched records" check) is on by
        # default for the pre-cut-over report; the user can switch it off for a
        # quick count-only pass.
        self.reconcile: bool = True
        # Fast sweep: run the expensive checksum/reconciliation only for tables
        # whose row counts differ. Off by default (thorough check is the default).
        self.deep_only_on_count_mismatch: bool = False
        # Optional object EXCLUSIONS: the migration-scope table names the user has
        # turned OFF in the object picker. Empty == validate every in-scope table
        # (the inferred default, no clicks needed). Stored as exclusions (not an
        # include-set) so the picker shows every object ON by default and a click
        # toggles it off/on -- the on-screen state always matches what will be
        # validated. Read/written only on the UI thread.
        self.table_exclude: set[str] = set()
        self.job_id: Optional[str] = None
        # Set when the user requested a cancel of the current/last run, so the UI
        # can show a "cancelled" notice once the worker stops. Cleared on a new run.
        self.cancel_requested: bool = False
        # Whether the operator has explicitly accepted a validation whose ONLY
        # remaining differences are rows the migration already reported dropping
        # (quarantined), so the cut-over runbook is released. Mirrors Full Load's
        # ``accept_quarantined_rows``: the gap is real and permanent, so the tool must
        # not wave it through on its own -- but nor can it be the reason cut-over is
        # unreachable forever, because reloading cannot fix a value DSQL is unable to
        # store. Only ever settable when every difference is accounted for (see
        # ``cutover_release_state``). Set on the UI thread.
        self.accept_explained_gap: bool = False
        # Whether the operator has explicitly chosen to cut over WITHOUT the preserved
        # foreign keys being applied. For a CDC migration the deferred FK ADD
        # CONSTRAINTs are created only by the cut-over "Apply foreign keys" button (Full
        # Load's post-pass is a no-op for CDC), so acknowledging cut over with them never
        # applied would silently leave the target with zero enforced FKs. This opt-out is
        # the deliberate "I'll enforce integrity in the app" decision that unblocks the
        # acknowledgement. Set on the UI thread; a fresh verdict resets it.
        self.proceed_without_foreign_keys: bool = False
        # The keys in place whose Aurora DSQL validation the operator chose to cut over
        # without ("Cut over without this check", G142): the second Finish hold's own waiver,
        # covering it only while every key it holds on is among them. Going live without
        # the keys not in place is not that decision, nor the other way round. Cleared with
        # the flag above.
        self.proceed_without_fk_validation: frozenset = frozenset()
        # The operator's attestation that source writes are frozen and CDC has drained --
        # the gate on the cut-over "Apply foreign keys" button for a CDC
        # migration (the ADD CONSTRAINT pass must not run while the sink still streams
        # rows out of parent-before-child order). It lives HERE, not in the render, because
        # the gate's entire memory used to be a per-render local: any ``refresh()`` --
        # including the apply's own completion refresh -- recreated the checkbox unchecked
        # and re-disabled the button, so the remediation loop the screen itself recommends
        # ("resolve the orphan rows, then click Apply again -- it is idempotent") demanded
        # a re-tick every time. Applying foreign keys does not unfreeze anything, so the
        # attestation is still true afterwards.
        #
        # Deliberately NOT in ``SessionSnapshot``: this is a claim about the world at a
        # moment, and a session restored hours later must not still assert that writes are
        # frozen. It therefore dies with the process, and is cleared here on every event
        # that could make it stale (a new verdict, a re-run, a target-schema replace,
        # Start over, a CDC start or retry -- ``note_cdc_start`` -- and a cut-over DEFAULT
        # restore refused by its settle check). It also gates that restore.
        self.cutover_cdc_drained_confirmed: bool = False
        # Set when a run restored as IN_PROGRESS had no live job and no report (the app
        # restarted mid-run), cleared by the next run. The step re-renders once right
        # after that reconcile, so the "interrupted" notice is drawn from this flag --
        # a per-render local vanished ~50 ms after it appeared.
        self.interrupted_by_restart: bool = False
        self._result: Optional[ValidationReport] = None
        self._error: Optional[str] = None
        # Per-table RE-CHECK track (the same single job slot as a full run --
        # ``job_id`` -- so there is never more than one comparison in flight).
        # Non-empty while a re-check of exactly these tables is running/just ran;
        # it is what tells the worker to MERGE its result into the existing report
        # instead of replacing it. Written on the UI thread when a re-check starts
        # and read by the UI poller + the worker, so it is lock-guarded.
        self._recheck_tables: tuple[str, ...] = ()
        # Tables whose result in the CURRENT report came from a re-check, and when
        # the last re-check finished -- so the report can say honestly which rows
        # are newer than the rest of the run. Cleared whenever a full run replaces
        # the report (then every row is from the same run again).
        self._rechecked_tables: tuple[str, ...] = ()
        self._rechecked_at: Optional[datetime] = None
        # A re-check's own failure message, kept apart from ``_error`` (a full
        # run's failure) so a failed re-check never reads as "validation failed"
        # over a perfectly good report.
        self._recheck_error: Optional[str] = None
        # Live per-table progress for the running job, written by the background
        # worker (validator on_progress) and read by the UI poller -- guarded by
        # the same lock for the cross-thread handoff. ``(table, index, total)`` or
        # ``None`` before the first table / after the run finishes.
        self._progress: Optional[tuple[str, int, int]] = None
        # Wall-clock timing for the current/last run (monotonic clock, immune to
        # system clock changes): ``_run_started`` is stamped when the run starts and
        # ``_run_elapsed`` is the total seconds once it finishes, so the result can
        # report "Completed in Xm Ys". ``None`` until a run has started/finished.
        self._run_started: Optional[float] = None
        self._run_elapsed: Optional[float] = None
        # Wall-clock time the last run FINISHED (UTC), for the "Completed at"/
        # restored-as-of note and persistence. Distinct from the monotonic timing
        # above (which can't be turned into a calendar time). None until finished.
        self._completed_at: Optional[datetime] = None
        # CDC dead-letter gate evidence (ui/cdc_dlq_gate.py): when each table's comparison
        # STARTED (app clock, UTC), stamped before the compare so it is conservative. A
        # finish time cannot prove a table was compared after its last dead letter -- a dead
        # letter can land mid-run -- so the gate needs the start. ``_run_started_wall`` is the
        # current run's start (kept through mark_run_finished, which runs before
        # set_result); ``_compared_run_start`` is the start of the run that produced the
        # current report; ``_compared_overrides`` the per-table starts of later re-checks and
        # of the run's automatic CHECKSUM pass. Persisted with the report.
        self._run_started_wall: Optional[datetime] = None
        self._compared_run_start: Optional[datetime] = None
        self._compared_overrides: dict[str, datetime] = {}
        self._recheck_started_wall: Optional[datetime] = None
        # When a schema REPLACE last ran on each table (``note_tables_recreated``).
        # Persisted with the report.
        self._tables_recreated_at: dict[str, datetime] = {}
        # The operator's recorded decision to cut over without the full CDC dead-letter
        # check (a core.models.CdcDlqWaiver), scoped to the state it was made on; a new
        # verdict drops it. Persisted with the report.
        self.cutover_dlq_waiver = None
        # The operator's recorded decision to cut over without CHECKSUM proof for re-keyed
        # tables whose REPLICA IDENTITY was below FULL earlier (a core.models
        # CdcReplicaIdentityWaiver, ui/cdc_replica_identity_gate.py); a new verdict drops it.
        # Persisted with the report.
        self.cutover_replica_identity_waiver = None
        # ...and for tables whose source schema changed while CDC ran (a core.models
        # CdcCatalogDriftWaiver, ui/cdc_catalog_drift_gate.py); a new verdict drops it.
        # Persisted with the report.
        self.cutover_catalog_drift_waiver = None
        # True only when the current result was re-hydrated from a saved snapshot
        # (so the UI can show a "restored as-of <time>" note); a fresh run clears it.
        self._restored: bool = False
        # Outcome of the identity-sequence re-sync run alongside the last full
        # validation: ``{table: RESTART WITH value}`` for the identity tables whose
        # sequence was advanced past the current MAX(pk). WHY here: Full Load's own
        # sync runs at load time, but CDC keeps inserting explicit ids afterwards
        # (which do NOT advance a GENERATED BY DEFAULT sequence), so by cut-over the
        # sequence lags the real MAX and the app's first insert would collide. Re-running
        # it on validation -- the step users hit right before cut-over, after CDC has
        # drained -- closes that gap. Empty dict == ran, nothing to advance; None ==
        # not run (e.g. count-only path or a restored report). Written by the worker,
        # read by the UI poller, so lock-guarded.
        self._identity_sync: Optional[dict[str, int]] = None
        # Tables whose RESTART WITH FAILED on the AUTO validation-run sync (table ->
        # reason). Mirrors ``_cutover_identity_sync_failed`` for the automatic advance:
        # the ``failed`` map from the validation-run sync used to be written ONLY to the
        # activity log, so a failed automatic advance never showed on the results panel /
        # readiness -- a silent post-cut-over duplicate-key risk. None until a run's sync
        # has run; then a dict (empty == every table advanced/no-op'd). Lock-guarded.
        self._identity_sync_failed: Optional[dict[str, str]] = None
        # How that sync stands (an IDENTITY_SYNC_* value, "" when it ended or never ran) and
        # how many tables it has checked: the report is shown before the sync, so "not
        # finished" must never read as "nothing to do". Lock-guarded.
        self._identity_sync_phase: str = ""
        self._identity_sync_progress: Optional[tuple[int, int]] = None
        # Whether the user opened the list of tables (shown closed when it is long).
        self.table_list_open: bool = False
        # Result of the operator-triggered "Sync identity sequences" action in the
        # cut-over runbook (an explicit button, NOT a render side-effect). ``None`` until
        # the operator clicks it; then a dict of {table: RESTART WITH value} (empty ==
        # ran, nothing to advance). Written by the button's background job, read by the
        # cut-over render to show the outcome. Lock-guarded for the cross-thread handoff;
        # cleared by a fresh validation run (a new verdict is a new pre-cut-over state).
        self._cutover_identity_sync: Optional[dict[str, int]] = None
        # Tables whose RESTART WITH FAILED on the last cut-over sync (table -> reason).
        # Distinct from the advanced dict so a failed ALTER is surfaced as an error
        # instead of being painted as "nothing to advance" (audit finding D2). None
        # until the button runs; then a dict (empty == every table advanced/no-op'd).
        self._cutover_identity_sync_failed: Optional[dict[str, str]] = None
        # The tables that sync was given (None: not recorded), so a migrated identity table
        # it did not reach is named instead of read as synced.
        self._cutover_identity_sync_covered: Optional[tuple[str, ...]] = None
        # Cut-over foreign-key apply outcome (applied, skipped, failed) counts, or None
        # until the operator clicks "Apply foreign keys". For a CDC migration the FK
        # ADD CONSTRAINTs are deferred to cut over (they must not exist while the sink
        # streams out-of-order rows); this records the button's result. Lock-guarded.
        self._cutover_fk_apply: Optional[tuple[int, int, int]] = None
        # The submitted apply job, so a second click cannot start a second CONCURRENT pass.
        # Cut over gave no feedback while the pass ran -- no spinner, no count -- so on a
        # real schema (minutes per pass, while it still counted every key's orphans
        # before the ADD) an operator reasonably concluded nothing had happened and
        # clicked again, each click costing another full pass over EVERY foreign key.
        self._cutover_fk_apply_job_id: Optional[str] = None
        # (settled, total) published by the pass itself, so a render during the pass says
        # how far it has got instead of looking un-run.
        self._cutover_fk_apply_progress: Optional[tuple[int, int]] = None
        # The cut-over DEFAULT restore (column exclusions): the live status read in the
        # background (ledger x target catalog) so a render does no store I/O, guarded by a
        # generation so a fill that raced an invalidation is dropped; the restore job and
        # its outcome. Session-only, never snapshotted (a claim about the live target).
        self._cutover_defaults: "Optional[CutoverDefaultsSnapshot]" = None
        self._cutover_defaults_generation: int = 0
        # The generation a running fill is for (None: none runs) and when it started: a
        # fill for an older generation never blocks a new one, and a claim older than
        # the watchdog bound is re-taken (a hung read never pins "checking").
        self._cutover_defaults_filling_gen: Optional[int] = None
        self._cutover_defaults_fill_started: float = 0.0
        self._cutover_default_restore_job_id: Optional[str] = None
        self._cutover_default_restore_outcome: "Optional[CutoverRestoreOutcome]" = None
        # What the runbook's read-only **Check Aurora DSQL** found for the triggers and
        # routines to re-create (a ui.cutover_objects.CutoverObjectsCheck), and the job that
        # reads it: a result is stored only while its job is still the current one, so a
        # read a reset overtook is dropped. Session-only, never snapshotted (a claim about
        # the live target).
        self._cutover_objects_check: "Optional[CutoverObjectsCheck]" = None
        self._cutover_objects_check_job_id: Optional[str] = None
        # What Aurora DSQL has of the UNIQUE indexes, and the job that reads it, on the same
        # terms; Cut over starts the read itself.
        self._cutover_index_check: "Optional[CutoverIndexCheck]" = None
        self._cutover_index_check_job_id: Optional[str] = None
        # The triggers Aurora DSQL has on each table whose CHECKSUM differs in the current
        # report ({table: (trigger, ...)}), read once after a run or a re-check that finds
        # such a table. Session-only, never snapshotted (a claim about the live target): a
        # new run, a restored report and a re-run's start name none until read again.
        self._checksum_triggers: "dict[str, tuple[TargetTrigger, ...]]" = {}

    def clear_cutover_outcomes(self) -> None:
        """Forget every cut-over foreign-key outcome, under ONE lock acquisition.

        Called when the target's schema is replaced underneath us (a confirmed Schema
        Conversion REPLACE drops and recreates tables, and DSQL drops a table's foreign keys
        with it). Without this the cut-over card kept showing a green "Applied N foreign
        key(s)" and the finish gate stayed un-blocked with nothing enforced on the target.

        One lock, not three setter calls: a render between them could observe the result
        already cleared while ``proceed_without_foreign_keys`` still stood, which is exactly
        the combination the gate reads first.
        """
        with self._lock:
            # The target's tables were just dropped and recreated: a drained-stream
            # attestation belongs to the previous schema, and the recreate brought the
            # DEFAULTs back (re-read). The running restore job id is kept, so the reverse
            # gate still sees it; the verdict's identity sync and waivers stay too.
            self._clear_cutover_fk_outcomes_locked()
            # ...and the dropped tables took their triggers with them.
            self._checksum_triggers = {}

    def note_tables_recreated(
        self, tables: "Iterable[str]", *, at: Optional[datetime] = None
    ) -> "Callable[[Iterable[str]], None]":
        """A schema REPLACE runs on ``tables``: a comparison that started before now may no
        longer describe them (:func:`validation_stale_tables`). Kept across a new run, which
        is dated against it.

        Returns what takes this note back for the tables given to it: those that turned out
        not to be dropped."""
        stamp = at or datetime.now(timezone.utc)
        names = list(tables)
        with self._lock:
            before = {
                name: self._tables_recreated_at[name]
                for name in names
                if name in self._tables_recreated_at
            }
            self._tables_recreated_at.update({name: stamp for name in names})

        def take_back(kept: "Iterable[str]") -> None:
            with self._lock:
                for name in kept:
                    if self._tables_recreated_at.get(name) == stamp:
                        del self._tables_recreated_at[name]
                        if name in before:
                            self._tables_recreated_at[name] = before[name]

        return take_back

    @property
    def tables_recreated_at(self) -> "dict[str, datetime]":
        """``{table: when a schema REPLACE last ran on it}`` (UTC)."""
        with self._lock:
            return dict(self._tables_recreated_at)

    def _clear_cutover_fk_outcomes_locked(self) -> None:
        """Forget the cut-over foreign-key and DEFAULT-restore outcomes (lock held).

        The ONE list every reset shares -- a schema REPLACE (``clear_cutover_outcomes``), a
        new verdict (``set_result``) and a re-run's start (``clear_outputs``) -- so a new
        cut-over outcome is cleared by all three or by none, never by the two its author
        remembered: a stale one has shown a wrong "go" before (a green "Applied N foreign
        key(s)" after a REPLACE, an old FK-apply result or "proceed without FKs" opt-out on
        a new run -- FIX 4 / FIX 5).

        The drained attestation goes too: whatever the operator attested about a drained
        stream belongs to the target / source state before the reset. The DEFAULTs are
        re-read (a recreate brings them back). The running restore job id is KEPT, so the
        reverse gate still sees it. The **Check Aurora DSQL** result of the triggers and
        routines goes with its job id, so a check still running stores nothing (a REPLACE
        drops a table's triggers); so does the one of the UNIQUE indexes (it drops those
        too).
        """
        self._cutover_fk_apply = None
        self._cutover_fk_apply_job_id = None
        self._cutover_fk_apply_progress = None
        self.proceed_without_foreign_keys = False
        self.proceed_without_fk_validation = frozenset()
        self.cutover_cdc_drained_confirmed = False
        self._cutover_default_restore_outcome = None
        self._invalidate_cutover_defaults_locked()
        self._cutover_objects_check = None
        self._cutover_objects_check_job_id = None
        self._cutover_index_check = None
        self._cutover_index_check_job_id = None

    def _clear_verdict_scoped_cutover_locked(self) -> None:
        """Forget what belongs to ONE verdict: the cut-over identity sync and the gate
        waivers (lock held).

        A new verdict (``set_result``) and a re-run's start (``clear_outputs``) drop them:
        the target may have advanced since, so a stale red "identity sync failed" or a
        waiver signed against the previous comparison must not carry onto a run it does
        not describe. A schema REPLACE (``clear_cutover_outcomes``) keeps them: the report
        stays, and Cut over waits until the replaced tables are compared again
        (:func:`validation_stale_tables`).
        """
        self.accept_explained_gap = False
        self._cutover_identity_sync = None
        self._cutover_identity_sync_failed = None
        self._cutover_identity_sync_covered = None
        self.cutover_dlq_waiver = None
        self.cutover_replica_identity_waiver = None
        self.cutover_catalog_drift_waiver = None

    def set_cutover_cdc_drained_confirmed(self, confirmed: bool) -> None:
        """Latch the operator's "source frozen, CDC drained" attestation.

        Session-only and never snapshotted (see ``__init__``): it gates the cut-over
        foreign-key apply, and it exists so the gate survives a ``refresh()`` instead of
        being forgotten by the render that drew it.
        """
        with self._lock:
            self.cutover_cdc_drained_confirmed = bool(confirmed)

    def note_cdc_start(self) -> None:
        """CDC starts (or tried to): an attestation that it had drained is stale, and the
        DEFAULT status is re-read (a Start CDC re-drops a restored DEFAULT).

        The cut-over foreign-key outcome goes too (G142): CDC streams only once the
        migration's keys are off the target (Start CDC refuses otherwise, and its "Remove
        foreign keys" drops them), so an earlier "Applied N" no longer describes it -- kept,
        it would open Finish with no key in place. The waivers it was given go with it.

        Called from the Start CDC job (submit and its ``finally``), on any thread.
        """
        with self._lock:
            self.cutover_cdc_drained_confirmed = False
            self._invalidate_cutover_defaults_locked()
            self._cutover_fk_apply = None
            self._cutover_fk_apply_progress = None
            self.proceed_without_foreign_keys = False
            self.proceed_without_fk_validation = frozenset()

    # -- cut-over DEFAULT restore -------------------------------------------------

    def _invalidate_cutover_defaults_locked(self) -> None:
        self._cutover_defaults_generation += 1
        self._cutover_defaults = None

    @property
    def cutover_defaults(self) -> "Optional[CutoverDefaultsSnapshot]":
        with self._lock:
            return self._cutover_defaults

    def _filling_locked(self, now_monotonic: float) -> bool:
        from dsql_migrator.ui.cutover_defaults import CUTOVER_DEFAULTS_TTL_SECONDS

        return (
            self._cutover_defaults_filling_gen == self._cutover_defaults_generation
            and now_monotonic - self._cutover_defaults_fill_started
            <= 2 * CUTOVER_DEFAULTS_TTL_SECONDS
        )

    @property
    def cutover_defaults_filling(self) -> bool:
        """A fill for the CURRENT inputs is running."""
        import time as _time

        with self._lock:
            return self._filling_locked(_time.monotonic())

    def begin_cutover_defaults_fill(
        self, now_monotonic: Optional[float] = None
    ) -> Optional[int]:
        """Claim the fill of the current generation (single flight): its generation, or
        ``None`` while a fill for it runs. Claimed by the fill itself, when it runs."""
        import time as _time

        now = _time.monotonic() if now_monotonic is None else now_monotonic
        with self._lock:
            if self._filling_locked(now):
                return None
            self._cutover_defaults_filling_gen = self._cutover_defaults_generation
            self._cutover_defaults_fill_started = now
            return self._cutover_defaults_generation

    def finish_cutover_defaults_fill(
        self, snapshot: "Optional[CutoverDefaultsSnapshot]", generation: int
    ) -> bool:
        """End a fill; store its snapshot only if nothing invalidated it meanwhile."""
        with self._lock:
            if self._cutover_defaults_filling_gen == generation:
                self._cutover_defaults_filling_gen = None
            if snapshot is None or generation != self._cutover_defaults_generation:
                return False
            self._cutover_defaults = snapshot
            return True

    def invalidate_cutover_defaults(self) -> None:
        with self._lock:
            self._invalidate_cutover_defaults_locked()

    def cutover_defaults_stale(self, fill_key: object, now_monotonic: float) -> bool:
        """No snapshot, one for other inputs, or one older than the TTL."""
        from dsql_migrator.ui.cutover_defaults import CUTOVER_DEFAULTS_TTL_SECONDS

        with self._lock:
            snap = self._cutover_defaults
            if snap is None or snap.fill_key != fill_key:
                return True
            return now_monotonic - snap.filled_monotonic > CUTOVER_DEFAULTS_TTL_SECONDS

    def set_cutover_default_restore_job(self, job_id: Optional[str]) -> None:
        with self._lock:
            self._cutover_default_restore_job_id = job_id

    @property
    def cutover_default_restore_job_id(self) -> Optional[str]:
        with self._lock:
            return self._cutover_default_restore_job_id

    def set_cutover_default_restore_outcome(
        self, outcome: "Optional[CutoverRestoreOutcome]"
    ) -> None:
        with self._lock:
            self._cutover_default_restore_outcome = outcome

    @property
    def cutover_default_restore_outcome(self) -> "Optional[CutoverRestoreOutcome]":
        with self._lock:
            return self._cutover_default_restore_outcome

    def cutover_default_restore_in_flight(self, job_manager: Optional[JobManager]) -> bool:
        """Whether the restore job is PENDING or RUNNING (an unknown id is not)."""
        job_id = self.cutover_default_restore_job_id
        if not job_id or job_manager is None:
            return False
        try:
            status = getattr(job_manager.get_status(job_id), "status", None)
        except JobNotFoundError:
            return False
        return status in ("PENDING", "RUNNING")

    # -- cut-over Check Aurora DSQL (triggers and routines) ------------------------

    def begin_cutover_objects_check(self, job_id: str) -> None:
        """A **Check Aurora DSQL** of the triggers and routines starts as ``job_id``: the
        previous result goes, so the screen reads it running until this one lands."""
        with self._lock:
            self._cutover_objects_check = None
            self._cutover_objects_check_job_id = job_id

    def finish_cutover_objects_check(
        self, check: "CutoverObjectsCheck", job_id: str
    ) -> bool:
        """Store what ``job_id`` read, only while it is still the current check (a reset
        since -- a REPLACE, a new verdict, a re-run -- or a newer check drops it)."""
        with self._lock:
            if job_id != self._cutover_objects_check_job_id:
                return False
            self._cutover_objects_check = check
            return True

    @property
    def cutover_objects_check(self) -> "Optional[CutoverObjectsCheck]":
        with self._lock:
            return self._cutover_objects_check

    @property
    def cutover_objects_check_job_id(self) -> Optional[str]:
        with self._lock:
            return self._cutover_objects_check_job_id

    # -- cut-over check of the UNIQUE indexes ----------------------------------------

    def begin_cutover_index_check(self, job_id: str) -> None:
        """A read of the UNIQUE indexes starts as ``job_id``: the previous result goes."""
        with self._lock:
            self._cutover_index_check = None
            self._cutover_index_check_job_id = job_id

    def finish_cutover_index_check(self, check: "CutoverIndexCheck", job_id: str) -> bool:
        """Store what ``job_id`` read, only while it is still the current check."""
        with self._lock:
            if job_id != self._cutover_index_check_job_id:
                return False
            self._cutover_index_check = check
            return True

    @property
    def cutover_index_check(self) -> "Optional[CutoverIndexCheck]":
        with self._lock:
            return self._cutover_index_check

    @property
    def cutover_index_check_job_id(self) -> Optional[str]:
        with self._lock:
            return self._cutover_index_check_job_id

    def set_cutover_fk_apply_job(self, job_id: Optional[str]) -> None:
        """Record the submitted cut-over foreign-key apply job (re-entrancy guard)."""
        with self._lock:
            self._cutover_fk_apply_job_id = job_id

    @property
    def cutover_fk_apply_job_id(self) -> Optional[str]:
        with self._lock:
            return self._cutover_fk_apply_job_id

    def set_cutover_fk_apply_progress(
        self, settled: int, total: int
    ) -> None:
        """Record how many foreign keys the running cut-over pass has finished."""
        with self._lock:
            self._cutover_fk_apply_progress = (int(settled), int(total))

    @property
    def cutover_fk_apply_progress(self) -> "Optional[tuple[int, int]]":
        with self._lock:
            return self._cutover_fk_apply_progress

    def set_cutover_fk_apply(self, result: "Optional[tuple[int, int, int]]") -> None:
        """Record the cut-over foreign-key apply outcome (applied, skipped, failed)."""
        with self._lock:
            self._cutover_fk_apply = result

    def waive_foreign_keys(self) -> None:
        """The operator's "Cut over without enforced foreign keys": lifts the hold on keys
        not in place, never the one on keys in place that Aurora DSQL has not validated."""
        with self._lock:
            self.proceed_without_foreign_keys = True

    def waive_fk_validation(self, keys: "Iterable[tuple[str, str]]") -> None:
        """The operator's "Cut over without this check" for ``keys``: lifts the hold on keys
        in place that Aurora DSQL has not validated while it holds on no other key."""
        with self._lock:
            self.proceed_without_fk_validation = frozenset(
                (str(t), str(c)) for t, c in keys or ()
            )

    @property
    def cutover_fk_apply(self) -> "Optional[tuple[int, int, int]]":
        """The cut-over FK-apply button's last (applied, skipped, failed), or None."""
        with self._lock:
            return self._cutover_fk_apply

    def set_cutover_identity_sync(
        self,
        advanced: "Optional[dict[str, int]]",
        failed: "Optional[dict[str, str]]" = None,
        covered: "Optional[Sequence[str]]" = None,
    ) -> None:
        """Record the cut-over identity-sync button's outcome (advanced + any failures) and
        the tables it was given."""
        with self._lock:
            self._cutover_identity_sync = advanced
            self._cutover_identity_sync_failed = failed
            self._cutover_identity_sync_covered = (
                tuple(covered) if covered is not None else None
            )

    @property
    def cutover_identity_sync(self) -> "Optional[dict[str, int]]":
        """The cut-over identity-sync button's last outcome, or ``None`` if not yet run."""
        with self._lock:
            return (
                dict(self._cutover_identity_sync)
                if self._cutover_identity_sync is not None
                else None
            )

    @property
    def cutover_identity_sync_failed(self) -> "dict[str, str]":
        """Tables whose RESTART WITH failed on the last cut-over sync (empty if none)."""
        with self._lock:
            return dict(self._cutover_identity_sync_failed or {})

    @property
    def cutover_identity_sync_covered(self) -> "Optional[tuple[str, ...]]":
        """The tables the last cut-over sync was given, or ``None`` if not recorded."""
        with self._lock:
            return self._cutover_identity_sync_covered

    def mark_run_started(self) -> datetime:
        """Stamp the start of a run (clears any prior elapsed time) and return it: the
        run's identity for :meth:`run_is_current`."""
        import time

        with self._lock:
            self._run_started = time.monotonic()
            self._run_elapsed = None
            self._run_started_wall = datetime.now(timezone.utc)
            return self._run_started_wall

    def run_is_current(self, started: datetime) -> bool:
        """Whether the run that :meth:`mark_run_started` stamped ``started`` is still this
        state's run: not after Start over re-initialised it, nor once a newer run began."""
        with self._lock:
            return self._run_started_wall is started

    def mark_run_finished(self) -> None:
        """Record the elapsed time + finish wall-clock time for the just-finished run."""
        import time

        with self._lock:
            if self._run_started is not None:
                self._run_elapsed = max(0.0, time.monotonic() - self._run_started)
            self._run_started = None
            self._completed_at = datetime.now(timezone.utc)

    @property
    def elapsed_seconds(self) -> Optional[float]:
        """Total wall-clock seconds of the last finished run, or ``None``."""
        with self._lock:
            return self._run_elapsed

    @property
    def completed_at(self) -> Optional[datetime]:
        """UTC wall-clock time the last run finished, or ``None``."""
        with self._lock:
            return self._completed_at

    @property
    def compared_run_start(self) -> Optional[datetime]:
        """UTC start of the run that produced the current report (``None``: unknown)."""
        with self._lock:
            return self._compared_run_start

    @property
    def compared_overrides(self) -> "dict[str, datetime]":
        """Per-table compare starts newer than the run's (re-checks, the CHECKSUM pass)."""
        with self._lock:
            return dict(self._compared_overrides)

    def compared_from(self, table: str) -> Optional[datetime]:
        """When ``table``'s current result's comparison started, or ``None`` if unknown."""
        with self._lock:
            return self._compared_overrides.get(table) or self._compared_run_start

    def restore(
        self,
        report: ValidationReport,
        completed_at: Optional[datetime],
        *,
        rechecked_tables: "Sequence[str]" = (),
        rechecked_at: Optional[datetime] = None,
        compared_run_start: Optional[datetime] = None,
        compared_overrides: "Optional[Mapping[str, datetime]]" = None,
        cdc_dlq_waiver: object = None,
        replica_identity_waiver: object = None,
        catalog_drift_waiver: object = None,
        tables_recreated_at: "Optional[Mapping[str, datetime]]" = None,
        identity_sync: str = "",
    ) -> None:
        """Re-hydrate a persisted result on reconnect (no elapsed time available).

        Sets the report + finish time from the snapshot so the result page reopens;
        ``_run_elapsed`` stays ``None`` (a restored run has no live duration). The
        UI flags the result as restored-as-of ``completed_at`` so a stale verdict
        (source advanced since) prompts a re-validate.

        ``rechecked_tables``/``rechecked_at`` carry the per-table re-check marks
        from the snapshot, so a restored MERGED report still discloses that those
        rows are newer than the rest of the run (both default to empty, which is
        the ordinary "one uniform run" case and what older snapshots restore as).

        ``compared_run_start``/``compared_overrides``/``cdc_dlq_waiver`` carry the CDC
        dead-letter gate's evidence; an older snapshot has none, which the gate reads as
        "compare time unknown" -- unproven, never resolved. ``replica_identity_waiver`` is
        the REPLICA IDENTITY gate's recorded waiver and ``catalog_drift_waiver`` the
        source-schema gate's (``None`` on an older snapshot). ``identity_sync`` is the saved
        :attr:`identity_sync_open`: one that ran when the app stopped did not finish.
        """
        with self._lock:
            self._identity_sync_phase = (
                IDENTITY_SYNC_UNFINISHED
                if identity_sync == IDENTITY_SYNC_RUNNING
                else identity_sync
            )
            self._result = report
            self._error = None
            self._progress = None
            self._completed_at = completed_at
            self._restored = True
            self._rechecked_tables = tuple(rechecked_tables)
            self._rechecked_at = rechecked_at
            self._recheck_tables = ()
            self._recheck_error = None
            self._compared_run_start = compared_run_start
            self._compared_overrides = dict(compared_overrides or {})
            self.cutover_dlq_waiver = cdc_dlq_waiver
            self.cutover_replica_identity_waiver = replica_identity_waiver
            self.cutover_catalog_drift_waiver = catalog_drift_waiver
            self._tables_recreated_at = dict(tables_recreated_at or {})
            self._checksum_triggers = {}

    @property
    def restored(self) -> bool:
        """True when the current result was re-hydrated from a snapshot."""
        with self._lock:
            return getattr(self, "_restored", False)

    def set_progress(self, table: str, index: int, total: int) -> None:
        """Record which table the running comparison is on (worker thread)."""
        with self._lock:
            self._progress = (table, index, total)

    @property
    def progress(self) -> Optional[tuple[str, int, int]]:
        """Return the current ``(table, index, total)`` being compared, if any."""
        with self._lock:
            return self._progress

    def clear_progress(self) -> None:
        """Forget any in-flight progress (before a new run / once finished)."""
        with self._lock:
            self._progress = None

    def set_result(
        self,
        result: ValidationReport,
        *,
        compared_overrides: "Optional[Mapping[str, datetime]]" = None,
        syncing: bool = False,
    ) -> None:
        """Record a successful run's report (clears any prior error + progress).

        A full run replaces the whole report, so any earlier per-table re-check
        marks are cleared too -- every row is once again from one run. The run's start
        (``mark_run_started``) becomes the compare start of every table, except those in
        ``compared_overrides`` (the run's own CHECKSUM pass, which started later). A
        CDC dead-letter waiver belongs to the previous verdict and is dropped.

        ``syncing``: the run goes on with the identity sequences. Set under the same lock as
        the report, so that no page ever draws a match without it.
        """
        with self._lock:
            self._identity_sync_phase = IDENTITY_SYNC_RUNNING if syncing else ""
            self._identity_sync_progress = None
            self._result = result
            self._error = None
            self._progress = None
            self._restored = False  # a freshly-run result, not a restored one
            self._rechecked_tables = ()
            self._rechecked_at = None
            self._compared_run_start = self._run_started_wall
            self._compared_overrides = dict(compared_overrides or {})
            self._checksum_triggers = {}
            # A new verdict supersedes any earlier cut-over outcome (the target may have
            # advanced since), so the runbook offers fresh runs and starts its outcomes
            # clean -- otherwise a stale red "identity sync failed" / an old FK-apply
            # result / an old "proceed without FKs" opt-out would persist onto a run they
            # do not belong to (FIX 5 / FIX 4). A new comparison means the source was read
            # again, so a freeze/drain attestation made before it is dropped with them.
            self._clear_verdict_scoped_cutover_locked()
            self._clear_cutover_fk_outcomes_locked()

    def set_identity_sync(
        self,
        advanced: "Optional[dict[str, int]]",
        failed: "Optional[dict[str, str]]" = None,
        *,
        stopped: bool = False,
    ) -> None:
        """Record the identity-sequence re-sync outcome for the last full run.

        ``advanced`` maps each identity table to its new ``RESTART WITH`` value; an
        empty dict means the sync ran with nothing to advance, and ``None`` means it
        was not run. ``failed`` maps each table whose sync errored to a value-free
        reason (a failed automatic advance is a post-cut-over duplicate-key risk, so it
        must reach the results panel / readiness, not just the activity log). ``stopped``:
        the user stopped it before every table was checked. Set by the worker after a
        completed comparison.
        """
        with self._lock:
            self._identity_sync = advanced
            self._identity_sync_failed = failed
            self._identity_sync_progress = None
            self._identity_sync_phase = (
                IDENTITY_SYNC_DEFERRED
                if advanced is None
                else IDENTITY_SYNC_UNFINISHED
                if stopped
                else IDENTITY_SYNC_FAILED
                if failed
                else ""
            )

    def set_identity_sync_progress(self, checked: int, total: int) -> None:
        """How many of its tables the running sync has checked (worker thread)."""
        with self._lock:
            self._identity_sync_progress = (checked, total)

    @property
    def identity_sync_progress(self) -> "Optional[tuple[int, int]]":
        """``(checked, total)`` tables of the running sync, or ``None`` before the first."""
        with self._lock:
            return self._identity_sync_progress

    def settle_identity_sync(self) -> None:
        """The job of the run ended: a sync that still reads as running did not finish."""
        with self._lock:
            if self._identity_sync_phase == IDENTITY_SYNC_RUNNING:
                self._identity_sync_phase = IDENTITY_SYNC_UNFINISHED

    @property
    def identity_sync_open(self) -> str:
        """An ``IDENTITY_SYNC_*`` value while the sync of the current report is not done and
        clean, else ``""``. The sync of Cut over covers every table of the report, so once it
        ended without a failure nothing is left of this one."""
        with self._lock:
            if (
                self._identity_sync_phase != IDENTITY_SYNC_RUNNING
                and self._cutover_identity_sync_covered
                and not self._cutover_identity_sync_failed
            ):
                return ""
            return self._identity_sync_phase

    @property
    def identity_sync(self) -> "Optional[dict[str, int]]":
        """The last run's identity-sequence re-sync outcome (see ``set_identity_sync``)."""
        with self._lock:
            return dict(self._identity_sync) if self._identity_sync is not None else None

    @property
    def identity_sync_failed(self) -> "dict[str, str]":
        """Tables whose RESTART WITH failed on the last validation-run sync (empty if none)."""
        with self._lock:
            return dict(self._identity_sync_failed or {})

    def start_recheck(self, tables: "Sequence[str]") -> None:
        """Mark a per-table re-check of ``tables`` as starting (clears its error)."""
        with self._lock:
            self._recheck_tables = tuple(tables)
            self._recheck_error = None
            # Before the job is even submitted, so it can only understate how recent the
            # re-check's comparison is (the CDC dead-letter gate's rule).
            self._recheck_started_wall = datetime.now(timezone.utc)

    @property
    def recheck_tables(self) -> tuple[str, ...]:
        """Tables the in-flight (or just-finished) re-check covers; ``()`` if none."""
        with self._lock:
            return self._recheck_tables

    def finish_recheck(self) -> None:
        """Clear the in-flight re-check marker (the job reached a terminal state)."""
        with self._lock:
            self._recheck_tables = ()

    def merge_recheck_result(
        self,
        new_items: "Sequence[TableValidationResult]",
        *,
        orphan_findings: "Optional[Sequence[OrphanFinding]]" = None,
        orphan_unchecked: "Optional[Sequence[UncheckedForeignKey]]" = None,
        completed_at: Optional[datetime] = None,
    ) -> bool:
        """Splice a re-check's per-table results into the existing report.

        Returns ``False`` (and changes nothing) when there is no report to merge
        into -- e.g. a full re-run cleared it while the re-check was in flight --
        so a re-check can never resurrect a discarded report or create a
        single-table one that would read as the whole run.

        The merged report keeps the un-rechecked tables' verdicts and recomputes
        the overall one (see :func:`merge_revalidated`). The re-checked table names
        accumulate (re-checking table B after table A leaves BOTH marked as newer
        than the run) and the finish time is stamped so the UI can date them.
        """
        with self._lock:
            if self._result is None:
                return False
            merged = merge_revalidated(
                self._result, new_items, orphan_findings=orphan_findings,
                orphan_unchecked=orphan_unchecked,
            )
            # The operator accepted these rows (and orphan rows), not any later gap.
            if _sign_off_scope(merged) != _sign_off_scope(self._result):
                self.accept_explained_gap = False
            self._result = merged
            names = {item.table for item in new_items} & {
                item.table for item in merged.items
            }
            self._rechecked_tables = tuple(
                sorted(set(self._rechecked_tables) | names)
            )
            self._rechecked_at = completed_at or datetime.now(timezone.utc)
            # Each merged table was compared from the re-check's start, not the run's.
            if self._recheck_started_wall is not None:
                for name in names:
                    self._compared_overrides[name] = self._recheck_started_wall
            # A re-check follows a reload, which creates the tables' indexes again.
            self._cutover_index_check = None
            self._cutover_index_check_job_id = None
            # The report is no longer purely the restored snapshot -- part of it was
            # just measured live, so the "restored, may be stale" banner would be
            # misleading. The re-check note takes over the as-of story.
            self._restored = False
            return True

    @property
    def rechecked_tables(self) -> tuple[str, ...]:
        """Tables in the current report whose result came from a later re-check."""
        with self._lock:
            return self._rechecked_tables

    @property
    def rechecked_at(self) -> Optional[datetime]:
        """UTC time the last re-check finished, or ``None``."""
        with self._lock:
            return self._rechecked_at

    def set_recheck_error(self, message: str) -> None:
        """Record a re-check's failure (kept apart from a full run's error)."""
        with self._lock:
            self._recheck_error = message

    @property
    def recheck_error(self) -> Optional[str]:
        """Return the last re-check's failure message, if any."""
        with self._lock:
            return self._recheck_error

    def set_error(self, message: str) -> None:
        """Record a failure message for display."""
        with self._lock:
            self._error = message

    @property
    def result(self) -> Optional[ValidationReport]:
        """Return the last successful report, if any."""
        with self._lock:
            return self._result

    @property
    def error(self) -> Optional[str]:
        """Return the last failure message, if any."""
        with self._lock:
            return self._error

    def clear_outputs(self) -> None:
        """Discard the previous report/error before a (re-)run.

        Also drops the re-check marks: the report they annotated is gone, so
        keeping them would date rows in a report they don't belong to.
        """
        with self._lock:
            self._result = None
            self._error = None
            self._recheck_tables = ()
            self._rechecked_tables = ()
            self._rechecked_at = None
            self._recheck_error = None
            self._identity_sync = None
            self._identity_sync_failed = None
            self._identity_sync_phase = ""
            self._identity_sync_progress = None
            self.interrupted_by_restart = False
            self._run_started_wall = None
            self._compared_run_start = None
            self._compared_overrides = {}
            self._checksum_triggers = {}
            self._clear_verdict_scoped_cutover_locked()
            self._clear_cutover_fk_outcomes_locked()

    def set_checksum_triggers(
        self,
        compared: "Iterable[str]",
        found: "Optional[Mapping[str, Iterable[TargetTrigger]]]",
    ) -> None:
        """Record the trigger read after a run or a re-check: the entries of the
        ``compared`` tables are replaced by what ``found`` names for them (``None``: no
        read, or one that failed, names none); every other table keeps its own."""
        compared = set(compared)
        with self._lock:
            for name in compared:
                self._checksum_triggers.pop(name, None)
            for name, triggers in (found or {}).items():
                if name in compared and triggers:
                    self._checksum_triggers[name] = tuple(triggers)

    @property
    def checksum_triggers(self) -> "dict[str, tuple[TargetTrigger, ...]]":
        """``{table: (trigger, ...)}``: the triggers Aurora DSQL has on each table whose
        CHECKSUM differs in the current report, as last read."""
        with self._lock:
            return dict(self._checksum_triggers)


@dataclass
class ValidationStore:
    """Process-memory map of session id to :class:`ValidationState`.

    Mirrors :class:`~dsql_migrator.ui.evaluation.EvaluationStore`: each UI session
    sees only its own validation state and nothing is persisted to disk.
    """

    _states: dict[str, ValidationState] = field(default_factory=dict)

    def get_or_create(self, session_id: str) -> ValidationState:
        """Return the state for ``session_id``, creating an empty one if needed."""
        state = self._states.get(session_id)
        if state is None:
            state = ValidationState()
            self._states[session_id] = state
        return state

    def get(self, session_id: str) -> Optional[ValidationState]:
        """Return the state for ``session_id``, or ``None`` if absent."""
        return self._states.get(session_id)

    def clear(self, session_id: Optional[str]) -> None:
        """Remove the state for ``session_id`` (no-op if absent)."""
        if session_id is None:
            return
        self._states.pop(session_id, None)

    def reset_in_place(self, session_id: Optional[str]) -> None:
        """Reset the state WITHOUT replacing the object (no-op if absent).

        The workflow screen captures this state object in its builder closures at
        build time, so popping + recreating would orphan the captured reference.
        Re-initialising the SAME instance keeps every closure on the live object.
        """
        if session_id is None:
            return
        state = self._states.get(session_id)
        if state is not None:
            state.__init__()  # type: ignore[misc]  # re-run init on the same object


# ---------------------------------------------------------------------------
# NiceGUI screen
# ---------------------------------------------------------------------------

# How often the screen polls the background validation job (seconds).
_POLL_INTERVAL_SECONDS = 0.5


def session_exclusion_split(
    migration_state, session, inv: "SourceInventory", conv_state, job_manager,
) -> "tuple[dict[str, frozenset[str]], dict[str, frozenset[str]], dict[str, frozenset[str]]]":
    """``(omitted, overlay, legacy)``: the EFFECTIVE exclusion set (key columns
    dropped) Full Load and CDC used, and its split into the columns the tool writes as
    NULL and the legacy entries (their rows take the target DEFAULT).

    Judged against the applied conversion the Data Migration render recorded; a
    RESTORED session can reach Validation before any such render, and without the
    applied DDL a Schema Conversion composite key's leading column would not be
    recognised as a key -- Validation would then skip a column Full Load loaded. So
    that case derives the applied conversion from the Schema Conversion state here.
    Validation can be the first screen a restored session renders, so a pending
    legacy classification is settled first (pending entries count as legacy).
    """
    from dsql_migrator.ui.data_migration._models import (
        classify_restored_exclusions,
        legacy_lob_exclusions,
        overlay_lob_exclusions,
    )

    try:
        classify_restored_exclusions(migration_state, job_manager)
    except Exception:  # noqa: BLE001 - still pending = legacy, the safe reading
        pass
    applied = None
    preserve = None
    getter = getattr(migration_state, "applied_conversions", None)
    recorded = getter()[0] if callable(getter) else {}
    if not recorded and conv_state is not None:
        try:
            _conversion, applied = session_applied_conversions(session, inv, conv_state)
            preserve = conv_state.preserve_foreign_keys
        except Exception:  # noqa: BLE001 - fall back to the recorded / source facts
            applied = None
    kwargs = {"applied_conversions": applied, "preserve_foreign_keys": preserve}
    return (
        effective_lob_exclusions(migration_state, inv, **kwargs),
        overlay_lob_exclusions(migration_state, inv, **kwargs),
        legacy_lob_exclusions(migration_state, inv, **kwargs),
    )


def build_validation_screen(
    store: SessionStore,
    session_id: str,
    *,
    job_manager: JobManager,
    eval_store: EvaluationStore,
    migration_store: DataMigrationStore,
    validation_store: ValidationStore,
    validator_factory: ValidatorFactory = _default_validator_factory,
    strategist_factory: StrategistFactory = _default_strategist_factory,
    sync_sequences: "Optional[Callable[..., dict]]" = None,
    conversion_store: "Optional[Any]" = None,
    open_ai_scope: "Optional[Callable[..., object]]" = None,
    ai_post_event: "Optional[Callable[..., object]]" = None,
    ai_tools: "Optional[Sequence[Mapping[str, object]]]" = None,
    ai_tool_execute: "Optional[Callable[[str, Mapping[str, object]], str]]" = None,
    overlay_facts_reader: "Optional[Callable[..., Mapping[str, Any]]]" = None,
    target_trigger_reader: "Optional[Callable[[Sequence[str]], Mapping[str, Any]]]" = None,
    open_step: "Optional[Callable[[WorkflowStep], object]]" = None,
) -> tuple[Callable[[Callable[[], None]], None], Callable[[], None]]:
    """Build the Validation screen, returning ``(content_builder, runner)``.

    ``content_builder`` renders the screen (status, options, validation report,
    drift, downloads) and is given the workflow shell's refresh callback so it
    can reflect background-job completion. ``runner`` is invoked by the step's
    Run/Re-run button: it validates the source/target connections and the Step 1
    inventory, reads the Step 3 export watermark, marks the step ``IN_PROGRESS``,
    and submits the validation to ``job_manager`` (returning immediately so the
    UI never blocks). Both plug into
    :func:`~dsql_migrator.ui.workflow.build_workflow_sidebar`.

    ``target_trigger_reader`` (``names -> {table: (TargetTrigger, ...)}``) replaces the
    read of the Aurora DSQL triggers on the tables whose CHECKSUM differs
    (:func:`~dsql_migrator.core.target_introspector.target_triggers` over the session's
    target by default). ``open_step`` opens another step of the journey.
    """
    from nicegui import ui

    session = store.get_or_create(session_id)
    validation_state = validation_store.get_or_create(session_id)
    eval_state = eval_store.get_or_create(session_id)
    migration_state = migration_store.get_or_create(session_id)
    # Schema-Conversion state (optional): lets Validation resolve the APPLIED target
    # types so a CHECKSUM honors a target-type remap. None (e.g. no store wired / after a
    # reconnect) degrades to the source-derived default mapping.
    conv_state = conversion_store.get(session_id) if conversion_store is not None else None

    def _inventory() -> Optional[SourceInventory]:
        result = eval_state.result
        return result.inventory if result is not None else None

    def _migration_watermark() -> Optional[Watermark]:
        job_id = migration_state.job_id
        if job_id is None:
            return None
        try:
            job = job_manager.get_status(job_id)
        except JobNotFoundError:
            return None
        return job.watermark

    def _migration_quarantined() -> dict[str, int]:
        """Per-table rows the Full Load permanently dropped, for deficit attribution.

        Same seam as :func:`_migration_watermark`: read from the live job. Empty after a
        reconnect (the job is gone and the counts are not persisted), which makes
        Validation report the deficit as unexplained rather than assuming it away.
        """
        from dsql_migrator.ui.data_migration import quarantined_rows_by_table

        job_id = migration_state.job_id
        if job_id is None:
            return {}
        try:
            job = job_manager.get_status(job_id)
        except JobNotFoundError:
            return {}
        return quarantined_rows_by_table(job)

    def _applied_target_types(
        tables: "Sequence[TableDef]", inventory: "SourceInventory"
    ) -> dict[str, dict[str, str]]:
        """Per-table ``{column: applied DSQL target type}`` from the Schema-Conversion
        result, so the CHECKSUM renders each column by how it was actually STORED --
        honoring a target-type remap (e.g. TINYINT(1) kept as smallint) instead of the
        default source-derived mapping, which would else false-mismatch every row. Empty
        when the conversion state is unavailable (no store / reconnect) -> default mapping.
        """
        if conv_state is None:
            return {}
        try:
            from dsql_migrator.core.validation_sql import checksum_target_types

            # The conversion of the WHOLE inventory, not of ``tables``: a column that
            # references an identity key is bigint, which a conversion without that key's
            # table does not see.
            _conversion, applied = session_applied_conversions(session, inventory, conv_state)
            out: dict[str, dict[str, str]] = {}
            for table in tables:
                conversion = applied.get(table.name)
                types = checksum_target_types(conversion.target_ddl) if conversion else None
                if types:
                    out[table.name] = types
            return out
        except Exception:  # noqa: BLE001 - never let target-type resolution break a run
            return {}

    def _exclusion_split(
        inv: "SourceInventory",
    ) -> "tuple[dict[str, frozenset[str]], dict[str, frozenset[str]], dict[str, frozenset[str]]]":
        """See :func:`session_exclusion_split` (the one split cut over reads as well)."""
        return session_exclusion_split(migration_state, session, inv, conv_state, job_manager)

    def _proof_candidates(
        split: "tuple[dict, dict, dict]", names: "Iterable[str]"
    ) -> "tuple[dict[str, frozenset[str]], dict[str, frozenset[str]]]":
        """The overlay / legacy proof candidates of the validated tables only."""
        wanted = set(names)
        _omitted, overlay, legacy = split
        return (
            {t: c for t, c in overlay.items() if t in wanted and c},
            {t: c for t, c in legacy.items() if t in wanted and c},
        )

    def _with_applied_schema(
        inputs: ValidationInputs, inventory: "SourceInventory"
    ) -> "tuple[ValidationInputs, dict[str, frozenset[str]], dict[str, frozenset[str]]]":
        """``inputs`` with the column exclusions and the applied target types of its tables,
        and the overlay / legacy proof candidates.

        Call it on the job thread: it reads the applied conversion of the whole
        ``inventory`` and parses each compared table's DDL, seconds for a large schema."""
        split = _exclusion_split(inventory)
        return (
            dataclasses.replace(
                inputs,
                # Skip columns the migration excluded, so a column that was never written to
                # the target can't cause a false checksum mismatch. The EFFECTIVE set (key
                # columns dropped), the same one Full Load and CDC use. Empty for a migration
                # that excluded nothing.
                excluded_columns=split[0],
                # Applied target types so a CHECKSUM honors a Schema-Conversion remap.
                target_types=_applied_target_types(inputs.inventory.tables, inventory),
            ),
            *_proof_candidates(split, (t.name for t in inputs.inventory.tables)),
        )

    def _read_overlay_facts(names, columns) -> "Mapping[str, Any]":
        if overlay_facts_reader is not None:
            return overlay_facts_reader(names, columns)
        from dsql_migrator.core.target_connection import DsqlConnector
        from dsql_migrator.core.target_introspector import target_overlay_facts

        target_config = session.target_config
        return target_overlay_facts(
            names,
            columns,
            connection_factory=DsqlConnector(
                target_config, aws_profile=session.aws_profile
            ).connect,
            probe_rows=False,
        )

    def _read_target_triggers(
        names: "Sequence[str]", target_config: TargetConnectionConfig
    ) -> "Mapping[str, Any]":
        if target_trigger_reader is not None:
            return target_trigger_reader(names)
        from dsql_migrator.core.target_connection import DsqlConnector
        from dsql_migrator.core.target_introspector import target_triggers

        return target_triggers(
            names,
            connection_factory=DsqlConnector(
                target_config, aws_profile=session.aws_profile
            ).connect,
        )

    def _note_checksum_triggers(
        items: "Sequence[TableValidationResult]", target_config: TargetConnectionConfig
    ) -> None:
        """ONE read of the Aurora DSQL triggers on the tables among ``items`` whose row
        counts match and whose CHECKSUM differs (the trigger signature: a CHECKSUM
        comparison checksums a table whose counts differ too, and that table's count
        reasons and recovery apply, e.g. rows a reload would only isolate again), on the job
        thread, kept for their failing-table lines. Through ``target_config``, the target
        the run or re-check compared (Connect may name another since); none without such a
        table, or once the session has no target (Start over). A read that fails names
        none; never a verdict."""
        differs = list(
            dict.fromkeys(
                item.table
                for item in items
                if item.checksum_match is False and item.row_count_match
            )
        )
        found = None
        if differs and session.target_config is not None:
            try:
                found = _read_target_triggers(differs, target_config)
            except Exception:  # noqa: BLE001 - a likely cause only: the verdict stands
                found = None
        validation_state.set_checksum_triggers((item.table for item in items), found)

    def _with_live_key_types(inputs: ValidationInputs) -> ValidationInputs:
        """Compare a column that follows an identity key by the type the target holds.

        The conversion makes it bigint, but a target that an earlier version created holds
        it as boolean or numeric. ONE catalog read over those columns only (none without
        any), on the job thread; a read that fails keeps the converted types."""
        from dsql_migrator.core.converter import retyped_for_identity

        follows = {
            table.name: [
                column.name
                for column in table.columns
                if retyped_for_identity(column)
                and inputs.target_types.get(table.name, {}).get(column.name) == "bigint"
            ]
            for table in inputs.inventory.tables
        }
        follows = {table: columns for table, columns in follows.items() if columns}
        if not follows:
            return inputs
        try:
            from dsql_migrator.core.target_connection import DsqlConnector
            from dsql_migrator.core.target_introspector import target_column_types

            live = target_column_types(
                follows,
                connection_factory=DsqlConnector(
                    inputs.target_config, aws_profile=session.aws_profile
                ).connect,
            )
        except Exception:  # noqa: BLE001 - the comparison itself reports a broken target
            return inputs
        types = dict(inputs.target_types)
        for table, columns in live.items():
            older = {c for c, kind in columns.items() if kind in ("boolean", "numeric")}
            # Without an applied type a column is read by its source type's default mapping,
            # which is what that version created.
            types[table] = {c: t for c, t in types[table].items() if c not in older}
        return dataclasses.replace(inputs, target_types=types)

    def _with_live_proof(
        inputs: ValidationInputs, overlay_c, legacy_c, handle: object
    ) -> ValidationInputs:
        """ONE live catalog read for the proof candidates (none without any), on the
        job thread; its outcome narrows the proof to what exists on the target."""
        inputs = _with_live_key_types(inputs)
        if not overlay_c and not legacy_c:
            return inputs
        names = sorted(set(overlay_c) | set(legacy_c))
        columns = {
            t: sorted(set(overlay_c.get(t, ())) | set(legacy_c.get(t, ()))) for t in names
        }
        try:
            facts = _read_overlay_facts(names, columns) or {}
        except Exception:  # noqa: BLE001 - every table unknown: never enters SQL
            facts = {}
        _beat = getattr(handle, "heartbeat", None)
        if callable(_beat):
            _beat()
        null_proof, legacy_proof, absent, unknown = live_proof_columns(
            overlay_c, legacy_c, facts
        )
        return dataclasses.replace(
            inputs,
            null_proof_columns=null_proof,
            legacy_proof_columns=legacy_proof,
            proof_absent_columns=absent,
            proof_unknown_tables=unknown,
        )

    def _run_prerequisite_error() -> Optional[str]:
        """Return why a comparison cannot start right now, or ``None`` if it can.

        Shared by the full run and the per-table re-check so both enforce exactly
        the same bar: a Step 1 inventory plus a CURRENTLY VERIFIED source and
        target. The target check matters just as much for a re-check as for a first
        run -- DSQL access is a short-lived IAM token, so a report that validated
        fine an hour ago can sit in front of an expired target connection.
        """
        inventory = _inventory()
        if inventory is None:
            return (
                "Run Step 1 (Evaluation) first to introspect the source schema, "
                "then run validation."
            )
        # Require a *verified* connection, not just a configured one: starting a
        # run against an unreachable/untested source or target would otherwise
        # block on connect and leave the step spinning. Fail fast with a clear
        # call to action instead of submitting a job.
        if not session.has_source() or not getattr(
            session, "source_verified", False
        ):
            return (
                "Source connection is not verified. Test the source connection on "
                "the Connect screen, then run validation."
            )
        if not session.has_target() or not getattr(
            session, "target_verified", False
        ):
            return (
                "Target connection is not verified. Test the target connection on "
                "the Connect screen, then run validation."
            )
        if not inventory.tables:
            return "The source inventory has no tables to validate."
        return None

    def _refuse_second_run() -> bool:
        """Whether a run, a re-check or the sync at the end of a run still has the one job
        slot (a page drawn before it can still offer both): said, never dropped silently, and
        never started beside it -- the older job would write over the newer one's outcome."""
        if not _running_job_alive(job_manager, validation_state):
            return False
        ui.notify(  # type: ignore[attr-defined]
            (
                "Validation is still updating the identity sequences."
                if validation_state.identity_sync_open == IDENTITY_SYNC_RUNNING
                else "Validation is still comparing tables."
            )
            + " Wait until it finishes, then start this again.",
            type="warning",
        )
        return True

    def runner() -> None:
        if _refuse_second_run():
            return
        gate = _run_prerequisite_error()
        if gate is not None:
            validation_state.set_error(gate)
            return
        inventory = _inventory()
        assert inventory is not None  # guaranteed by the gate

        # Validate exactly what was migrated: narrow the inventory to the Data
        # Migration table selection (empty => all). Validating un-migrated tables
        # would flag them all as "missing on target".
        scope = resolve_validation_tables(inventory, migration_state.selection)
        if not scope.tables:
            validation_state.set_error(
                "No tables in scope to validate. Select tables in Step 3 (Data "
                "Migration) or check the source inventory."
            )
            return
        # Then apply the optional object exclusions chosen on this screen (none =>
        # all in-scope). Exclusions are converted to the include-set apply_table_
        # filter expects; excluding everything degrades to the full scope so a run
        # never ends up empty.
        # validation_scope_names is this same formula (the cut-over scope hold reads it).
        scoped_tables = _filtered_scope(scope, validation_state.table_exclude)
        scoped_inventory = inventory.model_copy(
            update={"tables": list(scoped_tables)}
        )

        source_config = session.source_config
        target_config = session.target_config
        assert source_config is not None  # guaranteed by has_source()
        assert target_config is not None  # guaranteed by has_target()
        inputs = ValidationInputs(
            source_config=source_config,
            source_password=session.source_password,
            target_config=target_config,
            inventory=scoped_inventory,
            mode=validation_state.mode,
            check_orphans=validation_state.check_orphans,
            watermark=_migration_watermark(),
            reconcile=validation_state.reconcile,
            deep_only_on_count_mismatch=(
                validation_state.deep_only_on_count_mismatch
            ),
            quarantined_by_table=_migration_quarantined(),
            null_proof_blocks_match=proof_blocks_match(migration_state),
        )

        validation_state.clear_outputs()
        validation_state.clear_progress()
        validation_state.cancel_requested = False
        _run_started = validation_state.mark_run_started()
        session.set_workflow(
            with_status(
                session.workflow, WorkflowStep.VALIDATION, StepStatus.IN_PROGRESS
            )
        )

        def work(handle: object) -> None:
            # The worker polls the job handle's cancelled flag between tables. On a
            # cooperative stop the validator raises ValidationCancelled; we catch
            # it and RETURN normally (without storing a result) so the JobManager
            # records the job as CANCELLED, not FAILED -- and no partial report is
            # ever displayed. on_progress writes live per-table progress for the UI
            # poller (worker thread -> ValidationState lock).
            # Tables CDC dead-lettered a change for get a CHECKSUM pass on top of this
            # run's mode (see below), so the start line says so up front. Read here, in the
            # worker: the ledger is copy-on-write, so this reference is a consistent view.
            # Re-keyed tables whose REPLICA IDENTITY dropped below FULL are CHECKSUM'd too
            # (a lost DELETE is an extra row a row count may miss); named apart from G1's.
            # So are tables whose source schema changed while CDC ran (G4), each named under
            # its own reason, once: dead-lettered first, then REPLICA IDENTITY, then schema.
            # The run-start snapshot: a dead letter folded during the run is in the CHECKSUM
            # pass and the verdict line, not in this start line.
            _dlq_scope, _ri_scope, _g4_scope = forced_checksum_partition(
                [t.name for t in scoped_tables], _forced_checksum_snapshot(migration_state)
            )
            _extra_pass = (
                inputs.mode is not ValidationMode.CHECKSUM
                or inputs.deep_only_on_count_mismatch
            )
            log_activity(
                ActivityCategory.VALIDATION,
                "validation started",
                status=ActivityStatus.STARTED,
                detail=(
                    f"{inputs.mode.value} comparison of "
                    f"{len(scoped_tables)} table(s), source vs target"
                    + (
                        "; tables with dead-lettered CDC changes are also compared by "
                        f"CHECKSUM: {_bounded_names(_dlq_scope)}"
                        if _dlq_scope and _extra_pass
                        else ""
                    )
                    + (replica_identity_start_log_clause(_ri_scope) if _extra_pass else "")
                    + (catalog_drift_start_log_clause(_g4_scope) if _extra_pass else "")
                ),
            )
            if ai_post_event is not None:
                ai_post_event(
                    text=(
                        f"Started validation: {inputs.mode.value} comparison of "
                        f"{len(scoped_tables)} table(s) (source vs target)"
                    ),
                    status="started",
                )
            def _progress(table_name: str, index: int, total: int) -> None:
                # A finished table is a real unit of work, so report job liveness here
                # too. Without it the ENTIRE validation -- exact COUNT(*) + MD5 checksum
                # per table plus the trailing identity resync -- was one silence gap:
                # progress went only to ValidationState (UI-side), never to the job, so
                # any run past the 900 s stall window was reaped as FAILED with the
                # Full-Load-worded "the load appears to have stalled" message, and
                # _mark_done cannot restore DONE -- the operator saw a green MATCH report
                # under a red Failed badge with Cut over refusing to open.
                _beat = getattr(handle, "heartbeat", None)
                if callable(_beat):
                    _beat()
                if validation_state.run_is_current(_run_started):
                    validation_state.set_progress(table_name, index, total)

            _checksum_pass: list[str] = []
            _overrides: dict[str, datetime] = {}
            try:
                live = _with_live_proof(*_with_applied_schema(inputs, inventory), handle)
                result = run_validation(
                    live,
                    validator_factory=validator_factory,
                    should_cancel=lambda: bool(getattr(handle, "cancelled", False)),
                    on_progress=_progress,
                    on_page=getattr(handle, "heartbeat", None),
                    deep_only_on_count_mismatch=inputs.deep_only_on_count_mismatch,
                )
                # A CDC dead letter is a change the stream never applied; a missed UPDATE
                # changes no row count, so a table CDC dead-lettered anything for is proven
                # only by a VALUE comparison. Re-compare, by CHECKSUM, every such table this
                # run matched without one (a row-count mode, or a fast sweep's skipped deep
                # check) -- only those tables, never the whole schema. The ledger is read
                # AFTER the main pass, so a dead letter folded during the run counts too.
                # Also every table with a REPLICA IDENTITY finding (cdc_checksum_forced_tables:
                # it only ever ADDS tables): a DELETE lost while it was below FULL left an
                # extra row that only a value comparison is sure to see -- and every table
                # whose source schema changed while CDC ran (a stale UPDATE changes no count).
                _ledger_now = cdc_checksum_forced_tables(migration_state)
                _items = {item.table: item for item in result.items}
                _need = [
                    t
                    for t in live.inventory.tables
                    if t.name in _ledger_now
                    and t.name in _items
                    and _items[t.name].error is None
                    and _items[t.name].matched
                    and not value_verified(_items[t.name])
                ]
                if _need:
                    _pass_start = datetime.now(timezone.utc)
                    # ``reconcile`` deliberately stays the run's: the replacing item must
                    # carry its OWN record reconciliation (an item without one in a
                    # reconcile-requested report reads as "composite primary key" in
                    # reconcile_skipped_tables), taken at the same moment as its checksum.
                    # The repeat is bounded to these dead-lettered tables, and the checksum
                    # scan dominates their cost.
                    try:
                        fresh = run_validation(
                            dataclasses.replace(
                                live,
                                inventory=live.inventory.model_copy(update={"tables": _need}),
                                mode=ValidationMode.CHECKSUM,
                                check_orphans=False,
                                deep_only_on_count_mismatch=False,
                            ),
                            validator_factory=validator_factory,
                            should_cancel=lambda: bool(getattr(handle, "cancelled", False)),
                            on_progress=_progress,
                            on_page=getattr(handle, "heartbeat", None),
                            deep_only_on_count_mismatch=False,
                        )
                    except EndpointUnreachable as exc:
                        # The comparison above stands, except that a row count proves
                        # nothing for these tables: they are not compared.
                        result = merge_revalidated(result, [
                            _items[t.name].model_copy(
                                update={
                                    "matched": False,
                                    "error": exc.table_error,
                                    "target_unreachable": exc.is_target,
                                }
                            )
                            for t in _need
                        ])
                    else:
                        # The report keeps the run's mode; these items carry their own
                        # checksum evidence (report-level labels can only understate them).
                        result = merge_revalidated(result, fresh.items)
                        _overrides = {item.table: _pass_start for item in fresh.items}
                        _checksum_pass = [item.table for item in fresh.items]
            except ValidationCancelled:
                return
            finally:
                # Stamp the elapsed time + clear progress whether the run finished,
                # was cancelled, or errored -- so a completed report can show how
                # long it took and a cancelled/failed run does not show a stale one.
                if validation_state.run_is_current(_run_started):
                    validation_state.mark_run_finished()
                    validation_state.clear_progress()
            if not validation_state.run_is_current(_run_started):
                # Start over reset the session after this run's last cancel check: its
                # verdict, and the identity sync below, belong to no session any more.
                return
            # The report is shown now; the identity sequences follow (see below), or are
            # deferred when this report shows that the target is behind.
            _behind = identity_sync_deferred_tables(result)
            _deferred = _behind or tuple(
                item.table for item in result.items if item.target_unreachable
            )
            validation_state.set_result(
                result, compared_overrides=_overrides, syncing=not _deferred
            )
            _note_checksum_triggers(result.items, inputs.target_config)
            # Record the verdict in the audit trail. Validation is the step that PROVES
            # source == target, so its outcome (match/mismatch, mode, how many tables
            # passed) is exactly what a reviewer attaches to a change ticket -- yet it
            # lived only in the UI. Logged as SUCCESS on a clean match, WARNING-tier
            # (INFO here; ActivityStatus has no WARNING) escalated to FAILURE when tables
            # mismatch, so a no-go verdict reads loud. Value-free (counts, not rows).
            _summary = summarize_validation(result)
            _recon = (
                f"; {_summary.missing_on_target} missing / "
                f"{_summary.extra_on_target} extra on target"
                if _summary.reconcile_performed
                else ""
            )
            # "ready for cut-over" must not contradict the cut-over gate: while a table CDC
            # dead-lettered a change for lacks a CHECKSUM match after its last one, the log
            # says cut over is held instead -- nor the REPLICA IDENTITY gate (re-keyed
            # PostgreSQL tables), nor the source-schema gate (G4). Each gate and its clause
            # on its own: one that cannot be built or worded leaves the others' clauses.
            _held_clause = None
            for _held_of, _gate in zip(
                (held_log_clause, replica_identity_held_log_clause,
                 catalog_drift_held_log_clause),
                _cdc_gates(
                    migration_state, validation_state, session,
                    summary=_summary, check=False, isolated=True,
                ),
            ):
                try:
                    _held = None if _gate is None else _held_of(_gate)
                except Exception:  # noqa: BLE001 - the verdict line still logs
                    _held = None
                if _held:
                    _held_clause = (_held_clause or "") + _held
            # ...nor the hold on tables loaded while they were compared.
            if validation_stale_tables(
                validation_state, migration_state, job_manager, session.workflow
            ):
                _held_clause = (
                    _held_clause or ""
                ) + "; cut over held: tables may have changed while they were compared"
            # The CHECKSUM pass, named per reason (each table once): dead-lettered, then
            # REPLICA IDENTITY, then a source schema change -- as the state holds them now.
            _dlq_pass, _ri_pass, _g4_pass = forced_checksum_partition(
                _checksum_pass, _forced_checksum_snapshot(migration_state)
            )
            _orphans = (
                f", {_summary.orphan_count} foreign key(s) with orphan rows"
                if _summary.orphan_count
                else ""
            )
            log_activity(
                ActivityCategory.VALIDATION,
                "validation completed",
                status=ActivityStatus.SUCCESS if _summary.is_match else ActivityStatus.FAILURE,
                detail=(
                    f"{_summary.mode} verdict: "
                    + ("MATCH" if _summary.is_match else "MISMATCH")
                    + f" — {_summary.matched_tables}/{_summary.total_tables} table(s) "
                    f"matched, {_summary.mismatched_tables} mismatched"
                    + (f", {_summary.errored_tables} errored" if _summary.errored_tables else "")
                    + _orphans
                    + _recon
                    + (
                        f"; failing: {', '.join(_summary.failed_tables[:8])}"
                        + (" (+more)" if len(_summary.failed_tables) > 8 else "")
                        if _summary.failed_tables
                        else ""
                    )
                    + (
                        "; CHECKSUM pass for tables with dead-lettered CDC changes: "
                        f"{_bounded_names(_dlq_pass)}"
                        if _dlq_pass
                        else ""
                    )
                    + (
                        "; CHECKSUM pass for tables whose REPLICA IDENTITY dropped below "
                        f"FULL: {_bounded_names(_ri_pass)}"
                        if _ri_pass
                        else ""
                    )
                    + (
                        "; CHECKSUM pass for tables whose source schema changed: "
                        f"{_bounded_names(_g4_pass)}"
                        if _g4_pass
                        else ""
                    )
                    + (
                        (
                            _held_clause
                            or "; ready for cut-over once the identity sequences are updated"
                        )
                        if _summary.ready_for_cutover
                        else ""
                    )
                    # What the verdict does NOT cover, on the same line -- otherwise
                    # "MATCH … ready for cut-over" reads as "every column of every table
                    # was value-compared" when a fast sweep, an unreconcilable primary
                    # key or an excluded column means it was not.
                    + (
                        f"; NOT covered: {_caveats}"
                        if (_caveats := verdict_evidence_caveats(_summary, result))
                        else ""
                    )
                ),
            )
            # G137: a CHECKSUM match ends a table read in parts' wait for CDC's replay (logged
            # after the verdict it follows from).
            clear_proven_split_tables(
                migration_state, job_manager, validation_state, result.items
            )
            clear_proven_sink_stall(migration_state, job_manager, validation_state)
            if ai_post_event is not None:
                ai_post_event(
                    text=(
                        (
                            f"Validation complete: {_summary.matched_tables}/"
                            f"{_summary.total_tables} tables matched ({_summary.mode})"
                        )
                        if _summary.is_match
                        else (
                            f"Validation MISMATCH: {_summary.matched_tables}/"
                            f"{_summary.total_tables} matched, "
                            f"{_summary.mismatched_tables} mismatched{_orphans} "
                            f"({_summary.mode})"
                        )
                    ),
                    status="success" if _summary.is_match else "error",
                )
            # Re-sync identity sequences past the CURRENT target MAX(pk). Full Load's
            # own post-load sync cannot see rows CDC inserted afterwards (explicit ids
            # don't advance a GENERATED BY DEFAULT sequence), so by cut-over the
            # sequence lags and the app's first insert would collide. Validation is the
            # step just before cut-over (after CDC drains), so closing it here is the
            # right moment. Read-only comparison stays read-only; this is a separate,
            # reported target write that never fails the report.
            #
            # DEFER when this very report shows the target BEHIND the source. Running
            # here is only correct once CDC has drained; on a lagging target MAX(pk)+1
            # is an id the source already used and CDC has yet to deliver, so the sync
            # would CREATE the collision it prevents (see
            # identity_sync_deferred_tables). Cut over re-runs the sync, which is the
            # real guarantee point -- so deferring loses nothing, whereas advancing on a
            # lagging target both writes a bad value and logs SUCCESS claiming the
            # application's first insert cannot collide. The same when Aurora DSQL gave no
            # connection for a table: whether it is behind is not known, and the sync would
            # wait for connections again.
            if _deferred:
                # None (not {}) == "did not run": {} means "ran, nothing to advance",
                # which the readiness panel would read as a completed safeguard.
                validation_state.set_identity_sync(None, None)
                _deferred_detail = ", ".join(_deferred[:_IDENTITY_DEFER_TABLE_SAMPLE]) + (
                    " (+more)" if len(_deferred) > _IDENTITY_DEFER_TABLE_SAMPLE else ""
                )
                log_activity(
                    ActivityCategory.VALIDATION,
                    "identity sequence re-sync deferred to cut-over",
                    status=ActivityStatus.WARNING,
                    detail=(
                        f"Skipped: {len(_behind)} table(s) show the target BEHIND the "
                        f"source, so advancing a sequence to the target's MAX(pk)+1 "
                        f"would claim an id the source has already used and CDC has yet "
                        f"to apply — the duplicate key this step prevents. Let CDC "
                        f"drain (or, for a standing gap, follow How to recover: on a "
                        f"CDC stack that has streamed it starts with Delete CDC "
                        f"infrastructure and deploy it again), re-validate, and the "
                        f"sync runs; Cut over re-runs it either way. "
                        f"Behind: {_deferred_detail}"
                        if _behind
                        else f"Skipped: Aurora DSQL gave no connection for {len(_deferred)} "
                        f"table(s), so no sequence was advanced. Run Validation again when "
                        f"Aurora DSQL answers; Cut over syncs the sequences either way. "
                        f"Not compared: {_deferred_detail}"
                    ),
                )
                advanced, failed = {}, {}
            else:
                # Every migrated identity table, not only the ones this run compared (see
                # _cutover_identity_tables): a table whose chip is off took CDC's ids too.
                def _sync_stopped() -> bool:
                    # Start over, too: the sequences are no session's business any more.
                    return bool(
                        getattr(handle, "cancelled", False)
                    ) or not validation_state.run_is_current(_run_started)

                _names = _with_identity_tables(
                    [table.name for table in scoped_tables],
                    lambda: _cutover_identity_tables(
                        session, eval_store, conversion_store, session_id,
                        migration_state=migration_state,
                    ),
                )
                _checked = 0

                def _sync_beat() -> None:
                    # Called before each table. One beat per table keeps the stall watchdog
                    # off the job.
                    nonlocal _checked
                    _beat = getattr(handle, "heartbeat", None)
                    if callable(_beat):
                        _beat()
                    if validation_state.run_is_current(_run_started):
                        validation_state.set_identity_sync_progress(_checked, len(_names))
                    _checked += 1

                advanced, failed = resync_identity_sequences(
                    target_config,
                    _names,
                    aws_profile=session.aws_profile,
                    sync=sync_sequences,
                    extras=_identity_sync_extras(
                        session, eval_store, conversion_store, session_id, _names,
                        migration_state=migration_state,
                    ),
                    heartbeat=_sync_beat,
                    should_stop=_sync_stopped,
                )
                settle_moved_identities(job_manager, migration_state, _names, failed)
                if validation_state.run_is_current(_run_started):
                    validation_state.set_identity_sync(
                        advanced, failed,
                        stopped=bool(failed) and bool(getattr(handle, "cancelled", False)),
                    )
                if not advanced and not failed:
                    # Closes the "once the identity sequences are updated" of the verdict.
                    log_activity(
                        ActivityCategory.VALIDATION,
                        "identity sequences checked",
                        status=ActivityStatus.SUCCESS,
                        detail=f"{len(_names)} table(s): no identity sequence had to be advanced",
                    )
            if advanced:
                detail = ", ".join(
                    f"{name} -> RESTART WITH {value}"
                    for name, value in sorted(advanced.items())
                )
                log_activity(
                    ActivityCategory.VALIDATION,
                    "identity sequences re-synced",
                    status=ActivityStatus.SUCCESS,
                    detail=(
                        f"Identity sequences of {len(advanced)} table(s) advanced past the "
                        f"current target rows so the application's first insert after "
                        f"cut-over cannot collide: {detail}"
                    ),
                )
            real_failed, not_identity = _split_not_identity(failed or {})
            if real_failed:
                # A failed RESTART WITH is a post-cut-over duplicate-key risk, so log it
                # as an ERROR (never swallowed / painted as success). Reasons are
                # value-free (Property 7).
                fdetail = ", ".join(
                    f"{name}: {reason}" for name, reason in sorted(real_failed.items())
                )
                log_activity(
                    ActivityCategory.VALIDATION,
                    "identity sequence sync failed",
                    status=ActivityStatus.FAILURE,
                    detail=(
                        f"{len(real_failed)} identity sequence(s) could NOT be advanced; the "
                        f"application's first insert after cut-over may collide — retry "
                        f"the sync or advance them manually: {fdetail}"
                    ),
                )
            if not_identity:
                from dsql_migrator.core.target_introspector import not_identity_detail

                # No sequence to retry or advance: the RESTART advice cannot work here.
                log_activity(
                    ActivityCategory.VALIDATION,
                    "no identity on the target",
                    status=ActivityStatus.FAILURE,
                    detail=not_identity_detail(not_identity),
                )

        # Not durable (as Evaluation): a run is not resumed after a restart, and a stored
        # one counted toward the retention cap that could evict a Full Load job.
        validation_state.job_id = job_manager.submit(work, durable=False)

    def _recheck(tables: "Sequence[str]") -> None:
        """Re-validate ONLY ``tables`` and merge the result into the current report.

        The per-table "Re-check" action: after investigating (and fixing) a failing
        table, re-compare just that table instead of re-running the whole
        comparison, keeping every other table's verdict and letting the overall
        cut-over verdict update on its own.

        Deliberate choices:

        - The comparison OPTIONS come from the existing report
          (:func:`report_run_options`), not the live toggles, so the merged report
          stays internally consistent (and a restored report is re-checkable). One
          exception, an upgrade only: a table CDC dead-lettered a change for is
          compared by CHECKSUM, because no other mode can prove a missed UPDATE.
        - ``deep_only_on_count_mismatch`` is forced OFF: this table is already known
          to differ, so the fast sweep's "skip deep checks when counts agree" would
          be exactly the wrong economy -- if the counts now agree we specifically
          want the checksum/reconciliation to confirm the rows really match.
        - The step status stays as-is (DONE). Flipping it to IN_PROGRESS would hide
          the whole report mid-re-check and lock the shell's Re-run; the running
          state is shown inline on the affected rows instead.
        - It reuses the SINGLE ``job_id`` slot, so a re-check and a full run can
          never be in flight together.
        """
        report = validation_state.result
        if report is None:
            return  # nothing to merge into (the report was cleared)
        if _refuse_second_run():
            return
        wanted = tuple(dict.fromkeys(tables))  # de-dup, keep order
        if not wanted:
            return
        gate = _run_prerequisite_error()
        if gate is not None:
            validation_state.set_recheck_error(gate)
            return
        inventory = _inventory()
        assert inventory is not None  # guaranteed by the gate

        # Compare the SAME table definitions the report covers: resolve from the
        # inventory (the source of truth for columns/PK) and keep only the requested
        # names. A name that is no longer in the inventory is dropped -- and if that
        # leaves nothing, say so instead of silently re-checking everything.
        by_name = {t.name: t for t in inventory.tables}
        scoped = [by_name[name] for name in wanted if name in by_name]
        if not scoped:
            validation_state.set_recheck_error(
                "These tables are no longer in the source inventory. Re-run "
                "Step 1 (Evaluation), then validate again."
            )
            return

        options = report_run_options(report)
        # A table CDC dead-lettered a change for is re-checked by CHECKSUM whatever the
        # report's mode: only a value comparison can prove a missed UPDATE (the cut-over
        # gate's rule). PER TABLE: the rest of the batch keeps the report's mode, so one
        # dead-lettered table never turns "Re-check all" into full value scans of every
        # other table. This only ever UPGRADES a comparison; reconcile and the orphan
        # check still come from the report.
        # The same forced set as a run: dead-lettered tables, tables with a REPLICA IDENTITY
        # finding and tables whose source schema changed (only ever upgrades to CHECKSUM).
        _ledger = cdc_checksum_forced_tables(migration_state)
        _dlq_part = [t for t in scoped if t.name in _ledger]
        _rest_part = [t for t in scoped if t.name not in _ledger]
        if options.mode is ValidationMode.CHECKSUM or not _dlq_part or not _rest_part:
            _parts = [
                (scoped, ValidationMode.CHECKSUM if _dlq_part else options.mode)
            ]
        else:
            _parts = [
                (_dlq_part, ValidationMode.CHECKSUM),
                (_rest_part, options.mode),
            ]
        source_config = session.source_config
        target_config = session.target_config
        assert source_config is not None  # guaranteed by the gate
        assert target_config is not None  # guaranteed by the gate

        def _inputs_for(tables: list, mode: ValidationMode) -> ValidationInputs:
            return ValidationInputs(
                source_config=source_config,
                source_password=session.source_password,
                target_config=target_config,
                inventory=inventory.model_copy(update={"tables": tables}),
                mode=mode,
                check_orphans=options.check_orphans,
                watermark=_migration_watermark(),
                reconcile=options.reconcile,
                # Always deep-check a re-check (see docstring).
                deep_only_on_count_mismatch=False,
                quarantined_by_table=_migration_quarantined(),
                null_proof_blocks_match=proof_blocks_match(migration_state),
            )

        runs = [_inputs_for(tables, mode) for tables, mode in _parts]

        validation_state.start_recheck([t.name for t in scoped])
        validation_state.cancel_requested = False

        def work(handle: object) -> None:
            items: list = []
            orphans: list = []
            unchecked: list = []
            try:
                # Both parts first: an edit while the first is compared must not change the second.
                for prepared in [_with_applied_schema(inputs, inventory) for inputs in runs]:
                    fresh = run_validation(
                        _with_live_proof(*prepared, handle),
                        validator_factory=validator_factory,
                        should_cancel=lambda: bool(getattr(handle, "cancelled", False)),
                        # The same liveness seam the full run passes. A re-check is
                        # typically ONE large mismatched table -- the longest single-table
                        # scan in the app, with no other statement in between -- so without
                        # a per-page beat the job is silent for its whole duration and the
                        # stall watchdog reaps it at 900 s, reporting a read-only comparison
                        # as a stalled LOAD while the comparison itself completes.
                        on_page=getattr(handle, "heartbeat", None),
                        deep_only_on_count_mismatch=False,
                    )
                    items.extend(fresh.items)
                    orphans.extend(fresh.orphan_findings or ())
                    unchecked.extend(getattr(fresh, "orphan_unchecked", None) or ())
            except ValidationCancelled:
                return  # cancelled: the report is simply left as it was
            # Merge under the state lock; a False return means a full re-run cleared
            # the report while this was in flight, so there is nothing to update.
            if validation_state.merge_recheck_result(
                items,
                orphan_findings=(orphans if options.check_orphans else None),
                orphan_unchecked=(unchecked if options.check_orphans else None),
            ):
                _note_checksum_triggers(items, target_config)
                # G137: as after a run, a CHECKSUM match ends a split table's wait.
                clear_proven_split_tables(
                    migration_state, job_manager, validation_state, items
                )
                clear_proven_sink_stall(migration_state, job_manager, validation_state)

        validation_state.job_id = job_manager.submit(work, durable=False)

    def _legacy_context_safe():
        try:
            return (legacy_values_remedy(migration_state, job_manager),
                    adopted_exclusions(migration_state))
        except Exception:  # noqa: BLE001 - the line still renders without a remedy
            return ("", frozenset())

    def _excluded_values_remedy_safe() -> str:
        try:
            return excluded_values_remedy(migration_state, job_manager)
        except Exception:  # noqa: BLE001 - the notice still names the values
            return ""

    def _next_run_names(inv: "Optional[SourceInventory]") -> "Optional[list[str]]":
        """The NEXT run's table names (``None`` when they cannot be resolved)."""
        if inv is None:
            return None
        try:
            scope = resolve_validation_tables(inv, migration_state.selection)
            names = [t.name for t in scope.tables]
            include = included_from_exclusions(names, validation_state.table_exclude)
            return [t.name for t in apply_table_filter(scope.tables, include)]
        except Exception:  # noqa: BLE001 - the hint falls back to every recorded table
            return None

    def _forced_checksum_scopes(
        inv: "Optional[SourceInventory]",
    ) -> "tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]":
        """Tables in the NEXT run's scope a CHECKSUM is forced for, per reason, each once:
        dead-lettered, then a REPLICA IDENTITY finding, then a source schema change while CDC
        ran (:func:`forced_checksum_partition`). Every such table, sorted, when the scope
        cannot be resolved; the scope is resolved only when one is recorded."""
        snapshot = _forced_checksum_snapshot(migration_state)
        if not any(snapshot):
            return (), (), ()
        scoped = _next_run_names(inv)
        names = sorted(set().union(*snapshot)) if scoped is None else scoped
        dlq, ri, g4 = forced_checksum_partition(names, snapshot)
        return tuple(dlq), tuple(ri), tuple(g4)

    def _cdc_history_hint() -> str:
        """The Options hint while the CDC dead-letter history can't be confirmed, unless the
        picked options already are a full CHECKSUM run (which is what clears it)."""
        if (
            validation_state.mode is ValidationMode.CHECKSUM
            and not validation_state.deep_only_on_count_mismatch
        ):
            return ""
        try:
            report = validation_state.result
            summary = summarize_validation(report) if report is not None else None
            (gate,) = _cdc_gates(
                migration_state, validation_state, session,
                summary=summary, check=False, kinds=("dlq",),
            )
        except Exception:  # noqa: BLE001 - an advisory hint never breaks the page
            return ""
        return history_options_hint(gate)

    def _open_reload(refresh: Callable[[], None]) -> None:
        """Data Migration with its Reload specific tables dialog for the tables that differ.
        Asked again at the click: the page can be older than what the offer depends on."""
        inv = _inventory()
        offer = None
        if inv is not None and not _running_job_alive(job_manager, validation_state):
            offer = _reload_tables_offer(
                session, validation_state, migration_state, job_manager, inv, conv_state
            )
        if offer is None or open_step is None:
            ui.notify(  # type: ignore[attr-defined]
                "These tables cannot be reloaded right now. Open Data Migration: its Full "
                "Load section says why.",
                type="warning",
            )
            refresh()
            return
        # A step that cannot be opened now says why itself; the dialog must not open later,
        # when the user goes there for another reason.
        if is_prerequisite_met(session.workflow, WorkflowStep.FULL_LOAD):  # type: ignore[attr-defined]
            migration_state.set_active_substep("full_load")
            migration_state.pending_reload_confirm = (offer.tables, offer.drop)
        open_step(WorkflowStep.FULL_LOAD)

    def _schedule_dlq_check(refresh: Callable[[], None]) -> None:
        try:
            (gate,) = _cdc_gates(
                migration_state, validation_state, session,
                summary=None, release="clean", kinds=("dlq",),
            )
        except Exception:  # noqa: BLE001 - never break the page for an advisory read
            return
        if gate.read_required:
            schedule_cdc_dlq_check(
                ui, session, migration_state, refresh, evidence_at=None
            )

    def _schedule_ri_probe(refresh: Callable[[], None]) -> None:
        # Re-keyed PostgreSQL tables: one throttled REPLICA IDENTITY re-read in the
        # background (no-op for MySQL, no re-key, or no source password).
        try:
            schedule_replica_identity_probe(
                ui, session, migration_state, refresh, evidence_at=None
            )
        except Exception:  # noqa: BLE001 - never break the page for an advisory read
            return

    def _schedule_g4_probe(refresh: Callable[[], None]) -> None:
        # Captured tables: one throttled source-schema re-read in the background (no-op
        # without the baseline handle, CDC evidence or the source password).
        try:
            schedule_catalog_drift_probe(
                ui, session, migration_state, refresh, evidence_at=None
            )
        except Exception:  # noqa: BLE001 - never break the page for an advisory read
            return

    def content(refresh: Callable[[], None]) -> None:
        status = get_status(session.workflow, WorkflowStep.VALIDATION)
        inventory = _inventory()

        # With CDC, the re-checks of the source below read the applied schema. A run draws
        # none of them, and its progress must stay visible.
        if (
            status is not StepStatus.IN_PROGRESS
            and cdc_evidence(migration_state)
            and render_conversion_wait(
                ui, refresh, conv_state, inventory, session_source_type(session)
            )
        ):
            return

        # Read once: the worker can store the report while this page is drawn. A job that is
        # still alive beside its report is updating the identity sequences.
        report = validation_state.result
        syncing = (
            status is StepStatus.IN_PROGRESS
            and report is not None
            and _running_job_alive(job_manager, validation_state)
        )
        with ui.column().classes("w-full gap-3"):
            # The verdict goes first, above the scope and the options of the next run, and is
            # drawn into this place when the report is rendered below.
            verdict_area = (
                ui.column().classes("w-full gap-3") if report is not None else None
            )
            ui.label(
                "The final pre-cut-over check: exact counts, checksums and per-table "
                "primary-key reconciliation confirm the target matches the source "
                "(as-of the export watermark). Results download as a report."
            ).classes("text-sm text-gray-500")

            # The step header + journey stepper already show the status badge, so
            # it is not repeated here (avoids a third copy of the same signal).
            # Prerequisites the RUN actually enforces, surfaced UPFRONT so the user
            # fixes them before clicking (not only as a post-click error): source
            # inventory, then a verified source connection, then a verified target
            # connection. Validation reads BOTH ends live, so -- exactly like the
            # source -- the target must have a current, verified connection; a
            # configured-but-unverified (or expired) target is called out the same
            # way the source is, since the run reconnects to it.
            conn_notices = _connection_prerequisite_notices(
                session, inventory_ready=inventory is not None
            )
            cdc_shown = cdc_shown_state(migration_state, job_manager)
            for tone, header, body in conn_notices:
                render_notice(ui, tone=tone, header=header, body=body)
            if not conn_notices and _migration_watermark() is None:
                # Expected/optional state (validation still runs live), so info —
                # not an alarming warning (severity calibration). CDC only never has a
                # watermark, so it is not sent back to Step 3 for one.
                _cdc_only = (
                    getattr(session, "migration_type", None) is MigrationType.CDC_ONLY
                )
                render_notice(
                    ui,
                    tone="info",
                    header=(
                        "Comparing against the live source"
                        if _cdc_only
                        else "No export watermark — comparing against the live source"
                    ),
                    body=(
                        "CDC only has no Full Load start point, so Validation compares "
                        "with the live source."
                        + (
                            ""  # the note about CDC right below says it
                            if cdc_shown is CdcShown.STREAMING
                            else " For the final check, stop source writes and let CDC "
                            "drain."
                        )
                        if _cdc_only
                        else "Run Step 3 (Data Migration) first to validate as-of the "
                        "exact consistency point instead."
                    ),
                )

            # What CDC is doing decides how to read a difference: when the stream is still
            # RUNNING, the target is a moving target, so a non-zero count/PK difference may be replication lag
            # rather than data loss. Validation is read-only and safe to run now
            # (and useful for watching convergence), but a CONFIRMATORY cut-over
            # check should run with the source quiesced so a clean MATCH truly means
            # zero loss. Info, not warning — running mid-CDC is expected and fine. A CDC that
            # does not run is the opposite case: the difference is real and grows.
            active = cdc_active_connector_names(migration_state)
            note = cdc_state_note(
                getattr(session, "migration_type", None), cdc_shown,
                ran_before=cdc_ran_before(migration_state),
            )
            if note is not None:
                tone, header, body = note
                render_notice(ui, tone=tone, header=header, body=body)

            # "Validating" context card: WHAT this run covers (source -> target,
            # which/how many tables, as-of point). Shown when the inventory is known
            # and a run is NOT in flight: during IN_PROGRESS the whole screen
            # re-renders on every ~poll, which would recreate the object chips and
            # make their hover tooltips flicker; the scope is also read-only then
            # (the filter is disabled) and the live progress panel already says
            # what's running. So the scope/filter is hidden while running and
            # returns once the run settles.
            if inventory is not None and status is not StepStatus.IN_PROGRESS:
                scope = resolve_validation_tables(
                    inventory, migration_state.selection
                )
                scope_view = build_validation_scope(
                    source_config=session.source_config,
                    target_config=session.target_config,
                    target_cluster_name=getattr(
                        session, "target_cluster_name", None
                    ),
                    scope=scope,
                    watermark=_migration_watermark(),
                    table_filter=included_from_exclusions(
                        [t.name for t in scope.tables],
                        validation_state.table_exclude,
                    ),
                )
                _render_scope_card(
                    ui,
                    scope_view,
                    scope_tables=[t.name for t in scope.tables],
                    validation_state=validation_state,
                    status=status,
                    refresh=refresh,
                )

            # Options (comparison mode, reconcile/orphan/fast-sweep) also carry
            # hover tooltips, so they are hidden during a run for the same reason as
            # the scope card -- they apply only to the NEXT run and are disabled
            # while one is in flight. Shown otherwise.
            if status is not StepStatus.IN_PROGRESS:
                _forced_scopes = _forced_checksum_scopes(inventory)
                _render_options(
                    ui,
                    validation_state,
                    status,
                    refresh=refresh,
                    cdc_checksum_tables=_forced_scopes[0],
                    cdc_history_hint=_cdc_history_hint(),
                    replica_identity_checksum_tables=_forced_scopes[1],
                    catalog_drift_checksum_tables=_forced_scopes[2],
                )
                # Keep the dead-letter ledger fresh before a run and for the cut-over gate:
                # one bounded background read, TTL-throttled, never on the render itself.
                _schedule_dlq_check(refresh)
                # ...and the re-keyed tables' REPLICA IDENTITY findings (same discipline).
                _schedule_ri_probe(refresh)
                # ...and the captured tables' source schema (same discipline).
                _schedule_g4_probe(refresh)

            error = validation_state.error
            if error and status is not StepStatus.IN_PROGRESS:
                render_notice(
                    ui,
                    tone="error",
                    header="Validation failed",
                    body=error,
                )

            # A per-table re-check that could not START (e.g. the target token
            # expired since the report was produced) reports separately from a full
            # run's failure -- the existing report is still perfectly valid, so this
            # must not read as "Validation failed".
            recheck_error = validation_state.recheck_error
            if recheck_error:
                render_notice(
                    ui,
                    tone="warning",
                    header="Could not re-check those tables",
                    body=recheck_error,
                )

            # A cancelled run leaves the step NOT_STARTED (no report); surface it
            # as a calm info notice (not an error) so the user knows it stopped.
            if (
                validation_state.cancel_requested
                and status is StepStatus.NOT_STARTED
                and validation_state.result is None
                and not error
            ):
                render_notice(
                    ui,
                    tone="info",
                    header="Validation cancelled",
                    body=(
                        "The run was stopped before completing, so no report was "
                        "produced. Adjust the scope/options if needed and Re-run to "
                        "validate again. Nothing on the target was changed: the "
                        "comparison only reads."
                    ),
                )

            _reconciled_late = False
            if status is StepStatus.IN_PROGRESS and not syncing:
                # Guard against a "stuck spinner": the step is IN_PROGRESS but no
                # live job is actually running it. This happens when the persisted
                # session snapshot restored IN_PROGRESS after a process restart /
                # page reload (the validation job id is not persisted, and the
                # JobManager is fresh), so polling would never finalize -- OR when
                # the run finished while the user was on ANOTHER step (the poll timer
                # is torn down on navigation, so nothing flipped the status to DONE).
                if _running_job_alive(job_manager, validation_state):
                    _render_in_progress(
                        ui, job_manager, session, validation_state, refresh
                    )
                elif validation_state.result is not None:
                    # The run actually FINISHED (a report is present) but the step
                    # was left/restored as IN_PROGRESS without a live job (the DONE
                    # flip's persist did not land, or a reconnect restored a stale
                    # status). Reconcile to DONE so the completed report shows --
                    # never a misleading "not started"/"interrupted" for a run that
                    # produced a result. Its identity sync, if it did not end, is unfinished.
                    validation_state.settle_identity_sync()
                    session.set_workflow(
                        with_status(
                            session.workflow,
                            WorkflowStep.VALIDATION,
                            StepStatus.DONE,
                        )
                    )
                    status = StepStatus.DONE
                    _reconciled_late = True
                else:
                    # No live job and no result. A job record that is still here ended
                    # while nothing polled (the poll timer dies on navigation): map it as
                    # the poll would, so a FAILED run keeps its real error. Only a missing
                    # record -- the app restarted -- is reported as interrupted; either
                    # way the step stops spinning forever.
                    ended = _ended_job_step_status(job_manager, validation_state)
                    if ended is StepStatus.FAILED:
                        validation_state.set_error(
                            job_manager.get_error(validation_state.job_id)
                            or "Validation failed."
                        )
                    if ended is None or ended is StepStatus.DONE:
                        # DONE with no report cannot be shown: treat it as not run.
                        ended = StepStatus.NOT_STARTED
                        validation_state.interrupted_by_restart = True
                    session.set_workflow(
                        with_status(
                            session.workflow,
                            WorkflowStep.VALIDATION,
                            ended,
                        )
                    )
                    status = ended
                    _reconciled_late = True
            if status is StepStatus.NOT_STARTED and validation_state.interrupted_by_restart:
                render_notice(
                    ui,
                    tone="warning",
                    header="Previous validation was interrupted",
                    body=(
                        "A validation run was in progress but is no longer "
                        "active (the app restarted or the page was reloaded). "
                        "No report was produced and nothing on the target was "
                        "changed: the comparison only reads. Click Re-run to "
                        "validate again."
                    ),
                )
            if _reconciled_late:
                # This in-content reconcile changed the PERSISTED workflow status after
                # the scope card and options above were drawn for the stale IN_PROGRESS
                # status (hidden). The shell redraws its own header and sidebar; this
                # one-shot refresh redraws THIS screen so they reappear. The next pass
                # reads DONE/NOT_STARTED (no reconcile, so no further timer) -- a single
                # extra render, never a loop; the notice above survives it via the flag.
                ui.timer(0.05, refresh, once=True)  # type: ignore[attr-defined]

            result = validation_state.result
            if result is not None and (syncing or status is not StepStatus.IN_PROGRESS):
                # On-demand AI diagnosis of mismatches is opt-in (AI Assist on).
                # Build the shared chat drawer + a streamer bound to the validation
                # grounding; when AI is off, no opener is passed and the renderer
                # omits the AI buttons (the deterministic report stands on its own).
                diagnose_provider = None
                if ai_is_usable(session):

                    def strategist_now():  # noqa: ANN202
                        # Resolved per SEND, not at result render: the app-wide panel
                        # keeps a diagnosis streamer while its scope stays open, so a
                        # strategist built here would keep answering -- and latching
                        # denials -- with the Bedrock model / region / AWS profile of THIS
                        # render after the operator switched to a verified one.
                        strategist = strategist_factory(
                            session.ai_assist, session.aws_profile
                        )
                        # Ground the mismatch chat on THIS migration's source engine; the
                        # factory builds the strategist before the source type is in
                        # scope.
                        try:
                            strategist.source_engine = _source_engine_word(session)
                        except AttributeError:
                            pass
                        return strategist

                    # Per-run / per-table mismatch diagnosis deep-links into the
                    # persistent app-wide AI panel; no-op when it is not wired (tests).
                    def diagnose_provider(  # noqa: E731 - small bound opener
                        *, title, subtitle, first_question, facts, scope,
                        scope_id, chip, table=None,
                    ):
                        if open_ai_scope is None:
                            return
                        open_ai_scope(
                            scope_id=scope_id,
                            title=title,
                            subtitle=subtitle,
                            chip=chip,
                            seed_question=first_question,
                            streamer=lambda messages, on_delta: (
                                strategist_now().stream_validation_chat(
                                    facts, messages, on_delta, scope=scope,
                                    # NAMES the subject for a per-table chat. Required,
                                    # not cosmetic: the tools below are run-wide and take
                                    # no table argument, so without this the per-table
                                    # button answered about EVERY mismatched table.
                                    table=table,
                                    # The shared read-only tools let the chat root-cause
                                    # a divergence against the real converted DDL / target
                                    # schema / live counts, not just the frozen facts.
                                    tools=ai_tools, execute=ai_tool_execute,
                                )
                            ),
                        )

                # Per-table re-check: which tables are being re-compared right now
                # (inline spinner on those rows) and the action that starts one. The
                # action is withheld while ANY comparison is in flight so the single
                # job slot is never double-claimed.
                rechecking = validation_state.recheck_tables
                busy = bool(rechecking) and _running_job_alive(
                    job_manager, validation_state
                )
                if rechecking and not busy:
                    # The re-check job settled (merged, failed, or was cancelled)
                    # while we were elsewhere; clear the marker so the rows stop
                    # showing a spinner.
                    validation_state.finish_recheck()
                    rechecking = ()

                def _start_recheck(tables: "Sequence[str]") -> None:
                    _recheck(tables)
                    refresh()

                # The trigger line's remedy follows the migration type, as How to recover
                # does: for CDC, stop CDC first and re-create the trigger at cut over, after
                # the final drain; CDC only switches the type first, or, with no Full Load
                # record (no table to reload on its own), follows How to recover.
                _mtype = getattr(session, "migration_type", None)
                _full_load_record = _has_full_load_record(migration_state, job_manager)
                _render_result(
                    ui, result,
                    verdict_area=verdict_area,
                    **_verdict_inputs(
                        session, validation_state, migration_state, job_manager, inventory
                    ),
                    checksum_trigger_lines={
                        table: checksum_trigger_reason(
                            found,
                            cdc_migration=_mtype in _CDC_MIGRATION_TYPES,
                            cdc_only=_mtype is MigrationType.CDC_ONLY,
                            full_load_record=_full_load_record,
                        )
                        for table, found in validation_state.checksum_triggers.items()
                    },
                    diagnose_provider=diagnose_provider,
                    restored=validation_state.restored,
                    completed_at=validation_state.completed_at,
                    recheck_provider=None if busy or syncing else _start_recheck,
                    rechecking_tables=rechecking,
                    rechecked_tables=validation_state.rechecked_tables,
                    rechecked_at=validation_state.rechecked_at,
                    # Whether the source's new writes reach the target: as the note says.
                    cdc=cdc_shown if note is not None else None,
                    postgres_source=_source_engine_word(session) == "PostgreSQL",
                    cdc_stack_streamed=_cdc_stack_streamed(migration_state),
                    cdc_state_unread=_cdc_state_unread(migration_state),
                    cdc_running=bool(active),
                    migration_type=_mtype,
                    full_load_record=_full_load_record,
                    reload_offer=(
                        None
                        if busy or syncing or open_step is None or inventory is None
                        else _reload_tables_offer(
                            session, validation_state, migration_state, job_manager,
                            inventory, conv_state,
                        )
                    ),
                    open_reload=lambda: _open_reload(refresh),
                    identity_sync=validation_state.identity_sync,
                    identity_sync_failed=validation_state.identity_sync_failed,
                    excluded_values_remedy=(
                        _excluded_values_remedy_safe()
                        if any(
                            item.excluded_nonnull_counts
                            and any(item.excluded_nonnull_counts.values())
                            for item in result.items
                        )
                        else ""
                    ),
                    legacy_context=(
                        _legacy_context_safe()
                        # Any omit-only entry: the adopted set labels a 0-count line
                        # too; the remedy is appended only to a non-zero one.
                        if any(item.legacy_nonnull_counts for item in result.items)
                        else ("", frozenset())
                    ),
                )
                if busy:
                    _install_recheck_poll_timer(
                        ui, job_manager, validation_state, refresh
                    )
                if syncing:
                    with verdict_area:  # type: ignore[union-attr]
                        _render_identity_sync_progress(
                            ui, job_manager, session, validation_state, refresh
                        )

    return content, runner


def _install_recheck_poll_timer(
    ui: object,
    job_manager: JobManager,
    validation_state: "ValidationState",
    refresh: Callable[[], None],
) -> None:
    """Poll an in-flight per-table re-check once, re-arming via the next render.

    Same one-shot discipline as :func:`_install_poll_timer` (each render installs
    exactly one timer, so timers never accumulate), but deliberately does NOT touch
    the workflow step status: a re-check runs on top of an already-``DONE`` step and
    must leave that verdict -- and the visible report -- in place. On a terminal
    state it clears the in-flight marker (surfacing a failure as the re-check's own
    error) and refreshes so the merged rows appear.
    """
    job_id = validation_state.job_id
    if job_id is None:
        return

    def poll() -> None:
        try:
            job = job_manager.get_status(job_id)
        except JobNotFoundError:
            validation_state.finish_recheck()
            refresh()
            return
        if job.status in ("PENDING", "RUNNING"):
            refresh()  # still running: re-render, which installs the next timer
            return
        if job.status == "FAILED":
            validation_state.set_recheck_error(
                job_manager.get_error(job_id)
                or "The re-check failed. Try again, or re-run the full validation."
            )
        validation_state.finish_recheck()
        refresh()

    ui.timer(_POLL_INTERVAL_SECONDS, poll, once=True)  # type: ignore[attr-defined]


def _migrated_tables(migration_state: object) -> "Optional[list[str]]":
    """The recorded migration selection (``None``/empty: every table, as before)."""
    selection = getattr(migration_state, "selection", None)
    tables = getattr(selection, "selected_tables", None)
    return list(tables) if tables else None


def _in_migration_scope(table_conversions, migration_state: object):
    """The conversions of the migrated tables only (see ``foreign_keys_in_scope``: a key is
    on its child); no recorded selection keeps every table."""
    return foreign_keys_in_scope(table_conversions, _migrated_tables(migration_state))


def _split_not_identity(failed: "Mapping[str, str]") -> "tuple[dict[str, str], list[str]]":
    """``(real failures, tables whose target key is no identity)``: the second is no failed
    RESTART -- there is no sequence to retry or advance -- and gets its own notice."""
    from dsql_migrator.core.target_introspector import split_not_identity

    return split_not_identity(failed)


def _render_not_identity_notice(ui: object, tables: "Sequence[str]") -> None:
    """The keys the conversion makes identities that the target holds as plain integers."""
    if not tables:
        return
    render_notice(
        ui,
        tone="error",
        header="No identity on the target — an INSERT that omits the key will fail",
        body=(
            f"{len(tables)} table(s) whose conversion makes the key an identity hold it as "
            f"a plain integer on the target ({', '.join(tables)}), so nothing generates "
            "it: after cut over an INSERT that leaves the key out fails. If the "
            "application supplies the ids itself, choose 'Keep source PK' for these "
            "tables in Schema Conversion (this clears the report); otherwise re-apply "
            "each table with Replace and reload it, so it gets the identity."
        ),
    )


def _cutover_identity_tables(
    session: object,
    eval_store: "Optional[EvaluationStore]",
    conversion_store: "Optional[Any]",
    session_id: str,
    *,
    migration_state: object = None,
) -> "list[str]":
    """The migrated tables whose applied conversion makes the key an identity, ``[]``
    without the schema inputs (no schema-conversion / evaluation state) or when no table
    uses the IDENTITY_WITH_CACHE strategy.

    Rebuilds the APPLIED conversions exactly as :func:`_cutover_pending_foreign_keys`
    does (deterministic re-conversion overlaid with the Schema-Conversion edits, where
    the per-table PK-strategy picker bakes the ``GENERATED ... AS IDENTITY`` clause), and
    keeps the tables whose applied DDL declares the auto-increment key as an identity --
    the same tables ``sync_identity_sequences`` reaches via ``is_identity`` in the
    catalog.

    Both identity syncs take these beside the tables a Validation compared: a table left
    out of the run (its chip off) still took CDC's explicit ids, and its sequence was
    never moved past them. Syncing it is safe without a comparison: a restart is
    ``max(MAX + 1, the source's counter)`` and never moves a sequence backwards. Only the
    selected tables: the foreign-key scope also keeps an unselected table whose keys point
    into the set, which was never loaded and has no sequence to move. Pure.
    """
    context = _identity_sync_context(
        session, eval_store, conversion_store, session_id, migration_state=migration_state
    )
    if context is None:
        return []
    from dsql_migrator.ui.schema_conversion_apply import identity_from_ddl

    tables, applied = context
    by_name = {table.name: table for table in tables}
    selected = set(_migrated_tables(migration_state) or by_name)
    return [
        name
        for name, conv in applied.items()
        if name in by_name
        and name in selected
        and identity_from_ddl(by_name[name], conv.target_ddl)
    ]


def _with_identity_tables(
    names: "Sequence[str]", identity_tables: "Optional[Callable[[], Sequence[str]]]"
) -> "list[str]":
    """``names``, then each of ``identity_tables()`` not among them. A failed read keeps
    ``names`` alone: the screen then names the identity tables the sync did not reach."""
    out = list(names)
    if identity_tables is None:
        return out
    try:
        extra = list(identity_tables())
    except Exception:  # noqa: BLE001 - the compared tables are still synced
        return out
    seen = set(out)
    return out + [name for name in extra if name not in seen]


def _identity_sync_context(
    session: object,
    eval_store: "Optional[EvaluationStore]",
    conversion_store: "Optional[Any]",
    session_id: str,
    *,
    migration_state: object = None,
) -> "Optional[tuple[list, dict]]":
    """``(inventory tables, applied conversions in migration scope)``, rebuilt exactly as
    :func:`_cutover_pending_foreign_keys` does, or ``None`` without the schema inputs."""
    if conversion_store is None or eval_store is None:
        return None
    conv_state = conversion_store.get(session_id)
    if conv_state is None:
        return None
    result = eval_store.get_or_create(session_id).result
    inventory = result.inventory if result is not None else None
    if inventory is None:
        return None
    # The session's engine, a RESTORED one too (no source_config): a MySQL fallback
    # converted a PostgreSQL inventory as MySQL for every cut-over FK / identity input.
    _conversion, applied = session_applied_conversions(session, inventory, conv_state)
    # Only the migrated tables (the FK count is scoped the same way).
    return list(inventory.tables), _in_migration_scope(applied, migration_state)


def _identity_sync_extras(
    session: object,
    eval_store: "Optional[EvaluationStore]",
    conversion_store: "Optional[Any]",
    session_id: str,
    table_names: "Sequence[str]",
    *,
    migration_state: object = None,
) -> "dict[str, object]":
    """The source counters and expected identities for a Validation / cut over sync
    (:func:`identity_sync_extras`). Reads the source; ``{}`` when it cannot be told."""
    try:
        context = _identity_sync_context(
            session, eval_store, conversion_store, session_id, migration_state=migration_state
        )
        if context is None:
            return {}
        from dsql_migrator.ui.data_migration._full_load_engine import identity_sync_extras

        tables, applied = context
        return identity_sync_extras(
            source_config=getattr(session, "source_config", None),
            source_password=getattr(session, "source_password", None),
            tables=tables,
            table_conversions=applied,
            table_names=table_names,
        )
    except Exception:  # noqa: BLE001 - the extras refine the sync; never block it
        return {}


def validation_run_guard_reason(
    job_manager: JobManager, validation_state: "ValidationState"
) -> Optional[str]:
    """Return a disable reason for the step's Re-run button, or ``None``.

    A per-table re-check and a full run share ONE job slot, so while a re-check is
    in flight the shell's "Re-run validation" must be disabled -- otherwise a
    full run would overwrite ``job_id``, orphaning the re-check job and (worse)
    clearing the very report the re-check is about to merge into. The re-check
    buttons are withheld symmetrically while any comparison runs, so the two can
    never collide in either direction.

    NiceGUI-agnostic (takes the manager + state), so the guard is unit-testable.
    """
    if validation_state.recheck_tables and _running_job_alive(
        job_manager, validation_state
    ):
        return (
            "A table re-check is running. Wait for it to finish, then re-run the "
            "full validation."
        )
    return None


def _running_job_alive(
    job_manager: JobManager, validation_state: "ValidationState"
) -> bool:
    """Return whether a live (PENDING/RUNNING) validation job actually exists.

    The step status alone can read IN_PROGRESS without a backing job after a
    restart/reload (the validation job id is not persisted). This confirms there
    is a real in-flight job before the UI shows the running spinner, so an
    orphaned status is reconciled instead of spinning forever.
    """
    job_id = validation_state.job_id
    if job_id is None:
        return False
    try:
        job = job_manager.get_status(job_id)
    except JobNotFoundError:
        return False
    return job.status in ("PENDING", "RUNNING")


def _ended_job_step_status(
    job_manager: JobManager, validation_state: "ValidationState"
) -> Optional[StepStatus]:
    """The step status of the session's validation job if its record still exists and it
    ended (FAILED / CANCELLED / DONE), else ``None`` (no job id, or the record is gone --
    the app restarted). Mirrors the poll timer's terminal mapping."""
    job_id = validation_state.job_id
    if job_id is None:
        return None
    try:
        job = job_manager.get_status(job_id)
    except JobNotFoundError:
        return None
    return job_status_to_step_status(job.status)


def _render_in_progress(
    ui: object,
    job_manager: JobManager,
    session: object,
    validation_state: "ValidationState",
    refresh: Callable[[], None],
) -> None:
    """Render the running state: progress text + a Cancel action (AWS-styled).

    The Cancel button is a Cloudscape "normal/secondary" destructive-intent action
    (outlined, negative color) placed beside the spinner. It requests a
    cooperative stop via the JobManager and the run ends CANCELLED with no partial
    report. Once requested, the button switches to a disabled "Stopping…" state so
    the click is acknowledged immediately.

    The stop is only as prompt as the validator's polling points: before each table,
    and every few thousand merged rows inside a PK reconciliation. A ``COUNT(*)`` or
    checksum already executing on a large table has NO interruption point, so it
    runs to completion first (minutes), as does every table being compared
    concurrently. The stopping copy therefore states what is being waited on rather
    than implying an immediate halt -- a bare "Stopping…" beside the unchanged
    "safe to leave running" panel read as a cancel that had been ignored.
    """
    # Elements are built ONCE and then updated IN PLACE by the poll, instead of the
    # whole panel being re-rendered every _POLL_INTERVAL_SECONDS. A q-tooltip is a
    # CHILD of its anchor, so rebuilding the button destroyed the element the pointer
    # was over -- Quasar closed the tooltip and it only came back on a fresh hover. At
    # a 0.5s tick the Cancel tooltip flickered and could not be read at all. Only
    # three things actually change while a run is in flight (the progress label, the
    # progress bar, and the cancel/stopping state), so those are the only things the
    # poll touches. Mirrors ui/connect.py's update_next_state().
    def _is_stopping() -> bool:
        return bool(
            validation_state.cancel_requested
            or (
                validation_state.job_id is not None
                and job_manager.is_cancel_requested(validation_state.job_id)
            )
        )

    def _cancel() -> None:
        job_id = validation_state.job_id
        if job_id is not None:
            # In the CLICK handler, never in _is_stopping()/_sync(): those run on every
            # poll tick and would re-log the same request every half-second. Validation is
            # read-only, so this records an abandoned VERDICT, not a data change -- which
            # matters because the cut-over gate reads the last verdict.
            log_activity(
                ActivityCategory.VALIDATION,
                "cancel requested",
                status=ActivityStatus.INFO,
                detail=(
                    "operator cancelled the comparison -- tables not yet started are "
                    "skipped and no verdict is produced for them; the comparison is "
                    "read only, so nothing on the target changed"
                ),
            )
            job_manager.request_cancel(job_id)
        validation_state.cancel_requested = True
        _sync()  # reflect it immediately, without rebuilding the panel

    _STOPPING_TIP = (
        "Cancel already requested — tables not yet started are skipped, and a long "
        "reconciliation stops within a few thousand rows. A COUNT(*) or checksum "
        "already running on a large table has no interruption point, so it finishes "
        "first (this can take minutes). Nothing is being written either way: the "
        "comparison is read-only."
    )
    _RUNNING_TIP = (
        "Stop the comparison. Tables not yet started are skipped; the ones already "
        "running finish first. The comparison only reads, so nothing is left half-changed."
    )
    _STOPPING_NOTICE = (
        "Cancelling — finishing the comparisons already running",
        "Tables not yet started are skipped. A COUNT(*) or checksum already running "
        "on a large table cannot be interrupted mid-query, so it completes first — "
        "minutes on a large table, and every table running concurrently does the "
        "same. No partial report is produced, and nothing is modified: the comparison "
        "only reads both engines.",
    )
    _RUNNING_NOTICE = (
        "Comparison in progress — safe to leave running",
        "Exact COUNT(*)/checksum + per-table PK reconciliation on both engines — "
        "minutes for a large database. Runs in the background. The comparison only reads. "
        "After it, the identity sequences on Aurora DSQL are updated so that new ids do not "
        "collide with the migrated rows; nothing else on the target is changed.",
    )

    with ui.column().classes("w-full gap-2"):  # type: ignore[attr-defined]
        with ui.row().classes("items-center gap-3 no-wrap"):  # type: ignore[attr-defined]
            ui.spinner(size="sm")  # type: ignore[attr-defined]
            status_label = ui.label().classes("text-sm text-gray-700")  # type: ignore[attr-defined]
            # AWS/Cloudscape: cancelling a read-only run is a *normal* (secondary)
            # action, not a destructive (red) one -- red is reserved for
            # irreversible deletes. Use a calm outlined grey button.
            #
            # NB: do NOT use Quasar's button ``loading`` prop here. On an outlined
            # (transparent) button the loading spinner sits over the visible
            # border and reads as a "spinning border" artifact. The in-progress
            # cue is the disabled state + the "Stopping…" label instead; the
            # surrounding spinner above already shows the run is active.
            # The button keeps its own name while stopping (like Full Load's "Stop
            # Full Load"): the label beside it already says "Stopping… waiting for
            # …", so repeating "Stopping…" on the button said it twice and dropped
            # the only mention of WHICH action was requested.
            cancel_button = ui.button(  # type: ignore[attr-defined]
                "Cancel validation",
                icon="stop_circle",
                on_click=_cancel,
            ).props("outline color=grey-8 no-caps")
            # ONE tooltip element whose TEXT is swapped, so the anchor survives the
            # poll and the tooltip stays open while hovered.
            #
            # Build it as a CHILD element -- NOT via ``cancel_button.tooltip(...)``.
            # NiceGUI's Element.tooltip() constructs the Tooltip and then returns
            # ``self`` (the button) for chaining, so binding its result and calling
            # set_text() on it rewrote the BUTTON'S OWN LABEL: the whole tooltip
            # sentence rendered as the button caption, blowing the row out to the full
            # panel width. Entering the tooltip's context and creating ui.tooltip()
            # inside gives a handle on the tooltip element itself.
            with cancel_button:
                cancel_tip = ui.tooltip("")  # type: ignore[attr-defined]
        # Determinate progress bar once the worker reports its first table, so the
        # user sees how far along a long multi-table run is (not just a spinner).
        # Created up front and shown/hidden, since creating it later would mean
        # rebuilding this region.
        progress_bar = ui.linear_progress(  # type: ignore[attr-defined]
            value=0.0, show_value=False
        ).props("rounded color=primary").classes("w-full")
        # What this run is doing + the reassurances (background-safe, read-only,
        # cancellable) -- wrapped in an info notice so it reads as the calm "here is
        # what's happening" panel rather than loose gray text that gets skipped.
        #
        # Once a cancel is requested the panel must stop saying "in progress -- safe
        # to leave running": that is the pre-cancel reassurance, and leaving it up
        # made the requested stop look ignored. Explain the wind-down instead.
        # Built with placeholder text; _sync() fills it and swaps it on cancel. Using
        # the shared render_notice keeps the tone/border/icon from design.py.
        notice_header, notice_body = render_notice(
            ui, tone="info", header=_RUNNING_NOTICE[0], body=_RUNNING_NOTICE[1]
        )

    def _sync() -> None:
        """Push the current job state onto the existing elements (no re-render)."""
        if getattr(status_label, "is_deleted", False):
            return  # the page was rebuilt under us (e.g. the run finished)
        stopping = _is_stopping()
        progress = validation_state.progress
        status_label.set_text(
            "Stopping… waiting for the in-flight table comparisons to finish."
            if stopping
            else _in_progress_label(progress)
        )
        cancel_button.set_enabled(not stopping)
        cancel_tip.set_text(_STOPPING_TIP if stopping else _RUNNING_TIP)
        # The bar tracks tables COMPLETING, so during a wind-down it would keep
        # advancing and contradict "Cancelling" -- hide it instead.
        show_bar = progress is not None and not stopping
        progress_bar.set_visibility(show_bar)
        if show_bar:
            _table, index, total = progress
            progress_bar.set_value(min(1.0, max(0.0, (index / total) if total else 0.0)))
        header, body = _STOPPING_NOTICE if stopping else _RUNNING_NOTICE
        notice_header.set_text(header)
        notice_body.set_text(body)

    _sync()
    _install_poll_timer(
        ui, job_manager, session, validation_state, refresh, on_tick=_sync
    )


def _render_identity_sync_progress(
    ui: object,
    job_manager: JobManager,
    session: object,
    validation_state: "ValidationState",
    refresh: Callable[[], None],
) -> None:
    """Under the verdict of a finished comparison: how far the identity sequences are, with a
    way to stop. Updated in place by the poll, as :func:`_render_in_progress`."""

    def _stop() -> None:
        job_id = validation_state.job_id
        if job_id is not None:
            log_activity(
                ActivityCategory.VALIDATION,
                "identity sequence update: stop requested",
                status=ActivityStatus.WARNING,
                detail=(
                    "the report is kept; sequences not reached yet stay as they are -- run "
                    "Validation again, or Sync identity sequences on Cut over"
                ),
            )
            job_manager.request_cancel(job_id)
        _sync()

    with ui.column().classes("w-full gap-2"):  # type: ignore[attr-defined]
        with ui.row().classes("items-center gap-3 no-wrap"):  # type: ignore[attr-defined]
            ui.spinner(size="sm")  # type: ignore[attr-defined]
            status_label = ui.label().classes("text-sm text-gray-700")  # type: ignore[attr-defined]
            stop_button = ui.button(  # type: ignore[attr-defined]
                "Stop updating", icon="stop_circle", on_click=_stop
            ).props("outline color=grey-8 no-caps")
        progress_bar = ui.linear_progress(  # type: ignore[attr-defined]
            value=0.0, show_value=False
        ).props("rounded color=primary").classes("w-full")
        inline_hint(
            ui,
            "The comparison is finished and its report is below. New rows get their ids from "
            "these sequences, so they must be past the migrated rows before you cut over. "
            "Runs in the background.",
            tone="neutral",
        )

    def _sync() -> None:
        if getattr(status_label, "is_deleted", False):
            return
        job_id = validation_state.job_id
        stopping = job_id is not None and job_manager.is_cancel_requested(job_id)
        progress = validation_state.identity_sync_progress
        status_label.set_text(
            "Stopping after the current tables" if stopping else _identity_sync_label(progress)
        )
        stop_button.set_enabled(not stopping)
        progress_bar.set_visibility(progress is not None and not stopping)
        if progress is not None:
            progress_bar.set_value(progress[0] / progress[1] if progress[1] else 0.0)

    _sync()
    _install_poll_timer(
        ui, job_manager, session, validation_state, refresh, on_tick=_sync, reported=True
    )


def _in_progress_label(progress: Optional[tuple[str, int, int]]) -> str:
    """Build the running-state label: how many of the tables are compared.

    Before the worker reports its first table (or after a restart-orphaned run),
    ``progress`` is ``None`` and we fall back to the generic comparing message. Several
    tables are compared at the same time, so none is named.
    """
    if not progress:
        return "Comparing source and target…"
    _table, compared, total = progress
    return f"{compared:,} of {total:,} table{'' if total == 1 else 's'} compared"


def _render_scope_card(
    ui: object,
    scope: "ValidationScope",
    *,
    scope_tables: "list[str]",
    validation_state: "ValidationState",
    status: StepStatus,
    refresh: Callable[[], None],
) -> None:
    """Render the "Validating" context card: WHAT this run covers, with a filter.

    A Cloudscape "Container" whose body identifies source -> target, the table
    scope (count + subset/filtered note + a short chip sample), the as-of
    consistency point, and an object filter picker so the user can validate only
    specific tables within the migration scope. Migration type is intentionally not
    shown: it does not affect the source-vs-target comparison and would only
    misreport the last-chosen type. ``scope_tables`` is the full migration scope
    (the filter's option list); the filter narrows it.
    """
    # Table scope summary line (count + whether it is filtered / a migration subset).
    if scope.is_filtered:
        tables_value = f"{scope.table_count} of {scope.scope_count}"
        tables_note = "filtered below"
    elif scope.is_subset:
        tables_value = f"{scope.table_count} of {scope.total_in_inventory}"
        tables_note = "selected in Data Migration"
    else:
        tables_value = f"All {scope.table_count}"
        tables_note = ""

    with _section(ui, icon="checklist", title="Validating"):  # type: ignore[misc]
        # Key-value pairs grid (Cloudscape "Container" key-value pairs): each label
        # is a header bound to the value directly below it; the generous inter-pair
        # gap (gap-y-5) separates one pair from the next, so a header is read with
        # ITS value, not the one above/below.
        with ui.element("div").classes(  # type: ignore[attr-defined]
            "grid grid-cols-1 sm:grid-cols-2 gap-x-8 gap-y-5 w-full"
        ):
            _kv(ui, "As-of (consistency point)", scope.as_of)
            _kv(ui, scope.source_label, scope.source_detail, mono=True)
            _kv(ui, scope.target_label, scope.target_detail, mono=True)

        # Tables: just the COUNT summary here (no chip sample). The full, clickable
        # object list lives only in "Objects to validate" below -- duplicating the
        # names here (truncated to "+N more") was confusing and the truncated ones
        # could not be clicked. One place to see/select objects, no overlap.
        with ui.column().classes(  # type: ignore[attr-defined]
            "gap-1 min-w-0 pl-2 border-l-2 border-gray-200 w-full"
        ):
            _kv_label(ui, "Tables")
            with ui.row().classes("items-baseline gap-2 no-wrap"):  # type: ignore[attr-defined]
                ui.label(tables_value).classes(  # type: ignore[attr-defined]
                    "text-sm text-gray-900 leading-snug"
                )
                if tables_note:
                    ui.label(f"· {tables_note}").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-500"
                    )

        # Divider, then the interactive object filter — the single place objects are
        # listed and selected (every object as a clickable chip, none truncated).
        ui.separator().classes("my-1")  # type: ignore[attr-defined]
        _render_object_filter(ui, scope_tables, validation_state, status, refresh)


# Up to this many tables, each has its chip on the page; more go into a closed list.
_CHIPS_IN_SIGHT = 20


def _render_object_filter(
    ui: object,
    scope_tables: "list[str]",
    validation_state: "ValidationState",
    status: StepStatus,
    refresh: Callable[[], None],
) -> None:
    """Render the object filter as clickable object chips.

    Every in-scope object starts INCLUDED (chip ON, blue with a check);
    clicking a chip toggles it OFF (excluded, quiet gray) or back ON, so the
    on-screen ON/OFF state always matches exactly what will be validated -- no
    confusing "everything is validated but every chip looks off" inversion, and
    re-including an object is just another click. Exclusions are stored in
    ``validation_state.table_exclude`` (empty == validate all). Chips are grouped
    by schema; disabled while a run is in flight. Uses ``ui.button``
    (not a label) so the click reliably toggles in both directions.
    """
    disabled = status is StepStatus.IN_PROGRESS
    in_scope = set(scope_tables)
    # Keep exclusions consistent with the current scope (drop names no longer in
    # scope, e.g. after the migration selection changed).
    excluded = validation_state.table_exclude & in_scope
    included_count = len(in_scope) - len(excluded)
    groups = group_objects_by_schema(scope_tables)

    def _toggle(name: str) -> Callable[[], None]:
        def _handler() -> None:
            if disabled:
                return
            current = validation_state.table_exclude & in_scope
            if name in current:
                current.discard(name)  # re-include
            else:
                current.add(name)  # exclude
            validation_state.table_exclude = current
            refresh()

        return _handler

    def _set_excluded(value: set[str]) -> Callable[[], None]:
        def _handler() -> None:
            if disabled:
                return
            validation_state.table_exclude = value
            refresh()

        return _handler

    def _chips(chip_groups: "list[tuple[str, list[str]]]") -> None:
        # One row per schema. A chip is ON (included) unless excluded; clicking
        # toggles it. Schema heading shown only for a multi-schema scope.
        multi_schema = len(groups) > 1
        for schema, names in chip_groups:
            with ui.column().classes("gap-1 w-full"):  # type: ignore[attr-defined]
                if multi_schema:
                    ui.label(schema).classes(  # type: ignore[attr-defined]
                        "text-[11px] font-mono text-gray-700"
                    )
                with ui.row().classes("items-center gap-1.5 flex-wrap"):  # type: ignore[attr-defined]
                    for name in names:
                        _schema, obj = _split_schema(name)
                        is_on = name not in excluded
                        # One color for every schema (amber or red would read as a
                        # state): blue with a check when included, grey with a plus
                        # when excluded, so the icon tells the state without color.
                        chip_props = "dense no-caps size=sm outline " + (
                            "color=primary icon=check" if is_on else "color=grey-7 icon=add"
                        )
                        chip = ui.button(  # type: ignore[attr-defined]
                            obj, on_click=_toggle(name)
                        ).props(chip_props).classes("font-mono normal-case")
                        chip.tooltip(  # type: ignore[attr-defined]
                            f"{name} — {'included' if is_on else 'excluded'} "
                            "(click to toggle)"
                        )
                        if disabled:
                            chip.set_enabled(False)  # type: ignore[attr-defined]

    with ui.column().classes("gap-2 w-full"):  # type: ignore[attr-defined]
        # Header row: label + Include all / Exclude all shortcuts + live count.
        with ui.row().classes("items-center gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
            _kv_label(ui, "Objects to validate")
            ui.space()  # type: ignore[attr-defined]
            # Same props as the identical shortcuts on the other object pickers
            # (Schema Conversion's and Data Migration's "Select all"/"Unselect all"):
            # the affirmative action is primary + done_all, the clearing one grey-7 +
            # remove_done. These carried only "flat dense no-caps size=sm", so beside
            # those screens they lost both the color and the icon and read as a
            # different app.
            ui.button(  # type: ignore[attr-defined]
                "Include all", on_click=_set_excluded(set())
            ).props(
                "flat dense no-caps size=sm color=primary icon=done_all"
            ).set_enabled(not disabled and bool(excluded))
            ui.button(  # type: ignore[attr-defined]
                "Exclude all", on_click=_set_excluded(set(in_scope))
            ).props(
                "flat dense no-caps size=sm color=grey-7 icon=remove_done"
            ).set_enabled(not disabled and included_count > 0)

        # Few tables: every chip is here. Many would push the rest of the page away: they go
        # into a list that stays closed until it is opened, and only the tables taken out
        # stay in sight.
        if len(scope_tables) <= _CHIPS_IN_SIGHT:
            _chips(groups)
        else:
            out = [name for name in scope_tables if name in excluded]
            if out:
                ui.label("Left out of the validation").classes(  # type: ignore[attr-defined]
                    "text-xs text-gray-600"
                )
                _chips(group_objects_by_schema(out[:_CHIPS_IN_SIGHT]))
                if len(out) > _CHIPS_IN_SIGHT:
                    inline_hint(
                        ui,
                        f"and {len(out) - _CHIPS_IN_SIGHT:,} more, in the list below",
                        tone="neutral",
                    )
            built = False

            def _build() -> None:
                nonlocal built
                if not built:
                    built = True
                    with expansion:  # type: ignore[attr-defined]
                        _chips(groups)

            def _on_open(event: object) -> None:
                # Kept in the state: taking a table out draws the page again.
                validation_state.table_list_open = bool(getattr(event, "value", False))
                if validation_state.table_list_open:
                    _build()

            expansion = ui.expansion(  # type: ignore[attr-defined]
                f"Show the {len(scope_tables):,} tables",
                value=validation_state.table_list_open,
                on_value_change=_on_open,
            ).classes("w-full")
            if validation_state.table_list_open:
                _build()

        # Hint: spell out exactly what will be validated + the all-by-default rule.
        total = len(scope_tables)
        if not excluded:
            hint = f"All {total} object(s) will be validated. Click an object to exclude it."
        elif disabled:
            hint = (
                f"{included_count} of {total} object(s) selected — applies to the "
                "next run."
            )
        else:
            hint = (
                f"Validating {included_count} of {total} object(s) "
                f"({len(excluded)} excluded). Click an excluded object to re-include; "
                "Re-run to apply."
            )
        inline_hint(ui, hint, tone="neutral")


def _kv_label(ui: object, label: str) -> None:
    """Render a Cloudscape key-value-pair LABEL: a clear, anchoring header.

    Semibold and gray-700 (not a faint gray-500) so the label reads as the HEADER
    that owns the value below it -- the header↔value bond is what makes the pair
    scannable. Uppercase + tracking keeps it compact and distinct from the value.
    """
    ui.label(label).classes(  # type: ignore[attr-defined]
        "text-[11px] font-bold uppercase tracking-wider text-gray-700"
    )


def _kv(ui: object, label: str, value: str, *, mono: bool = False) -> None:
    """Render one Cloudscape key-value pair: a header label tightly bound to its value.

    The label sits directly on its value (no gap) behind a thin accent rule, so a
    header and its value read as ONE unit; the grid's larger inter-pair gap then
    separates pairs from each other. This makes "which header owns which value"
    unambiguous -- the relationship the layout is built around.
    """
    value_classes = "text-sm text-gray-900 break-all leading-snug"
    if mono:
        value_classes += " font-mono text-[13px]"
    # Left accent rule visually ties the stacked label+value into one pair.
    with ui.column().classes(  # type: ignore[attr-defined]
        "gap-0 min-w-0 pl-2 border-l-2 border-gray-200"
    ):
        _kv_label(ui, label)
        ui.label(value).classes(value_classes)  # type: ignore[attr-defined]


# Comparison-mode tiles: (mode, icon, title, description). The order is the tile
# order; descriptions say what each mode actually compares.
_MODE_TILES: tuple[tuple[ValidationMode, str, str, str], ...] = (
    (
        ValidationMode.ROW_COUNT,
        "tag",
        "Row count",
        "Compare COUNT(*) per table. Fastest; confirms the row totals match.",
    ),
    (
        ValidationMode.CHECKSUM,
        "fingerprint",
        "Row count + checksum",
        "Also compares an order-independent per-row checksum, so a match means "
        "the data itself is equal — not just the totals.",
    ),
)


def _mode_title(mode: str) -> str:
    """The name of a report's comparison mode, as its tile says it."""
    return {tile.value: title for tile, _icon, title, _desc in _MODE_TILES}[mode.upper()]


def _render_mode_tiles(
    ui: object,
    validation_state: ValidationState,
    *,
    disabled: bool,
    refresh: Optional[Callable[[], None]] = None,
) -> None:
    """Render the comparison mode as AWS Cloudscape selectable radio tiles.

    Each mode is a bordered card (radio + icon + title + description); the selected
    tile gets the primary border + tint, mirroring the Data Migration migration-type
    selector so the two choices look and feel identical across the journey. Disabled
    (muted, non-interactive) while a run is in flight.
    """
    selected = validation_state.mode

    def _select(mode: ValidationMode) -> Callable[[], None]:
        def _handler() -> None:
            if disabled or mode is validation_state.mode:
                return
            validation_state.mode = mode
            if refresh is not None:
                refresh()  # re-render so the chosen tile highlights

        return _handler

    with ui.column().classes("gap-1 w-full"):  # type: ignore[attr-defined]
        _kv_label(ui, "Comparison mode")
        with ui.row().classes("w-full gap-3 items-stretch no-wrap").props(  # type: ignore[attr-defined]
            radio_group_props("Comparison mode")
        ):
            for mode, icon, title, desc in _MODE_TILES:
                is_selected = mode is selected
                border = "border-blue-500" if is_selected else "border-gray-300"
                bg = "bg-blue-50" if is_selected else "bg-white"
                interactivity = (
                    "opacity-60 cursor-not-allowed"
                    if disabled
                    else "cursor-pointer hover:border-blue-400"
                )
                tile = ui.card().classes(  # type: ignore[attr-defined]
                    f"flex-1 p-3 rounded-lg border {border} {bg} {interactivity} "
                    "transition-colors gap-1"
                )
                radio_card(
                    tile,
                    group="Comparison mode",
                    checked=is_selected,
                    on_pick=_select(mode),
                    locked=disabled,
                )
                with tile:
                    with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                        ui.icon(  # type: ignore[attr-defined]
                            "radio_button_checked"
                            if is_selected
                            else "radio_button_unchecked",
                            color="primary" if is_selected else "grey-6",
                        ).classes("text-lg")
                        ui.icon(  # type: ignore[attr-defined]
                            icon, color="primary" if is_selected else "grey-7"
                        ).classes("text-lg")
                        ui.label(title).classes("text-sm font-semibold")  # type: ignore[attr-defined]
                    ui.label(desc).classes("text-xs text-gray-600")  # type: ignore[attr-defined]


def _render_options(
    ui: object,
    validation_state: ValidationState,
    status: StepStatus,
    *,
    refresh: Optional[Callable[[], None]] = None,
    cdc_checksum_tables: "Sequence[str]" = (),
    cdc_history_hint: str = "",
    replica_identity_checksum_tables: "Sequence[str]" = (),
    catalog_drift_checksum_tables: "Sequence[str]" = (),
) -> None:
    """Render the validation mode select, reconcile, and orphan-check switches.

    ``cdc_checksum_tables`` (the next run's tables CDC dead-lettered a change for) adds a
    hint that those tables are compared by CHECKSUM whatever mode is picked.
    ``cdc_history_hint`` (non-empty while the CDC dead-letter history can't be confirmed
    and the picked options are not a full CHECKSUM run) says Cut over will need one.
    ``replica_identity_checksum_tables`` (the next run's re-keyed tables whose REPLICA
    IDENTITY dropped below FULL) adds the same disclosure for them, and
    ``catalog_drift_checksum_tables`` (tables whose source schema changed while CDC ran)
    for those.
    """
    disabled = status is StepStatus.IN_PROGRESS
    # Comparison mode as AWS Cloudscape "tiles" (selectable radio cards), matching
    # the Data Migration migration-type selector so the journey stays consistent.
    _render_mode_tiles(ui, validation_state, disabled=disabled, refresh=refresh)
    if cdc_checksum_tables:
        # Disclosed BEFORE the run: the extra pass costs time, and the operator should not
        # be surprised by a CHECKSUM on a row-count run.
        inline_hint(
            ui,
            f"CDC dead-lettered changes for {len(cdc_checksum_tables)} table(s) "
            f"({_bounded_names(list(cdc_checksum_tables))}): whatever mode you pick, this "
            "run also compares them by CHECKSUM, because a row count cannot reveal a "
            "missed UPDATE.",
            tone="info",
        )
    if cdc_history_hint:
        inline_hint(ui, cdc_history_hint, tone="info")
    _ri_hint = replica_identity_options_hint(list(replica_identity_checksum_tables))
    if _ri_hint:
        inline_hint(ui, _ri_hint, tone="info")
    _g4_hint = catalog_drift_options_hint(list(catalog_drift_checksum_tables))
    if _g4_hint:
        inline_hint(ui, _g4_hint, tone="info")
    with ui.row().classes("items-center gap-4 flex-wrap"):  # type: ignore[attr-defined]
        ui.switch(  # type: ignore[attr-defined]
            "Reconcile every record (find missing / extra rows)",
            value=validation_state.reconcile,
            on_change=lambda e: setattr(
                validation_state, "reconcile", bool(e.value)
            ),
        ).tooltip(  # type: ignore[attr-defined]
            "Streams and compares every primary key on both sides to find the "
            "exact rows missing on the target (lost / not-yet-replicated) or extra "
            "on the target (a delete CDC has not applied). Only for a key of one "
            "integer column, or one MySQL binary column changed to uuid; other tables fall "
            "back to count/checksum."
        )
        ui.switch(  # type: ignore[attr-defined]
            "Check for orphan records",
            value=validation_state.check_orphans,
            on_change=lambda e: setattr(
                validation_state, "check_orphans", bool(e.value)
            ),
        )
        ui.switch(  # type: ignore[attr-defined]
            "Fast sweep (deep-check only tables whose counts differ)",
            value=validation_state.deep_only_on_count_mismatch,
            on_change=lambda e: setattr(
                validation_state, "deep_only_on_count_mismatch", bool(e.value)
            ),
        ).tooltip(  # type: ignore[attr-defined]
            "Speeds up a large run: compares row counts for every table but runs "
            "the expensive checksum / full primary-key reconciliation only for "
            "tables whose counts disagree. A count-matched table is reported as "
            "verified by row count (deep checks not run) — never a false match."
        )
    # While a run is IN FLIGHT the toggles are greyed out; say why they're inert
    # (they'll apply to the next run). When a report is already on screen no caption
    # is shown: the options block is plainly a pre-run config area and Re-run sits
    # top-right, so a "changing options applies on the next run" line was just noise.
    if disabled:
        ui.label(  # type: ignore[attr-defined]
            "Options apply to the next run."
        ).classes("text-xs text-gray-400")


def _install_poll_timer(
    ui: object,
    job_manager: JobManager,
    session: object,
    validation_state: ValidationState,
    refresh: Callable[[], None],
    on_tick: Optional[Callable[[], None]] = None,
    reported: bool = False,
) -> None:
    """Poll the running validation job once and re-arm via the next render.

    ``reported``: the page already shows the report of this run. A job of one that does not
    re-renders once the report is there: the job goes on with the identity sequences. A job
    that ends beside its report leaves the step DONE however it ended -- the comparison is
    finished, and the state says that the sequences are not.

    ``on_tick`` (when given) updates the live panel IN PLACE while the job is still
    running, and this function re-arms its own timer -- so the region, and any tooltip
    hovered inside it, is never destroyed mid-run. Without it the poll falls back to
    ``refresh()`` (a full re-render) as before. A terminal status always re-renders,
    since the whole screen changes to the result view.

    Uses a ONE-SHOT timer (``once=True``): each IN_PROGRESS render installs a
    single timer that fires once. While the job is still running the timer calls
    ``refresh()``, which re-renders the in-progress state and installs the next
    one-shot timer -- so polling stays alive without accumulating timers (a
    repeating timer would re-install another repeating timer on every refresh and
    multiply). When the job reaches a terminal state the status is updated, the
    next render shows the result/cancelled state and installs no new timer.
    """
    job_id = validation_state.job_id
    if job_id is None:
        return

    def poll() -> None:
        try:
            job = job_manager.get_status(job_id)
        except JobNotFoundError:
            # A one-shot chain has NO next tick of its own: a bare return here killed the
            # poll for good, leaving the screen at IN_PROGRESS with a live spinner and a
            # Cancel button that could never resolve -- for the rest of the session, since
            # only a restart triggers the reconcile in ``session_persistence``. Reconcile
            # here instead, exactly as a restart would: a report means it finished, no
            # report means the record is gone and the run must be re-run. Either way this
            # is a TERMINAL exit, so installing no new timer is correct.
            _mapped = (
                StepStatus.DONE
                if validation_state.result is not None
                else StepStatus.FAILED
            )
            validation_state.settle_identity_sync()
            if _mapped is StepStatus.FAILED:
                validation_state.set_error(
                    "The validation job record was lost (the app restarted, or the job "
                    "was reaped). Re-run validation."
                )
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(
                    session.workflow,  # type: ignore[attr-defined]
                    WorkflowStep.VALIDATION,
                    _mapped,
                )
            )
            refresh()
            return
        mapped = job_status_to_step_status(job.status)
        if mapped is None:
            # STILL RUNNING. Update the existing elements in place and re-arm, rather
            # than calling refresh(): a full re-render recreates the Cancel button, and
            # a q-tooltip is a child of its anchor, so the tooltip the user is hovering
            # is destroyed on every tick (0.5s -> unreadable flicker). Falls back to
            # refresh() when no in-place updater was supplied.
            if on_tick is None or (
                not reported and validation_state.result is not None
            ):
                refresh()
                return
            on_tick()
            ui.timer(_POLL_INTERVAL_SECONDS, poll, once=True)  # type: ignore[attr-defined]
            return
        validation_state.settle_identity_sync()
        if validation_state.result is not None:
            mapped = StepStatus.DONE
        if mapped is StepStatus.FAILED:
            validation_state.set_error(
                job_manager.get_error(job_id) or "Validation failed."
            )
        session.set_workflow(  # type: ignore[attr-defined]
            with_status(
                session.workflow,  # type: ignore[attr-defined]
                WorkflowStep.VALIDATION,
                mapped,
            )
        )
        refresh()

    ui.timer(_POLL_INTERVAL_SECONDS, poll, once=True)  # type: ignore[attr-defined]


def _render_result(
    ui: object,
    report: ValidationReport,
    *,
    diagnose_provider=None,
    restored: bool = False,
    completed_at: "Optional[datetime]" = None,
    recheck_provider=None,
    rechecking_tables: "Sequence[str]" = (),
    rechecked_tables: "Sequence[str]" = (),
    rechecked_at: "Optional[datetime]" = None,
    cdc: Optional[CdcShown] = None,
    identity_sync: "Optional[dict[str, int]]" = None,
    identity_sync_failed: "Optional[dict[str, str]]" = None,
    excluded_values_remedy: str = "",
    legacy_context: "tuple[str, frozenset]" = ("", frozenset()),
    cdc_gate: "Optional[object]" = None,
    scope_missing: "Sequence[str]" = (),
    scope_extra: "Sequence[str]" = (),
    replica_identity_gate: "Optional[object]" = None,
    catalog_drift_gate: "Optional[object]" = None,
    postgres_source: bool = False,
    cdc_stack_streamed: bool = False,
    cdc_state_unread: bool = False,
    cdc_running: bool = False,
    migration_type: "Optional[object]" = None,
    full_load_record: bool = True,
    checksum_trigger_lines: "Optional[Mapping[str, str]]" = None,
    stale: StaleTables = StaleTables(),
    identity_open: str = "",
    reload_offer: "Optional[ReloadTables]" = None,
    open_reload: "Optional[Callable[[], None]]" = None,
    verdict_area: "Optional[object]" = None,
) -> None:
    """Render the cut-over readiness report: verdict, checks, then the details.

    ``verdict_area``: the element at the top of the page that the verdict is drawn in
    (``None``: here, above the details).

    ``checksum_trigger_lines`` (``{table: line}``, :func:`~dsql_migrator.ui.
    trigger_notices.checksum_trigger_reason`) names the Aurora DSQL triggers on a table
    whose CHECKSUM differs, in its failing-table block.

    ``cdc_stack_streamed`` / ``cdc_state_unread`` (G25, :func:`_cdc_stack_streamed`,
    :func:`_cdc_state_unread`) and ``migration_type`` pick the recovery runbook: on a CDC
    type, one that deletes and deploys the CDC infrastructure again before the Full Load
    re-run (:func:`_render_recovery_section`); ``full_load_record``
    (:func:`_has_full_load_record`) its CDC only extra-row remedy; ``cdc_running``
    (:func:`cdc_active_connector_names`) puts "let CDC catch up" before any of it.

    ``scope_missing`` / ``scope_extra`` (:func:`validation_scope_gap`, after a table-set
    change): tables the migration now includes that this report has no row for (the
    verdict is held, and Cut over waits -- a Full load only addition, G12, or a Full load +
    CDC one, G17), and rows for tables no longer selected (Full load only; a CDC type's
    report simply covers the tables still selected, G16).

    ``stale`` (:func:`validation_stale_tables`): the tables whose Aurora DSQL copy changed
    after this report compared them. The green verdict is held, and the reloaded and the
    replaced ones get a re-check button.

    ``diagnose_provider`` (when given -- AI Assist on) opens the AI chat drawer
    for a mismatch; it is threaded to the verdict (run-level "Diagnose with AI"),
    to the failing-tables section (per-table "Explain with AI") and to the cut-over
    readiness checks (an "Explain with AI" on every check that is not green).
    ``restored`` shows a "restored from a saved session" note (the result was
    re-hydrated on reconnect, not run now), with its ``completed_at`` time, so a
    stale verdict prompts a re-validate. The go-path "how to cut over" runbook
    lives on the dedicated Cut over step, not in this result.

    ``recheck_provider`` (when given) starts a per-table re-check for the table
    names it is called with; it is withheld while any comparison is in flight, and
    the failing-tables section then shows the tables in ``rechecking_tables`` as
    busy instead. ``rechecked_tables``/``rechecked_at`` describe which rows in this
    report are NEWER than the rest of the run, so the mixed as-of is stated
    plainly rather than left for the reader to infer.

    ``cdc_gate`` (a :class:`~dsql_migrator.ui.cdc_dlq_gate.CdcDlqGate`, Validation's
    per-table view) keeps a matching report from reading "Ready for cut-over" while a
    table CDC dead-lettered a change for lacks a CHECKSUM match after its last one, and
    offers the re-check of exactly those tables.

    ``replica_identity_gate`` (a
    :class:`~dsql_migrator.ui.cdc_replica_identity_gate.ReplicaIdentityGate`, Validation's
    view) does the same for re-keyed PostgreSQL tables whose REPLICA IDENTITY was below FULL
    while CDC ran: never "Ready" while one is still below FULL, and a re-check offer for the
    restored ones that lack a CHECKSUM match after the fix. ``None`` renders as before.

    ``catalog_drift_gate`` (a :class:`~dsql_migrator.ui.cdc_catalog_drift_gate.
    CatalogDriftGate`, Validation's view) does the same for tables whose source schema
    changed while CDC ran: never "Ready" while one still differs from the Step 1 inventory
    (the match itself can be false then), and a re-check offer for the resolved ones that
    lack a CHECKSUM match after that.
    """
    summary = summarize_validation(report)
    drift = format_drift(report, postgres_source=postgres_source)
    place: Any = verdict_area if verdict_area is not None else contextlib.nullcontext()
    with place:
        _render_verdict_area(
            ui, report, summary, drift,
            restored=restored,
            completed_at=completed_at,
            recheck_provider=recheck_provider,
            rechecking_tables=rechecking_tables,
            rechecked_tables=rechecked_tables,
            rechecked_at=rechecked_at,
            identity_sync=identity_sync,
            identity_sync_failed=identity_sync_failed,
            cdc_gate=cdc_gate,
            scope_missing=scope_missing,
            scope_extra=scope_extra,
            replica_identity_gate=replica_identity_gate,
            catalog_drift_gate=catalog_drift_gate,
            stale=stale,
            identity_open=identity_open,
        )
    # On a no-go, the recovery path is its own prominent section right under the
    # verdict (how to fix it + ordered steps + the AI diagnosis action). The go
    # path's "how to actually cut over" runbook lives on the dedicated Cut over
    # step (step 5), reached via the Next button — it is not duplicated here.
    # Section order follows the reader's questions: the verdict (above) answers "can I
    # cut over?"; on a no-go the recovery path answers "what do I do now?" right under
    # it (the two are a pair); THEN the evidence answers "why?" -- the failing tables,
    # the full per-table comparison, orphans, and source drift. "Cut-over readiness" is
    # a checklist SUMMARISED from that evidence, so it now sits AFTER it (just before
    # Export), not above it: leading with a summary of numbers the reader has not seen
    # yet -- and which the top verdict already condenses -- made the recovery advice
    # arrive before its own justification.
    if not summary.ready_for_cutover:
        _render_recovery_section(
            ui, summary, drift, diagnose_provider=diagnose_provider,
            excluded_values_remedy=excluded_values_remedy,
            cdc_stack_streamed=cdc_stack_streamed,
            cdc_state_unread=cdc_state_unread,
            cdc_running=cdc_running,
            cdc=cdc,
            migration_type=migration_type,
            full_load_record=full_load_record,
            reload_offer=reload_offer,
            open_reload=open_reload,
        )
    _render_failing_tables(
        ui, report, summary, drift,
        diagnose_provider=diagnose_provider,
        recheck_provider=recheck_provider,
        rechecking_tables=rechecking_tables,
        checksum_trigger_lines=checksum_trigger_lines,
    )
    with _section(ui, icon="table_view", title="Per-table results"):
        _render_tables(
            ui, report,
            recheck_provider=recheck_provider,
            rechecking_tables=rechecking_tables,
        )
    _render_orphans(ui, report)
    # "Drift since snapshot" was jargon: "drift" is a replication term and "snapshot"
    # is the tool's internal name for the watermark. The section answers "did the
    # source keep changing while/after we compared?", so it is titled that way.
    with _section(ui, icon="schedule", title="Source changes since the comparison"):
        _render_drift(ui, drift, cdc=cdc)
    # The readiness checklist is a roll-up of everything above (row-count parity,
    # orphans, drift), so it reads as a final tally right before Export rather than a
    # preamble before the evidence exists on screen.
    with _section(ui, icon="fact_check", title="Cut-over readiness"):
        _render_readiness_checks(
            ui, summary, drift, diagnose_provider=diagnose_provider,
            excluded_values_remedy=excluded_values_remedy,
            legacy_context=legacy_context,
            identity_open=identity_open,
            stale=bool(stale) and not scope_missing,
        )
    with _section(ui, icon="download", title="Export report"):
        _render_downloads(ui, report)


def _render_verdict_area(
    ui: object,
    report: ValidationReport,
    summary: ValidationSummary,
    drift: DriftDisplay,
    *,
    restored: bool,
    completed_at: "Optional[datetime]",
    recheck_provider,
    rechecking_tables: "Sequence[str]",
    rechecked_tables: "Sequence[str]",
    rechecked_at: "Optional[datetime]",
    identity_sync: "Optional[dict[str, int]]",
    identity_sync_failed: "Optional[dict[str, str]]",
    cdc_gate: "Optional[object]",
    scope_missing: "Sequence[str]",
    scope_extra: "Sequence[str]",
    replica_identity_gate: "Optional[object]",
    catalog_drift_gate: "Optional[object]",
    stale: StaleTables,
    identity_open: str,
) -> None:
    """The verdict of ``report`` and what qualifies it: how old it is, which tables it does
    not cover, the re-checks that release it, and the identity sequences of the run."""
    # Restored-from-snapshot banner FIRST, so the user knows this verdict is as-of
    # a past run (the source may have changed since) before reading it.
    if restored:
        when = (
            completed_at.strftime("%Y-%m-%d %H:%M UTC")
            if completed_at is not None
            else "a previous session"
        )
        render_notice(
            ui,
            tone="info",
            header="Restored from your last session",
            body=(
                f"This is the validation result from {when}, reloaded after a "
                "reconnect — it was not just re-run. If the source has changed "
                "since then, click Re-run validation for a current verdict."
            ),
        )
    if scope_missing:
        stale = StaleTables()  # the re-run that hold asks for compares every table again
    _hold_shown = _render_verdict(
        ui, summary, drift, cdc_gate=cdc_gate, scope_missing=scope_missing,
        replica_identity_gate=replica_identity_gate,
        catalog_drift_gate=catalog_drift_gate, stale=stale, restored=restored,
        identity_open=identity_open,
    )
    if stale and not summary.ready_for_cutover:
        _tone, _header, _stale_body = stale_tables_hold(stale, where="here")
        render_notice(ui, tone=_tone, header=_header, body=_stale_body)
    _comparable = [*stale.recreated, *stale.reloaded]
    if _comparable:
        with ui.row().classes("w-full justify-end items-center gap-2"):  # type: ignore[attr-defined]
            if recheck_provider is not None:
                ui.button(  # type: ignore[attr-defined]
                    f"Re-check {len(_comparable)} table(s)",
                    icon="fact_check",
                    on_click=lambda: recheck_provider(_comparable),
                ).props("no-caps color=primary")
            elif rechecking_tables:
                ui.spinner(size="sm")  # type: ignore[attr-defined]
                ui.label("Re-checking…").classes(  # type: ignore[attr-defined]
                    "text-xs text-gray-600"
                )
    if scope_missing and not summary.ready_for_cutover:
        _listed, _one = _scope_missing_names(scope_missing)
        render_notice(
            ui,
            tone="warning",
            header="This result does not cover the current table set",
            body=(
                f"{_listed} {'is' if _one else 'are'} part of this migration's table set "
                f"but {'has' if _one else 'have'} no row in this result — selected after "
                f"this validation ran, or left out of it. Re-run validation to include "
                f"{'it' if _one else 'them'}; Cut over stays held until the result covers "
                "every migrated table."
            ),
        )
    if scope_extra:
        _one_x = len(scope_extra) == 1
        inline_hint(
            ui,
            f"This result also compares {bounded_table_names(list(scope_extra))}, no longer "
            "selected for this migration (left as is on Aurora DSQL). Re-run validation to "
            f"drop {'it' if _one_x else 'them'} from the verdict.",
            tone="neutral",
        )
    # The way forward for the hold notice above: re-check exactly the dead-lettered tables
    # that still lack a CHECKSUM match after their last dead letter (the re-check upgrades
    # them to CHECKSUM). Drawn only WITH that notice, which explains it -- on a red or
    # explained-gap verdict the per-row Re-check already upgrades those tables. Withheld
    # while a comparison runs (no provider), like every re-check.
    # Every gate's re-checkable tables, as one action (a table can be in several); a
    # re-keyed table still below FULL, or a table whose source schema still differs, is
    # never offered -- no CHECKSUM can release it yet.
    _recheckable = tuple(
        sorted(
            set(tuple(getattr(cdc_gate, "recheckable", ()) or ()) if cdc_gate else ())
            | set(
                tuple(getattr(replica_identity_gate, "recheckable", ()) or ())
                if replica_identity_gate
                else ()
            )
            | set(
                tuple(getattr(catalog_drift_gate, "recheckable", ()) or ())
                if catalog_drift_gate
                else ()
            )
        )
    )
    if _hold_shown and _recheckable and recheck_provider is not None:
        with ui.row().classes("w-full justify-end"):  # type: ignore[attr-defined]
            ui.button(  # type: ignore[attr-defined]
                f"Re-check {len(_recheckable)} table(s) with CHECKSUM",
                icon="fact_check",
                on_click=lambda: recheck_provider(list(_recheckable)),
            ).props("no-caps color=primary")
    # A dead-lettered table whose comparison could not FINISH is held by the cut-over gate
    # (its values are unproven) and every re-check is forced back to CHECKSUM -- which, for
    # a table whose error persists (the error says why), fails the same way every time.
    # Name the exit instead of leaving a loop: leave the table out, then acknowledge it on
    # Cut over. The re-check stays offered (a transient error can clear on retry). A failed
    # orphan check is not this case (G140): its comparison finished, so its CHECKSUM verdict
    # stands, and Orphan records says what to fix.
    if cdc_gate is not None:
        _by_name = {item.table: item for item in report.items}
        _unfinished = [
            i.table
            for i in getattr(cdc_gate, "issues", ()) or ()
            if i.reason == REASON_NOT_MATCHED
            and getattr(_by_name.get(i.table), "error", None) is not None
        ]
        if _unfinished:
            render_notice(
                ui,
                tone="warning",
                header=(
                    f"Validation could not finish comparing {len(_unfinished)} table(s) "
                    "with dead-lettered CDC changes"
                ),
                body=(
                    f"{bounded_table_names(_unfinished)}: cut over needs each to match in "
                    "a CHECKSUM comparison, because CDC dead-lettered changes for them. If "
                    "re-checking keeps failing (each table's error says why), turn its chip "
                    "off under Objects to validate and re-run Validation. Cut over then "
                    "lets you continue without its CHECKSUM proof, and that decision is "
                    "recorded in the activity log."
                ),
            )
    # Mixed as-of honesty: when part of this report came from a later per-table
    # re-check, say which tables and when, right under the verdict -- the verdict
    # above is computed over BOTH vintages, so the reader must know that before
    # acting on it. Info tone: a re-check is a normal, expected action.
    _render_recheck_note(ui, rechecked_tables, rechecked_at)
    # Identity-sequence re-sync: when this run advanced one or more GENERATED-identity
    # keys past the current target MAX(pk), say so. This is the fix for the CDC gap --
    # Full Load's own sync can't see rows CDC inserted afterwards -- so surfacing it
    # here (right under the verdict, before cut-over) makes the repair visible instead
    # of silent. Only shown when something was actually advanced.
    if identity_sync:
        detail = _bounded_outcomes(
            f"{name} → {value}" for name, value in sorted(identity_sync.items())
        )
        render_notice(
            ui,
            tone="info",
            header="Identity sequences advanced for cut-over",
            body=(
                f"The identity sequences of {len(identity_sync)} table(s) were "
                "advanced past the current target rows, so the application's first "
                "insert after cut-over will not collide with a migrated id (Full Load "
                "and CDC insert explicit ids, which do not move a GENERATED BY DEFAULT "
                f"sequence). New RESTART WITH: {detail}."
            ),
        )
    # A FAILED automatic advance is a post-cut-over duplicate-key risk and must NOT be
    # left only in the activity log: surface it on the results panel as an error so the
    # verdict is not read as "ready" while a sequence still lags the migrated rows
    # (FIX 7). The reasons are value-free (Property 7).
    # The tables a stop left out did not fail: the notice about the stop is theirs.
    _real_failed, _not_identity = _split_not_identity(
        {
            name: reason
            for name, reason in (identity_sync_failed or {}).items()
            if reason != IDENTITY_SYNC_STOPPED_REASON
        }
    )
    if identity_open == IDENTITY_SYNC_UNFINISHED:
        render_notice(
            ui,
            tone="warning",
            header="The update of the identity sequences did not finish",
            body=(
                "It was stopped, or the app restarted while it ran, so some sequences may "
                "still be behind the migrated rows: the application's first insert after "
                f"cut over could then hit a duplicate key. {_IDENTITY_SYNC_AGAIN}"
            ),
        )
    _render_not_identity_notice(ui, _not_identity)
    if _real_failed:
        _failed_detail = _bounded_outcomes(
            f"{name} ({reason})" for name, reason in sorted(_real_failed.items())
        )
        render_notice(
            ui,
            tone="error",
            header="Identity sequence sync failed — do not cut over yet",
            body=(
                f"{len(_real_failed)} identity sequence(s) could NOT be "
                "advanced past the migrated rows, so the application's first insert "
                "after cut-over may hit a duplicate key. Re-run validation (the sync "
                "is idempotent), or advance the sequence(s) manually with ALTER TABLE "
                "… ALTER COLUMN … RESTART WITH before cutting over. Affected: "
                f"{_failed_detail}."
            ),
        )


def _bounded_outcomes(lines: "Iterable[str]", limit: int = 10) -> str:
    """The first ``limit`` per-table outcomes; the activity log has them all."""
    listed = list(lines)
    more = len(listed) - limit
    return "; ".join(listed[:limit]) + (
        f" (and {more:,} more, in the activity log)" if more > 0 else ""
    )


class _Section:
    """Context manager: a titled section card, identical to every other page.

    The app-wide section container is a plain ``ui.card().classes("w-full")`` with
    a :func:`section_header` at the top and the body content directly inside (see
    e.g. Evaluation's "Migration readiness" card). Validation used to draw its own
    bordered header-band variant, which read as a different page; this now produces
    the exact same DOM/spacing as the other steps so Validation is visually unified.
    """

    def __init__(self, ui: object, *, icon: str, title: str) -> None:
        self._ui = ui
        self._icon = icon
        self._title = title
        self._card = None

    def __enter__(self):
        ui = self._ui
        self._card = ui.card().classes("w-full")  # type: ignore[attr-defined]
        self._card.__enter__()
        # Same header as every other page: shared section_header at the top of a
        # default card; the caller's content lands directly in the card with the
        # card's standard padding/gap.
        section_header(ui, icon=self._icon, title=self._title)
        return self

    def __exit__(self, *exc: object) -> None:
        self._card.__exit__(*exc)  # type: ignore[attr-defined]


def _section(ui: object, *, icon: str, title: str) -> _Section:
    """Open a titled section container (see :class:`_Section`)."""
    return _Section(ui, icon=icon, title=title)


class Verdict(NamedTuple):
    """What a report says, for the box on the page and for the state of the step."""

    label: str
    notices: "tuple[tuple[str, str, str], ...]"  # (tone, header, body) of each box
    cdc_hold: bool = False  # every table matches, and a CDC gate holds some of them

    @property
    def tone(self) -> str:
        """The tone of the step's state: that of the worst box."""
        boxes = {tone for tone, _header, _body in self.notices}
        return next(
            (
                state
                for box, state in (("error", "bad"), ("warning", "warning"), ("info", "neutral"))
                if box in boxes
            ),
            "ok",
        )


def _render_verdict(ui: object, summary: ValidationSummary, drift: DriftDisplay, **holds) -> bool:
    """Draw the box(es) of :func:`report_verdict`, which takes the same arguments.

    Returns whether a CDC gate holds the report (the caller draws that notice's "Re-check N
    table(s) with CHECKSUM" action only beside it)."""
    verdict = report_verdict(summary, drift, **holds)
    for tone, header, body in verdict.notices:
        render_notice(ui, tone=tone, header=header, body=body)
    return verdict.cdc_hold


def row_counts_only_header(summary: ValidationSummary, *, restored: bool) -> str:
    """What a matching run that did not compare every value still needs, on Validation and on
    Cut over. The same run again, with Fast sweep on, would compare no more than this one."""
    return (
        ("Row counts matched in the last session" if restored else "Row counts match")
        + " - run Row count + checksum "
        + ("with Fast sweep off " if summary.count_only_tables else "")
        + "before you cut over"
    )


# What a match reads as while the identity sequences are not done: (label of the step, header,
# tone, sentence after the body).
_IDENTITY_OPEN_VERDICT = {
    IDENTITY_SYNC_RUNNING: (
        "Updating identity sequences",
        "Tables match — cut over waits until the identity sequences are updated",
        "info",
        "The identity sequences on Aurora DSQL are being updated now; cut over opens after "
        "that.",
    ),
    IDENTITY_SYNC_DEFERRED: (
        "Tables match, identity sequences not updated",
        "Tables match — the identity sequences are not updated yet",
        "info",
        "They were left alone because a table was behind the source, or could not be "
        "compared, when Validation ran. " + _IDENTITY_SYNC_AGAIN,
    ),
    IDENTITY_SYNC_FAILED: (
        "Tables match, identity sequences not updated",
        "Tables match — update the identity sequences before you cut over",
        "warning",
        "Some identity sequences could not be updated. " + _IDENTITY_SYNC_AGAIN,
    ),
    IDENTITY_SYNC_UNFINISHED: (
        "Tables match, identity sequences not updated",
        "Tables match — update the identity sequences before you cut over",
        "warning",
        "",
    ),
}


def report_verdict(
    summary: ValidationSummary, drift: DriftDisplay,
    *, cdc_gate: "Optional[object]" = None, scope_missing: "Sequence[str]" = (),
    replica_identity_gate: "Optional[object]" = None,
    catalog_drift_gate: "Optional[object]" = None,
    stale: StaleTables = StaleTables(),
    restored: bool = False,
    identity_open: str = "",
) -> Verdict:
    """The overall go/no-go cut-over verdict. Pure.

    ``restored``: the report was made before the app restarted, so a match is shown as what
    was found then, never in green as the state of now.

    The verdict body also surfaces the two qualifiers that the strict
    ``ready_for_cutover`` flag does not capture on its own: record-level
    reconciliation being off (so "ready" is count/checksum-only), and the source
    having advanced since the snapshot (fine under live CDC, but a re-verify
    signal otherwise). The recovery guidance on a no-go is a separate section
    (:func:`_render_recovery_section`), not part of the verdict.

    ``cdc_gate`` (Validation's per-table view of the CDC dead-letter gate): while it holds
    tables, a matching report reads "Tables match — cut over waits ..." instead of the
    green "Ready for cut-over"; once every dead-lettered table is resolved, the green body
    says so. ``None`` (or an inert gate) renders exactly as before.

    ``scope_missing`` (:func:`validation_scope_gap`, after a table-set change: Full load
    only, G12; a Full load + CDC addition, G17): a matching report that has no row for a
    table the migration now includes is not "Ready" -- Cut over holds on it.

    ``replica_identity_gate`` (Validation's view of the REPLICA IDENTITY gate for re-keyed
    PostgreSQL tables) holds the same way: an error while a table is still below FULL, a
    warning while a restored one lacks a CHECKSUM match after the fix. Both holds render
    when both apply (the dead-letter one first).

    ``catalog_drift_gate`` (Validation's view of the source-schema gate) holds the same way,
    rendered after the other two: an error while a table's source schema still differs from
    the Step 1 inventory, a warning while a resolved one lacks a CHECKSUM match after that.

    ``stale`` (:func:`validation_stale_tables`) comes before every other reading of a
    matching report: the match describes rows the target may no longer hold.

    ``identity_open`` (``ValidationState.identity_sync_open``) comes last: a match is not
    "Ready" while the identity sequences are being updated, or were not.
    """
    if summary.ready_for_cutover:
        if stale and not scope_missing:
            return Verdict("Result out of date", (stale_tables_hold(stale, where="here"),))
        _is_checksum = str(summary.mode).upper().endswith("CHECKSUM")
        # Reconciliation was REQUESTED but no table was eligible (all composite/non-integer
        # PK). In ROW_COUNT mode the record sets are UNVERIFIED -- a same-count-but-
        # different-rows divergence is undetected -- so this must NOT read as a clean green
        # "Ready" pass that releases cut over. CHECKSUM mode is safe (it value-compared
        # every row, catching missing/extra), so it stays green with an honest caveat.
        if summary.reconcile_inapplicable_for_all and not _is_checksum:
            return _one_box(
                "Not everything was compared",
                tone="warning",
                header="Row counts match, but records are unverified",
                body=(
                    f"All {summary.total_tables} table(s) have matching row counts as-of "
                    f"{summary.as_of}, but record-level reconciliation could not run for "
                    "any table (none has a single-column integer primary key). A row-count "
                    "match does NOT prove the record sets match -- a same-count-but-"
                    "different-rows divergence would go undetected. Re-run in Row count + "
                    "checksum mode (it value-compares every row) or verify the records "
                    "another way before cutting over. Reconcile inapplicable for all "
                    f"{len(summary.reconcile_inapplicable_tables)} table(s): "
                    f"{', '.join(summary.reconcile_inapplicable_tables)}."
                ),
            )
        if scope_missing:
            _listed, _one = _scope_missing_names(scope_missing)
            return _one_box(
                "Not every table was compared",
                tone="warning",
                # Cause-neutral: the body names both causes (selected since, or a chip).
                header="Tables match — cut over waits until the result covers every migrated "
                "table",
                body=(
                    f"The {summary.total_tables} table(s) this result compared match as-of "
                    f"{summary.as_of}. {_listed} {'is' if _one else 'are'} part of this "
                    f"migration's table set but {'has' if _one else 'have'} no row in this "
                    "result — selected after this validation ran, or left out of it. "
                    f"Re-run validation (or turn {'its' if _one else 'their'} chip off under "
                    f"Objects to validate to leave {'it' if _one else 'them'} out); Cut over "
                    "stays held until then."
                ),
            )
        _hold = verdict_hold(cdc_gate, total=summary.total_tables, as_of=summary.as_of)
        _ri_hold = replica_identity_verdict_hold(
            replica_identity_gate,  # type: ignore[arg-type]
            total=summary.total_tables,
            as_of=summary.as_of,
        )
        _g4_hold = catalog_drift_verdict_hold(
            catalog_drift_gate,  # type: ignore[arg-type]
            total=summary.total_tables,
            as_of=summary.as_of,
        )
        if _hold is not None or _ri_hold is not None or _g4_hold is not None:
            # CDC dead-lettered changes for these tables and none has a CHECKSUM match that
            # started after its last dead letter (counted by row only, compared too early,
            # or a compare time lost in a restore -- the body names which), or the
            # dead-letter history can't be confirmed: the report is not "Ready" while the
            # cut-over gate holds on either. Likewise while a re-keyed table's REPLICA
            # IDENTITY is (or was, unproven since) below FULL.
            # ...and while a table's source schema changed under CDC (or did, unproven since).
            return Verdict(
                "Tables match, cut over waits",
                tuple(
                    box
                    for box in (
                        ("warning", *_hold) if _hold is not None else None, _ri_hold, _g4_hold
                    )
                    if box is not None
                ),
                cdc_hold=True,
            )
        if summary.row_counts_only:
            body = (
                f"The row counts of all {summary.total_tables} table(s) match as-of "
                f"{summary.as_of}."
            )
            header = row_counts_only_header(summary, restored=restored)
            label = header.partition(" - ")[0]
        else:
            body = (
                f"All {summary.total_tables} table(s) match and no issues were found. "
                f"Source and target are consistent as-of {summary.as_of}."
            )
            label, header = "Match", "Ready for cut-over"
            if restored:
                label = header = "Matched in the last session"
        caveats: list[str] = []
        if summary.reconcile_inapplicable_for_all:
            # CHECKSUM mode reached here: the checksum value-compared every row (so
            # missing/extra rows change the sum and are caught), but PK-set reconciliation
            # itself could not run. Say so plainly rather than claiming it was "off".
            caveats.append(
                "record-level PK reconciliation could not run (no single integer "
                "primary key), but the checksum value-compared every row"
            )
        elif not summary.reconcile_performed and _is_checksum:
            caveats.append(
                "record-level reconciliation was off, so this is a "
                "count/checksum match only"
            )
        if not _is_checksum:
            # Equal counts and keys do not show an UPDATE that never arrived.
            caveats.append(
                ("only row counts and single-integer primary keys were"
                 if summary.reconcile_performed else "only row counts were")
                + " compared, not the other values"
            )
        elif summary.count_only_tables:
            caveats.append(
                f"Fast sweep compared only the row counts of "
                f"{len(summary.count_only_tables)} table(s)"
            )
        if drift.available and drift.determinable and drift.drifted:
            caveats.append(
                "the source has advanced since the snapshot — expected under live "
                "CDC, but re-verify before cut-over if CDC is not running"
            )
        if summary.excluded_values_warned:
            caveats.append(
                f"{len(summary.excluded_values_warned)} table(s) hold values in an "
                "excluded column (rows that were on Aurora DSQL before CDC started)"
            )
        if summary.proof_not_determined:
            caveats.append(
                "that the excluded columns are NULL was not determined for "
                f"{len(summary.proof_not_determined)} table(s)"
            )
        if caveats:
            body += " Note: " + "; ".join(caveats) + "."
        body += verdict_resolved_suffix(cdc_gate)  # type: ignore[arg-type]
        if identity_open:
            _open_label, _open_header, _open_tone, _open_body = _IDENTITY_OPEN_VERDICT[
                identity_open
            ]
            # Row counts alone ask for another run anyway; that one updates them again.
            if summary.row_counts_only:
                _open_header = header
            return _one_box(
                _open_label, tone=_open_tone, header=_open_header,
                body=f"{body} {_open_body}".rstrip(),
            )
        return _one_box(
            label, tone="info" if restored else "success", header=header, body=body
        )

    # When EVERY non-matching table is short by exactly the rows the migration already
    # reported dropping, "N of M did not pass — review the failing checks" sends the
    # reviewer hunting for a defect that was already found, reported and (in the Full Load
    # step) explicitly accepted. Say what is actually outstanding instead. Still not a
    # "Ready" verdict: rows really are absent from the target, so this stays a hold that
    # asks for a decision rather than an investigation.
    explained_tables = summary.quarantine_explained_tables
    orphan_note = (
        f" {summary.orphan_count} foreign key(s) also have orphan rows (child rows with no "
        "parent row)."
        if summary.orphan_count
        else ""
    )
    if explained_tables and summary.unexplained_mismatched_tables == 0:
        rows = summary.quarantine_explained_rows
        noun = "table" if len(explained_tables) == 1 else "tables"
        row_noun = "row" if rows == 1 else "rows"
        return _one_box(
            "Missing rows explained",
            tone="warning",
            # NOT "blocked": the tool classifies this exact state as "acceptable" --
            # cut-over can proceed once the gap is acknowledged (cutover_release_state).
            # "blocked" is a red-tier, full-stop word reserved for unexplained/errored
            # mismatches, so using it here contradicted the tool's own gate and read as
            # more severe than the actual "Not ready" red verdict. The header now names
            # the DECISION, and matches the Cut over step's "The missing rows are
            # explained" wording so the two screens read as the same situation. It claims
            # the ROWS only: the values of the table's other rows are not proven.
            header="The missing rows are explained — accept the gap or fix the source and reload",
            body=(
                f"The rows missing from {len(explained_tables)} {noun} "
                f"({', '.join(explained_tables)}) are exactly the {rows} {row_noun} the "
                "migration could not store — already reported, not new data loss. Every "
                f"other table matched. {explained_gap_unproven(explained_tables)} "
                "Two paths: reduce the offending source value(s) below the "
                "limit first and then reload those tables to reach a full match — "
                "reloading alone will not help, since DSQL still cannot store the "
                "original values — or accept the gap deliberately and cut over knowing "
                f"those {row_noun} will be absent from the target.{orphan_note}"
            ),
        )

    if summary.orphan_count and not summary.mismatched_tables:
        return _one_box(
            "Orphan rows found",
            tone="error",
            header="Not ready for cut-over",
            body=(
                f"All {summary.total_tables} table(s) matched, but {summary.orphan_count} "
                "foreign key(s) have orphan rows: child rows with no parent row. See How to "
                "recover below."
            ),
        )

    differing = len(summary.differing_tables)
    # Nothing unexplained was found: what is left is to compare the rest.
    only_uncompared = (
        bool(summary.uncompared_tables) and not summary.orphan_count and not differing
    )
    if only_uncompared:
        label = (
            f"{_tables(len(summary.errored_table_names))} could not be compared"
            if summary.errored_table_names
            else "Not everything was compared"
        )
    elif differing:
        label = f"{_tables(differing)} {'differs' if differing == 1 else 'differ'}"
    else:
        label = "Orphan rows found"
    return _one_box(
        label,
        tone="warning" if only_uncompared else "error",
        header="Not ready for cut-over" + (f" - {label.lower()}" if only_uncompared else ""),
        body=(
            f"{summary.mismatched_tables} of {summary.total_tables} table(s) "
            "did not pass. Review the failing checks and tables below before "
            "switching over."
            + (
                f" ({len(explained_tables)} of those is short by exactly the rows "
                "dropped during the migration — already reported.)"
                if explained_tables
                else ""
            )
            + orphan_note
        ),
    )


def _one_box(label: str, *, tone: str, header: str, body: str) -> Verdict:
    return Verdict(label, ((tone, header, body),))


# How many re-checked table names to spell out in the mixed-as-of note before
# collapsing to a count (keeps the notice one readable line).
_RECHECK_NOTE_SAMPLE = 6


def _render_recheck_note(
    ui: object,
    rechecked_tables: "Sequence[str]",
    rechecked_at: "Optional[datetime]",
) -> None:
    """Note which tables in this report were re-checked later than the rest.

    A merged report holds two vintages: most rows are from the full run, the
    re-checked ones were measured just now. The verdict is computed over both, so
    the mix is stated explicitly instead of leaving a reader to assume one as-of.
    Renders nothing when no table was re-checked (the ordinary single-run case).
    """
    names = [n for n in rechecked_tables if n]
    if not names:
        return
    shown = ", ".join(names[:_RECHECK_NOTE_SAMPLE])
    overflow = len(names) - min(len(names), _RECHECK_NOTE_SAMPLE)
    listed = f"{shown} and {overflow} more" if overflow else shown
    when = (
        rechecked_at.strftime("%Y-%m-%d %H:%M UTC")
        if rechecked_at is not None
        else "just now"
    )
    render_notice(
        ui,
        tone="info",
        header=(
            f"{len(names)} table(s) re-checked at {when} — newer than the rest "
            "of this run"
        ),
        body=(
            f"Re-checked: {listed}. Those rows were compared just now with the same "
            "options as the original run; every other table's result is from that "
            "earlier run, and the verdict above covers both. For a single "
            "consistency point across all tables, re-run the full validation."
        ),
    )


# How many missing/extra example PKs to summarize into the AI facts (range only,
# never the full list -- Property 7: a bounded, non-enumerated hint).
_FACTS_PK_SAMPLE = 5


class ReloadTables(NamedTuple):
    """What Validation asks Data Migration's Reload specific tables dialog to start with."""

    tables: "tuple[str, ...]"  # ticked
    drop: bool  # Drop & reload chosen


def _reload_tables_offer(
    session: object,
    validation_state: "ValidationState",
    migration_state: object,
    job_manager: JobManager,
    inventory: SourceInventory,
    conv_state: object,
) -> "Optional[ReloadTables]":
    """The tables of the report that a reload repairs, when Data Migration offers Reload
    specific tables for them now; else ``None``. Full load only: with CDC, differences are
    first to be waited for, and the card says what else comes before a reload.

    Whether it is offered is that section's own answer (``reload_specific_offer`` and its run
    guard). Left out: a table that is short by exactly the rows the load dropped and
    reported, one that could not be compared, and one that changed since its comparison (it
    needs a re-check). A changed or an extra row is repaired by Drop & reload alone.

    Called while the page is drawn: no I/O, and ``None`` while the guard would first have to
    convert a large schema."""
    from dsql_migrator.ui.data_migration import (
        reload_specific_offer,
        retry_added_tables_guard,
        scoped_full_load_view,
    )
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.data_migration._models import MigrationType

    report = validation_state.result
    if (
        report is None
        or getattr(session, "migration_type", None) is not MigrationType.FULL_LOAD_ONLY
        or migration_state.migration_type is not MigrationType.FULL_LOAD_ONLY  # type: ignore[attr-defined]
    ):
        return None
    job = _current_job(job_manager, migration_state.job_id)  # type: ignore[attr-defined]
    if (
        job is None
        or job.status in ("PENDING", "RUNNING")
        or conversion_pending(conv_state, inventory, session_source_type(session))
    ):
        return None
    view = scoped_full_load_view(
        migration_state, job_manager, migration_state.drawn_selection(), job=job  # type: ignore[attr-defined]
    )
    offer = reload_specific_offer(
        migration_state, job_manager, session, view,
        retry_added_tables_guard(migration_state, job_manager, session, inventory, []),
    )
    if offer is None or offer.refusal is not None:
        return None
    stale = validation_stale_tables(
        validation_state, migration_state, job_manager,
        session.workflow,  # type: ignore[attr-defined]
    )
    wanted = (
        set(summarize_validation(report).differing_tables) & set(offer.loaded)
    ) - {*stale.recreated, *stale.reloaded}
    if not wanted:
        return None
    return ReloadTables(
        tuple(sorted(wanted)),
        drop=any(
            item.checksum_match is False
            or (item.reconcile is not None and item.reconcile.extra_on_target > 0)
            for item in report.items
            if item.table in wanted
        ),
    )


def _render_recovery_section(
    ui: object, summary: ValidationSummary, drift: DriftDisplay, *,
    diagnose_provider=None,
    excluded_values_remedy: str = "",
    cdc_stack_streamed: bool = False,
    cdc_state_unread: bool = False,
    cdc_running: bool = False,
    cdc: Optional[CdcShown] = None,
    migration_type: "Optional[object]" = None,
    full_load_record: bool = True,
    reload_offer: "Optional[ReloadTables]" = None,
    open_reload: "Optional[Callable[[], None]]" = None,
) -> None:
    """Render the mismatch-recovery guidance as its OWN titled section card.

    ``reload_offer`` (:func:`_reload_tables_offer`): on the two cards that tell a Full load
    only migration to Drop & reload, a button that opens that dialog (``open_reload``).

    Grouping it in a Cloudscape "Container" (the same `_section` every other block
    uses) makes the recovery path a first-class, scannable unit rather than loose
    notices under the verdict: a one-line why, the ordered click-path (re-run Full Load
    → Start CDC → re-validate), the quiesce-source caveat, and an optional "Diagnose
    with AI" action.

    ``cdc_stack_streamed`` (G25): this migration's CDC stack has streamed, or rolled back a
    Start (:func:`_cdc_stack_streamed`); ``cdc_state_unread``: its CDC state is not read yet
    (:func:`_cdc_state_unread`), which the Full Load step's gate holds on alike. On a CDC
    type either one means the backfill -- a Full Load with a new start point -- needs new
    CDC topics first, so the click-path is Stop CDC (if it runs) → Delete CDC infrastructure
    and deploy it again → (CDC only: switch to Full load + CDC) → Re-run Full Load (Drop &
    reload) → Start CDC → re-validate, the order that gate names. A stack that never
    streamed cannot be running, so its path has no Stop CDC step; its re-run is a Drop &
    reload too (rule E): CDC then starts from the new start point, and an append would keep
    rows older than it. ``migration_type`` (``None``: read as Full load + CDC): Full load
    only has no CDC phase, so its path is the re-run and the re-validate alone (its re-run
    is not gated), and where a table's row counts match but its CHECKSUM differs
    (``checksum_only_tables``), which that append cannot repair, Reload specific tables with
    Drop & reload instead; CDC only has no Full Load step, so its path switches the type first.
    ``full_load_record``: the session holds a Full Load job record (:func:`_has_full_load_record`)
    -- without one, CDC only has no table to reload on its own (no Reload specific tables),
    so its extra-row remedy is a new Full Load start point, behind new CDC topics.
    ``cdc_running``: connectors stream now, so on a CDC type a difference can be changes CDC
    has not applied yet: letting it catch up comes first, and the rest of the card is for a
    difference that stays. ``cdc``: its state as the note at the top of the page reads it;
    while that note says "still streaming", it also says how to do the final check.

    Two findings get their own notice and no reload steps, since a reload fixes neither: a
    table whose comparison failed (nothing was found to differ) and orphan rows. The steps
    are chosen by the tables that were compared and differ.
    """
    # Two genuinely different recoveries share this "no-go" gate, and conflating them
    # is the defect. When the WHOLE shortfall is rows the migration already reported
    # dropping (fully_explained -> release state "acceptable"), those rows hit a
    # PERMANENT limit -- e.g. a value over DSQL's ~1 MiB cap -- so re-running Full Load
    # just re-quarantines them: "backfill by re-running the migration, the Full Load
    # only fills missing rows" is false for them, and it contradicts the verdict banner
    # right above ("accept the gap or fix the source and reload"). The idempotent-reload
    # runbook is only correct for an UNEXPLAINED mismatch (rows that CAN load but did
    # not). So branch on fully_explained.
    fully_explained = bool(
        summary.quarantine_explained_tables
        and summary.unexplained_mismatched_tables == 0
    )
    # Title + icon follow the same branch as the content. "How to recover" with a wrench
    # (build) frames the state as something to REPAIR -- correct for an unexplained,
    # loadable gap, but wrong for a fully-explained one, where the rows can't be stored
    # at all and "accept the gap and cut over" is a legitimate final choice. Naming that
    # "recover" fought the verdict banner and this section's own body ("shrink the value
    # or accept the gap"). For the fully-explained case reuse the Cut over step's exact
    # heading/icon ("Acknowledge the known gap" / fact_check), the same alignment
    # v0.1.256 made for the banner header, so the two screens speak with one voice.
    _known_gap_only = fully_explained and not summary.orphan_count
    _title = "Acknowledge the known gap" if _known_gap_only else "How to recover"
    _icon = "fact_check" if _known_gap_only else "build"
    # Values in an excluded column cannot be "backfilled": the reload below is an
    # idempotent append, which keeps a stored value. Nor can a table that is not matched
    # only because its orphan check could not run (G141): its data matched, and no reload
    # runs the check. Nor does a table whose comparison failed: nothing is known to be
    # missing in it. Their own notices, and when they are the ONLY findings, the only ones.
    # The branch below is chosen by the OTHER failing tables: such a table must not make
    # rows already known to be dropped read as an unexplained gap.
    no_backfill = set(summary.excluded_values_only_tables) | set(
        summary.orphan_check_only_tables
    )
    rest = set(summary.failed_tables) - no_backfill - set(summary.errored_table_names)
    nothing_to_backfill = (
        summary.mismatched_tables <= len(no_backfill) + summary.errored_tables
    )
    rest_explained = bool(rest) and rest <= set(summary.quarantine_explained_tables)
    # The ordered click-path, for the backfill branches only (G25: set by both), numbered
    # as rendered.
    steps: "tuple[str, ...]" = ()
    from dsql_migrator.ui.data_migration._models import MigrationType

    full_load_only = migration_type is MigrationType.FULL_LOAD_ONLY
    cdc_only = migration_type is MigrationType.CDC_ONLY
    # G25: a CDC type's backfill comes after new CDC topics when its stack has streamed, or
    # when that is not read yet -- as the Full Load step's gate holds a new start point.
    new_topics_first = not full_load_only and (cdc_stack_streamed or cdc_state_unread)
    switch_type = (
        "Set the migration type to Full load + CDC at the top of the Data Migration step: "
        "CDC only has no Full Load step."
    )
    cdc_running = cdc_running and not full_load_only
    # A CDC type's differences can be changes CDC has not applied yet, so what makes one a
    # standing gap is that it stays once CDC has caught up -- never this one comparison.
    standing = (
        "A difference that stays the same after CDC has caught up is a standing gap (rows "
        "CDC won't re-deliver), not lag."
    )
    with _section(ui, icon=_icon, title=_title):  # type: ignore[misc]
        if summary.excluded_values:
            _render_excluded_values_recovery(ui, summary, excluded_values_remedy)
        if summary.orphan_check_only_tables:
            _render_orphan_check_recovery(ui, summary)
        if summary.errored_table_names:
            _render_errored_recovery(ui, summary, others=not nothing_to_backfill)
        repairable = not (nothing_to_backfill or fully_explained or rest_explained)
        if repairable and not full_load_only:
            render_notice(
                ui,
                tone="info",
                header=(
                    "CDC is still streaming — let it catch up, then Re-check"
                    if cdc_running
                    else "First rule out changes that CDC has not applied yet"
                ),
                body=(
                    "A missing or changed row can be a change that CDC has not applied yet, "
                    "and an extra row a DELETE that it has not applied yet. "
                    + (
                        "Wait until the CDC monitor (Data Migration step) shows no table "
                        "behind, then choose Re-check on the tables below. "
                        + (
                            ""
                            if cdc is CdcShown.STREAMING
                            else "For the final check, stop source writes first and let CDC "
                            "drain. "
                        )
                        if cdc_running
                        else "If the source changed while CDC was not running, Start CDC, let "
                        "it catch up and choose Re-check on the tables below. "
                    )
                    + "Do the rest of this card only for a difference that stays the same "
                    "after CDC has caught up."
                ),
            )
        # Extra rows have this same reload in their own notice below.
        if (
            repairable
            and full_load_record
            and not full_load_only
            and not summary.has_extra_target_rows
        ):
            _render_few_tables_recovery(
                ui, cdc_only=cdc_only, cdc_running=cdc_running, stop_cdc=new_topics_first
            )
        if nothing_to_backfill:
            pass  # the reload runbooks below cannot clear a stored value or run a check
        elif fully_explained or rest_explained:
            render_notice(
                ui,
                tone="info",
                header="These rows can't be stored as-is — shrink the value or accept the gap",
                body=(
                    "Every missing row was isolated because its value exceeds a "
                    "permanent Aurora DSQL limit (e.g. the ~1 MiB per-value cap), so "
                    "re-running Full Load alone just isolates them again — a plain "
                    "reload cannot bring them in. Two real paths: reduce the offending "
                    "source value(s) below the limit first — for example move a large "
                    "object out to Amazon S3 and store a reference — then reload those "
                    "tables; or accept the gap deliberately and cut over knowing those "
                    "rows will be absent from the target."
                ),
            )
        elif summary.has_extra_target_rows:
            # A THIRD recovery, because the reload runbook below is not merely unhelpful
            # here -- it cannot work. The target holding rows the source does not is the
            # signature of a DELETE that never applied, and INSERT ... ON CONFLICT only
            # FILLS rows; nothing in a reload removes one. Sending the operator through a
            # ~30-minute Full Load to reach the identical mismatch is worse than saying
            # nothing. It also names the likely cause, because an extra row is otherwise
            # undiagnosable: the count is printed, the PK is enumerated, and nothing
            # connects either to a lost delete.
            # Not "re-run the Full Load" (G25): that takes a new start point, which the Full
            # Load step refuses on a CDC stack that has streamed. Reloading the one table
            # keeps the original start point, so it converges -- but Reload specific tables
            # exists only for a Full Load record's loaded tables: CDC only with none (the
            # target loaded outside the tool) rebuilds the table through a Full Load from a
            # new start point, behind new CDC topics on such a stack, as its excluded-values
            # remedy does (excluded_values_remedy).
            clear = (
                (
                    "To clear the extra rows either way: CDC only has no Full Load step, and "
                    "this session holds no Full Load whose tables could be reloaded one at a "
                    "time, so "
                    + (
                        "Stop CDC if it is running, Delete CDC infrastructure and deploy it "
                        "again (a new Full Load start point needs new CDC topics), then "
                        if new_topics_first
                        else ""
                    )
                    + "switch the migration type to Full load + CDC, run its Full Load "
                    "choosing Drop & reload, and Start CDC."
                )
                if cdc_only and not full_load_record
                else "To clear the extra rows either way, reload that table on the Full "
                "Load step ('Reload specific tables…', with CDC stopped) choosing Drop "
                "& reload: it DROPs the table and rebuilds it from the source instead "
                "of adding to it, and keeps the original start point. With CDC only, "
                "switch the migration type to Full load + CDC first."
            )
            render_notice(
                ui,
                tone="warning",
                header=(
                    "If the extra rows stay, a delete never landed"
                    if cdc_running
                    else "The target holds rows the source does not — a delete never landed"
                ),
                body=(
                    f"{summary.extra_on_target} row(s) exist on the target and not on the "
                    "source. Re-running the Full Load will NOT clear them: it is "
                    "idempotent (INSERT ... ON CONFLICT), so it only fills missing rows "
                    "and never removes one. The usual cause is a DELETE that CDC did not "
                    "apply — on a PostgreSQL source, a table with a composite key "
                    "(Schema Conversion's Composite key) while the source's REPLICA "
                    "IDENTITY is DEFAULT, so the DELETE does not carry the added key "
                    "column and can remove nothing (the CDC monitor and Cut over flag this "
                    "while it lasts). Check that table's REPLICA IDENTITY on the source, "
                    "and check the dead-letter "
                    "queue for a unique-violation entry (an UPDATE to a re-keyed table's "
                    "leading key column can also drop the row). "
                    # The second cause, which this notice asserted away. It is not a defect
                    # at all, and it is the LIKELIER one on a start that re-snapshotted: a
                    # fresh snapshot only reports rows that still exist, so anything deleted
                    # between the Full Load and the CDC start was never streamed as a
                    # delete. The CDC start point disclosed this; Step 4 is where it shows
                    # up, and an operator reading only this notice would hunt a
                    # REPLICA IDENTITY bug that is not there.
                    "There is also a benign cause with the same signature: if this CDC "
                    "start had no replication slot to resume from, it re-snapshotted, and "
                    "a fresh snapshot only reports rows that still exist — so rows DELETED "
                    "on the source between the Full Load and the CDC start were never "
                    "streamed as deletes. The CDC start point said so at the time; check "
                    "the activity log if you are unsure which applies. "
                    + clear
                ),
            )
        elif full_load_only and summary.checksum_only_tables:
            # A table whose row counts match and whose CHECKSUM differs holds changed rows,
            # which the backfill below cannot repair: its re-run appends, adding missing rows
            # and keeping every row already on the target. A Drop & reload of the table
            # rebuilds it (and fills the missing rows of any table ticked with it). The Full
            # Load step offers Reload specific tables only once no table is left unfinished
            # (Retry unfinished tables until then), so the step says so. A CDC type's re-runs
            # below are a Drop & reload already.
            changed = list(summary.checksum_only_tables)
            one = len(changed) == 1
            its = "its" if one else "their"
            render_notice(
                ui,
                tone="info",
                header="Reload with Drop & reload — a backfill cannot repair a changed row",
                body=(
                    f"{bounded_table_names(changed)}: {its} row counts match, but {its} "
                    "CHECKSUM differs, so rows on the target hold other values than the "
                    "source's. A re-run that appends only adds missing rows and keeps every "
                    "row already on the target, so it cannot repair a changed row. Drop & "
                    "reload drops the table and rebuilds it from the source."
                ),
            )
            steps = (
                "Go to the Data Migration step (left nav).",
                "In the Full Load sub-step, if it shows Retry unfinished tables, click that "
                "first ('Reload specific tables…' appears once no table is left unfinished). "
                "Then click 'Reload specific tables…', tick "
                f"{'that table' if one else 'those tables'} and any table with missing "
                "rows, and choose 'Drop & reload': each ticked table is dropped and rebuilt "
                "from the source.",
                "Come back here and click Re-run validation to confirm a clean match.",
            )
        elif new_topics_first:
            # G25 (decision A): the backfill is a Full Load with a new start point, and this
            # CDC stack has streamed -- or its state is not read yet, which the Full Load
            # step's gate holds on alike -- so new CDC topics come first, the order that gate
            # names. A resume after the re-run would have the sink re-apply its older
            # changes over the reloaded tables.
            why = (
                "This migration's CDC stack has streamed, so that run needs new CDC topics "
                "first"
                if cdc_stack_streamed
                else "This migration's CDC state has not been read yet (after an app "
                "restart, until the Data Migration step reads it; this card then shows the "
                "steps for the stack as it is), so these steps put new CDC topics first, "
                "which a CDC stack that has streamed needs"
            )
            render_notice(
                ui,
                tone="info",
                header=(
                    "If the difference stays, re-run Full Load + CDC to backfill the gap"
                    if cdc_running
                    else "Re-run Full Load + CDC to backfill the gap"
                ),
                body=(
                    f"{standing} To backfill every selected table, re-run "
                    f"the migration from a new start point. {why}: Stop CDC "
                    "removes the sink without a drain, so its consumer group would re-apply "
                    "changes older than the new snapshot over the reloaded tables, while the "
                    "source skips the changes between the old stop point and the new "
                    "snapshot."
                ),
            )
            steps = (
                "Go to the Data Migration step (left nav).",
                "Open the CDC sub-step. If CDC is running, click Stop CDC first. Then "
                "click Delete CDC infrastructure, and deploy it again: the new stack "
                "starts with empty CDC topics.",
                *((switch_type,) if cdc_only else ()),
                "In the Full Load sub-step, click Re-run Full Load (Re-run all tables "
                "when some failed; Start Full Load if none ran) and choose "
                "'Drop & reload': every selected table is reloaded from a new start "
                "point (an append would keep rows older than it).",
                "When it finishes, click Continue to CDC and Start CDC: it starts from the "
                "new Full Load's start point.",
                "Come back here and click Re-run validation to confirm a clean match.",
            )
        else:
            render_notice(
                ui,
                tone="info",
                header=(
                    "Re-run Full Load to backfill the gap"
                    if full_load_only
                    else "If the difference stays, re-run Full Load + CDC to backfill the gap"
                    if cdc_running
                    else "Re-run Full Load + CDC to backfill the gap"
                ),
                body=(
                    (
                        "Full load only has no CDC, so the missing rows do not arrive later. "
                        "Backfill them by re-running the Full Load. "
                        "The Full Load is idempotent (INSERT ... ON CONFLICT) — it only "
                        "fills missing rows and never creates duplicates."
                        if full_load_only
                        # G25 (rule E): CDC continues from the re-run's new start point.
                        else f"{standing} To backfill every selected table, "
                        "re-run the migration. "
                        "CDC then starts from the new Full Load's start point, so "
                        "that re-run is a Drop & reload: an append would keep the rows "
                        "already on the target as they were, without the changes the "
                        "source made to them before that point."
                    )
                ),
            )
            # The exact, ordered click-path. Only shown for an unexplained gap -- the reload
            # is what fixes THAT case; for permanently-quarantined rows it would not help.
            # A CDC type's stack that has streamed, or is not read yet, takes the branch
            # above (G25); one that never streamed cannot be running, so there is no Stop
            # CDC step, and its re-run and Start are the branch above's own (rule E: a Drop &
            # reload, since CDC continues from its new start point) -- the card shown too
            # right after that branch's Delete-and-redeploy step. Full load only has no CDC
            # phase to start afterwards.
            steps = (
                "Go to the Data Migration step (left nav).",
                *((switch_type,) if cdc_only else ()),
                *(
                    (
                        "In the Full Load sub-step, click Start/Re-run to backfill the "
                        "missing rows (safe and duplicate-free).",
                    )
                    if full_load_only
                    else (
                        "In the Full Load sub-step, click Re-run Full Load (Re-run all tables "
                        "when some failed; Start Full Load if none ran) and choose "
                        "'Drop & reload': every selected table is reloaded from a new start "
                        "point (an append would keep rows older than it).",
                        "When it finishes, click Continue to CDC and Start CDC: it starts "
                        "from the new Full Load's start point.",
                    )
                ),
                "Come back here and click Re-run validation to confirm a clean match.",
            )
        if steps:
            _render_recovery_steps(
                ui,
                "Steps to recover, only if the difference stays"
                if cdc_running
                else "Steps to recover",
                steps,
            )
        if (
            reload_offer is not None
            and full_load_only
            and not (nothing_to_backfill or fully_explained or rest_explained)
            and (summary.has_extra_target_rows or summary.checksum_only_tables)
        ):
            count = len(reload_offer.tables)
            with ui.row().classes("w-full justify-end items-center gap-3"):  # type: ignore[attr-defined]
                inline_hint(
                    ui,
                    f"Opens the reload dialog on Data Migration with {_tables(count)} ticked"
                    + (" and Drop & reload chosen" if reload_offer.drop else "")
                    + ". Nothing is reloaded until you confirm it there.",
                    tone="neutral",
                )
                ui.button(  # type: ignore[attr-defined]
                    "Reload these tables…", icon="replay", on_click=open_reload
                ).props("no-caps color=primary")
        # Last: a parent row still missing on the target leaves orphans too, so the other
        # tables come first.
        if summary.orphan_count:
            _render_orphan_recovery(
                ui, summary,
                others=summary.mismatched_tables > len(summary.orphan_check_only_tables),
                full_load_only=full_load_only,
                cdc_running=cdc_running,
                mysql_source=not drift.postgres_source,
            )

        # No quiesce/freeze caveat here: whether the source has drifted since the
        # snapshot -- and what to do about it -- is the whole subject of the dedicated
        # "Source changes since the comparison" section below; while CDC streams, the note
        # at the top of the page tells the reader to stop source writes and let CDC drain.
        if diagnose_provider is not None:
            with ui.row().classes("w-full mt-1"):  # type: ignore[attr-defined]
                ui.button(  # type: ignore[attr-defined]
                    "Diagnose with AI",
                    icon="auto_awesome",
                    on_click=lambda: diagnose_provider(
                        title="AI DBA",
                        subtitle="Whole validation run",
                        first_question=(
                            "Diagnose these mismatches — is this replication lag, a "
                            "standing gap, or extra rows, and exactly how do I "
                            "reconcile to a clean cut-over?"
                        ),
                        facts=_validation_run_facts(summary, drift),
                        scope="run",
                        scope_id="validation:run",
                        chip="Validation · run",
                    ),
                ).props("color=primary outline no-caps")


def _render_recovery_steps(ui: object, title: str, steps: "Sequence[str]") -> None:
    """A numbered click-path of the recovery card."""
    ui.label(title).classes(  # type: ignore[attr-defined]
        "text-sm font-semibold text-gray-900 mt-1"
    )
    with ui.column().classes("w-full gap-1.5"):  # type: ignore[attr-defined]
        for num, text in enumerate(steps, start=1):
            with ui.row().classes("items-start gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                ui.label(str(num)).classes(  # type: ignore[attr-defined]
                    "shrink-0 w-5 h-5 rounded-full bg-gray-100 text-gray-700 "
                    "text-[11px] font-semibold flex items-center justify-center"
                )
                ui.label(text).classes("text-xs text-gray-700 leading-snug")  # type: ignore[attr-defined]


def _render_few_tables_recovery(
    ui: object, *, cdc_only: bool, cdc_running: bool, stop_cdc: bool
) -> None:
    """The smaller repair of a CDC type, before the re-run of every table: it keeps the
    start point, so the CDC infrastructure stays. ``stop_cdc``: the stack may be running."""
    render_notice(
        ui,
        tone="info",
        header=(
            "If the difference stays on a few tables, reload only those"
            if cdc_running
            else "If only a few tables differ, reload only those"
        ),
        body=(
            (
                ""
                if not stop_cdc
                else "Let CDC catch up and Stop CDC first. "
                if cdc_running
                else "If CDC is running, let it catch up and Stop CDC first. "
            )
            + (
                "Set the migration type to Full load + CDC (CDC only has no Full Load step). "
                if cdc_only
                else ""
            )
            + "On the Full Load step, click 'Reload specific tables…' (after Retry unfinished "
            "tables, if the step shows it), tick those tables and choose 'Drop & reload': "
            "each is dropped on Aurora DSQL and copied again. Then Start CDC, let it catch up "
            "and Re-check. This keeps the start point, so the CDC infrastructure stays as it "
            "is."
        ),
    )


def _render_errored_recovery(
    ui: object, summary: ValidationSummary, *, others: bool
) -> None:
    """The recovery for tables whose comparison failed: fix the cause and re-check. Nothing
    was found to differ, so never a reload. ``others``: the card also has steps for tables
    that were compared and differ."""
    tables = list(summary.errored_table_names)
    one = len(tables) == 1
    render_notice(
        ui,
        tone="warning",
        header=f"{len(tables)} table(s) could not be compared — fix the cause, then Re-check",
        body=(
            f"{bounded_table_names(tables)}: the comparison failed, so nothing was found to "
            f"differ in {'it' if one else 'them'}. {'Its error is' if one else 'Their errors are'} "
            "under Tables needing attention. Fix the cause (for example a missing SELECT "
            "permission, a lost connection or a table that is not on Aurora DSQL yet), then "
            "choose Re-check there."
            + (" The rest of this card is for the other tables." if others else "")
        ),
    )


def _render_orphan_recovery(
    ui: object, summary: ValidationSummary, *, others: bool, full_load_only: bool,
    cdc_running: bool, mysql_source: bool,
) -> None:
    """The recovery for orphan rows: they are fixed on the source and the change brought to
    Aurora DSQL -- a reload or a new start point copies the same orphans again. Not those
    whose parent rows the load dropped: the source can hold these parents. ``others``: other
    tables differ or could not be compared."""
    dropped = summary.dropped_parent_orphan_keys
    if dropped:
        render_notice(
            ui,
            tone="warning",
            header=f"{len(dropped)} foreign key(s) have orphan rows after dropped parent rows",
            body=(
                f"{bounded_table_names(dropped)}: these child rows have no parent row on "
                "Aurora DSQL. The load did not store some parent rows, and that leaves their "
                "child rows without a parent. Do not change the child rows on the source. "
                "Correct the source values that Aurora DSQL could not store, reload the "
                "parent table and re-run Validation. Orphan rows that stay after that have no "
                "parent row on the source either. If you accept the gap instead, these child "
                "rows stay without a parent row."
            ),
        )
    keys = [key for key in summary.orphan_keys if key not in dropped]
    if not keys:
        return
    render_notice(
        ui,
        tone="warning",
        header=f"{len(keys)} foreign key(s) have orphan rows — fix the rows on the source",
        body=(
            f"{bounded_table_names(keys)}: these child rows have no parent row "
            "on Aurora DSQL. Loading the same rows again does not fix them."
            + (
                " A parent row that is missing on Aurora DSQL also leaves orphan rows, so "
                "finish the other tables on this card first and re-run Validation."
                if others
                else ""
            )
            + (
                " If the source has no such child rows (a MySQL ON DELETE or ON UPDATE action "
                "changed them, and CDC does not carry it), reload the child table with 'Drop "
                "& reload' instead."
                if mysql_source and not full_load_only
                else ""
            )
            + " If you do not want foreign keys on Aurora DSQL, turn off Preserve foreign keys "
            "in Schema Conversion (this applies to all of them), turn off Check for orphan "
            "records and re-run Validation."
        ),
    )
    _render_recovery_steps(
        ui,
        "Steps to fix the orphan rows",
        (
            *(
                (
                    "Let CDC catch up, then click Re-run validation: a child row can arrive "
                    "before its parent. Continue only if the orphan rows stay.",
                )
                if cdc_running
                else ()
            ),
            "On the source, correct the child rows or add their parent rows.",
            (
                "On the Full Load step, click 'Reload specific tables…' and tick the tables "
                "you changed. Choose 'Drop & reload' if you changed or deleted rows: an "
                "append only adds missing rows."
                if full_load_only
                else "Let CDC carry the change to Aurora DSQL and catch up."
                if cdc_running
                else "Let CDC carry the change to Aurora DSQL: Start CDC if it is not "
                "running, and wait until it has caught up."
            ),
            "Come back here and click Re-run validation.",
        ),
    )


def _render_excluded_values_recovery(
    ui: object, summary: ValidationSummary, remedy: str
) -> None:
    """The recovery for values found in an excluded NULL column (never "backfill")."""
    detail = "; ".join(
        f"{table} ({', '.join(f'{c}: {n:,} rows' for c, n in sorted(cols.items()))})"
        for table, cols in summary.excluded_values.items()
    )
    render_notice(
        ui,
        tone="error",
        header="Excluded columns hold values: reload those tables with Drop & reload",
        body=" ".join(
            part
            for part in (
                "These columns are excluded, so every row the tool writes holds NULL "
                "there; values mean the rows were appended over data already on the "
                "table. Re-running the Full Load does not clear them: an append keeps "
                "a stored value.",
                remedy,
                f"Found: {detail}.",
            )
            if part
        ),
    )


def _render_orphan_check_recovery(ui: object, summary: ValidationSummary) -> None:
    """The recovery for tables not matched ONLY because their orphan check could not run
    (G141): their data matched, so there is nothing to backfill -- Orphan records names
    what to fix (never the reload runbook). Its wording names the checks that ran: the
    checksums only when each such table's was compared, which a fast sweep skips."""
    tables = list(summary.orphan_check_only_tables)
    one = len(tables) == 1
    compared = (
        "row counts and checksums" if summary.orphan_check_only_checksummed else "row counts"
    )
    render_notice(
        ui,
        tone="info",
        header="The orphan check could not run — there is nothing to backfill",
        body=(
            f"{bounded_table_names(tables)}: {'its' if one else 'their'} {compared} match, "
            f"and {'it is' if one else 'they are'} not matched only because the orphan check "
            "could not run (see Orphan records), so re-running the Full Load would not change "
            "that. Fix what Orphan records names on Aurora DSQL and re-check "
            f"{'the table' if one else 'those tables'}, or turn off Check for orphan records "
            "and re-run Validation."
        ),
    )


def _render_readiness_checks(
    ui: object,
    summary: ValidationSummary,
    drift: DriftDisplay,
    *,
    diagnose_provider=None,
    excluded_values_remedy: str = "",
    legacy_context: "tuple[str, frozenset]" = ("", frozenset()),
    identity_open: str = "",
    stale: bool = False,
) -> None:
    """Render the pre-cut-over checks as a compact, uniform pass/fail panel.

    1. Data identical -- per-table row counts (and, in checksum mode, checksums).
       Only when the orphan check could not run for some table (G141): Orphan check ran,
       which names them -- a table whose data matched counts as matched data in 1. Only
       when orphan rows were found: No orphan rows, which fails instead of 1.
    2. No mismatched records -- full PK reconciliation (missing / extra rows).
    3. No table errors -- every table could be compared.
    4. No source drift -- the source has not advanced since the snapshot.

    ``diagnose_provider`` (AI Assist on) gives every check that is NOT green an
    "Explain with AI" action, grounded on that check's own label, status and the exact
    detail line shown, plus the run's roll-up facts (see :func:`_readiness_explainer`).

    ``stale``: the verdict of a matching report is that it is out of date
    (:func:`report_verdict`), so the verdict does not name the tables whose records it could
    not compare, and the check here does.
    """

    def _check(**kwargs) -> None:
        # Every check row goes through here so each one is explainable from the SAME
        # label + detail it renders -- the AI is grounded on exactly what the operator sees.
        _render_check_row(
            ui,
            on_explain=_readiness_explainer(
                diagnose_provider, summary, drift, kwargs["label"], kwargs["detail"],
                identity_open=identity_open,
            ),
            **kwargs,
        )

    # Rows the migration is KNOWN to have dropped are not an unexplained difference, and
    # the readiness panel used to report them as one: two red "Failed" rows counting the
    # very rows the per-table entry beside them called "expected, not new data loss". That
    # is the one place a reviewer looks for "is anything unaccounted for?", so a
    # self-contradicting answer is worse than a blunt one. Name the cause in the detail
    # and, when the difference is ENTIRELY explained, drop the alarm to a warning -- never
    # to a pass: rows really are missing on the target, the operator accepted that, and
    # cut-over readiness must keep saying so.
    explained_tables = summary.quarantine_explained_tables
    explained_rows = summary.quarantine_explained_rows
    fully_explained = bool(explained_tables) and summary.unexplained_mismatched_tables == 0
    # Lead-in tying this panel back to the verdict. Since 0.1.255 the readiness panel
    # renders LAST (after the evidence, before Export), so a reader arriving here has
    # left the verdict far above -- and a "Heads-up" row could read as a new, weaker
    # signal. When the whole difference is the known dropped rows, say up front that the
    # conclusion is unchanged and the Heads-up items are those same rows, not a new find.
    if fully_explained:
        row_noun = "row" if explained_rows == 1 else "rows"
        ui.label(  # type: ignore[attr-defined]
            "Same conclusion as the verdict above — the missing rows are explained. Each "
            f"'Heads-up' item below is the same {explained_rows} {row_noun} the "
            "migration already reported dropping, not a new problem."
        ).classes("text-xs text-gray-600")
    # Per-check "…is exactly the N rows dropped…" tail. Only when the gap is PARTIALLY
    # explained: there is no lead-in in that case, so each affected check must carry its
    # own cause. When it is FULLY explained the lead-in above already says every Heads-up
    # item is those same rows, so repeating it on Data identical AND No mismatched records
    # would state the one fact three times in one card. Suppressed there.
    if explained_tables and not fully_explained:
        noun = "table" if len(explained_tables) == 1 else "tables"
        row_noun = "row" if explained_rows == 1 else "rows"
        explained_note = (
            f" The row-count difference in {len(explained_tables)} {noun} "
            f"({', '.join(explained_tables)}) is exactly the {explained_rows} "
            f"{row_noun} dropped during the migration — already reported, not new "
            "data loss."
        )
    else:
        explained_note = ""

    # Check 1: data match. The LABEL is mode-aware -- in ROW_COUNT mode only row
    # counts are compared (non-PK column VALUES are never read), so calling that
    # "Data identical" overstates what was verified; it is "Row counts match". Only
    # CHECKSUM mode actually value-compares, so only it earns "Data identical".
    _is_checksum_mode = str(summary.mode).upper().endswith("CHECKSUM")
    _match_label = "Data identical" if _is_checksum_mode else "Row counts match"
    # In CHECKSUM mode some columns have no byte-identical cross-engine text form and are
    # EXCLUDED from the checksum. Disclose it so a "match" is not read as "every column
    # value verified". Worded WITHOUT a type list: the set is engine-dependent (a
    # PostgreSQL source's float columns ARE compared, a MySQL source's are not), so naming
    # FLOAT/DOUBLE here would claim a PostgreSQL float column went unverified when it did
    # not. The actual columns are named in the notice further down the page.
    _excluded_note = (
        " Columns with no byte-identical cross-engine text form are not value-compared "
        "(any are named below); their row counts are still checked."
        if _is_checksum_mode
        else ""
    )
    # A table not matched ONLY because its orphan check could not run is no data mismatch
    # (G141): this check counts it with the data that matched, and the Orphan check row
    # below is the one that fails for it.
    orphan_only = len(summary.orphan_check_only_tables)
    data_mismatched = summary.mismatched_tables - orphan_only
    differing = len(summary.differing_tables)
    _check(
        passed=data_mismatched == 0,
        label=_match_label,
        detail=(
            f"{summary.matched_tables}/{summary.total_tables} tables matched"
            + (f", {differing} {'differs' if differing == 1 else 'differ'}" if differing else "")
            + (
                f", {summary.errored_tables} could not be compared"
                if summary.errored_tables
                else ""
            )
            + (
                f", {len(explained_tables)} with missing rows explained"
                if explained_tables
                else ""
            )
            + f" (mode: {_mode_title(summary.mode)})."
            + (
                f" The comparison of {orphan_only} more "
                + (
                    "table matched too: it is"
                    if orphan_only == 1
                    else "tables matched too: they are"
                )
                + " not matched only because the orphan check could not run (below)."
                if orphan_only
                else ""
            )
            + (
                f" ({len(summary.excluded_values_only_tables)} only because an excluded "
                "column holds values.)"
                if summary.excluded_values_only_tables
                else ""
            )
            + explained_note
            + _excluded_note
        ),
        warn_on_fail=fully_explained,
    )
    if summary.orphan_check_failed_tables:
        _failed = list(summary.orphan_check_failed_tables)
        _check(
            passed=False,
            label="Orphan check ran",
            detail=(
                f"The orphan check could not run for {len(_failed)} table(s): "
                f"{bounded_table_names(_failed)}. "
                + ("It is" if len(_failed) == 1 else "They are")
                + " not matched until it runs: fix what Orphan records names and re-check, "
                "or turn off Check for orphan records and re-run Validation."
            ),
        )
    if summary.orphan_count:
        _check(
            passed=False,
            label="No orphan rows",
            detail=(
                f"{summary.orphan_count} foreign key(s) have child rows with no parent row: "
                f"{bounded_table_names(summary.orphan_keys)}."
            ),
        )

    # Check 2: no mismatched records. Four distinct states:
    #   * reconciliation RAN (>=1 table) -> the real missing/extra verdict;
    #   * REQUESTED but NO table eligible, ROW_COUNT mode -> a warning, NOT a clean pass:
    #     a same-count-but-different-rows divergence is undetected, so a row-count match
    #     does not prove the record sets match (never say "turned off");
    #   * REQUESTED but NO table eligible, CHECKSUM mode -> a neutral note: PK-set
    #     reconciliation itself did not run, but the checksum value-compared every row (so
    #     a missing/extra row changes the sum and IS caught) -> the records are covered;
    #   * genuinely OFF (not requested) -> the quiet "turned off" note.
    if summary.reconcile_performed:
        _check(
            passed=summary.inconsistent_tables == 0,
            label="No missing or extra records",
            detail=(
                f"{summary.reconciled_tables} table(s) reconciled; "
                f"{summary.missing_on_target:,} record(s) missing on target, "
                f"{summary.extra_on_target:,} extra on target."
                + explained_note
            ),
            warn_on_fail=fully_explained,
        )
    elif summary.reconcile_inapplicable_for_all and not _is_checksum_mode:
        _check(
            passed=False,
            label="No missing or extra records",
            detail=(
                "Record-level reconciliation could not run for any table: none has a "
                "single-column integer primary key, so a row-count match does NOT prove "
                "the record sets match."
                + (
                    ""  # the verdict at the top says what to do and names the tables
                    if summary.ready_for_cutover and not stale
                    else " Re-run in Row count + checksum mode (it value-compares every row) "
                    "or verify these tables' records another way before cut-over. Reconcile "
                    f"inapplicable for all {len(summary.reconcile_inapplicable_tables)} "
                    f"table(s): {', '.join(summary.reconcile_inapplicable_tables)}."
                )
            ),
            warn_on_fail=True,
        )
    elif summary.reconcile_inapplicable_for_all:
        _check(
            passed=True,
            label="No missing or extra records",
            detail=(
                "Record-level PK reconciliation could not run (no single integer primary "
                "key), but the checksum value-compared every row, so a missing or extra "
                "record would change the checksum and be caught."
            ),
            neutral=True,
        )
    else:
        _check(
            passed=True,
            label="No missing or extra records",
            detail="Record-level reconciliation was turned off for this run.",
            neutral=True,
        )

    # Check 3: no table errors.
    _check(
        passed=summary.errored_tables == 0,
        label="No table errors",
        detail=(
            "Every table was compared successfully."
            if summary.errored_tables == 0
            else f"{summary.errored_tables} table(s) could not be compared."
        ),
    )

    # Check 4: source drift since the snapshot (uniform with the others). Drift is
    # not a hard failure (it is expected under live CDC), so an advanced source is
    # a warning, an undeterminable/absent watermark is neutral.
    if not drift.available or not drift.determinable:
        _check(
            passed=True,
            label="No source drift since snapshot",
            detail=drift.summary,
            neutral=True,
        )
    else:
        _check(
            passed=not drift.drifted,
            label="No source drift since snapshot",
            detail=drift.summary,
            warn_on_fail=True,
        )

    ui.label(f"As-of (consistency point): {summary.as_of}").classes(  # type: ignore[attr-defined]
        "text-xs text-gray-500"
    )

    # Honesty caveat: some columns have no byte-identical cross-engine form, so the
    # checksum omits them -- a "Data identical" pass means every OTHER column was
    # value-compared. Surfaced so the pass is not read as "every column verified" (a
    # non-key value diff confined to such a column is undetected). The set is engine-
    # dependent (a PostgreSQL source's float columns ARE compared), so the wording names
    # no type list -- ``detail`` names the actual columns.
    if summary.checksum_excluded_columns:
        detail = "; ".join(
            f"{table} ({', '.join(cols)})"
            for table, cols in summary.checksum_excluded_columns.items()
        )
        render_notice(
            ui,
            tone="info",
            header="Some columns were not value-compared",
            body=(
                "These columns have no byte-identical cross-engine text form, so the "
                "checksum omits them — a 'Data identical' result means every OTHER column "
                "was value-compared, and a non-key value difference confined to one of "
                f"these columns would not be detected. Omitted: {detail}."
            ),
        )

    # The operator's own exclusions. Distinct from the caveat above in both reason and
    # remedy -- these columns were never written to the target, so "not compared" here
    # means "there is nothing to compare". Stated because this report is the cut-over
    # sign-off artifact and a reviewer who did not tick the box has no other way to see
    # the gap; warning tone because, unlike a rendering limit, it is a permanent loss.
    if summary.migration_excluded_columns:
        _render_null_proof_notice(ui, summary, excluded_values_remedy, legacy_context)



def null_proof_lines(
    summary: ValidationSummary,
    remedy: str = "",
    *,
    legacy_remedy: str = "",
    adopted: "frozenset[tuple[str, str]]" = frozenset(),
) -> "tuple[str, str, list[str]]":
    """``(tone, header, lines)`` of the excluded-columns notice. Pure.

    One line per finding, worst tone wins (error, then warning, then info): values in a
    NULL column (a mismatch for a Full Load type), values CDC-only only warns about,
    legacy entries (their rows take the target DEFAULT), proofs not determined and
    columns not on the Aurora DSQL table; plus the proven-NULL line.
    """
    lines: list[str] = []
    tone = "info"
    if summary.excluded_values:
        tone = "error"
        for table, cols in summary.excluded_values.items():
            for column, n in sorted(cols.items()):
                lines.append(
                    f"{table}: {n:,} row(s) hold a value in {column} (expected NULL). "
                    "Usually rows appended over existing data."
                )
        if remedy:
            lines.append(remedy)
    if summary.excluded_values_warned:
        tone = "error" if tone == "error" else "warning"
        for table, cols in summary.excluded_values_warned.items():
            for column, n in sorted(cols.items()):
                lines.append(f"{table}: {n:,} row(s) hold a value in {column}.")
        if remedy and not summary.excluded_values:
            lines.append(remedy)
    if summary.null_proven:
        n_cols = sum(len(c) for c in summary.null_proven.values())
        lines.append(
            f"{n_cols} column(s) in {len(summary.null_proven)} table(s) are NULL in every "
            "row (counted in the target row-count pass): "
            + "; ".join(f"{t} ({', '.join(c)})" for t, c in summary.null_proven.items())
            + "."
        )
    for table, cols in summary.legacy_values.items():
        for column, n in sorted(cols.items()):
            origin = ("omit-only (adopted from the attached CDC stack)"
                      if (table, column) in adopted else "excluded before v0.1.562 (omit-only)")
            lines.append(
                f"{table}.{column}: {origin}; its rows hold the target DEFAULT ({n:,} "
                f"non-NULL).{' ' + legacy_remedy if legacy_remedy else ''}"
            )
    for table, cols in summary.legacy_null.items():
        for column in cols:
            origin = ("omit-only (adopted from the attached CDC stack)"
                      if (table, column) in adopted else "excluded before v0.1.562 (omit-only)")
            lines.append(f"{table}.{column}: {origin}; NULL in every row (0 non-NULL), "
                         "nothing to convert.")
    for table, reason in summary.proof_not_determined.items():
        lines.append(
            f"{table}: whether the excluded columns are NULL was not determined "
            f"({proof_reason_text(reason)})."
        )
    for table, cols in summary.proof_absent.items():
        lines.append(
            f"{table} ({', '.join(cols)}): not on the Aurora DSQL table; nothing was "
            "written."
        )
    if tone == "error":
        header = "Excluded columns hold values on Aurora DSQL"
    elif tone == "warning":
        header = "Excluded columns hold values from before CDC started"
    elif summary.null_proven and not (
        summary.legacy_values or summary.proof_not_determined
    ):
        header = "Excluded columns are NULL on Aurora DSQL"
    else:
        header = "Some columns were excluded from the migration"
    return tone, header, lines


def _render_null_proof_notice(
    ui: object, summary: ValidationSummary, remedy: str,
    legacy_context: "tuple[str, frozenset]" = ("", frozenset()),
) -> None:
    """The excluded-columns notice: what was not written, and the NULL proof."""
    tone, header, lines = null_proof_lines(
        summary, remedy, legacy_remedy=legacy_context[0], adopted=legacy_context[1])
    detail = "; ".join(
        f"{table} ({', '.join(cols)})"
        for table, cols in summary.migration_excluded_columns.items()
    )
    render_notice(
        ui,
        tone=tone,
        header=header,
        body=(
            "These columns are not written by the tool, so they are not value-compared. "
            f"Excluded: {detail}. " + " ".join(lines)
        ).strip(),
    )


def _readiness_explainer(
    diagnose_provider, summary, drift, label: str, detail: str, *, identity_open: str = ""
):
    """The "Explain with AI" opener for ONE cut-over readiness check, or ``None``.

    ``None`` when AI Assist is off (no provider), so the row renders no action. The chat
    is scoped to the RUN, not a table: every readiness check is a run-level roll-up (Data
    identical spans all tables, drift is the source as a whole), so the run's facts are
    the right context -- led by the check itself so the answer is about THIS check, not a
    general run diagnosis. Each check gets its own ``scope_id`` so its conversation is
    kept apart from the others and from the whole-run "Diagnose with AI".
    """
    if diagnose_provider is None:
        return None

    def _open(status: str) -> None:
        diagnose_provider(
            title="AI DBA",
            subtitle=f"{label} · cut-over readiness",
            first_question=(
                f'The cut-over readiness check "{label}" is {status}. Why, does it '
                "block cut-over, and exactly what should I do about it?"
            ),
            facts=_readiness_check_facts(
                label, status, detail, summary, drift, identity_open=identity_open
            ),
            # Its own scope, not "run": a check can be amber on a run where every table
            # matched, and the "run" prompt presumes a mismatch to resolve.
            scope="readiness",
            scope_id=f"validation:readiness:{_readiness_slug(label)}",
            chip=f"Readiness · {label}",
        )

    return _open


def _readiness_slug(label: str) -> str:
    """A stable, URL-safe id fragment for a readiness check label."""
    return "-".join("".join(c if c.isalnum() else " " for c in label.lower()).split())


def _readiness_check_facts(
    label: str, status: str, detail: str, summary, drift, *, identity_open: str = ""
) -> str:
    """Credential-free facts for one readiness check's AI chat.

    The check's own label, status and the EXACT detail line on screen come first, then the
    run roll-up (:func:`_validation_run_facts`) as context. No row values (Property 7).
    """
    # The chip colour is NOT the go/no-go: an amber "Heads-up" can still close the cut-over
    # gate (a difference fully explained by rows the migration dropped leaves the run a
    # mismatch), so the facts state the run's actual readiness instead of implying
    # "amber = non-blocking" -- that premise was false and the seed question asks exactly
    # "does it block cut-over".
    meaning = "red — a failed check" if status == "Failed" else "amber — flagged for review"
    lines = [
        f"Readiness check: {label}",
        f"Status: {status} ({meaning})",
        f"What the report states for this check: {detail}",
        "Overall cut-over readiness for this run: "
        + ("READY" if summary.ready_for_cutover and not identity_open else "NOT ready"),
    ]
    if identity_open:
        # The tables can match and the run still not be ready, as the verdict above says.
        lines.append(_identity_open_sentence(identity_open))
    # When the whole difference is rows the migration already dropped, the per-check detail
    # omits that cause (a lead-in above the checks states it once), so the chat would get
    # an amber check with no reason. Carry it explicitly.
    if summary.quarantine_explained_tables:
        lines.append(
            "Rows the migration knowingly dropped (quarantined, e.g. over DSQL's 1 MiB "
            f"per-value limit): {summary.quarantine_explained_rows} in "
            f"{', '.join(summary.quarantine_explained_tables)}; for "
            f"{'every' if summary.unexplained_mismatched_tables == 0 else 'some'} "
            "affected table the difference is exactly those rows."
        )
    lines += ["Run context:", _validation_run_facts(summary, drift)]
    return "\n".join(lines)

def _render_check_row(
    ui: object,
    *,
    passed: bool,
    label: str,
    detail: str,
    neutral: bool = False,
    warn_on_fail: bool = False,
    on_explain=None,
) -> None:
    """Render one readiness check as an icon + bold label + status chip + detail.

    ``neutral`` renders a quiet "Not run / N/A" row; ``warn_on_fail`` renders a
    failed check as a non-blocking amber warning (used for drift) rather than a
    blocking red failure.

    ``on_explain`` (AI Assist on) adds an "Explain with AI" action to a row that is NOT
    green -- ``Failed`` or ``Heads-up`` -- and is called with that status word. A
    ``Passed`` or ``N/A`` row never gets one: there is nothing to diagnose, and offering it
    there would dilute the signal the action carries on the rows that do need attention.
    """
    if neutral:
        icon, color, tone, status = "remove_circle_outline", "grey-6", "neutral", "N/A"
    elif passed:
        icon, color, tone, status = "check_circle", "green-6", "ok", "Passed"
    elif warn_on_fail:
        icon, color, tone, status = "warning", "amber-6", "reconnect", "Heads-up"
    else:
        icon, color, tone, status = "cancel", "red-6", "bad", "Failed"
    explainable = on_explain is not None and status in ("Failed", "Heads-up")
    with ui.row().classes("items-start gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
        ui.icon(icon, color=color).classes("text-lg mt-0.5")  # type: ignore[attr-defined]
        with ui.column().classes("gap-0 min-w-0 flex-1"):  # type: ignore[attr-defined]
            with ui.row().classes("items-center gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                ui.label(label).classes("text-sm font-semibold text-gray-900")  # type: ignore[attr-defined]
                ui.label(status).classes(  # type: ignore[attr-defined]
                    "text-xs " + badge_classes(tone)
                )
                if explainable:
                    # Same placement + style as the per-table "Explain with AI" in "Tables
                    # needing attention", so the two read as one action.
                    ui.space()  # type: ignore[attr-defined]
                    ui.button(  # type: ignore[attr-defined]
                        "Explain with AI",
                        icon="auto_awesome",
                        on_click=lambda _e=None, _s=status: on_explain(_s),
                    ).props("flat dense no-caps size=sm color=indigo-6")
            ui.label(detail).classes("text-xs text-gray-600")  # type: ignore[attr-defined]


def _render_failing_tables(
    ui: object,
    report: ValidationReport,
    summary: ValidationSummary,
    drift: "Optional[DriftDisplay]" = None,
    *,
    diagnose_provider=None,
    recheck_provider=None,
    rechecking_tables: "Sequence[str]" = (),
    checksum_trigger_lines: "Optional[Mapping[str, str]]" = None,
) -> None:
    """Surface the failing tables (chips) + WHICH rows diverge (sample PKs).

    The core triage aid for a no-go: instead of scanning the whole per-table
    table, the reviewer sees exactly which tables need attention and, for each, a
    short explanation plus example diverging primary keys (from reconciliation /
    the dev row-diff sample). When AI Assist is on, each failing table gets an
    "Explain with AI" button (``diagnose_provider``). Nothing renders when every
    table passed.

    ``recheck_provider`` (when given) adds the re-validate actions: one per table
    plus a "Re-check all" for the whole failing set, so a fixed table can be
    re-confirmed without re-running the entire comparison. Tables named in
    ``rechecking_tables`` render as busy instead of offering the action.
    ``checksum_trigger_lines`` adds the trigger line of a table whose CHECKSUM differs.
    """
    trigger_lines = checksum_trigger_lines or {}
    failed = [
        item
        for item in report.items
        if item.error is not None or not item.matched
    ]
    if not failed:
        return
    busy = {name for name in rechecking_tables}
    with _section(
        ui, icon="error_outline", title=f"Tables needing attention ({len(failed)})"
    ):
        # Re-check the whole failing set in one click -- the common move after a
        # backfill. Offered only when more than one table failed (for a single
        # table the per-row action already is "re-check all").
        if recheck_provider is not None and len(failed) > 1:
            with ui.row().classes("items-center gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                names = [item.table for item in failed]
                ui.button(  # type: ignore[attr-defined]
                    f"Re-check all {len(failed)} tables",
                    icon="refresh",
                    on_click=lambda _e=None, _n=names: recheck_provider(_n),
                ).props("outline no-caps size=sm color=primary")
                ui.label(  # type: ignore[attr-defined]
                    "Re-compares only these tables and updates their rows in this "
                    "report."
                ).classes("text-xs text-gray-500")
        for item in failed:
            _render_failing_table(
                ui, item,
                diagnose_provider=diagnose_provider,
                recheck_provider=recheck_provider,
                busy=item.table in busy,
                trigger_line=(
                    trigger_lines.get(item.table)
                    if item.checksum_match is False and item.row_count_match
                    else None
                ),
            )


def _render_failing_table(
    ui: object,
    item: TableValidationResult,
    *,
    diagnose_provider=None,
    recheck_provider=None,
    busy: bool = False,
    trigger_line: Optional[str] = None,
) -> None:
    """Render one failing table: name + reason + example diverging PKs (+ actions).

    ``busy`` renders the inline "Re-checking…" state for a table whose re-check is
    in flight (the action is not offered again while it runs). ``trigger_line`` (the
    Aurora DSQL triggers on a table whose CHECKSUM differs) follows the reasons, in
    their style: a likely cause, not a verdict.
    """
    icon, color, _ = STATE_TONES[_table_result(item)[1]]
    with ui.row().classes("items-start gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
        ui.icon(icon, color=color).classes("text-base mt-0.5")  # type: ignore[attr-defined]
        with ui.column().classes("gap-0 min-w-0 flex-1"):  # type: ignore[attr-defined]
            with ui.row().classes("items-center gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                ui.label(item.table).classes(  # type: ignore[attr-defined]
                    "text-sm font-semibold text-gray-900 font-mono break-all"
                )
                ui.space()  # type: ignore[attr-defined]
                if busy:
                    ui.spinner(size="sm")  # type: ignore[attr-defined]
                    ui.label("Re-checking…").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-600"
                    )
                elif recheck_provider is not None:
                    ui.button(  # type: ignore[attr-defined]
                        "Re-check",
                        icon="refresh",
                        on_click=lambda _e=None, _n=item.table: recheck_provider(
                            [_n]
                        ),
                    ).props("flat dense no-caps size=sm color=primary").tooltip(
                        "Re-compare only this table (same options as this run) and "
                        "update its row in this report."
                    )
                if diagnose_provider is not None:
                    ui.button(  # type: ignore[attr-defined]
                        "Explain with AI",
                        icon="auto_awesome",
                        on_click=lambda _e=None, _it=item: diagnose_provider(
                            title="AI DBA",
                            subtitle=f"{_it.table} · table",
                            first_question=(
                                f"Why does `{_it.table}` not match, and exactly how "
                                "do I fix it?"
                            ),
                            facts=_validation_table_facts(_it),
                            scope="table",
                            # Without this the run-wide tools make the answer cover
                            # every mismatched table, not the one that was clicked.
                            table=_it.table,
                            scope_id=f"validation:{_it.table}",
                            chip=f"Validation · {_it.table}",
                        ),
                    ).props("flat dense no-caps size=sm color=indigo-6")
            for line in _failure_reasons(item) + ([trigger_line] if trigger_line else []):
                ui.label(line).classes("text-xs text-gray-600")  # type: ignore[attr-defined]
            for label, pks, truncated in _sample_pk_lines(item):
                if not pks:
                    continue
                shown = ", ".join(pks)
                suffix = " …(more)" if truncated else ""
                ui.label(f"{label}: {shown}{suffix}").classes(  # type: ignore[attr-defined]
                    "text-[11px] text-gray-500 font-mono break-all"
                )


def _validation_table_facts(item: TableValidationResult) -> str:
    """Build the credential-free fact block for ONE failing table's AI chat.

    Counts, the match flags, a missing/extra SUMMARY (counts + a SHORT PK sample
    as a hint, never the full row set), and any per-table error -- the same facts
    shown on screen, formatted for grounding. No row values (Property 7): an error
    keeps its reason without the value it quotes.
    """
    from dsql_migrator.ui.ai_tools import ai_safe_error_text

    lines = [
        f"Table: {item.table}",
        f"Source row count: {item.source_row_count:,}",
        f"Target row count: {item.target_row_count:,}",
        f"Row counts match: {item.row_count_match}",
    ]
    if item.error is not None:
        lines.append(f"Could not be compared (error): {ai_safe_error_text(item.error)}")
    if item.checksum_match is not None:
        lines.append(f"Checksum match: {item.checksum_match}")
    if item.orphan_check_error:
        lines.append(
            f"Orphan check could not run (so the table is not matched): "
            f"{ai_safe_error_text(item.orphan_check_error)}"
        )
    if item.deep_checks_skipped:
        lines.append(
            "Deep checks (checksum / reconciliation) were skipped (fast sweep, "
            "counts matched)."
        )
    if item.proof_state == "complete" and item.excluded_nonnull_counts:
        lines.append(
            "Excluded columns, rows holding a value (expected 0): "
            + ", ".join(f"{c}={n}" for c, n in sorted(item.excluded_nonnull_counts.items()))
            + (" (a mismatch for this migration type)" if item.excluded_values_block else "")
        )
    elif item.proof_state == "not_determined":
        lines.append(
            "Excluded columns NULL: not determined "
            f"({proof_reason_text(item.proof_reason)})."
        )
    rec = item.reconcile
    if rec is not None:
        lines.append(
            f"Record reconciliation: {rec.missing_on_target:,} missing on target, "
            f"{rec.extra_on_target:,} extra on target (PK column {rec.pk_column})."
        )
        miss = list(getattr(rec, "missing_sample", []) or [])[:_FACTS_PK_SAMPLE]
        extra = list(getattr(rec, "extra_sample", []) or [])[:_FACTS_PK_SAMPLE]
        if miss:
            lines.append(f"Example missing PKs: {', '.join(map(str, miss))}")
        if extra:
            lines.append(f"Example extra PKs: {', '.join(map(str, extra))}")
    return "\n".join(lines)


def _validation_run_facts(summary: ValidationSummary, drift: DriftDisplay) -> str:
    """Build the credential-free fact block for the whole-run AI diagnosis.

    Roll-up counts (matched/mismatched, missing/extra totals, errored tables),
    whether reconciliation ran, and the drift signal -- enough for the model to
    judge lag vs standing gap vs extra rows and recommend recovery. No row values.
    """
    lines = [
        f"Tables total: {summary.total_tables}",
        f"Matched: {summary.matched_tables}; mismatched: {summary.mismatched_tables}",
        f"Comparison mode: {summary.mode}",
        f"Reconciliation ran: {summary.reconcile_performed}",
        f"Records missing on target (total): {summary.missing_on_target:,}",
        f"Records extra on target (total): {summary.extra_on_target:,}",
        f"Tables that errored: {summary.errored_tables}",
        f"As-of (consistency point): {summary.as_of}",
    ]
    if summary.failed_tables:
        shown = ", ".join(summary.failed_tables[:10])
        more = "" if len(summary.failed_tables) <= 10 else " …(more)"
        lines.append(f"Failing tables: {shown}{more}")
    if summary.errored_table_names:
        lines.append(
            "Could not be compared (an error, so no difference was found; fix the cause and "
            f"re-check, nothing to backfill): {', '.join(summary.errored_table_names[:10])}"
        )
    if summary.orphan_keys:
        lines.append(
            "Foreign keys with orphan rows (a reload of the same rows does not fix them): "
            f"{'; '.join(summary.orphan_keys[:10])}"
        )
    if summary.orphan_check_only_tables:
        # G141: so the diagnosis never prescribes a reload for them.
        lines.append(
            "Not matched only because their orphan check could not run (their comparison "
            "matched; nothing to backfill): "
            f"{', '.join(summary.orphan_check_only_tables[:10])}"
        )
    if summary.migration_excluded_columns:
        lines.append(f"Excluded columns: {_proof_clause(summary)}")
    if drift.available:
        if not drift.determinable and drift.postgres_source:
            lines.append(
                "Source changes since snapshot: not determined (a PostgreSQL source's WAL "
                "LSN advances even when idle, so it is not compared)."
            )
        elif not drift.determinable:
            lines.append(
                "Source changes since snapshot: undeterminable (no comparable MySQL "
                "GTID or binlog position to compare)."
            )
        else:
            lines.append(
                "Drift since snapshot: source HAS advanced (likely still live)."
                if drift.drifted
                else "Drift since snapshot: none (source unchanged since snapshot)."
            )
    return "\n".join(lines)


def _failure_reasons(item: TableValidationResult) -> list[str]:
    """Return human reasons this table failed (error / counts / records)."""
    if item.error is not None:
        return [f"Could not be compared: {item.error}"]
    reasons: list[str] = []
    if not item.row_count_match:
        reasons.append(
            f"Row count differs — source {item.source_row_count:,}, "
            f"target {item.target_row_count:,}."
        )
        # ATTRIBUTE the shortfall when the migration is known to have dropped exactly
        # that many rows. Without this the operator was told (by the manual, no less) to
        # cross-check the deficit against the Full Load error log by hand -- information
        # the tool already had. Requires an EXACT match: a table 4 rows short that
        # dropped 1 still has 3 rows unaccounted for, and calling that "expected" would
        # let real loss through the one check meant to catch it.
        if item.deficit_explained_by_quarantine:
            row_noun = "row was" if item.rows_quarantined == 1 else "rows were"
            reasons.append(
                f"Fully explained: {item.rows_quarantined:,} {row_noun} permanently "
                "dropped during the migration (a value DSQL could not store, e.g. over "
                "its ~1 MiB per-value limit) — this deficit is expected, not new data "
                "loss. Fix the source value(s) and reload that table to close it."
            )
        elif item.rows_quarantined > 0 and (
            unexplained := (
                item.deficit if item.reconcile is None else item.reconcile.missing_on_target
            ) - item.rows_quarantined
        ) > 0:
            reasons.append(
                f"Partly explained: {item.rows_quarantined:,} row(s) were permanently "
                f"dropped during the migration, but {unexplained:,} more are missing "
                "and are NOT accounted for — investigate those."
            )
    # Only when the counts match: a CHECKSUM comparison checksums a table whose counts
    # differ too, and its count reason above already says what differs.
    if item.checksum_match is False and item.row_count_match:
        reasons.append("Checksum differs (row counts equal, but data is not).")
    if item.excluded_values_block:
        values = ", ".join(
            f"{c} ({n:,} rows)" for c, n in sorted(item.excluded_nonnull_counts.items()) if n
        )
        reasons.append(
            f"Excluded column(s) hold values, expected NULL in every row: {values}."
        )
    reconcile = item.reconcile
    if reconcile is not None and not reconcile.consistent:
        reasons.append(
            f"{reconcile.missing_on_target:,} record(s) missing on target, "
            f"{reconcile.extra_on_target:,} extra on target."
        )
    if item.orphan_check_error:
        # G140: beside the comparison's own reasons above, never instead of them.
        reasons.append(
            f"The orphan check could not run: {item.orphan_check_error}. Its orphan rows "
            "were not counted, so the table is not matched (see Orphan records)."
        )
    if not reasons:
        reasons.append("Did not match.")
    return reasons


def _sample_pk_lines(
    item: TableValidationResult,
) -> list[tuple[str, list[str], bool]]:
    """Return ``(label, pk_values, truncated)`` example-PK lines for a table.

    Prefers the full reconciliation's missing/extra PK samples (Property 7: PK
    values only); falls back to the dev row-diff sample's PKs when present. Empty
    when the table carries no PK-level samples (e.g. a composite-PK table, or a
    checksum-only mismatch).
    """
    lines: list[tuple[str, list[str], bool]] = []
    reconcile = item.reconcile
    if reconcile is not None:
        if reconcile.missing_sample:
            lines.append(
                (
                    f"Missing on target (pk {reconcile.pk_column})",
                    list(reconcile.missing_sample),
                    reconcile.sample_truncated,
                )
            )
        if reconcile.extra_sample:
            lines.append(
                (
                    f"Extra on target (pk {reconcile.pk_column})",
                    list(reconcile.extra_sample),
                    reconcile.sample_truncated,
                )
            )
    sample = item.row_diff_sample
    if not lines and sample is not None and sample.findings:
        pks = [f.pk for f in sample.findings]
        lines.append((f"Diverging rows (pk {sample.pk_column})", pks, sample.truncated))
    return lines


def _cell(text: str, tone: str) -> dict[str, str]:
    """A state in a cell of the result table: what ``design.render_state`` shows of one."""
    icon, color, text_class = STATE_TONES[tone]
    return {"text": text, "icon": icon, "color": color, "text_class": text_class}


def _table_result(item: TableValidationResult) -> "tuple[str, str]":
    """``(word, tone)`` of one table, as the verdict names and weighs it. Pure.

    A table whose comparison or orphan check did not finish is not one that differs, and rows
    that the load already reported as dropped are not a new difference.
    """
    if item.error is not None:
        return "Could not be compared", "warning"
    if item.matched:
        return "Match", "ok"
    if item.orphan_check_only:
        return "Orphan check could not run", "warning"
    if item.deficit_explained_by_quarantine:
        return "Missing rows explained", "warning"
    return "Differs", "bad"


# The order of the rows: what differs first, then what is still open.
_RESULT_ORDER = {"bad": 0, "warning": 1, "ok": 2}

# A table cell that holds a :func:`_cell`. It wraps, but only between words: that leaves the
# figures beside it the room they need.
_STATE_CELL = r"""
<q-td :props="props">
  <div v-if="props.row[props.col.name]" class="row items-center no-wrap" style="gap:4px">
    <q-icon :name="props.row[props.col.name].icon" :color="props.row[props.col.name].color"
            size="16px" />
    <span :class="props.row[props.col.name].text_class"
          style="white-space:normal; overflow-wrap:normal">
      {{ props.row[props.col.name].text }}
    </span>
  </div>
  <span v-else>—</span>
</q-td>
"""


def _state_column(name: str, label: str, **options: object) -> dict[str, object]:
    """A column of :func:`_cell` states; the filter box finds a row by the words in it."""
    return {
        "name": name, "label": label, ":field": f"row => (row.{name} || {{}}).text",
        "align": "left", **options,
    }


def _render_tables(
    ui: object,
    report: ValidationReport,
    *,
    recheck_provider=None,
    rechecking_tables: "Sequence[str]" = (),
) -> None:
    """Render the per-table comparison results, sortable + filterable (6.1, 6.2).

    Tables that differ come first, and a search box filters to a table name or a
    status, so a reviewer can isolate problems instead of scrolling. A status is an
    icon and a word, and counts are thousands-separated.

    ``recheck_provider`` (when given) also lets the fast-sweep footnote offer a
    deep re-check of the tables that were verified by ROW COUNT only -- the one
    "passing" case where re-validating is genuinely useful, since those tables were
    never checksum/record-compared.
    """
    if not report.items:
        ui.label("No tables compared.").classes("text-sm text-gray-500")  # type: ignore[attr-defined]
        return

    columns = [
        {"name": "table", "label": "Table", "field": "table", "align": "left",
         "sortable": True},
        {"name": "source_rows", "label": "Source rows", "field": "source_rows",
         "align": "right", "sortable": True},
        {"name": "target_rows", "label": "Target rows", "field": "target_rows",
         "align": "right", "sortable": True},
        _state_column("row_count", "Row count"),
        _state_column("checksum", "Checksum"),
        {"name": "missing", "label": "Missing", "field": "missing",
         "align": "right", "sortable": True},
        {"name": "extra", "label": "Extra", "field": "extra",
         "align": "right", "sortable": True},
        _state_column(
            "result", "Result", sortable=True,
            **{":sort": "(a, b, rowA, rowB) => rowA.result_sort - rowB.result_sort"},
        ),
    ]
    # The excluded-columns proof, only when some table carries one (a render without
    # exclusions is unchanged).
    has_proof = any(
        item.proof_state is not None or item.proof_absent_columns for item in report.items
    )
    if has_proof:
        columns.insert(-1, _state_column("excluded", "Excluded"))
    rows = [_table_row(item) for item in report.items]
    if has_proof:
        for row, item in zip(rows, report.items):
            row["excluded"] = _excluded_cell(item)
    rows.sort(key=lambda row: row["result_sort"])
    fit_table_css(ui)
    table = ui.table(  # type: ignore[attr-defined]
        columns=columns,
        rows=rows,
        row_key="table",
        pagination=20,
    ).classes(f"w-full {FIT_TABLE_CLASS}")
    # Search box filters by any visible value (table name or status text).
    with table.add_slot("top-left"):  # type: ignore[attr-defined]
        ui.input(placeholder="Filter tables…").props(  # type: ignore[attr-defined]
            "dense outlined clearable"
        ).classes("min-w-64").bind_value(table, "filter")
    for column in columns:
        if ":field" in column:
            table.add_slot(f"body-cell-{column['name']}", _STATE_CELL)  # type: ignore[attr-defined]
    # Footnote: explain the "n/a" missing/extra cells when reconciliation ran but
    # could not cover every table (composite / non-integer PK).
    skipped = reconcile_skipped_tables(report)
    if skipped:
        # Mode-aware: in ROW_COUNT mode no checksum runs, so those tables are verified
        # by COUNT ALONE -- saying "count/checksum" would overstate what was checked
        # (audit finding C6). Only CHECKSUM mode value-compares them.
        _by = (
            "count and checksum"
            if str(report.mode).upper().endswith("CHECKSUM")
            else "row count only (no value comparison in this mode)"
        )
        ui.label(  # type: ignore[attr-defined]
            f"“n/a” in Missing/Extra: {len(skipped)} table(s) have a composite or "
            f"non-integer primary key, so they are compared by {_by} "
            "(record-level reconciliation needs a key of one integer column, or one MySQL "
            "binary column changed to uuid)."
        ).classes("text-xs text-gray-500")
    # Fast sweep honesty: tables whose counts matched were NOT deep-checked, so the
    # operator knows the "match" for them is by row count, not a proven identical
    # row set. An info notice (expected state), not a warning.
    count_only = count_verified_tables(report)
    if count_only:
        # Whether a deep re-check would actually add a check (a checksum or a record
        # reconciliation). In a ROW_COUNT-mode report with no reconciliation there is
        # nothing deeper to run, so we keep the plain "turn off Fast sweep and re-run"
        # advice instead of offering a no-op button.
        deepen = recheck_provider is not None and deep_recheck_adds_checks(report)
        busy = {name for name in rechecking_tables}
        pending = [name for name in count_only if name not in busy]
        render_notice(
            ui,
            tone="info",
            header=(
                f"{len(count_only)} table(s) verified by row count only "
                "(fast sweep)"
            ),
            body=(
                "Fast sweep skipped the checksum / record reconciliation for tables "
                "whose row counts matched, so those are confirmed equal by count but "
                "not proven row-for-row identical. "
                + (
                    "Deep-check them below without re-running the whole validation."
                    if deepen
                    else
                    "For a full record-level guarantee before cut-over, turn off "
                    "Fast sweep and re-run."
                )
            ),
        )
        if deepen:
            with ui.row().classes("items-center gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                if pending:
                    ui.button(  # type: ignore[attr-defined]
                        f"Deep-check {len(pending)} count-only table(s)",
                        icon="fact_check",
                        on_click=lambda _e=None, _n=list(pending): recheck_provider(
                            _n
                        ),
                    ).props("outline no-caps size=sm color=primary").tooltip(
                        "Re-compare these tables with the checksum / record "
                        "reconciliation this run skipped, and update their rows here."
                    )
                else:
                    ui.spinner(size="sm")  # type: ignore[attr-defined]
                    ui.label("Deep-checking…").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-600"
                    )


def _table_row(item: TableValidationResult) -> dict[str, object]:
    """Build one per-table row, with state cells + sortable scalars."""
    word, tone = _table_result(item)
    row = {"table": item.table, "result": _cell(word, tone), "result_sort": _RESULT_ORDER[tone]}
    if item.error is not None:
        # An errored table cannot offer counts.
        return {
            **row,
            "source_rows": "—",
            "target_rows": "—",
            "row_count": _compared_cell(None, tone),
            "checksum": _compared_cell(None, tone),
            "missing": "—",
            "extra": "—",
        }
    return {
        **row,
        "source_rows": f"{item.source_row_count:,}",
        "target_rows": f"{item.target_row_count:,}",
        "row_count": _compared_cell(item.row_count_match, tone),
        "checksum": _compared_cell(item.checksum_match, tone),
        "missing": _reconcile_cell(item, "missing"),
        "extra": _reconcile_cell(item, "extra"),
    }


def _compared_cell(equal: Optional[bool], tone: str) -> dict[str, str]:
    """What one comparison of a table found; ``None``: it did not run. A difference weighs
    what the result of the table does (``tone``)."""
    if equal is None:
        return _cell("Not compared", "neutral")
    return _cell("Match", "ok") if equal else _cell("Differs", tone)


def _excluded_cell(item: TableValidationResult) -> object:
    """The per-table excluded-columns proof (``None`` renders as a dash)."""
    if item.proof_state == "not_determined":
        return _cell("Not determined", "neutral")
    if item.proof_state == "complete":
        values = sum(item.excluded_nonnull_counts.values())
        if values:
            return _cell(
                f"{values:,} non-NULL", "bad" if item.excluded_values_block else "warning"
            )
        if item.excluded_nonnull_counts:
            return _cell("NULL", "ok")
        if any(item.legacy_nonnull_counts.values()):
            return _cell("DEFAULT (legacy)", "neutral")
        if item.legacy_nonnull_counts:
            return _cell("NULL", "ok")
    return None


def _reconcile_cell(item: TableValidationResult, which: str) -> object:
    """Return the missing/extra reconciliation cell (``n/a`` when not reconciled)."""
    if item.reconcile is None:
        return "n/a"
    value = (
        item.reconcile.missing_on_target
        if which == "missing"
        else item.reconcile.extra_on_target
    )
    return f"{value:,}"


def _render_orphans(ui: object, report: ValidationReport) -> None:
    """Render the orphan-record findings, if the orphan check was performed."""
    if not report.orphan_check_performed:
        return
    with _section(ui, icon="link_off", title="Orphan records"):
        failed = [item for item in report.items if item.orphan_check_error]
        if failed:
            # G140: the check itself failed, so these tables are not matched (blocking);
            # their comparison's counts and verdicts stay in the per-table results.
            render_notice(
                ui,
                tone="error",
                header=f"The orphan check could not run for {len(failed)} table(s)",
                body=(
                    "; ".join(f"{item.table}: {item.orphan_check_error}" for item in failed[:5])
                    + (f" and {len(failed) - 5} more" if len(failed) > 5 else "")
                    + ". Their orphan rows were not counted, so those tables are not matched "
                    "until the check runs: fix what the error names on Aurora DSQL and "
                    "re-check the table, or turn off Check for orphan records and re-run "
                    "Validation. Each table's own comparison is in Per-table results."
                ),
            )
        unchecked = list(report.orphan_unchecked)
        if unchecked:
            # Not a verdict (it changes no match): there is no parent to count against.
            render_notice(
                ui,
                tone="warning",
                header=f"{len(unchecked)} foreign key(s) not checked",
                body=(
                    "; ".join(
                        f"{fk.table}.{fk.foreign_key} -> {fk.referenced_table}"
                        for fk in unchecked[:5]
                    )
                    + (f" and {len(unchecked) - 5} more" if len(unchecked) > 5 else "")
                    + ": the parent table is not on Aurora DSQL, so their orphan rows "
                    "could not be counted, and the keys cannot be applied there either. "
                    "Migrate the parent table, or turn off Preserve foreign keys in Schema "
                    "Conversion if you do not want foreign keys on Aurora DSQL (this applies "
                    "to all of them)."
                ),
            )
        if not report.orphan_findings:
            ui.label(  # type: ignore[attr-defined]
                "No orphan records found in the foreign keys that were checked."
                if unchecked or failed
                else "No orphan records found."
            ).classes("text-sm text-gray-500")
            return
        columns = [
            {"name": "table", "label": "Table", "field": "table", "align": "left"},
            {"name": "foreign_key", "label": "Foreign key", "field": "foreign_key"},
            {
                "name": "referenced_table",
                "label": "Referenced table",
                "field": "referenced_table",
                "align": "left",
            },
            {"name": "orphan_count", "label": "Orphans", "field": "orphan_count",
             "align": "right"},
        ]
        rows = [
            {
                "table": finding.table,
                "foreign_key": finding.foreign_key,
                "referenced_table": finding.referenced_table,
                "orphan_count": f"{finding.orphan_count:,}",
            }
            for finding in report.orphan_findings
        ]
        ui.table(columns=columns, rows=rows).classes("w-full")  # type: ignore[attr-defined]


def drift_verdict(
    drift: DriftDisplay, *, cdc: Optional[CdcShown]
) -> tuple[str, str, str]:
    """Return the ``(tone, header, body)`` notice for the drift section.

    The raw fact -- "the source GTID differs from the watermark" -- is not what the
    user needs; what they need is whether it threatens the cut-over, and THAT depends
    on whether CDC is replicating: ``cdc``, its state now, or ``None`` in a migration
    without CDC. Per the design system's severity calibration an expected state is
    ``info``, never ``warning``.

    * drift, CDC streams -> ``info``: normal, CDC is carrying those writes across.
    * drift, CDC unread  -> ``info``: nothing tells whether CDC carries them.
    * drift, CDC does not copy, or no CDC -> ``warning``: real, non-blocking --
      post-snapshot writes are NOT on the target, so a cut-over now would lose them
      (``info`` while CDC is about to start: nothing is wrong).
    * no drift           -> ``success``: the comparison is still current.
    * undeterminable     -> ``info``: no comparable coordinate; say what to do
      instead of alarming.

    Pure, so the calibration is unit-testable without NiceGUI.
    """
    if not drift.available:
        # No watermark at all: the run compared against the LIVE source, so there is
        # no consistency point to have drifted from. Distinguished from the
        # GTID-missing case below -- naming a GTID here would misdescribe the cause.
        return (
            "info",
            "Compared against the live source (no snapshot)",
            "This run had no export watermark, so it compared against the source as "
            "it was during the run rather than as-of a consistency point. For a "
            "definitive pre-cut-over check, freeze source writes and re-validate.",
        )
    if not drift.determinable and drift.postgres_source:
        return (
            "info",
            "Could not tell whether the source changed",
            "On a PostgreSQL source this run does not compare WAL positions: an idle "
            "PostgreSQL source advances its WAL LSN on its own (autovacuum, checkpoints), "
            "so the comparison would report changes nobody made. Freeze source writes and "
            "re-validate for a definitive pre-cut-over check.",
        )
    if not drift.determinable:
        return (
            "info",
            "Could not tell whether the source changed",
            "The source did not report a comparable MySQL GTID or binlog position, so this "
            "run cannot tell whether the source changed after the snapshot. Freeze source "
            "writes and re-validate for a definitive pre-cut-over check.",
        )
    if not drift.drifted:
        return (
            "success",
            "No source changes since the snapshot",
            "The source has not advanced since the consistency point, so this "
            "comparison still reflects the live source.",
        )
    if cdc is CdcShown.STREAMING:
        return (
            "info",
            "Source has advanced since the snapshot — expected with CDC",
            "New writes have landed on the source since the consistency point. CDC "
            "is replicating them to the target, so this is the normal steady state, "
            "not a gap.",
        )
    if cdc is CdcShown.UNREAD:
        return (
            "info",
            "Source has advanced since the snapshot",
            "New writes have landed on the source since the consistency point. Whether CDC "
            "copies them to the target is not known: its state is not read yet. Open the Data "
            "Migration step to read it. Before the final cut-over check, freeze source writes "
            "and let CDC drain, then re-validate.",
        )
    if cdc is not None:
        return (
            "info" if cdc in (CdcShown.STARTS_BY_ITSELF, CdcShown.STARTING) else "warning",
            "Source has advanced since the snapshot — not replicated now",
            "New writes have landed on the source since the consistency point, and CDC copies "
            "none now. Writes that it has not copied are NOT on the target: cutting over now "
            "would lose them. See the note about CDC above. When CDC streams and has caught "
            "up, re-validate.",
        )
    return (
        "warning",
        "Source has advanced since the snapshot — not replicated",
        "New writes have landed on the source since the consistency point, and this "
        "migration has no CDC stream carrying them to the target. Those rows are "
        "therefore NOT on the target: cutting over now would lose them. Re-run the "
        "data migration (or freeze source writes and re-validate) before cut-over.",
    )


def _render_drift(ui: object, drift: DriftDisplay, *, cdc: Optional[CdcShown] = None) -> None:
    """Render the drift-since-watermark verdict, with the GTIDs as opt-in detail.

    The verdict notice carries the meaning (see :func:`drift_verdict`). The raw GTID
    pair is diagnostic -- the values cannot be read as "how far behind" (GTIDs are
    not a distance) and every actionable conclusion is already in the notice -- so it
    is collapsed rather than presented as the primary content.
    """
    tone, header, body = drift_verdict(drift, cdc=cdc)
    render_notice(ui, tone=tone, header=header, body=body)
    with ui.expansion(  # type: ignore[attr-defined]
        "Technical detail (replication coordinates)", icon="fingerprint"
    ).classes("w-full").props("dense expand-separator"):
        columns = [
            {"name": "field", "label": "Field", "field": "field", "align": "left"},
            {"name": "value", "label": "Value", "field": "value", "align": "left"},
        ]
        # Lead with the coordinate that ANSWERED the question, and label it as such.
        # Listing GTIDs first when the verdict came from binlog positions (the normal
        # case on RDS MySQL, where GTID is off) put two "unavailable" rows at the top
        # and buried the evidence that was actually used.
        if drift.basis == "binlog":
            rows = [
                {
                    "field": "Compared using",
                    "value": "Binlog position (GTID not enabled on the source)",
                },
                {"field": "At snapshot", "value": drift.watermark_binlog},
                {"field": "Now", "value": drift.current_binlog},
            ]
        elif drift.basis == "gtid":
            rows = [
                {"field": "Compared using", "value": "GTID"},
                {"field": "At snapshot", "value": drift.watermark_gtid},
                {"field": "Now", "value": drift.current_gtid},
            ]
        else:
            # Undeterminable (no comparable coordinate). A PostgreSQL source always
            # lands here (drift-by-WAL-LSN is not computed), so listing four
            # "unavailable" MySQL GTID/binlog rows is misleading noise -- show a single
            # source-neutral row instead.
            rows = [
                {
                    "field": "Compared using",
                    "value": "No comparable replication coordinate was available",
                },
            ]
        rows.append({"field": "Detail", "value": drift.detail})
        ui.table(columns=columns, rows=rows).classes("w-full")  # type: ignore[attr-defined]


def _render_downloads(ui: object, report: ValidationReport) -> None:
    """Render the export (download) buttons for the validation report (Req 8.4)."""

    def _download(download: ReportDownload) -> None:
        ui.download.content(  # type: ignore[attr-defined]
            download.content, download.filename, download.media_type
        )

    with ui.row().classes("gap-4 flex-wrap"):  # type: ignore[attr-defined]
        with ui.column().classes("gap-0"):  # type: ignore[attr-defined]
            ui.button(  # type: ignore[attr-defined]
                "JSON",
                icon="data_object",
                on_click=lambda: _download(validation_download(report, "json")),
            ).props("outline")
            ui.label("Machine-readable, for automation/archive.").classes(  # type: ignore[attr-defined]
                "text-xs text-gray-500"
            )
        with ui.column().classes("gap-0"):  # type: ignore[attr-defined]
            ui.button(  # type: ignore[attr-defined]
                "Text",
                icon="description",
                on_click=lambda: _download(validation_download(report, "text")),
            ).props("outline")
            ui.label("Readable summary incl. sample diverging PKs.").classes(  # type: ignore[attr-defined]
                "text-xs text-gray-500"
            )


__all__ = [
    "ValidationInputs",
    "ValidatorFactory",
    "run_validation",
    "job_status_to_step_status",
    "ValidationSummary",
    "summarize_validation",
    "humanize_as_of",
    "failed_table_names",
    "reconcile_skipped_tables",
    "count_verified_tables",
    "merge_revalidated",
    "RunOptions",
    "report_run_options",
    "deep_recheck_adds_checks",
    "validation_run_guard_reason",
    "group_objects_by_schema",
    "ResolvedScope",
    "resolve_validation_tables",
    "apply_table_filter",
    "included_from_exclusions",
    "ValidationScope",
    "build_validation_scope",
    "DriftDisplay",
    "format_drift",
    "ReportDownload",
    "validation_download",
    "ValidationState",
    "ValidationStore",
    "build_validation_screen",
    "build_cutover_screen",
]


# Step 5 (Cut over) lives in ``cutover.py``. Every name it defines is re-exported here, private
# ones too, so ``from dsql_migrator.ui.validation import ...`` of any of them keeps resolving.
# Imported at the END, after every definition above: cutover imports this module's state and
# shared helpers back at its own end, so either module can be imported first. Rebinding
# ``validation.<name>`` does not change what Cut over calls, so tests patch ``cutover`` itself.
from dsql_migrator.ui.cutover import (  # noqa: E402,F401
    _ALSO_DISABLED_INTRO,
    _CHECK_HEADER,
    _CHECK_SENTENCE,
    _DISABLED_INTRO,
    _ENABLE_INTRO,
    _FK_APPLY_POLL_SECONDS,
    _FK_VALIDATION_REFRESH_SECONDS,
    _INDEX_CHECK_REFRESH_SECONDS,
    _INDEX_STATEMENTS_SHOWN,
    _NO_FORM_HEADER,
    _NO_FORM_SENTENCE,
    _OBJECTS_CHECK_POLL_SECONDS,
    _OBJECTS_HEADER,
    _OBJECT_NAMES_SHOWN,
    _OBJECT_STATUS_SUFFIX,
    _SOURCE_OFF_SENTENCE,
    _SOURCE_OFF_SUFFIX,
    _TIME_ZONE_ADVISORY,
    _TIME_ZONE_MYSQL_DEFAULTS,
    _TIME_ZONE_ROLES,
    _TRIGGER_KIND,
    _UNLISTED_ROUTINES,
    _UNLISTED_TRIGGERS,
    _cutover_fill_key,
    _cutover_fk_keys,
    _cutover_fk_targets,
    _cutover_foreign_keys_stripped,
    _cutover_gate_inputs_missing,
    _cutover_index_ack_clause,
    _cutover_index_inputs,
    _cutover_integrity_detail,
    _cutover_objects_ack_clause,
    _cutover_objects_check_row,
    _cutover_objects_group_line,
    _cutover_objects_intro,
    _cutover_orphans_hold_copy,
    _cutover_pending_foreign_keys,
    _cutover_session_time_zone,
    _cutover_source_objects,
    _cutover_standalone_sequences,
    _cutover_summary_for_preview,
    _evaluated_tables,
    _fill_cutover_defaults,
    _fk_keys_phrase,
    _fk_validation_view_of,
    _identity_sync_missed,
    _index_check_due,
    _index_check_stamp,
    _job_live,
    _log_cutover_restore,
    _objects_check_stamp,
    _objects_noun,
    _render_catalog_drift_gate,
    _render_cdc_dlq_gate,
    _render_cutover_defaults_block,
    _render_cutover_indexes_block,
    _render_cutover_objects_block,
    _render_cutover_section,
    _render_probe_gate,
    _render_replica_identity_gate,
    _render_session_time_zone_block,
    _render_standalone_sequences_block,
    _restore_hint,
    _run_cutover_default_restore,
    _run_cutover_foreign_keys,
    _run_cutover_identity_sync,
    _run_cutover_index_check,
    _run_cutover_objects_check,
    _safe_restore_error,
    _source_off_verb,
    blocked_header,
    build_cutover_screen,
    cutover_finish_fk_gate,
    cutover_fk_held,
    cutover_fk_in_place,
    cutover_job_block,
)
