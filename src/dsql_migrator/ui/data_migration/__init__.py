# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Step 3 (Data Migration) screen of the four-step migration workflow.

The Data Migration screen drives the export -> import pipeline the design maps to
this step (design.md "Data Migration Design"). From the source inventory produced
by Step 1 (Evaluation) and the configured source/target connections it:

1. starts the data migration job (Requirement 8.2),
2. shows migration progress with auto-refresh -- per-table progress and failure
   counts -- while the job runs (Requirement 8.3), and
3. displays the export watermark: the exact consistency point the data was
   exported as-of (binlog file:position and/or GTID set, plus the snapshot
   timestamp and per-table snapshot row counts) (Requirement 8.5 / Property 11).

Because the migration is long-running, the run executes on a background job via
:class:`~dsql_migrator.core.job_manager.JobManager` so the NiceGUI event loop is
never blocked (Requirement 9.3); the screen polls the job with a ``ui.timer`` and
updates the Data Migration step status in the per-session
:class:`~dsql_migrator.core.models.WorkflowState` (NOT_STARTED -> IN_PROGRESS ->
DONE/FAILED) through the workflow helpers.

Engine wiring. The actual export and import are the implemented Task 8 components:
the read-only :class:`~dsql_migrator.core.watermark.WatermarkCapturer`, the
:class:`~dsql_migrator.core.exporter.TableExporter`, and the in-process
:class:`~dsql_migrator.core.batched_import.BatchedImporter` (batched
``INSERT ... ON CONFLICT`` with OCC retry, over the same boto3 IAM connection the
tool uses elsewhere -- no external binary). They are reached through a small,
injectable :class:`DataMigrator` seam so the run orchestration and the UI can be
unit tested with fakes (no real MySQL / DSQL); the reference
:class:`BatchedTableMigrator` wires the real components and is the default. The
watermark captured at export start is persisted on the job record's
:attr:`~dsql_migrator.core.models.MigrationJob.watermark` field (Requirement 5.7),
so the UI reads it straight from the job snapshot.

As with the sibling step screens, the run orchestration, progress aggregation,
and watermark formatting below are independent of NiceGUI so they can be unit
tested directly; only :func:`build_data_migration_screen` and its render helpers
touch NiceGUI.

Package layout (the CDC-vs-Full-Load split is intentional, not an asymmetry to
"fix"). This package is a HYBRID: a per-FEATURE vertical slice for CDC -- which is a
genuinely larger subsystem (infra deploy, MSK, connectors, offset seeding, DLQ,
schema drift) -- and a per-LAYER split for Full Load and the shared parts:

- Full Load: ``_full_load_engine`` (backend run engine, NiceGUI-free) + ``_full_load_ui``
  (render), ``_index_builds`` (when Aurora DSQL finished the secondary indexes a load
  submitted), and the foreign-key pass, which Cut over also runs: ``_foreign_keys`` (ADD
  ... NOT VALID, then VALIDATE, the orphan pre-gate and the key selection; NiceGUI-free,
  re-exported by the engine) and ``_fk_validation`` (Aurora DSQL's verdict on those keys,
  and the notice both screens show). Core: :mod:`~dsql_migrator.core.exporter` +
  :mod:`~dsql_migrator.core.batched_import`.
- CDC: ``_cdc_ui`` (control render), ``_cdc_monitoring`` (post-start monitoring / DLQ
  render), ``_cdc_state`` (pure: the phase predicates, and the state of CDC the screens
  show), ``_cdc_status`` (status / controller /
  teardown + a couple of shared job/error-log helpers that co-locate by cohesion),
  ``_cdc_overlay`` (the column-exclusion overlay at Start CDC), ``_cdc_teardown`` (Start
  over's CDC teardown and the cross-view teardown banner: the hooks the page hands the
  sidebar). Core:
  :mod:`~dsql_migrator.core.cdc` and siblings + :mod:`~dsql_migrator.core.msk_connect_controller`.
- Shared, used by BOTH data paths (the Full Load -> CDC watermark handoff, prerequisites,
  and table selection couple them, so they are ONE layer, not split by feature):
  ``_models`` (pure view-models / formatters / enums), ``_state`` (per-session
  :class:`DataMigrationState`), ``_table_set_lock`` (the column-exclusion and table-set
  locks: what may still change once data or a CDC stack exists; NiceGUI-free),
  ``_exclusion_dialog`` (the "Exclude tables & columns" popup, for every migration type),
  ``_selection_ui`` (the "Tables to migrate" picker and the table-name helpers it is built
  from), ``_prereq_ui`` (the prerequisite-check panel and the PostgreSQL gapless-handoff
  choice), and this ``__init__`` (the :func:`build_data_migration_screen` orchestrator that
  wires both steps into one journey).

File count tracks intrinsic complexity, not symmetry: CDC spans many more core modules than
Full Load because CDC is a distributed-systems subsystem while Full Load is a tight
stream -> batch-insert -> verify pipeline. Do NOT split Full Load further just to "match"
CDC: a module splits off when it is a unit of its own, as the foreign-key pass is.
"""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
from typing import Callable, Mapping, Optional, Sequence

from dsql_migrator.core.cdc import CDC_DEPLOY_TIME
from dsql_migrator.core.activity_log import (
    ActivityCategory,
    ActivityStatus,
    log_activity,
)
from dsql_migrator.core.assessor import DOTTED_SCHEMA_RULE_ID
from dsql_migrator.core.cdc import (
    CDC_PARAMETER_BYTE_LIMIT,
    CdcPipelineOrchestrator,
    composite_key_columns_for_cdc,
)
from dsql_migrator.core.connection_errors import source_error_text
from dsql_migrator.core.converter import relation_clash_names
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.job_manager import (
    JobHandle,
    JobManager,
    JobNotFoundError,
    TargetInUseError,
    job_is_live,
)
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.core.target_introspector import (
    target_primary_keys,
    tables_with_rows,
)
from dsql_migrator.core.models import (
    ChunkState,
    ErrorLogSummary,
    LoadKind,
    LoadStatusView,
    MigrationJob,
    MigrationMode,
    PrerequisiteCheckRequest,
    SourceInventory,
    SourceType,
    StepStatus,
    TableSelection,
    TargetInventory,
    Watermark,
)
from dsql_migrator.core.mysql_start_point_fence import start_point_unfenced
from dsql_migrator.core.table_selection import TableSelector
from dsql_migrator.core.watermark import WatermarkCapturer
from dsql_migrator.ui.ai_assist import ai_is_usable
from dsql_migrator.ui.conversion_memo import render_conversion_wait
from dsql_migrator.core.cdc import cdc_teardown_estimate, cdc_teardown_reason
from dsql_migrator.core.cdc_pg_slot import manual_drop_sql, pg_publication_name
from dsql_migrator.core.cdc_postgres import pg_snapshot_mode
from dsql_migrator.ui.design import (
    NOTICE_STYLE,
    inline_hint,
    render_notice,
    render_state,
)
from dsql_migrator.ui.evaluation import EvaluationStore, target_inventory_is_stale
from dsql_migrator.ui.prerequisite_probes import build_prerequisite_checker
from dsql_migrator.ui.schema_conversion import (
    SchemaConversionStore,
    applied_table_conversions,
    applied_view_ddls,
)
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.workflow import (
    WorkflowStep,
    get_status,
    status_view,
    with_status,
)

# Full Load backend run engine (NiceGUI-free). Each submodule name this module imports
# is used by the screen code below or re-exported for a reader that reaches it through
# the package (``dm.<name>``). A re-export serves such readers only: rebinding
# ``dm.<name>`` does not change what the submodule calls, so tests patch the submodule.
from dsql_migrator.ui.data_migration._full_load_engine import (
    MigratorFactory,
    DataMigrationInputs,
    DataMigrator,
    _advance_chunk_rows,
    full_load_progress_caption,
    _FullLoadStopped,
    FullLoadIncompleteError,
    _fail_unfinished_chunks,
    new_start_point_block,
    new_start_point_refusal,
    run_full_load,
    identity_sync_extras,
    sync_identity_sequences_for_tables,
    run_full_load_retry,
    # The explicit "Apply foreign keys" action runs the SAME engine pass the load used to
    # run automatically (aliased, since `_apply_foreign_keys` is the engine's private name).
    _apply_foreign_keys as _apply_foreign_keys_for,
    job_status_to_step_status,
    data_migration_step_after_cdc,
    full_load_phase_status,
    reconcile_full_load_step,
    ImporterFactory,
    BatchedTableMigrator,
    default_migrator_factory,
)

# The foreign-key pass's key selection and count (NiceGUI-free), from the module that
# defines them, for the screen code below and the ``dm.<name>`` readers.
from dsql_migrator.ui.data_migration._foreign_keys import (
    foreign_key_columns,
    foreign_keys_counted_before_add,
    foreign_keys_in_scope,
    foreign_keys_pointing_in,
    pending_foreign_key_count,
    preserved_foreign_key_names,
)

# Pure view-models, formatters, and enums (NiceGUI-free): for the screen code below
# and the ``dm.<name>`` readers.
from dsql_migrator.ui.data_migration._models import (
    MigrationType,
    RestoredExclusionFacts,
    classify_restored_exclusions,
    legacy_lob_exclusions,
    overlay_lob_exclusions,
    _CDC_MIGRATION_TYPES,
    source_supports_cdc,
    prereq_mode_for_type,
    stale_error_notice,
    prereq_connection_block,
    substeps_for_type,
    resolve_active_substep_for_type,
    resolve_active_substep,
    should_pin_cdc_substep,
    _MIGRATION_TYPE_META,
    migration_type_blurb,
    migration_type_when,
    migration_type_requirements,
    migration_type_tradeoff,
    MigrationProgress,
    summarize_progress,
    build_full_load_status_view,
    FullLoadTableRow,
    build_full_load_table_rows,
    failed_table_names,
    quarantined_rows_by_table,
    recreated_unfinished,
    split_read_tables,
    split_read_refusal,
    cdc_only_header_route,
    cdc_only_header_split_refusal,
    split_route_view,
    unsettled_table_names,
    index_pending_tables,
    full_load_scope_names,
    whole_record_selected,
    untick_can_settle,
    cdc_capture_names,
    cdc_covered_names,
    cdc_addition_has_start_point,
    cdc_not_addable_refusal,
    SCOPE_ADDED_REASON_FL_CDC,
    SCOPE_ADDED_REASON_PG_SUFFIX,
    CDC_NOT_ADDABLE_REASON,
    keep_unlisted_covered,
    narrowed_record_names,
    capture_load_complete,
    scope_full_load_job,
    scoped_full_load_view,
    scope_change,
    watermark_coverage_gap,
    coverage_lock_reason,
    COVERAGE_GAP_NOTICE_BODY,
    COVERAGE_GAP_NOTICE_BODY_STARTED,
    COVERAGE_GAP_NOTICE_PG_SUFFIX,
    COVERAGE_GAP_NOTICE_PG_SUFFIX_STARTED,
    added_since_run_reason,
    retry_scope_block_reason,
    format_duration,
    format_table_timing,
    FullLoadCompleteness,
    full_load_completeness,
    MigrationTableStatus,
    build_migration_table_status,
    summarize_table_states,
    prereq_judged_other_sink,
    prereq_scope_gap,
    schema_recreate_tables,
    prerequisite_block_reason,
    resnapshot_resolvable_failures,
    PrereqCategory,
    PrereqCategoryGroup,
    _rollup_category_status,
    _category_summary,
    group_prereq_results,
    format_error_summary,
    WatermarkDisplay,
    format_binlog_coordinate,
    format_watermark,
    LobExclusionCandidate,
    lob_exclusion_candidates,
    effective_lob_exclusions,
    stored_exclusion_block_reason,
    stored_exclusion_issues,
    missing_column_block_reason,
    capture_exclusion_mismatch,
    cdc_capture_exclusions,
    exclusion_scope,
    ExclusionInputs,
    live_target_columns_of,
    live_target_column_types_of,
    target_limit_types,
    cdc_pre_load_table_list_warning,
    cdc_pre_load_topic_name_warning,
    cdc_pre_load_network_type_warning,
    cdc_pre_load_edited_type_warning,
    cdc_pre_load_inet_text_key_warning,
    cdc_inet_text_key_tables,
    applied_conversions_of,
    applied_schema,
    mysql_reads_may_split,
    make_lob_candidates_for,
    cutover_restore_block_reason,
    effective_target_ddls,
    session_applied_conversions,
    session_source_type,
    scope_lob_candidates,
    format_column_exclude_list,
    DlqHealth,
    assess_dlq_health,
    ConnectorHealthRow,
    connector_role_label,
    connector_health_rows,
    CdcHandlingFact,
    cdc_cascade_gap_tables,
    cdc_rule_tables,
    cdc_handling_facts,
    cdc_prerequisite_block_header,
    cdc_prerequisite_block_reason,
)

# The CDC activity-log anchor, re-exported: the render code below and the
# connector-transition logger call it as THIS module's global (so a patch on
# ``dm._log_cdc_event`` still reaches them), and ``_cdc_ui`` imports it from ``_cdc_log``
# too -- no longer back from this package, which is what breaks the cycle (dmshared-05).
from dsql_migrator.ui.data_migration._cdc_log import _log_cdc_event
from dsql_migrator.ui.data_migration._cdc_live_writers import (
    cdc_writer,
    cdc_writers_refusal,
    render_writing_banner,
)
from dsql_migrator.ui.data_migration._cdc_source_check import split_attachable_by_source
from dsql_migrator.ui.data_migration._live_loads import (
    in_use_by,
    render_running_load,
    running_load_text,
    target_writes,
)
# CDC status / controller / deploy-formatting logic (NiceGUI-free): the render code
# below resolves the pure helpers/constants it consumes, and the ``dm.<name>`` readers
# the rest.
from dsql_migrator.ui.data_migration._cdc_status import (
    FAILED_STACK_DELETE_ADVICE,
    OTHER_STACK_DELETE_ADVICE,
    _current_job,
    adopt_deployed_exclusions_if_safe,
    adopt_stack_tables_if_safe,
    _CDC_STAGE_ETA_SECONDS,
    _format_eta_hint,
    _ascii_log,
    _migration_status_tables,
    _cdc_status_view,
    _filter_mine,
    _is_inflight_stack_status,
    is_infra_create_stack_status,
    is_stack_teardown_status,
    split_cleanup_by_progress,
    cdc_attach_scope_mismatch,
    cdc_attach_scope_tables,
    split_attachable_stacks,
    _ensure_cdc_controller,
    cdc_discovery_fingerprint,
    _CDC_DISCOVERY_THROTTLE_SECONDS,
    CdcActivitySummary,
    cdc_activity_summary,
    cdc_error_log_key,
    _fetch_cdc_status,
    _apply_cdc_status,
    _refresh_cdc_status,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Per-session data-migration state (NiceGUI-free): for the screen code below and the
# ``dm.<name>`` readers.
# ---------------------------------------------------------------------------
from dsql_migrator.ui.data_migration._state import (
    BeforeLoad,
    DataMigrationState,
    DataMigrationStore,
)


# ---------------------------------------------------------------------------
# NiceGUI screen
# ---------------------------------------------------------------------------

def build_data_migration_screen(
    store: SessionStore,
    session_id: str,
    *,
    job_manager: JobManager,
    eval_store: EvaluationStore,
    migration_store: DataMigrationStore,
    conv_store: SchemaConversionStore,
    migrator_factory: MigratorFactory = default_migrator_factory,
    cdc_deploy_role_arn: Optional[str] = None,
    cdc_secret_kms_key_id: Optional[str] = None,
    validation_store: Optional[object] = None,
    overlay_ledger: Optional[object] = None,
    open_ai_scope: Optional[Callable[..., object]] = None,
    ai_post_event: Optional[Callable[..., object]] = None,
    ai_tools: "Optional[Sequence[Mapping[str, object]]]" = None,
    ai_tool_execute: "Optional[Callable[[str, Mapping[str, object]], str]]" = None,
) -> tuple[Callable[[Callable[[], None]], None], Callable[[], None]]:
    """Build the Data Migration screen, returning ``(content_builder, runner)``.

    ``validation_store`` (optional ``ValidationStore``) lets the CDC step surface
    the Validation result as cutover information; ``None`` simply omits it.

    ``content_builder`` renders the screen (status, watermark, per-table progress)
    and is given the workflow shell's refresh callback so it can reflect
    background-job progress. ``runner`` is invoked by the step's Run/Re-run
    button: it validates the source/target connections and the Step 1 inventory,
    marks the step ``IN_PROGRESS``, and submits the migration to ``job_manager``
    (returning immediately so the UI never blocks). Both plug into
    :func:`~dsql_migrator.ui.workflow.build_workflow_sidebar`.
    """
    from nicegui import ui

    session = store.get_or_create(session_id)
    migration_state = migration_store.get_or_create(session_id)
    # Bind the session so migration_type / cdc_infra_inputs read-through to it
    # (the session is the authoritative store for the mode + CDC infra inputs).
    migration_state.bind_session(session)
    # Thread the process-config CDC deploy-role ARN onto the per-session state so
    # the (module-level) deploy handlers can pass it to build_cdc_stack_deployer.
    migration_state.cdc_deploy_role_arn = cdc_deploy_role_arn
    # Optional CMK for the tool-managed source-credentials secret (default: the
    # account's aws/secretsmanager managed key when None).
    migration_state.cdc_secret_kms_key_id = cdc_secret_kms_key_id
    # The overlay ledger (column exclusions land NULL; their dropped DEFAULTs are recorded
    # there). A builder-time handle, kept across Start over.
    if overlay_ledger is not None:
        migration_state.overlay_ledger = overlay_ledger
    eval_state = eval_store.get_or_create(session_id)
    conv_state = conv_store.get_or_create(session_id)

    def _effective_target_ddls(inventory_now) -> "Optional[dict[str, str]]":
        """The applied target DDL per table (see ``effective_target_ddls``); called on a
        job thread (it converts the whole inventory). None when anything is missing."""
        return effective_target_ddls(
            inventory_now, conv_store.get_or_create(session_id), session_source_type(session)
        )

    # Builder-time handles (kept across Start over): the effective DDL provider the
    # Start CDC overlay records against, and the notification that CDC starts (the
    # cut-over "CDC drained" attestation is stale then).
    migration_state.effective_target_ddls = _effective_target_ddls
    migration_state.on_cdc_start = (
        (lambda: validation_store.get_or_create(session_id).note_cdc_start())
        if validation_store is not None
        else None
    )
    # Whether cut over is restoring DEFAULTs right now (the reverse gate on every job
    # that would drop them again). Duck-typed: data_migration never imports ui.validation.
    migration_state.cutover_restore_in_flight = (
        (lambda: validation_store.get_or_create(session_id).cutover_default_restore_in_flight(
            job_manager))
        if validation_store is not None
        else None
    )
    # The session's ValidationState, so the CDC monitor's REPLICA IDENTITY notice can hide a
    # finding a CHECKSUM has already proven (duck-typed, like the two handles above).
    migration_state.validation_state_provider = (
        (lambda: validation_store.get_or_create(session_id))
        if validation_store is not None
        else None
    )

    def _source_primary_key(name: str) -> "Optional[list[str]]":
        # The Step 1 inventory's primary key for the REPLICA IDENTITY re-check's scope (a
        # pure PK reorder needs nothing from the source). A linear scan over the inventory,
        # called only for the few re-keyed tables.
        result = eval_state.result
        inventory = getattr(result, "inventory", None) if result is not None else None
        for table in getattr(inventory, "tables", None) or ():
            if table.name == name:
                return list(table.primary_key)
        return None

    migration_state.source_primary_key_for = _source_primary_key

    def _inventory() -> Optional[SourceInventory]:
        result = eval_state.result
        return result.inventory if result is not None else None

    def _post_load_sync_extras(names: "Sequence[str]") -> "dict[str, object]":
        """The source counters (a floor) and expected identities for a post-load identity
        sync over ``names`` (:func:`identity_sync_extras`), as the load's own sync takes
        them. Converts the inventory and reads the source: call it on the sync's job
        thread. ``{}`` when it cannot be told."""
        try:
            inventory_now = _inventory()
            if inventory_now is None:
                return {}
            _conversion, applied = session_applied_conversions(
                session, inventory_now, conv_store.get_or_create(session_id)
            )
            return identity_sync_extras(
                source_config=session.source_config,
                source_password=session.source_password,
                tables=inventory_now.tables,
                table_conversions=applied,
                table_names=names,
            )
        except Exception:  # noqa: BLE001 - the extras refine the sync; never block it
            return {}

    def _catalog_baseline():
        # What the source-schema re-check (ui/cdc_catalog_drift_gate.py) compares the live
        # source with: the Step 1 inventory and the tables CDC captures, resolved by Start
        # CDC's own chain (the watermark's covered tables still selected -- G16 --, else
        # the selection, else the deployed TableIncludeList). None without an inventory
        # (Step 1 running, or its last run failed) -- "cannot check", never clean. CPU only
        # (no I/O): called by the poll and on render.
        from dsql_migrator.ui.cdc_catalog_drift_gate import CatalogBaseline

        inventory = _inventory()
        if inventory is None or not getattr(inventory, "tables", None):
            return None
        job = _current_job(job_manager, getattr(migration_state, "job_id", None))
        watermark = getattr(job, "watermark", None) if job is not None else None
        _captured_names = cdc_capture_names(migration_state, watermark)
        if _captured_names is not None:
            names = set(_captured_names)
        else:
            selection = migration_state.selection
            names = set(getattr(migration_state, "cdc_reconciled_table_names", None) or ())
            # A selection taken from the stack holds only the tables the inventory has: the
            # stack's own list still names one dropped at the source.
            if selection is not None and selection.selected_tables and not (
                names and getattr(migration_state, "selection_cdc_stack", None)
            ):
                names = set(selection.selected_tables)
        try:
            captured = _cdc_tables_for_config(migration_state, inventory, watermark)
        except Exception:  # noqa: BLE001 - a selected table left the inventory
            # TableSelector refuses a selected name the inventory no longer has (a table
            # dropped at the source, then Step 1 re-run). The check must keep running for
            # the others -- and close that table's finding -- so match the names directly.
            captured = [t for t in inventory.tables if t.name in names]
        return CatalogBaseline(
            inventory=inventory,
            captured=tuple(captured),
            capture_names=frozenset(str(n) for n in names),
            source_type=session_source_type(session),
        )

    # A builder-time handle, kept across Start over (reset_in_place).
    migration_state.cdc_catalog_baseline = _catalog_baseline

    def _target_inventory() -> Optional[TargetInventory]:
        # The target DSQL catalog from Step 1 (Evaluation). Used to treat tables
        # that already exist on the target as migratable, so Data Migration can
        # proceed when Schema Conversion was applied in a prior session.
        #
        # FAIL CLOSED when it was read from a DIFFERENT cluster than the one now
        # connected. This is not a display concern here: the value flows into
        # ``migratable_table_names`` and from there into the Full Load run guard, the
        # prerequisite-pinned selection, CDC's capture list and the Validation scope. A
        # catalog from cluster A therefore produced a GO for tables that do not exist on
        # cluster B -- the load then INSERTs into relations that were never created
        # (they are not in ``replace_tables``, so nothing creates them) -- or silently
        # NARROWED the selection to A's subset. Returning None means only tables whose
        # DDL was generated in this session are offered, which is the honest answer
        # until the operator refreshes.
        result = eval_state.result
        if result is None or target_inventory_is_stale(
            result, getattr(session, "target_config", None)
        ):
            return None
        return result.target_inventory

    # The live exclusion inputs every gate reads (see make_exclusion_inputs_resolver);
    # built once per screen so its memo survives renders.
    _exclusion_resolver = make_exclusion_inputs_resolver(
        migration_state,
        inventory_fn=_inventory,
        target_inventory_fn=_target_inventory,
        conv_state=conv_state,
        session=session,
    )
    migration_state.set_exclusion_inputs_resolver(_exclusion_resolver)

    def _exclusion_capture_tables(selected):
        """The tables CDC would capture after a popup Save: once a load ran, the Full Load
        watermark's covered tables (its guarded additions included, G17) still selected
        after it -- a table the Save selects that the watermark does not cover is captured
        only once Retry unfinished tables has loaded it, and the stored names the popup
        cannot list are kept, as the Save keeps them (G16) -- else the selection after the
        Save."""
        inventory = _inventory()
        if inventory is None:
            return []
        job = _current_job(job_manager, getattr(migration_state, "job_id", None))
        watermark = getattr(job, "watermark", None) if job is not None else None
        if watermark is not None and getattr(watermark, "table_row_counts", None):
            inputs_now = _exclusion_resolver()
            if inputs_now is not None and set(selected) == set(inputs_now.selected):
                # The Save leaves the selection as it is: the capture as it is now.
                names = cdc_capture_names(migration_state, watermark) or frozenset()
            else:
                covered = set(cdc_covered_names(watermark) or ())
                names = covered & (set(selected) | set(keep_unlisted_covered(
                    migration_state.selection.selected_tables,
                    list(getattr(inputs_now, "migratable", None) or ()),
                    covered,
                )))
            return [t for t in inventory.tables if t.name in names]
        wanted = set(selected)
        return [t for t in inventory.tables if t.name in wanted]

    from dsql_migrator.ui.data_migration._exclusion_dialog import (
        ExclusionDialogContext,
        _reload_view_drops,
        quarantine_route_block,
        render_exclusion_button_row,
    )

    def _views_dropped_with():
        """The resolver of the views a Drop & reload drops and re-creates with its tables, as
        the run's pre-drop selects them from the applied view DDLs; None without the inputs.
        Taken on the event loop at no pass over the views: the Start dialog's probe resolves
        it on its thread and lists their triggers (v0.1.601)."""
        inputs_now = _exclusion_resolver()
        return None if inputs_now is None else _reload_view_drops(inputs_now)

    # The rules popup's context (ui/data_migration/_exclusion_dialog.py), built once per
    # screen; the page refresh and the capture hook are set per render.
    _exclusion_ctx = ExclusionDialogContext(
        migration_state=migration_state,
        job_manager=job_manager,
        session=session,
        inventory_fn=_inventory,
        inputs_fn=_exclusion_resolver,
        refresh=lambda: None,
        lock_reason_fn=lambda: table_set_lock_reason(migration_state, job_manager, session),
        type_lock_reason_fn=lambda: migration_type_lock_reason(
            migration_state,
            status=get_status(session.workflow, WorkflowStep.FULL_LOAD),
            job_manager=job_manager,
        ),
        # Full load + CDC after its Full Load, before CDC starts (G16, G17): which tables a
        # table line may select -- the tree's own per-table add-lock.
        add_lock_fn=lambda: table_set_add_lock(migration_state, job_manager),
    )
    _exclusion_row: dict = {}
    # The tree's filter text, kept across a page refresh (a Full load only tick after a
    # load refreshes the page, G12).
    _tree_filter_state: dict = {}

    def _refresh_exclusion_row() -> None:
        row = _exclusion_row.get("row")
        if row is not None:
            row.refresh()

    def _sync_scope_step(status_now: Optional[StepStatus] = None) -> Optional[StepStatus]:
        """Re-derive the Data Migration step from the CURRENT table set (G12); returns the
        status it wrote, else ``None``. ``status_now`` is the caller's current step (read
        from the workflow when omitted).

        Only in Full load only, or Full load + CDC before CDC starts (G16, G17), while the
        set may change after a load (:func:`table_set_editable_after_load`), with a terminal
        job, a DONE/FAILED step and a touched selection. Writes only on a difference, so a
        steady render writes nothing: a newly selected (unloaded) table -- in Full load +
        CDC, one the watermark does not cover yet, even with a DONE chunk -- makes the step
        FAILED (Validation and Start CDC wait until it is loaded), and unselecting the only
        failed tables makes it DONE (in Full load + CDC that also enables Continue to CDC);
        ticking them back makes it FAILED again, the job's error restored (Full load + CDC
        then judges the record itself, :func:`whole_record_selected`). No I/O on the render
        thread; a failed or cancelled run turning DONE submits the background
        identity-sequence sync its finalize skipped (:func:`submit_scope_identity_sync`).
        """
        if migration_state.migration_type not in (
            MigrationType.FULL_LOAD_ONLY,
            MigrationType.FULL_LOAD_AND_CDC,
        ):
            return None
        if not table_set_editable_after_load(migration_state, job_manager):
            return None
        record = _current_job(job_manager, migration_state.job_id)
        if record is None or record.status in ("PENDING", "RUNNING"):
            return None
        if status_now is None:
            status_now = get_status(session.workflow, WorkflowStep.FULL_LOAD)
        if status_now not in (StepStatus.DONE, StepStatus.FAILED):
            return None
        inventory_now = _inventory()
        if inventory_now is None:
            return None
        _selected_now = resolve_migration_selection(
            inventory_now, conv_state, migration_state, _target_inventory()
        )
        # G17: the tables the watermark does not cover yet are unfinished in the view.
        _pending = fl_cdc_pending_additions(
            migration_state, job_manager, _selected_now, job=record
        )
        names = full_load_scope_names(
            migration_state, job_manager, _selected_now, job=record, pending=_pending,
        )
        if names is not None:
            view = scope_full_load_job(record, names, unfinished=_pending)
        elif whole_record_selected(migration_state, record):
            # G16: a Full load + CDC set ticked back to every table of its record after a
            # narrowing is the record itself again -- re-derived from it, as G12 does for an
            # unchanged Full load only set, so a failed table makes the step Failed again
            # (its error back) instead of keeping the DONE its untick earned.
            view = record
        else:
            return None
        derived = full_load_step_for_scope(
            record,
            view,
            accepted=view_gap_accepted(migration_state, record, view),
            error_log=migration_state.error_log,
        )
        if derived is None or derived is status_now:
            return None
        if derived is StepStatus.DONE:
            # The failure it showed belongs to tables no longer selected.
            migration_state.clear_outputs()
            if record.status != "DONE":
                # A failed / cancelled run's finalize skipped the identity sync (the run
                # was incomplete), as an accepted quarantine gap does: submit it now, over
                # the current set's loaded tables (once per flip: this writes on a change).
                submit_scope_identity_sync(
                    job_manager, session, view, extras=_post_load_sync_extras
                )
        elif record.status != "DONE":
            migration_state.set_error(
                job_manager.get_error(migration_state.job_id) or "Data migration failed."
            )
        session.set_workflow(
            with_status(session.workflow, WorkflowStep.FULL_LOAD, derived)
        )
        return derived

    def _on_tree_selection_change(chosen) -> None:
        # A rule-excluded table ticked again is a deliberate override (named by the
        # popup); the row's summary follows the tree without a page refresh -- coalesced,
        # so a burst of ticks costs one re-resolve.
        migration_state.note_tree_retick(chosen)
        timer = _exclusion_row.get("timer")
        if timer is not None:
            try:
                timer.cancel()
            except Exception:  # noqa: BLE001 - an already-fired one-shot
                pass
        _exclusion_row["timer"] = ui.timer(0.3, _refresh_exclusion_row, once=True)
        if not table_set_editable_after_load(migration_state, job_manager):
            return
        # G12: after a Full load only load, a tick changes what the Full Load card, the
        # nav badge and the type tiles show (G16: in Full load + CDC, the CDC step's "Will
        # stream" too): sync the step now and refresh the page once the ticks settle
        # (coalesced: a burst costs one render).
        _sync_scope_step()
        page_timer = _exclusion_row.get("page_timer")
        if page_timer is not None:
            try:
                page_timer.cancel()
            except Exception:  # noqa: BLE001 - an already-fired one-shot
                pass
        _exclusion_row["page_timer"] = ui.timer(
            0.8, lambda: _exclusion_ctx.refresh(), once=True
        )

    # The FK card's total, kept across renders: computing it converts the whole inventory
    # (seconds at a thousand tables), and the Full Load poll re-renders every 1.5 s.
    _fk_count_memo: dict = {}

    def _assessment():
        """The Step 1 (Evaluation) compatibility report, or None if it hasn't run."""
        result = eval_state.result
        return getattr(result, "assessment", None) if result is not None else None

    def _refuse_second_load() -> bool:
        """Toast and return True while this session's Full Load is still live.

        A double-click on the dialog's button, or a second tab, submitted a second load over
        the same tables: it dropped tables the first one was filling, and Stop Full Load
        reached only the newer job. Checked before a start consumes or changes anything; a
        toast, because an error would read as the running load having failed. The stale
        dialog's confirmed replace set goes with it, or the next run would take it."""
        if not job_is_live(job_manager, migration_state.job_id):
            return False
        migration_state.clear_exclusion_forced_replace()
        ui.notify(
            "A Full Load is already running, so no second one was started. Wait for it to "
            "finish, or stop it first with Stop Full Load.",
            type="warning",
            position="top",
            multi_line=True,
        )
        return True

    def _submit_load(
        work: Callable[[JobHandle], None], names: Sequence[str], overlay_columns, workflow
    ) -> bool:
        """Start the job of a load over ``names`` and show the step as running (``workflow``).

        False, with a toast and nothing started, while another job of the app -- a load that
        another browser session started, or a schema REPLACE -- writes to one of them. The job
        manager checks and registers the tables in one step, so of two sessions that confirm
        at the same moment only one starts."""
        before = migration_state.before_load
        migration_state.before_load = BeforeLoad(
            job_id=migration_state.job_id,
            full_load=get_status(session.workflow, WorkflowStep.FULL_LOAD),
            validation=get_status(session.workflow, WorkflowStep.VALIDATION),
        )
        _mark_overlay_use(migration_state, overlay_columns)
        try:
            job_id = job_manager.submit(work, writes=target_writes(session, names))
        except TargetInUseError as refused:
            migration_state.before_load = before
            ui.notify(
                in_use_by(refused.running, names, own_job_id=migration_state.job_id).text,
                type="warning", position="top", multi_line=True,
            )
            return False
        session.set_workflow(workflow)
        migration_state.job_id = job_id
        return True

    def runner() -> None:
        if _refuse_second_load():
            return
        inventory = _inventory()
        if inventory is None:
            migration_state.set_error(
                "Run Step 1 (Evaluation) first to introspect the source schema, "
                "then start the data migration."
            )
            return
        # Defense in depth: whatever button reached here, a column-exclusion block the
        # guards show must also stop the start itself.
        _exclusion_block = data_migration_exclusion_block(
            migration_state, job_manager, session, inventory
        )
        if _exclusion_block:
            migration_state.set_error(_exclusion_block)
            return
        # A running cut-over DEFAULT restore: this load would drop those DEFAULTs again.
        _restore_block = cutover_restore_block_reason(migration_state)
        if _restore_block:
            migration_state.set_error(_restore_block)
            return
        # G25 (decision A): every run started here takes a NEW start point (Start Full Load,
        # Re-run Full Load, Re-run all tables, the page header's Run); Retry unfinished
        # tables, Reload specific tables and a G17 addition keep the original one and go
        # through _run_retry_for instead. On a Full load + CDC migration whose CDC stack has
        # streamed, or rolled back a Start, it waits for new CDC topics (and, while that
        # state is not read yet, for the read): refused here, before anything changes, with
        # the toast a click on the step's disabled action gets -- the page header's direct
        # Run (CDC only; on a type with a Full Load step it opens the Start dialog) reaches
        # this without that button or the dialog. The engine re-reads the gate on the job
        # thread (start_point_refusal below).
        _engine = session_source_type(session)
        _start_point_block = new_start_point_block(migration_state, _engine)
        if _start_point_block is not None:
            ui.notify(_start_point_block[2], type="warning", position="top", multi_line=True)
            return
        # G129: no Full Load while CDC is live (a Start in flight on a stack that has not
        # streamed yet passes the gate above, and the page header's Run has no disabled
        # button). It would insert only the rows missing on the target, so a row the source
        # deletes during the copy -- deleted by the sink before the copy wrote it -- would be
        # written back. G132: while a Start CDC, Stop CDC or Delete runs, the toast here says
        # to wait for it -- reached only on a stack that has not streamed (a first Start, or a
        # Delete of a stack that never streamed): on one that has (always during a Stop), the
        # G25 gate above refuses first, naming its delete-and-redeploy route.
        _cdc_hold = cdc_load_hold(migration_state, job_manager, keeps_watermark=False)
        if _cdc_hold is not None:
            ui.notify(_cdc_hold[0], type="warning", position="top", multi_line=True)
            return
        if not session.has_source():
            migration_state.set_error(
                "Configure and test the source connection first, then start the "
                "data migration."
            )
            return
        if not session.has_target():
            migration_state.set_error(
                "Configure and test the target connection first, then start the "
                "data migration."
            )
            return
        if not inventory.tables:
            migration_state.set_error(
                "The source inventory has no tables to migrate."
            )
            return

        source_config = session.source_config
        target_config = session.target_config
        assert source_config is not None  # guaranteed by has_source()
        assert target_config is not None  # guaranteed by has_target()
        _conversion, _applied_conversions = session_applied_conversions(
            session, inventory, conv_state
        )
        _run_replace, _disclosed = migration_state.take_run_choice()
        inputs = DataMigrationInputs(
            source_config=source_config,
            source_password=session.source_password,
            target_config=target_config,
            inventory=inventory,
            aws_profile=session.aws_profile,
            # The run's replace set; consumes the Start dialog's confirmed forced set.
            replace_tables=_run_replace,
            # Only suppress DROP+recreate when CDC is ACTIVELY STREAMING into the
            # target (a DROP would race the live sink). Before CDC starts -- even in
            # the Full load + CDC pattern -- a re-run still drops+recreates the
            # confirmed tables for a clean reload (no leftover rows). Once CDC is
            # live the load is refused above (G129); this keeps any other path from
            # DROPping under a live sink.
            cdc_coexisting=cdc_streaming_started(migration_state, job_manager),
            # PostgreSQL Full Load + CDC: name the CDC stack so the watermark capture
            # creates the logical replication slot + publication on the source at the
            # consistency point (gapless handoff; see _capture_postgres_watermark).
            cdc_stack_name=_pg_cdc_handoff_stack(
                migration_state, source_config, job_manager
            ),
            # Source-agnostic "this load hands off to CDC" marker: defers the post-load
            # FK pass to cut over for EVERY Full Load + CDC run, covering the MySQL
            # Full-Load-first -> binlog-watermark handoff that cdc_coexisting /
            # cdc_stack_name both miss (else FKs applied at load end -> 23503 dead-letters).
            is_cdc_migration=migration_state.migration_type
            is MigrationType.FULL_LOAD_AND_CDC,
            table_conversions=_applied_conversions,
            index_renames=_conversion.index_renames,
            # Converted view DDLs so a "drop & reload" run can pre-drop / recreate
            # views that depend on a replaced table (else the DROP is blocked).
            dependent_view_ddls=applied_view_ddls(
                _conversion, conv_state.edited_target_ddls
            ),
            # The migration-wide column exclusion: drops these columns from the Full
            # Load INSERT list too. The EFFECTIVE set (key columns dropped), the same one
            # CDC's column.exclude.list and Validation read, so the paths stay in lockstep.
            excluded_lob_columns=effective_lob_exclusions(
                migration_state,
                inventory,
                applied_conversions=_applied_conversions,
                preserve_foreign_keys=conv_state.preserve_foreign_keys,
            ),
        )
        # Full Load runs over the tables the user selected in the picker. A
        # table is migratable when it has a target table to load into: either its
        # DDL was generated in this session's Step 2, or it already exists on the
        # target DSQL (Schema Conversion applied earlier). The picker defaults to
        # all of them (Property 16).
        _target_now = _target_inventory()
        generated = migratable_table_names(
            inventory, conv_state.generated_node_ids, _target_now
        )
        if not generated:
            migration_state.set_error(
                "No tables are ready to migrate. Generate schema DDL in Step 2 "
                "(Schema Conversion), or point at a target where the tables "
                "already exist; only tables with a target table can be migrated."
            )
            return
        # The screen's ONE selection formula (the card, the picker, the live gates).
        names = resolve_migration_selection(
            inventory, conv_state, migration_state, _target_now
        )
        if not names:
            migration_state.set_error("Select at least one table to migrate.")
            return
        # The prerequisite checks report this too; the DDL can change after they ran.
        _refused_keys = [
            key.mismatch
            for key in foreign_key_columns(
                _applied_conversions, names, edited=conv_state.edited_target_ddls
            )
            if key.not_loaded is None and not key.types_match
        ]
        if _refused_keys:
            _more = len(_refused_keys) - 5
            migration_state.set_error(
                f"The load did not start: {'; '.join(_refused_keys[:5])}"
                + (f"; and {_more} more" if _more > 0 else "")
                + ". Aurora DSQL refuses a foreign key between these types. In Step 2 "
                "(Schema Conversion), change the column to the type of the column it "
                "references and apply the table with Replace. If you do not want foreign "
                "keys on Aurora DSQL, turn off Preserve foreign keys there instead (this "
                "applies to all of them). Then start again."
            )
            return
        # The overlay of exactly the tables this run loads -- and it must be what the
        # Start dialog disclosed, if the run came from one.
        _overlay_fields = _overlay_inputs(
            migration_state, inventory, _applied_conversions,
            conv_state.preserve_foreign_keys, tables=names,
        )
        if _disclosed_differs(_disclosed, _overlay_fields["overlay_columns"], names):
            migration_state.set_error(
                "The excluded-column changes were re-evaluated after the dialog opened "
                "(a restored session's exclusions were classified); review them and "
                "start again."
            )
            migration_state.pending_full_load_confirm = True
            return
        inputs = dataclasses.replace(inputs, **_overlay_fields)
        if _engine is SourceType.MYSQL:
            # G17: the start-point definition of every migratable table this run does not
            # load, recorded with its watermark -- the only proof that one of them, ticked
            # after a Full load + CDC load, has not changed since this start point. Both run
            # types: a Full load only set can be switched to Full load + CDC unchanged.
            _run_set = set(names)
            inputs = dataclasses.replace(
                inputs,
                cdc_baseline_tables=tuple(n for n in generated if n not in _run_set),
            )
        tables = TableSelector().resolve(
            inventory, TableSelection(selected_tables=names)
        )
        migrator = migrator_factory(inputs)
        error_log = migration_state.error_log
        reused_slots: list = []

        def _supersede_previous_load() -> None:
            # On the job thread, once the run is not refused: a refused one reads and writes
            # nothing, so what the previous load left must survive it.
            migration_state.clear_outputs()
            if inputs.cdc_stack_name:
                reused_slots.extend(
                    migration_state.reuse_cdc_slot(inputs.cdc_stack_name, inputs.source_config)
                )
            # A new load supersedes any previous foreign-key application: nothing cleared
            # `fk_apply_result`, so the card kept reporting "N applied -- referential integrity
            # is in place" for constraints this run may be about to destroy (a replace DROPs the
            # table, and DSQL drops its foreign keys with it). Clearing makes the step fall back
            # to "N foreign key(s) not yet applied" with the action offered -- true and
            # actionable. NOT done inside clear_outputs(): its other caller is the read-only
            # prerequisite check, which must not touch foreign-key state. G142: Aurora DSQL's
            # validation record of those keys and Cut over's own result go too, so an old
            # settled read can never open Finish over keys this run drops.
            migration_state.forget_applied_foreign_keys()
            # ...and so does the last validation. A retry or a per-table reload keeps it: a
            # re-check of the reloaded tables updates that result.
            migration_state.discard_validation(job_manager)
            # A NEW run is a NEW decision, so the previous run's accepted gap does not carry
            # into it. It used to: the flag was read at run time, so an operator who accepted a
            # 3-row gap and then pressed "Re-run Full Load" got a run that finished green with
            # "you accepted that gap" for a gap they had never been shown. Scoping the old flag
            # by gap SIZE (``accepted_quarantine_rows``) was not enough either -- three DIFFERENT
            # rows, or three rows in a DIFFERENT table, are the same count, and the operator
            # consented to specific rows, not to a number. It is also exactly backwards for the
            # commonest reason to re-run: having fixed the offending source values, the operator
            # needs to SEE whether the gap is gone, and a carried-over acceptance hides that.
            #
            # Only the START path clears it. A RETRY (see ``_retry_failed_tables``) continues the
            # SAME run's unfinished work, and the operator already consented to that run's gap,
            # so re-asking there would be a click for nothing.
            migration_state.set_accept_quarantined_rows(False)
            reset_stale_manual_start_point(
                migration_state, migration_state.migration_type, session_source_type(session)
            )

        # Record WHICH prerequisite mode cleared the gate for this run. The reports
        # are not persisted, so the run-guard excuses an absent report once a run
        # exists; scoping that excuse to this mode is what stops a later switch to a
        # CDC type from inheriting a Full-load-only pass (the CDC checks -- binlog
        # ROW/FULL, replication grants -- would never have run).
        migration_state.set_prereq_gated_mode(
            prereq_mode_for_type(migration_state.migration_type)
        )
        # P4a: a table whose secondary indexes the previous Full Load ended before submitting
        # owes them still -- an append does not recreate it, so this run's index pass submits
        # the ones not on it yet. Every flagged chunk counts, whatever its status: a load that
        # failed or stopped kept the flag.
        _previous = _current_job(job_manager, migration_state.job_id)
        carried_index_pending = {
            c.chunk_id
            for c in (getattr(_previous, "chunks", None) or ())
            if getattr(c, "indexes_pending", False)
        } & set(names)
        prior_index_builds = getattr(_previous, "index_builds", None)

        def work(handle: JobHandle) -> None:
            try:
                run_full_load(
                    handle,
                    tables,
                    migrator=migrator,
                    error_log=error_log,
                    inputs=inputs,
                    # G25: the same gate, re-read on the job thread before the run seeds a chunk
                    # or captures its watermark -- the CDC state can change after the check
                    # above (its probe runs off the event loop). And the pipelines another
                    # session runs on these tables: one can start while the dialog is open.
                    start_point_refusal=lambda: new_start_point_refusal(migration_state, _engine)
                    or cdc_writers_refusal(session, migration_state, names),
                    carried_index_pending=carried_index_pending,
                    prior_index_builds=prior_index_builds,
                    on_accepted=_supersede_previous_load,
                )
            finally:
                # No start point recorded: this run left no slot for CDC to start from.
                _run = _current_job(job_manager, handle.job_id) if reused_slots else None
                if getattr(getattr(_run, "watermark", None), "slot_name", None) is None:
                    migration_state.release_cdc_slot(reused_slots)

        if not _submit_load(
            work,
            names,
            inputs.overlay_columns,
            with_status(
                with_status(
                    session.workflow, WorkflowStep.VALIDATION, StepStatus.NOT_STARTED
                ),
                WorkflowStep.FULL_LOAD,
                StepStatus.IN_PROGRESS,
            ),
        ):
            return
        # Mirror the Full Load start into the AI activity feed (deterministic; the
        # completion event is posted from the live poll as the job reaches a terminal
        # state). ``tables`` is the resolved selection, so the count is exact here.
        if ai_post_event is not None:
            _n = len(tables)
            ai_post_event(
                text=f"Started Full Load for {_n} table{'' if _n == 1 else 's'}",
                status="started",
            )

    def content(refresh: Callable[[], None]) -> None:
        # Offered again by the Full Load section, when this page draws it.
        migration_state.retry_offer = None
        if migration_state.job_id is None:
            render_running_load(ui, lambda: running_load_text(job_manager, session))
        if render_conversion_wait(
            ui, refresh, conv_state, _inventory(), session_source_type(session)
        ):
            return
        migration_type = migration_state.migration_type
        prereq_mode = prereq_mode_for_type(migration_type)

        def _refresh_after_save() -> None:
            # A popup Save can change the table set (G12): the nav badge follows on the
            # same refresh.
            _sync_scope_step()
            refresh()

        _exclusion_ctx.refresh = _refresh_after_save
        _exclusion_ctx.capture_tables_fn = (
            None if migration_type is MigrationType.FULL_LOAD_ONLY else _exclusion_capture_tables
        )
        steps = substeps_for_type(migration_type)
        undo_refused_load(session, migration_state, job_manager)
        # The unified Data Migration step is backed by WorkflowStep.FULL_LOAD for
        # all migration types (its status gates Validation).
        status = get_status(session.workflow, WorkflowStep.FULL_LOAD)
        # Reconcile a stale IN_PROGRESS step against the real job status. The live
        # poll only advances the step while the job is RUNNING; if the job already
        # reached a terminal state without the poll running (e.g. an app restart
        # reconciled a hung/interrupted job to FAILED, or the watchdog reaped it),
        # the saved step would otherwise stay IN_PROGRESS forever -- the screen
        # would show "Full Load in progress…" with no terminal affordances. Sync
        # it once on render so the failure reason and "Retry failed tables" appear.
        _current = _current_job(job_manager, migration_state.job_id)
        reconciled = reconcile_full_load_step(
            status, _current.status if _current is not None else None
        )
        if reconciled is not None:
            if reconciled is StepStatus.FAILED:
                migration_state.set_error(
                    job_manager.get_error(migration_state.job_id)
                    or "Data migration failed."
                )
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(session.workflow, WorkflowStep.FULL_LOAD, reconciled)
            )
            status = reconciled
        # Once CDC is actually streaming, the Data Migration step is effectively
        # complete for downstream gating even if no Full Load ran (a CDC-only plan,
        # or a reconnected session with no local watermark): data is flowing to the
        # target, so Validation must be reachable. Without this the step only ever
        # reaches DONE via a finished Full Load, leaving CDC-only runs stuck at
        # "Complete Data Migration first before opening Validation".
        #
        # Gate this on cdc_pipeline_live (connectors detected / phase running), NOT
        # cdc_streaming_started: the latter latches the instant Start is pressed, so
        # promoting on it flipped the Data Migration step (and its "Success" badge)
        # to DONE while the connectors were still coming up and no row had reached
        # the target. Promotion means "data has actually arrived", so it must wait
        # for the pipeline to be genuinely live.
        promoted = data_migration_step_after_cdc(
            status, cdc_streaming=cdc_pipeline_live(migration_state)
        )
        if promoted is not None:
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(session.workflow, WorkflowStep.FULL_LOAD, promoted)
            )
            status = promoted
        # Still in progress with no job record (a restart that could not restore it): no poll
        # runs for such a job, so only this render can end the step.
        if (
            status is StepStatus.IN_PROGRESS
            and migration_state.job_id is not None
            and _current is None
            and not fk_apply_running(migration_state, job_manager)
        ):
            migration_state.set_error(FULL_LOAD_RECORD_LOST)
            session.set_workflow(  # type: ignore[attr-defined]
                with_status(session.workflow, WorkflowStep.FULL_LOAD, StepStatus.FAILED)
            )
            status = StepStatus.FAILED
        # After a table-set change following the load (Full load only, G12; Full load + CDC
        # before CDC first starts, G16/G17): the step follows the CURRENT set (a selected
        # table not loaded yet -- in Full load + CDC one its watermark does not cover yet --
        # -> FAILED; only unselected tables unfinished -> DONE). A no-op whenever nothing
        # changed.
        status = _sync_scope_step(status) or status
        # The Full Load PHASE (what the Full Load surfaces show), apart from the shared
        # step a streaming CDC-only run promoted; ``status`` keeps gating and writes.
        full_load_phase = full_load_phase_status(status, full_load_ran=migration_state.job_id is not None)
        inventory = _inventory()
        # The live source of what every exclusion gate judges (selection, applied DDL,
        # target columns) -- registered before anything below reads it.
        migration_state.set_exclusion_inputs_resolver(_exclusion_resolver)
        # ...and the tables Evaluation reported DOTTED_SCHEMA_NAME on (a '.' inside their
        # database or schema name), which every CDC topic-name check refuses on any sink
        # plugin (_cdc_ui._topic_name_context). None without an Evaluation report.
        _report = _assessment()
        migration_state.set_cdc_dotted_schema_tables(
            None if _report is None else cdc_rule_tables(_report, DOTTED_SCHEMA_RULE_ID)
        )

        # Composite-PK CDC re-key: when a table's applied Schema Conversion gave it
        # a composite target key, Debezium keys its change record on those same
        # columns (message.key.columns) so the sink's record-key ON CONFLICT/DELETE
        # match the target -- or, on infrastructure whose sink plugin reads SinkKeyColumns,
        # on the source PK with the sink writing the composite key (G15). Recompute from the
        # applied conversion each render and store it on the state for the CDC start path.
        if inventory is not None and inventory.tables:
            # session_applied_conversions (the engine via session_source_type), NOT a
            # source_config read with a MySQL fallback: a RESTORED session (reconnect /
            # task replacement) records the engine WITHOUT a
            # source_config, so the fallback built a MySQL converter for a PostgreSQL
            # inventory. Measured: that changes column TYPES (a PG `timestamp` becomes
            # TIMESTAMPTZ instead of TIMESTAMP -- a timezone-semantics change -- and
            # `bit(1)` becomes SMALLINT) and drops every PostgreSQL conversion warning.
            # Neither of the two values THIS site consumes diverges today (verified over
            # nine PK shapes incl. bytea/no-PK/composite, and with foreign keys), so the
            # fix is behaviour-preserving -- but only by luck: the moment an engine
            # difference reaches the re-key choice or FK ownership, the wrong CDC record
            # key would make the sink upsert on the wrong columns, silently.
            _conversion, _applied = session_applied_conversions(
                session, inventory, conv_state
            )
            migration_state.set_cdc_message_key_columns(
                composite_key_columns_for_cdc(inventory.tables, _applied)
            )
            # ... and the applied conversion itself, for the column-exclusion rule: the
            # CDC builders and Validation judge a column against this same target DDL
            # (a Schema Conversion composite key, a preserved generated column).
            migration_state.set_applied_conversions(
                _applied, preserve_foreign_keys=conv_state.preserve_foreign_keys
            )
            # Which FK constraints THIS migration OWNS, for the CDC-start precondition:
            # an enforced FK on the target dead-letters out-of-order child rows (23503),
            # so it must be removed before streaming -- but only ours, which cut over
            # then re-creates. Recomputed here (the only place conv_state is in scope).
            #
            # Ownership is deliberately computed with preserve_foreign_keys=TRUE, NOT the
            # user's current toggle. Ownership is a fact about what this migration's
            # conversion RENDERS; whether the user still wants them re-applied is a
            # separate choice. Deriving it from the toggle created a dead end: an operator
            # blocked here would go to Schema Conversion and untick "Preserve foreign
            # keys" -- which blanks foreign_key_ddls, so the tool disowned the very FKs it
            # had created, classified them as the user's, hid the Remove button, and left
            # CDC blocked with no in-UI way out.
            migration_state.set_cdc_preserved_foreign_keys(
                preserved_foreign_key_names(
                    applied_table_conversions(
                        _conversion,
                        conv_state.edited_target_ddls,
                        preserve_foreign_keys=True,
                    )
                )
            )

        async def run_checks(mode: MigrationMode) -> None:
            """Run read-only prerequisite checks for ``mode`` off the event loop."""
            if inventory is None or not inventory.tables:
                migration_state.set_error(
                    "Run Step 1 (Evaluation) first to introspect the source schema."
                )
                refresh()
                return
            # Re-checked at CLICK time, not only when the button rendered: a connection
            # can be edited (or the page left open across a restart) between the two. A
            # configured connection is not enough -- a restored session has both configs
            # but no source password, so the source checks would all read as failed.
            # Before anything is built or flagged as running, and with no await, so the
            # selection snapshot below still precedes the first await. A warning toast,
            # not set_error: nothing failed, and the refreshed panel keeps the notice.
            _conn_block = prereq_connection_block(session)
            if _conn_block is not None:
                ui.notify(_conn_block[2], type="warning", multi_line=True)
                refresh()
                return
            _target_now = _target_inventory()
            generated = migratable_table_names(
                inventory, conv_state.generated_node_ids, _target_now
            )
            if not generated:
                migration_state.set_error(
                    "No tables are ready to migrate. Generate schema DDL in Step 2 "
                    "(Schema Conversion), or point at a target where the tables "
                    "already exist; only tables with a target table can be migrated."
                )
                refresh()
                return
            # The screen's ONE selection formula, as Start Full Load's runner: the checks
            # run on the tables the load would migrate.
            names = resolve_migration_selection(
                inventory, conv_state, migration_state, _target_now
            )
            if not names:
                migration_state.set_error("Select at least one table to check.")
                refresh()
                return
            _selection_at_click = migration_state.selection_snapshot()
            tables = TableSelector().resolve(
                inventory, TableSelection(selected_tables=names)
            )
            source_config = session.source_config
            target_config = session.target_config
            assert source_config is not None and target_config is not None
            # The engine through session_source_type, the screen's one rule (the live
            # config asserted above wins in it).
            _check_engine = session_source_type(session)
            checker = build_prerequisite_checker(
                source_config=source_config,
                source_password=session.source_password,
                target_config=target_config,
                aws_profile=session.aws_profile,
                cdc_stack_phase=(
                    migration_state.cdc_stack_phase
                    if migration_state.cdc_stack_phase_checked
                    and not migration_state.cdc_probe_error
                    else None
                ),
            )
            # THE gate for CDC_REPLICATION_OBJECTS, derived from the PROVISIONER'S OWN
            # predicate rather than re-derived from the migration type. _pg_cdc_handoff_stack
            # is the sole decider of whether this run creates the publication + slot -- its
            # return value IS the cdc_stack_name that _capture_postgres_watermark branches
            # on -- so reusing it makes it structurally impossible for the gate and the
            # provisioner to disagree. Writing `migration_type is CDC_ONLY` here would miss
            # its other None cases (MySQL; CDC already streaming, where the objects DO exist
            # and the check correctly passes).
            _handoff_stack = _pg_cdc_handoff_stack(
                migration_state, source_config, job_manager
            )
            # The watermark decides whether the CONSISTENCY POINT has already been passed,
            # and it is needed twice below, so resolve it once.
            _record_for_gate = _current_job(
                job_manager, getattr(migration_state, "job_id", None)
            )
            _wm_for_gate = _cdc_watermark(_record_for_gate, migration_state)
            request_type = migration_state.migration_type
            request = PrerequisiteCheckRequest(
                mode=mode,
                tables=[table.name for table in tables],
                # Engine selects the CDC-only checks: a PostgreSQL source reports
                # CDC as not-yet-supported (INFO) instead of running MySQL binlog
                # checks that would falsely FAIL.
                source_type=_check_engine,
                # ... AND the consistency point has not been passed yet. The stack predicate
                # alone answers only "is this the provisioning CONFIGURATION"; it stays true
                # for the whole session, so once the load has run it kept asserting a
                # provisioning that already happened -- or never will. A watermark means the
                # load has decided: it either created the objects (slot recorded) or never
                # will (Full-load-only, then the type switched to add CDC). Either way the row
                # must be GRADED against the source, because with the stack predicate alone
                # ALL SIX grading states collapsed to SKIP -- including the two a re-snapshot
                # cannot repair (a publication omitting a selected table; one narrowed to a
                # subset of INSERT/UPDATE/DELETE), which are exactly the states where the
                # connector reports RUNNING while replicating nothing. It also left
                # _render_gapless_choice unreachable, since its trigger is a FAIL with
                # resolvable_by_resnapshot. NO watermark still SKIPs, deliberately: there the
                # tool cannot tell "the load is still coming" from "there will never be one",
                # and guessing would re-block the deploy-the-infra-DURING-the-load flow the
                # tool itself recommends (the v0.1.509/510 regression).
                provisions_replication=(
                    _handoff_stack is not None and _wm_for_gate is None
                ),
                # G147 (MySQL): a Full load + CDC Full Load fences CDC's start point -- its
                # first run and every Re-run, watermark or not -- so "CDC start point can be
                # made exact" is graded there; CDC only runs no Full Load (SKIP).
                records_start_point=(
                    migration_state.migration_type is MigrationType.FULL_LOAD_AND_CDC
                ),
                # Will this start re-snapshot? Read off the EFFECTIVE snapshot mode --
                # the same pure rule the connector config and the Deploy/Start gates use --
                # not off the start mode alone. "manual" is only ONE of the two ways to end
                # up at snapshot.mode=initial: a CDC-only start with no provisioned slot on
                # the watermark lands there too, and keying on "manual" graded that run as
                # if it would resume from a slot that does not exist. The report then FAILed
                # on an absent publication the connector is in fact about to create, while
                # the gates (now on the same rule) said proceed -- a screen disagreeing with
                # the button next to it. When this is True the report re-grades the two
                # absences a re-snapshot repairs, so nothing leaves a red FAIL beside an
                # enabled primary button.
                cdc_start_resnapshots=(
                    _check_engine is SourceType.POSTGRES
                    and pg_snapshot_mode(
                        _wm_for_gate,
                        force_initial_snapshot=(
                            migration_state.cdc_start_mode() == "manual"
                        ),
                    )
                    == "initial"
                ),
                cdc_stack_name=(
                    _handoff_stack
                    or getattr(migration_state, "cdc_stack_name", "")
                    or ""
                ),
                # The re-key map the connector will actually be configured with (already
                # recomputed onto state on every render from the APPLIED target DDL). A
                # re-keyed table whose source REPLICA IDENTITY cannot supply the added key
                # column can lose DELETEs silently (on older infrastructure, and on v51+ until
                # the source-key unique index is valid), and only the source catalog can say
                # whether it can -- so the check needs this map, not a re-derivation.
                message_key_columns={
                    table: list(cols)
                    for table, cols in (
                        migration_state.cdc_message_key_columns() or {}
                    ).items()
                    if table in set(names)
                },
                # G17 (PostgreSQL, Full load + CDC after its Full Load, before CDC starts): the
                # selected tables the watermark does not cover yet. Their guarded load adds
                # each to CDC's publication before its copy, so the existence check must not
                # count them missing from it -- that FAIL would hold the very Retry that adds
                # them (and Deploy and Start with it).
                cdc_pending_tables=(
                    fl_cdc_pending_additions(
                        migration_state, job_manager, names, job=_record_for_gate
                    )
                    if _check_engine is SourceType.POSTGRES
                    else []
                ),
                loaded_tables=[
                    chunk.chunk_id
                    for chunk in getattr(_record_for_gate, "chunks", None) or ()
                    if chunk.status == "DONE"
                ],
            )
            from nicegui import run

            # Acknowledge the click immediately: clear any prior error, flag the
            # mode as running, and re-render so a spinner/"checking..." appears
            # right below the button before the (slow) read-only checks start.
            migration_state.clear_outputs()
            migration_state.set_prereq_running(mode)
            # The operator is working on Prerequisites, so make it the active sub-step: its
            # results must stay open when the run ends. A restored session keeps its
            # persisted later sub-step (Full load only lands on Full Load, Full load + CDC
            # and CDC only on CDC), and Prerequisites stayed open only while the checks ran
            # or still blocked (prerequisites_section_expanded) -- so a PASSING run
            # collapsed it the moment it finished and showed that later step, before a WARN
            # could be read. The panel's own Continue button moves on (the route choice's
            # "Start over" sets Full Load itself after a passing re-run).
            migration_state.set_active_substep("prerequisites")
            refresh()
            try:
                # Feed the migration-wide exclusion into the gate so a column excluded
                # from the load is judged against the target as it will be written: an
                # excluded NOT NULL/no-default target column FAILs loadability here
                # instead of failing every batch mid-load. The EFFECTIVE set -- the same
                # one the Full Load inputs use -- so the gate never judges a key column
                # the load would keep (effective_lob_exclusions).
                # The conversion the render just recorded -- not a fresh full-inventory
                # convert on the event loop for every click of Run checks.
                _prereq_exclusions = effective_lob_exclusions(migration_state, inventory)
                # The oversized-LOB columns to ask the per-value SIZE question about.
                # Derived here, from the same helper that drives the Evaluation finding
                # and the exclusion picker, because it lives in this UI layer and the
                # core gate must not import it. Without this the size check does not run
                # at all -- and until it existed, the finding's own instruction ("check
                # the largest value in each column") had no tool support anywhere.
                # offerable=False: a column that cannot be excluded (its PostgreSQL domain
                # is NOT NULL) is still measured -- an oversized value fails its row too.
                _prereq_lob_columns = {
                    candidate.table: tuple(candidate.columns)
                    for candidate in (
                        lob_exclusion_candidates(
                            SourceInventory(tables=list(tables)),
                            source_type=session_source_type(session),
                            offerable=False,
                        )
                        or ()
                    )
                }
                # The excluded columns the load's overlay makes nullable: never
                # unfillable. Legacy (omit-only) entries are judged as before.
                # Every type: the Full Load pre-pass, and Start CDC for CDC only, make an
                # overlay column nullable with no DEFAULT before the first write.
                _prereq_overlay = overlay_lob_exclusions(migration_state, inventory)
                # Each candidate's TARGET type from the applied DDL, so the size check's
                # limit is the one the exclusion popup shows (an edit can remap a type), and a
                # domain's from the type Aurora DSQL holds it as.
                _applied_now = migration_state.applied_conversions()[0]
                _live_types = migration_state.live_target_column_types()
                _prereq_limit_types = {
                    table.name: target_limit_types(
                        table,
                        getattr(_applied_now.get(table.name), "target_ddl", None),
                        _live_types,
                    )
                    for table in tables
                    if table.name in _prereq_lob_columns
                }
                # Each table's applied DDL: whether Aurora DSQL refuses a column CDC leaves out
                # of its change events is the target's NULL rule, and a column's type decides
                # whether CDC stores there what Full Load stores.
                _prereq_applied_ddls = {
                    name: getattr(conversion, "target_ddl", None)
                    for name, conversion in _applied_now.items()
                    if getattr(conversion, "target_ddl", None)
                }
                # G25 (route rule B): on a PostgreSQL CDC stack whose connectors were started
                # before, the publication/slot row defers to the Start CDC dialog, which judges
                # them against the stack's own record -- read here, on the event loop.
                from dsql_migrator.ui.data_migration._cdc_status import cdc_stack_has_streamed

                _stack_started = bool(cdc_stack_has_streamed(migration_state))
                _plugin_tier = cdc_plugin_tier(migration_state, job_manager)
                report = await run.io_bound(
                    lambda: checker.check(
                        request,
                        tables=tables,
                        excluded_columns=_prereq_exclusions,
                        lob_columns=_prereq_lob_columns,
                        overlay_columns=_prereq_overlay,
                        lob_limit_types=_prereq_limit_types,
                        cdc_stack_started=_stack_started,
                        applied_ddls=_prereq_applied_ddls,
                        plugin_tier=_plugin_tier,
                        foreign_keys=foreign_key_columns(
                            _applied_now, [table.name for table in tables]
                        ),
                    )
                )
            except Exception as exc:  # noqa: BLE001 - surface as inline feedback
                migration_state.clear_prereq_running(mode)
                migration_state.open_prereq_review()
                migration_state.set_error(
                    "Prerequisite checks could not complete: "
                    + source_error_text(exc, source_config, session.source_password)
                )
                refresh()
                return
            migration_state.clear_prereq_running(mode)
            # Recorded with the type it was graded for: CDC only and Full load + CDC share
            # the CDC-mode report, and some rows are graded per type (G147).
            migration_state.set_prereq_report(mode, report, migration_type=request_type)
            # Keep the results open until the operator moves on -- also where a later
            # sub-step is pinned active (CDC only with its infrastructure ready, or an
            # infrastructure create / delete in flight), which the active sub-step set at
            # the click cannot hold against.
            migration_state.open_prereq_review()
            # Pin the exact table set the checks covered. The picker locks the moment
            # a report exists (``selection_locked`` below), so from here on this set
            # IS the migration scope -- but until now it was only implied by the
            # default when the user never touched the picker, leaving
            # ``migration_state.selection`` empty. Anything downstream that reads the
            # selection (the CDC connector's TableIncludeList / SinkTopics and the
            # topic partition plan) then resolved to "no tables". Recording it makes
            # the confirmed scope explicit, so a CDC deploy fired right after the
            # checks -- before any Full Load watermark exists -- gets the real set. Only
            # when the selection did not change during the run (a table-rule Save or a
            # tree tick meanwhile already left an explicit selection; prereq_scope_gap
            # holds Start if it added a table the checks did not cover).
            migration_state.pin_checked_selection(names, expected=_selection_at_click)
            # Record the prerequisite-check outcome on the activity log so the
            # timeline shows readiness was assessed and whether it passed. Both
            # modes run the same prerequisite checker, so the action label is
            # unified ("prerequisite check"); the category distinguishes them.
            category = (
                ActivityCategory.CDC
                if mode is MigrationMode.CDC
                else ActivityCategory.FULL_LOAD
            )
            blockers = sum(
                1
                for r in report.results
                if r.required
                and str(getattr(r.status, "value", r.status)).upper() == "FAIL"
            )
            log_activity(
                category,
                "prerequisite check",
                status=(
                    ActivityStatus.SUCCESS
                    if report.can_proceed
                    else ActivityStatus.INFO
                ),
                detail=(
                    "ready"
                    if report.can_proceed
                    else f"not ready: {blockers} required check(s) failed"
                ),
            )
            refresh()

        with ui.column().classes("w-full gap-3"):
            # Migration-type selector (AWS DMS-style): Full load only / CDC only /
            # Full load + CDC. The combined type runs Full Load then auto-advances
            # to the CDC step (gapless handoff from the watermark).
            #
            # job_manager is required: without it an IN-FLIGHT connector start is
            # invisible (no connectors yet, phase not "running", and on a CDC-only
            # plan the full_load step is not IN_PROGRESS), which left the tiles
            # switchable while Start CDC was already running.
            _type_lock_reason = migration_type_lock_reason(
                migration_state, status=status, job_manager=job_manager
            )
            _fl_only_refusal = full_load_only_switch_refusal(
                migration_state, job_manager, _current
            )
            _render_migration_type_selector(
                ui,
                migration_state,
                status=status,
                refresh=refresh,
                # One evaluation drives BOTH the disabled state and the explanation,
                # so a lock can never appear without its reason.
                locked=_type_lock_reason is not None,
                lock_reason=_type_lock_reason,
                # Gate the CDC tiles by source engine. MySQL and PostgreSQL both
                # support CDC now (PG via pgoutput logical replication -> MSK -> DSQL
                # sink), so all three tiles are enabled for them; the gate stays as a
                # defensive default that would disable the CDC tiles for any future
                # engine whose CDC path is not shipped.
                # session_source_type, NOT a source_config read with a MySQL fallback: a
                # RESTORED session (reconnect / task replacement) has the engine recorded
                # WITHOUT a source_config, so the fallback showed a PostgreSQL operator the
                # MySQL tile semantics -- which would have defeated the engine-aware copy
                # entirely. That helper exists for exactly this class of bug and is what
                # every other PostgreSQL-aware surface uses.
                source_type=session_source_type(session),
                # G137: Full load only would leave a table read in parts torn.
                type_refusals=(
                    {MigrationType.FULL_LOAD_ONLY: _fl_only_refusal}
                    if _fl_only_refusal
                    else None
                ),
            )
            _render_unused_cdc_slot(ui, migration_state, session, _current)
            # Plan-level CDC discovery surfacing: the moment the plan includes CDC,
            # the discovery (armed below on has_cdc) populates cdc_other_stacks. Show
            # any existing CDC infrastructure right here -- where the user selects the
            # type -- so they can ATTACH instead of navigating to the deep CDC substep
            # only to find a duplicate-deploy risk (a second, costly MSK cluster).
            if "cdc" in substeps_for_type(migration_type):
                _render_cdc_existing_infra_banner(
                    ui, migration_state, refresh,
                    job_manager=job_manager, inventory=inventory, session=session,
                )
                # Surface the CDC-specific Evaluation finding right where CDC is
                # chosen. The assessment already detects FK cascades that CDC cannot
                # replicate (they never reach the binary log), but that finding lived
                # only in the Evaluation report -- read BEFORE the user knew whether
                # CDC was in scope. Its own guidance starts with "Before starting
                # CDC", so this is the moment it is actionable.
                # Only the tables this migration moves: CDC never captures the others.
                _cascade_tables = cdc_cascade_gap_tables(
                    _assessment(),
                    tables=(
                        resolve_migration_selection(
                            inventory, conv_state, migration_state, _target_inventory()
                        )
                        if inventory is not None
                        else None
                    ),
                )
                if _cascade_tables:
                    _listed = ", ".join(_cascade_tables[:6]) + (
                        f" +{len(_cascade_tables) - 6} more"
                        if len(_cascade_tables) > 6
                        else ""
                    )
                    _noun = "table" if len(_cascade_tables) == 1 else "tables"
                    render_notice(
                        ui,
                        tone="warning",
                        header=(
                            "CDC cannot replicate this schema's cascading foreign keys"
                        ),
                        body=(
                            f"{len(_cascade_tables)} {_noun} use foreign keys with "
                            f"automatic ON DELETE/UPDATE actions ({_listed}). MySQL "
                            "applies those to child rows inside InnoDB, so they never "
                            "reach the binary log — CDC replicates the parent change "
                            "but not the cascaded child change, leaving orphaned rows "
                            "on the target during replication. The tool re-creates "
                            "these foreign keys on Aurora DSQL only at cut over (never "
                            "during replication), so any such orphan then fails Aurora "
                            "DSQL's validation of that key, which holds the cut over "
                            "until it is fixed, and is reported by the Validation "
                            "orphan-record check. Replace the automatic actions with "
                            "explicit child-row statements in your application before "
                            "starting CDC, and quiesce source writes before the final "
                            "cut-over comparison. See Evaluation for the full list."
                        ),
                    )

            with ui.row().classes("items-center gap-2"):
                ui.label("Data Migration status:").classes(
                    "text-sm text-gray-500"
                )
                # The words of the step's header. Without a view of its own the step shows
                # the Full Load PHASE: the step's status is also DONE when only CDC ran.
                _shown = data_migration_step_view(
                    session, migration_state, job_manager
                ) or status_view(full_load_phase)
                render_state(ui, _shown.label, tone=_shown.tone)

            if inventory is None:
                render_notice(
                    ui,
                    tone="warning",
                    header="Run Step 1 first",
                    body="No source inventory yet. Run Step 1 (Evaluation) to introspect "
                    "the source schema.",
                )
                return
            if not session.has_target():
                render_notice(
                    ui,
                    tone="warning",
                    header="No target connection",
                    body="No target connection configured. Set it up in the Connect "
                    "section above before starting the migration.",
                )
                return
            if not inventory.tables:
                render_notice(
                    ui,
                    tone="warning",
                    header="Nothing to migrate",
                    body="The source inventory has no tables to migrate.",
                )
                return

            if migration_state.load_refusal and status is not StepStatus.IN_PROGRESS:
                render_notice(
                    ui,
                    tone="warning",
                    header="The load did not start",
                    body=f"{migration_state.load_refusal} Nothing was read or written, so the "
                    "tables on Aurora DSQL are as they were.",
                )
            error = migration_state.error
            shown_error = ""
            if error and status is not StepStatus.IN_PROGRESS:
                # An error recorded under a DIFFERENT migration type is carried-over
                # context, not a live failure of the current selection: it stays (the
                # gap it reports is real, and CDC does not backfill a Full Load gap) but
                # is demoted from error to warning, so the screen no longer shows
                # "Migration failed" beside a "Success" header and a DONE status.
                notice = stale_error_notice(
                    error,
                    migration_type=migration_type,
                    error_migration_type=migration_state.error_migration_type,
                    dropped_rows=rows_dropped_by_a_complete_load(migration_state, job_manager),
                    # Accepting the quarantine RESOLVES this error; the step's own
                    # "complete -- with an accepted gap" notice carries the facts.
                    quarantine_accepted=view_gap_accepted(
                        migration_state,
                        _current,
                        scoped_full_load_view(
                            migration_state, job_manager,
                            migration_state.drawn_selection(), job=_current,
                        ),
                    ),
                )
                if notice is not None:
                    _tone, _header, shown_error = notice
                    render_notice(ui, tone=_tone, header=_header, body=shown_error)

            async def refresh_browser() -> None:
                """Re-introspect this session's source + target for the picker.

                Session-scoped: uses only this session's connections/state so a
                refresh in one browser session never affects another. Updates the
                evaluation result so the migratable set (generated DDL + tables
                now present on the target) reflects the latest schema -- e.g.
                tables just created on the target in Step 2.
                """
                from nicegui import run as _run

                from dsql_migrator.ui.evaluation import (
                    _default_introspector_factory,
                    _default_target_browser_factory,
                    session_source_label,
                    with_refreshed_catalogs,
                )

                current = eval_state.result
                if current is None:
                    ui.notify(
                        "Run Step 1 (Evaluation) first to introspect the schema.",
                        type="warning",
                    )
                    return
                if not session.has_source() or not session.has_target():
                    ui.notify(
                        "Configure and verify the source and target connections "
                        "first, then refresh.",
                        type="warning",
                    )
                    return
                ui.notify("Refreshing source/target objects...", type="info")
                # Everything about the connections being read, taken once, now: another
                # source or cluster tested on Connect while the reads run must not lend
                # its name, engine or endpoint to these catalogs.
                source_label = session_source_label(session)
                source_config = session.source_config
                source_engine = session_source_type(session)
                target_config = session.target_config
                try:
                    introspector = _default_introspector_factory(
                        session.source_password
                    )
                    new_inventory = await _run.io_bound(
                        introspector.introspect, source_config
                    )
                    browser = _default_target_browser_factory(session.aws_profile)
                    new_target = await _run.io_bound(browser.browse, target_config)
                except Exception as exc:  # noqa: BLE001
                    ui.notify(
                        "Could not refresh objects: "
                        + source_error_text(exc, source_config, session.source_password),
                        type="negative",
                    )
                    return
                # ``replace`` copies every field this rebuild does not change -- including
                # ``source_type``, which it used to drop, titling a PostgreSQL migration's
                # exported Evaluation report "MySQL to Aurora DSQL...".
                # The assessment is recomputed with both catalogs (the database-level
                # limits count the target too), graded by the engine the inventory was
                # just read with, off the event loop; every other field is copied.
                refreshed = await _run.io_bound(
                    with_refreshed_catalogs,
                    current,
                    inventory=new_inventory,
                    target_inventory=new_target,
                    # Re-stamp with the cluster this catalog was just read from, or
                    # the pair stays flagged stale and the refresh fixes nothing.
                    target_endpoint=getattr(target_config, "cluster_endpoint", None),
                    source_type=source_engine,
                    vanished=list(getattr(introspector, "last_vanished", None) or []),
                    source_label=source_label,
                )
                from dsql_migrator.ui.evaluation import set_result_if_unchanged

                # Never over a newer Evaluation that finished while the catalogs were read.
                if not set_result_if_unchanged(eval_state, current, refreshed):
                    from dsql_migrator.ui.evaluation import refresh_stepped_aside_text

                    stepped_aside = refresh_stepped_aside_text(eval_state)
                    if stepped_aside:
                        ui.notify(stepped_aside, type="warning")
                    refresh()
                    return
                ui.notify("Object browser refreshed.", type="positive")
                refresh()

            job = _current_job(job_manager, migration_state.job_id)

            # Why the table picker is frozen (None = still editable). Single source for
            # both the boolean and the lock tooltip's wording, so the control and its
            # explanation can never drift apart.
            selection_lock = selection_lock_reason(
                migration_state,
                job_manager,
                status=status,
                migration_type=migration_type,
                has_job=job is not None,
            )
            selection_locked = selection_lock is not None

            # When locked because CDC is actually streaming, reflect the REAL set of
            # tables the connectors were deployed with (watermark-covered / confirmed
            # selection), not the generic "everything on the target" default -- so a
            # reconnect shows what CDC is truly replicating instead of every table
            # ticked-and-frozen. Only for the live-CDC lock -- the other lock causes
            # (a finished Full Load, deployed-but-not-started CDC infra) have no
            # connector table list to reflect, so they keep the normal selection view.
            locked_selection: Optional[list[str]] = None
            if selection_locked and cdc_streaming_started(migration_state, job_manager):
                cdc_wm = getattr(job, "watermark", None) if job is not None else None
                real = [
                    t.name for t in _cdc_tables_for_config(migration_state, inventory, cdc_wm)
                ]
                # Only override the default when we can actually resolve the streamed
                # set. If it comes back empty (no watermark row-counts and no confirmed
                # selection), fall back to the normal selection view rather than
                # showing "0 tables" while CDC is clearly running -- an empty override
                # would misrepresent just as much as "everything selected" did.
                locked_selection = real or None

            # Set the object browser apart from the rest of the page with a
            # tinted, bordered panel so it reads as a distinct browser region.
            with ui.column().classes(
                "w-full gap-2 p-3 rounded-lg border border-gray-200 bg-gray-50"
            ):
                # The target catalog is what makes an already-created table count as
                # migratable, so when it belongs to a DIFFERENT cluster the picker is
                # deliberately narrowed to this session's generated DDL (see
                # _target_inventory). Say so: silently offering fewer tables than the
                # connected cluster can actually take is its own confusion.
                _eval_result = eval_state.result
                if target_inventory_is_stale(
                    _eval_result, getattr(session, "target_config", None)
                ):
                    render_notice(
                        ui,
                        tone="warning",
                        header="Target catalog is from a different cluster",
                        body=(
                            "It was read from "
                            f"{_eval_result.target_endpoint}; the connected target is "
                            f"now {session.target_config.cluster_endpoint}. Tables "
                            "already present on the connected cluster cannot be "
                            "detected until you refresh, so only tables whose DDL was "
                            'generated in this session are offered. Use "Refresh '
                            'objects" to re-read the target.'
                        ),
                    )
                _clashing = sorted(
                    relation_clash_names(inventory) & {t.name for t in inventory.tables}
                )
                if _clashing:
                    _shown = ", ".join(_clashing[:5]) + (
                        f" and {len(_clashing) - 5} more" if len(_clashing) > 5 else ""
                    )
                    render_notice(
                        ui,
                        tone="warning",
                        header=(
                            f"{len(_clashing)} table{'s' if len(_clashing) != 1 else ''} "
                            "cannot be migrated"
                        ),
                        body=(
                            f"{_shown}: each shares its first 63 bytes of name with another "
                            "table or view of its schema, and Aurora DSQL stores names cut "
                            "to 63 bytes, so their rows would go into one table. Schema "
                            "Conversion did not create them. Shorten the names on the "
                            "source, then re-run Step 1 (Evaluation)."
                        ),
                    )
                _render_table_selection(
                    ui,
                    inventory,
                    migration_state,
                    migratable_table_names(
                        inventory, conv_state.generated_node_ids, _target_inventory()
                    ),
                    target_existing=target_existing_table_names(
                        inventory, _target_inventory()
                    ),
                    # Pre-tick this session's Schema Conversion selection (falling back
                    # to the target-existing set only when nothing was generated here),
                    # so picking 3 tables in Step 2 does not arrive with 11 ticked.
                    default_selection=default_migration_selection(
                        inventory,
                        conv_state.generated_node_ids,
                        _target_inventory(),
                        conv_state.ticked_node_ids,
                    ),
                    # Refresh objects stays hidden once a Full Load job exists, as it
                    # always was: Full load only can now change the set after a load
                    # (G12) and Full load + CDC can until CDC starts (G16, G17), but
                    # re-introspecting would change the inventory every loaded table,
                    # Validation and the exclusions are judged against.
                    on_refresh=refresh_browser if job is None else None,
                    locked=selection_locked,
                    lock_reason=selection_lock,
                    locked_selection=locked_selection,
                    on_selection_change=_on_tree_selection_change,
                    # Re-checked at the click (another tab may have started a load), and
                    # the stored set re-ticked by a page refresh if it refuses.
                    lock_check=(
                        (lambda: table_set_lock_reason(migration_state, job_manager, session))
                        if job is not None
                        else None
                    ),
                    on_locked=refresh,
                    hint=_table_tree_hint(
                        migration_state,
                        job_manager,
                        job=job,
                        locked=selection_locked,
                        migration_type=migration_type,
                    ),
                    filter_state=_tree_filter_state,
                    # Full load + CDC after its Full Load, before CDC starts (G16): which
                    # leaves may be ticked (lock icons), re-read at the click whatever type
                    # this tree rendered under (another tab may have switched it). Every
                    # other type gets no lock, so it renders exactly today's tree.
                    add_lock_fn=(
                        (lambda: table_set_add_lock(migration_state, job_manager))
                        if job is not None
                        else None
                    ),
                )
                # Exclude tables & columns: the one home for every migration type, right
                # under the tree it edits (a local refreshable the tree ticks refresh).
                _exclusion_row["row"] = render_exclusion_button_row(ui, _exclusion_ctx)
                _exclusion_ctx.extra["row_refresh"] = _refresh_exclusion_row

            # Migration-wide oversized-LOB exclusion, offered for any type that
            # includes a Full Load -- right after the picker, BEFORE the checks, so
            # the operator can drop a column before the load that would carry it and
            # the prerequisite gate then judges the exact post-exclusion column set.
            # (CDC-only keeps its copy inside the CDC sub-flow, next to the
            # column.exclude.list preview it feeds.)
            #
            # Editable up until the migration is COMMITTED, using the SAME lock as
            # the table picker (``selection_locked``): a prerequisite report existing
            # is a preview, not a commitment, so it must NOT freeze the choice (the
            # picker was explicitly changed away from that "too early and a dead end"
            # behavior). The exclusion is baked only once a Full Load has run, CDC is
            # streaming, or the CDC stack (with its column.exclude.list) is deployed
            # -- exactly ``selection_locked``, with one exception: after a load the TABLE
            # set stays editable in Full load only (G12, both directions) and in Full load +
            # CDC until CDC first starts (G16, G17: an added table loads under the guards
            # first; even with its CDC infrastructure deployed), while the column exclusions
            # stay locked (``exclusion_lock_state``). A change made after the checks ran but
            # before the load is caught at the Run button (see
            # ``full_load_run_guard_reason``), so a stale PASS never starts a load
            # against an unchecked column set. The lock is silent: the greyed picker
            # beside it already explains why inputs are frozen.
            # The tables a Full Load will migrate (same logic the run uses) -- used
            # both to re-surface the selection for confirmation below AND to scope the
            # oversized-LOB panel to the SELECTED tables. Computed BEFORE the panel so
            # the panel filters to the effective selection: picking one schema in
            # Schema Conversion only pre-ticks the picker (``migration_state.selection``
            # stays the empty "= all" default until touched), so passing the raw
            # selection used to list LOB columns from every schema.
            # The same formula the live exclusion inputs use (resolve_migration_selection).
            selected_names = resolve_migration_selection(
                inventory, conv_state, migration_state, _target_inventory()
            )
            # job_id, not the FULL_LOAD step: CDC alone promotes that step to DONE (see
            # exclusion_card_locked, which this reason must agree with).
            # Every exclusion gate (this screen, the header Run, Deploy, Attach) judges the
            # tables THIS render resolved. The exclusions themselves are edited in the
            # "Exclude tables & columns" popup under the table list.
            migration_state.set_resolved_selection(selected_names)
            # The capture list CDC will send after this load: computed ONCE per render for
            # the Continue/Start hold (Full load + CDC only).
            _pre_load_capture_now = (
                _pre_load_capture(migration_state, inventory)
                if migration_type is MigrationType.FULL_LOAD_AND_CDC
                and getattr(migration_state, "job_id", None) is None
                else None
            )
            # A Full Load that already ran (live job, or the step reached DONE --
            # both survive a session restore) is proof its prerequisites passed at
            # start time, so a missing in-memory report (not persisted across a
            # reconnect) must not re-lock the re-run button.
            # A saved exclusion that no longer applies (a key column, a column another
            # selected table's foreign key references, a column the source dropped) holds
            # Continue and Start Full Load while the card above can still remove it; so
            # does a source column the applied target DDL lacks (42703). The same helper
            # guards the header Run and runner(), so no entry point disagrees.
            _exclusion_block = data_migration_exclusion_block(
                migration_state, job_manager, session, inventory,
                capture=_pre_load_capture_now,
            )
            # Not a hold: a Full load + CDC selection too large for one CDC pipeline may still
            # be loaded and narrowed before CDC starts (G16). The Full Load card warns; Deploy
            # CDC infrastructure and Start CDC hold on the capture they really send.
            _table_list_warning = pre_load_table_list_warning(
                migration_state, job_manager, session, inventory
            )
            # ...nor a selected table whose name CDC cannot stream (cdc_topic_name_refusal):
            # loaded, it can be unticked before CDC starts.
            _topic_name_warning = pre_load_topic_name_warning(
                migration_state, job_manager, session, inventory
            )
            # ...nor one with a network-address column the deployed CDC infrastructure's sink
            # plugin cannot stream (cdc_network_type_refusal): a redeploy before the load fixes it.
            _network_type_warning = pre_load_network_type_warning(
                migration_state, job_manager, session, inventory
            )
            # ...nor a PostgreSQL inet primary key that is text on Aurora DSQL or in the DDL
            # the load creates the table from: CDC would not find the rows this load writes.
            _inet_key_warning = pre_load_inet_text_key_warning(
                migration_state, job_manager, session, inventory
            )
            # ...nor a column whose edited type the deployed CDC infrastructure's sink plugin
            # cannot write: a redeploy before the load fixes it.
            _edited_type_warning = pre_load_edited_type_warning(
                migration_state, job_manager, session, inventory
            )
            # After a set change (Full load only, G12): the tables selected since the load are
            # not vouched for by its prerequisite pass. Full load + CDC (G17): the tables its
            # watermark does not cover yet, whatever the record holds for them -- the same
            # guard, they never passed the checks either.
            if migration_type is MigrationType.FULL_LOAD_ONLY:
                _scope_added = scope_change(
                    job,
                    scope_full_load_job(
                        job,
                        full_load_scope_names(migration_state, job_manager, selected_names),
                    ),
                )[0]
            elif migration_type is MigrationType.FULL_LOAD_AND_CDC and job is not None:
                _scope_added = fl_cdc_pending_additions(
                    migration_state, job_manager, selected_names, job=job
                )
            else:
                _scope_added = []
            guard_reason = full_load_run_guard_reason(
                migration_state,
                inventory,
                prereq_mode=prereq_mode,
                has_run=job is not None or status is StepStatus.DONE,
                exclusion_block=_exclusion_block,
                added_since_run=_scope_added,
                plugin_tier=cdc_plugin_tier(migration_state, job_manager),
            )
            active = resolve_active_substep_for_type(
                migration_state.active_substep,
                migration_type=migration_type,
                has_job=job is not None,
                full_load_done=full_load_phase is StepStatus.DONE,
            )
            # Pin the view to CDC once connectors have actually been deployed. The
            # sub-step resolver falls back to full_load/prerequisites when no explicit
            # active sub-step is stored, and nothing persisted "cdc" -- so a re-render
            # after a CDC Retry (or a reconnect) would collapse the CDC section and
            # snap the user back to Prerequisites even though CDC is live. If the type
            # includes CDC and connectors exist, CDC is unambiguously the active step;
            # persist it so retries/re-renders stay put. (Only when it would otherwise
            # drift off "cdc", to avoid needless writes on steady-state polls.)
            # Widened beyond "connectors exist": a teardown in flight, and a CDC-only
            # session whose infrastructure is deployed or ready but not yet started, are
            # both CDC work with no connectors yet -- and both used to collapse the CDC
            # section right after the operator acted on it.
            _infra_job = _current_job(
                job_manager, getattr(migration_state, "cdc_deploy_job_id", None)
            )
            if (
                should_pin_cdc_substep(
                    migration_type=migration_type,
                    has_connectors=bool(
                        getattr(migration_state, "cdc_connector_names", None)
                    ),
                    infra_prep_state=cdc_infra_prep_state(
                        migration_state, job_manager
                    ),
                    infra_action_kind=getattr(
                        migration_state, "cdc_action_kind", None
                    ),
                    infra_action_running=(
                        _infra_job is not None
                        and _infra_job.status in ("PENDING", "RUNNING")
                    ),
                )
                and active != "cdc"
            ):
                active = "cdc"
                migration_state.set_active_substep("cdc")
            # Keep the stepper in view across a *real* sub-step transition (e.g.
            # "Continue to CDC", or connectors that were found, which collapses the
            # sections above and would otherwise leave the retained scroll position
            # stranded near the page bottom). Only fire on an actual change of the
            # active sub-step -- never on the routine progress-poll re-renders that
            # keep the same active sub-step -- so the page is never yanked while
            # the user reads a running Full Load.
            if (
                migration_state.last_rendered_substep is not None
                and migration_state.last_rendered_substep != active
            ):
                ui.timer(
                    0.05,
                    lambda: ui.run_javascript(
                        "const el=document.querySelector('.dm-substeps-anchor');"
                        "if(el){el.scrollIntoView("
                        "{behavior:'smooth',block:'start'});}"
                    ),
                    once=True,
                )
            migration_state.last_rendered_substep = active
            # Per-step "done" state for the vertical stepper headers: a completed
            # step collapses to a header with a ✓ (Quasar `done` prop) so the
            # downward flow shows progress at a glance. Prerequisites are done once
            # their checks pass (guard cleared); Full Load once its workflow step is
            # DONE; CDC while it streams (a failed connector is marked as an error).
            prereq_done = guard_reason is None
            full_load_done = full_load_phase is StepStatus.DONE
            cdc_shown = cdc_shown_state(migration_state, job_manager)

            def go(substep: str) -> None:
                migration_state.close_prereq_review()
                migration_state.set_active_substep(substep)
                refresh()

            def _follow_load() -> None:
                follow_job(
                    migration_state, job_manager, migration_state.job_id,
                    session=session, inventory=inventory,
                )

            def start_full_load() -> None:
                migration_state.close_prereq_review()
                migration_state.set_active_substep("full_load")
                _job_before = migration_state.job_id
                runner()
                if migration_state.job_id != _job_before:
                    _follow_load()
                elif not full_load_running(_current_job(job_manager, _job_before)):
                    migration_state.cdc_auto_start.disarm()  # refused: nothing to wait for
                refresh()

            def open_cdc_deploy() -> Optional[Callable[[], object]]:
                if not cdc_infra_can_deploy_now(migration_state, job_manager):
                    return None
                return partial(
                    open_cdc_infra_deploy, ui, migration_state, job_manager, refresh,
                    inventory=inventory, session=session,
                )

            def stop_full_load() -> None:
                # Cooperatively stop the running Full Load: already-loaded tables
                # are kept; in-flight/queued tables become retryable. The worker
                # finishes its current batch and the job ends as CANCELLED.
                job_id = migration_state.job_id
                if job_id is not None:
                    # Record the REQUEST, not just its outcome: the stop is cooperative, so
                    # minutes can pass between the click and the run ending, and without this
                    # the log could not tell an operator-requested stop from a crash that
                    # happened to end the run at the same moment.
                    log_activity(
                        ActivityCategory.FULL_LOAD,
                        "stop requested",
                        status=ActivityStatus.INFO,
                        detail=(
                            "operator requested a stop -- in-flight batches finish first, "
                            "and every table already loaded is kept"
                        ),
                    )
                    job_manager.request_cancel(job_id)
                refresh()

            def _run_retry_for(
                names_to_retry: Sequence[str], *, index_only: "Sequence[str]" = (),
                check_writers: bool = True,
            ) -> None:
                # Shared scoped re-run: carries succeeded tables forward and re-runs
                # ONLY ``names_to_retry`` (the failed set, or a single table picked
                # via per-table Reload), reusing the original watermark. Works for a
                # DONE table too (e.g. reloading a quarantine table after fixing the
                # source value), since it re-seeds exactly those chunks. ``index_only``
                # (P4a, Retry unfinished tables): loaded tables among them that only get
                # their secondary indexes -- never reloaded, never dropped. ``check_writers``
                # False: the caller has just asked for the running CDC pipelines itself.
                if _refuse_second_load():
                    return
                _restore_block = cutover_restore_block_reason(migration_state)
                if _restore_block:
                    ui.notify(_restore_block, type="warning", position="top")
                    return
                # G129: no reload while CDC is live -- the step disables Retry and Reload then;
                # this also covers a stale button and the exclusion popup's Change & reload. A
                # load beside the sink inserts only the rows missing on the target, so a row the
                # source deletes during the copy, deleted by the sink before the copy wrote it,
                # would be written back. Stop CDC first, reload, then Start CDC again (G132:
                # while a Start CDC, Stop CDC or Delete runs, wait for it to finish).
                _cdc_hold = cdc_load_hold(migration_state, job_manager, keeps_watermark=True)
                if _cdc_hold is not None:
                    ui.notify(_cdc_hold[0], type="warning", position="top", multi_line=True)
                    return
                current = _current_job(job_manager, migration_state.job_id)
                if current is None:
                    ui.notify(
                        "No previous load run found to retry from.",
                        type="warning",
                        position="top",
                    )
                    return
                names = [n for n in names_to_retry]
                if not names:
                    ui.notify(
                        "No tables selected for retry.",
                        type="info",
                        position="top",
                    )
                    return
                # G12: after a Full load only set change the retry follows the CURRENT
                # selection -- a table no longer selected is left as is (never reloaded or
                # dropped), and a table selected since needs its prerequisite checks. G16:
                # Full load + CDC follows the record's tables still selected; G17: plus, until
                # CDC starts, the tables its watermark does not cover yet -- each loaded under
                # the guards and then captured from the Full Load's start point. An unchanged
                # set (and CDC only) is the record itself: today's path.
                _selected_now = resolve_migration_selection(
                    inventory, conv_state, migration_state, _target_inventory()
                )
                if (
                    not _selected_now
                    and migration_state.migration_type in (
                        MigrationType.FULL_LOAD_ONLY,
                        MigrationType.FULL_LOAD_AND_CDC,
                    )
                    and migration_state.selection_touched
                    and table_set_editable_after_load(migration_state, job_manager)
                ):
                    # Every table unticked after the load: nothing is selected, so nothing
                    # may be reloaded (the tables are left as is).
                    ui.notify(
                        "No table is selected for this migration. Tick the tables to load "
                        "in the table list first.",
                        type="warning",
                        position="top",
                    )
                    return
                _scoped_view = scoped_full_load_view(
                    migration_state, job_manager, _selected_now, job=current
                )
                _run_table_names: Optional[list[str]] = None
                # G17: in Full load + CDC "new" is keyed by COVERAGE, not by the record: a
                # table the watermark does not cover is guarded again on every attempt (a
                # second try, a Reload, a Change & reload), whatever chunk the record has.
                _fl_cdc = migration_state.migration_type is MigrationType.FULL_LOAD_AND_CDC
                _covered_now = (
                    cdc_covered_names(getattr(current, "watermark", None)) if _fl_cdc else None
                )
                _cdc_additions: tuple = ()
                if _scoped_view is not current or (
                    _covered_now is not None and any(n not in _covered_now for n in names)
                ):
                    _decision = retry_scope_block_reason(
                        names,
                        [c.chunk_id for c in _scoped_view.chunks],
                        (
                            list(_covered_now)
                            if _covered_now is not None
                            else [c.chunk_id for c in current.chunks]
                        ),
                        lambda new: (
                            _cdc_addition_guard(
                                migration_state, job_manager, current, new, session
                            )
                            if _covered_now is not None
                            else None
                        ) or retry_added_tables_guard(
                            migration_state, job_manager, session, inventory, new
                        ),
                    )
                    if _decision.refusal:
                        ui.notify(
                            _decision.refusal, type="warning", position="top",
                            multi_line=True,
                        )
                        return
                    if _decision.notice:
                        ui.notify(
                            _decision.notice, type=_decision.notice_tone,
                            position="top", multi_line=True,
                        )
                    names = list(_decision.names)
                    if not names:
                        return
                    _run_table_names = [c.chunk_id for c in _scoped_view.chunks]
                    if _covered_now is not None:
                        _cdc_additions = tuple(_decision.new)
                if not session.has_source() or not session.has_target():
                    migration_state.set_error(
                        "Configure and test the source and target connections "
                        "first, then reload the table(s)."
                    )
                    refresh()
                    return
                # P4a: index-only among the tables this retry runs, never a table CDC does not
                # capture yet (it reloads under its guards); the engine checks the chunks too.
                _index_only = (set(index_only or ()) & set(names)) - set(_cdc_additions)
                source_config = session.source_config
                target_config = session.target_config
                assert source_config is not None and target_config is not None
                classify_restored_exclusions(migration_state, job_manager)
                retry_cdc_coexisting = cdc_streaming_started(
                    migration_state, job_manager
                )
                # Consume the Start dialog's confirmed forced set and pin whatever happens
                # next (they are re-derived at every probe).
                taken_replace, retry_disclosed = migration_state.take_run_choice()
                # Carry the reload choice of the dialog that confirmed this retry onto it
                # (an unconfirmed take appends): if the user chose "Drop & reload", a table
                # being retried must be recreated on the RE-run too, not left to
                # skip-existing over the stale rows --
                # otherwise a retry reports "0 new + N already there" over data that
                # was never refreshed (e.g. after a first-run DROP failed on a
                # dependent view). ``replace_targets`` already encodes the choice
                # (drop set when mode=="drop", empty for append); scope it to the
                # tables being retried and suppress when CDC is live (DROP races the
                # sink; G129: a retry is refused above then, so this is the backstop).
                # Plus every table the tool recreated in this lineage that did not finish:
                # it is empty (or partly loaded) and must be recreated -- and overlaid --
                # again, not appended to.
                retry_replace = (
                    frozenset()
                    if retry_cdc_coexisting
                    else frozenset(taken_replace | set(recreated_unfinished(current)))
                    & set(names)
                ) - _index_only  # P4a: an index-only table is never dropped
                _retry_conversion, _applied_retry_conversion = session_applied_conversions(
                    session, inventory, conv_state
                )
                retry_inputs = DataMigrationInputs(
                    source_config=source_config,
                    source_password=session.source_password,
                    target_config=target_config,
                    inventory=inventory,
                    aws_profile=session.aws_profile,
                    replace_tables=retry_replace,
                    cdc_coexisting=retry_cdc_coexisting,
                    is_cdc_migration=migration_state.migration_type
                    is MigrationType.FULL_LOAD_AND_CDC,
                    table_conversions=_applied_retry_conversion,
                    index_renames=_retry_conversion.index_renames,
                    dependent_view_ddls=applied_view_ddls(
                        _retry_conversion,
                        conv_state.edited_target_ddls,
                    ),
                    # The EFFECTIVE set (key columns dropped): see effective_lob_exclusions.
                    excluded_lob_columns=effective_lob_exclusions(
                        migration_state,
                        inventory,
                        applied_conversions=_applied_retry_conversion,
                        preserve_foreign_keys=conv_state.preserve_foreign_keys,
                    ),
                    # The tables whose rows it writes: an index-only one is not overlaid.
                    **_overlay_inputs(
                        migration_state, inventory, _applied_retry_conversion,
                        conv_state.preserve_foreign_keys,
                        tables=[n for n in names if n not in _index_only],
                    ),
                )
                if _disclosed_differs(
                    retry_disclosed, retry_inputs.overlay_columns,
                    [n for n in names if n not in _index_only],
                ):
                    migration_state.set_error(
                        "The excluded-column changes were re-evaluated after the dialog "
                        "opened (a restored session's exclusions were classified); review "
                        "them and reload again."
                    )
                    refresh()
                    return
                retry_tables = TableSelector().resolve(
                    inventory, TableSelection(selected_tables=names)
                )
                retry_migrator = migrator_factory(retry_inputs)
                error_log = migration_state.error_log
                prior_chunks = current.chunks
                # The retry gets a NEW job id, so hand it the prior run's error-log
                # owners: without them every table it does NOT re-run loses its reason
                # text (and its recovery action) while keeping its dropped-row count.
                prior_job_id = current.job_id
                prior_error_owners = dict(
                    getattr(current, "table_error_job_ids", None) or {}
                )
                watermark = current.watermark
                prior_recreated = list(getattr(current, "recreated_tables", None) or ())
                # P4b: the earlier runs' index builds stay watched on the retry's job.
                prior_index_builds = getattr(current, "index_builds", None)
                accept_quarantined = migration_state.accept_quarantined_rows
                accepted_rows = migration_state.accepted_quarantine_rows
                migration_state.set_active_substep("full_load")

                def _supersede_previous_run() -> None:
                    # On the job thread, once the retry is not refused (as for a new load).
                    # The previous run's failure no longer describes this lineage: left in
                    # place, a reload that fixed the gap (Exclude column & reload, Change &
                    # reload) kept a red "Migration failed" above "Full Load complete" and a
                    # Success step. A failed retry records its own error again.
                    migration_state.clear_outputs()
                    if retry_replace:
                        # This retry will DROP+recreate these tables, and DSQL drops a table's
                        # foreign keys with it -- so a previously-applied result no longer
                        # describes the target. The reachable case is the tool's OWN recovery
                        # advice: "Exclude column & reload" forces a replace for that table,
                        # and the card went on claiming referential integrity was in place. An
                        # append-only retry does NOT invalidate it (the constraints survive
                        # and would reject a violating row), so this is scoped to
                        # replacements. G142: with Aurora DSQL's validation record and Cut
                        # over's result.
                        migration_state.forget_applied_foreign_keys()
                    reset_stale_manual_start_point(
                        migration_state, migration_state.migration_type,
                        session_source_type(session),
                    )

                def work(handle: JobHandle) -> None:
                    run_full_load_retry(
                        handle,
                        prior_chunks,
                        retry_tables,
                        migrator=retry_migrator,
                        error_log=error_log,
                        watermark=watermark,
                        accept_quarantined_rows=accept_quarantined,
                        accepted_quarantine_rows=accepted_rows,
                        prior_job_id=prior_job_id,
                        prior_table_error_job_ids=prior_error_owners,
                        prior_recreated_tables=prior_recreated,
                        inputs=retry_inputs,
                        run_table_names=_run_table_names,
                        # G17: the tables this retry adds to CDC's capture, and the durable
                        # "CDC never started" rule the engine re-checks on its own thread
                        # before any source write and at the coverage write.
                        cdc_additions=_cdc_additions,
                        cdc_coverage_open=(
                            (lambda: not _cdc_started_for_migration(
                                migration_state, job_manager))
                            if _cdc_additions
                            else None
                        ),
                        index_only=sorted(_index_only),
                        prior_index_builds=prior_index_builds,
                        # The Start dialog's check again.
                        refusal_for=(
                            (lambda asked: cdc_writers_refusal(
                                session, migration_state, asked))
                            if check_writers
                            else None
                        ),
                        on_accepted=_supersede_previous_run,
                    )

                if not _submit_load(
                    work,
                    names,
                    retry_inputs.overlay_columns,
                    with_status(
                        session.workflow, WorkflowStep.FULL_LOAD, StepStatus.IN_PROGRESS
                    ),
                ):
                    return
                _follow_load()
                ui.notify(
                    f"Retrying {len(names)} table(s) — progress below.",
                    type="positive",
                    position="top",
                )
                refresh()

            # The exclusion popup's Change & reload submits through this same scoped retry. It
            # asks for the running CDC pipelines before it saves the rules: a refusal after
            # that would leave rules that the tables were not loaded with.
            _exclusion_ctx.extra["run_retry_for"] = partial(
                _run_retry_for, check_writers=False
            )

            def retry_failed_load() -> None:
                # Re-run Full Load for the UNFINISHED tables (FAILED *or* still
                # PENDING), carrying the succeeded tables forward so the view stays
                # unified. PENDING matters when a fatal/aborted run left tables it
                # never got to attempt -- they must be resumable, not stranded.
                current = _current_job(job_manager, migration_state.job_id)
                if current is None:
                    return
                # The CURRENT set's unfinished tables (G12): a table no longer selected is
                # not retried; one selected since the load is -- in Full load + CDC, every one
                # its watermark does not cover yet (G17, scoped_full_load_view). P4a: plus the
                # loaded ones whose secondary indexes are still owed, which it does not reload.
                _view = scoped_full_load_view(
                    migration_state,
                    job_manager,
                    resolve_migration_selection(
                        inventory, conv_state, migration_state, _target_inventory()
                    ),
                    job=current,
                )
                _owed = index_pending_tables(_view)
                _run_retry_for(unsettled_table_names(_view) + _owed, index_only=_owed)

            def reload_table(table_name: str) -> None:
                # Per-table Reload: re-run Full Load for exactly one table (even a
                # DONE one), e.g. after fixing an oversized source value so a
                # previously-quarantined row now loads. Reuses the scoped retry path.
                _run_retry_for([table_name])

            # Built by a module-level factory so the real body is TESTABLE: as a
            # closure it was unreachable from any test, which is how an engine-unaware
            # call inside it shipped.
            lob_candidates_for = make_lob_candidates_for(inventory, session, migration_state)

            def exclude_cdc_capture_columns(
                table_name: str, columns: Sequence[str], *, column_unknown: bool = False
            ) -> None:
                # The CDC dead-letter "Exclude column…": record a pending rule per named
                # column and open the exclusion popup in the mode the lock gives (with the
                # choice open when a dropped row of the table names no column).
                from dsql_migrator.ui.data_migration._exclusion_dialog import open_dlq_route

                open_dlq_route(ui, _exclusion_ctx, table_name, columns,
                               column_unknown=column_unknown)

            def exclusion_route(table_name: str, reason_text: str) -> None:
                # The quarantine card's "Exclude column & reload": the exclusion popup,
                # routed by the lock at click time (Change & reload, or read-only with a
                # pending rule).
                from dsql_migrator.ui.data_migration._exclusion_dialog import (
                    open_exclusion_route,
                )

                open_exclusion_route(ui, _exclusion_ctx, table_name, reason_text,
                                     lob_candidates_for=lob_candidates_for)

            def retry_tables(names: Sequence[str], *, index_only: Sequence[str] = ()) -> None:
                # Retry an explicit SUBSET of tables (the failed-table checklist's
                # ticked set). Same scoped retry path as Reload, for many tables.
                # ``index_only`` (P4a): the ticked loaded tables that only get their
                # secondary indexes (Retry unfinished tables); Reload specific tables
                # passes none, so a reload reloads.
                _run_retry_for(list(names), index_only=index_only)

            # On-demand AI diagnosis of a FAILED Full Load table (opt-in: AI Assist
            # on). Reuses the shared chat drawer + a strategist (resolved per send) bound
            # to the Full Load error grounding, so a reply explains the specific failure
            # (schema/DDL vs data vs transient) and the recovery step. Built lazily
            # and ONCE (the drawer is a top-level dialog; the per-poll progress
            # re-render must not create a new drawer each time). ``None`` when AI is
            # off -> the renderer shows a disabled affordance instead.
            ai_error_opener = None
            if ai_is_usable(session) and open_ai_scope is not None:

                def ai_error_opener(
                    table_name: str,
                    error_message: str,
                    *,
                    topic: str = "failure",
                    seed: "Optional[str]" = None,
                ) -> None:
                    # ``topic`` distinguishes a real FAILURE from a QUARANTINE (dropped
                    # rows) so each gets its own panel scope + a fitting seed question;
                    # both reuse the same Full Load error grounding (which explains
                    # quarantine + the standing-gap trap).
                    from dsql_migrator.core.assessment_strategist import (
                        AssessmentStrategist,
                        source_engine_word,
                    )
                    from dsql_migrator.ui.ai_tools import ai_safe_error_text

                    # The card shows the value Aurora DSQL refused; the model never gets it.
                    error_message = ai_safe_error_text(error_message)
                    seed = ai_safe_error_text(seed) if seed else None

                    def strategist_now() -> AssessmentStrategist:
                        # Resolved per SEND, not when the scope opens: the app-wide panel
                        # keeps this streamer while the scope stays open, so a strategist
                        # built here would keep answering -- and latching denials -- with
                        # the Bedrock model / region / AWS profile of THIS moment after
                        # the operator switched to a verified one.
                        # The engine through session_source_type: a RESTORED session
                        # has no source_config, and source_engine_word(None) is "MySQL",
                        # so a restored PostgreSQL operator's AI DBA reasoned in MySQL.
                        return AssessmentStrategist(
                            session.ai_assist, aws_profile=session.aws_profile,
                            source_engine=source_engine_word(session_source_type(session)),
                        )

                    # Ground the reply in THIS migration's situation (type, CDC
                    # status, DROP+recreate) so it isn't generic.
                    migration_context = full_load_error_migration_context(
                        migration_state,
                        table_name=table_name,
                        cdc_live=cdc_streaming_started(migration_state, job_manager),
                    )
                    # Deep-link the per-table diagnosis into the persistent AI panel.
                    open_ai_scope(
                        scope_id=f"full_load:{topic}:{table_name}",
                        title="AI DBA",
                        subtitle=f"Full Load · {table_name}",
                        chip=f"Full Load · {table_name}",
                        seed_question=(
                            seed
                            or f"Why did loading {table_name} fail, and how do I fix it?"
                        ),
                        streamer=lambda messages, on_delta: (
                            strategist_now().stream_full_load_error_chat(
                                table_name,
                                error_message,
                                messages,
                                on_delta,
                                migration_context=migration_context,
                                # Same read-only tools as the other chats, so it can
                                # look up the converted DDL / target schema / source
                                # structure to root-cause a schema/DDL failure by name.
                                tools=ai_tools,
                                execute=ai_tool_execute,
                            )
                        ),
                    )

            # Opener for the CDC DLQ / schema-drift diagnosis chat (revives the CDC
            # assist path). None when AI is off -> the CDC panels show no AI affordance.
            cdc_ai_opener = None
            if ai_is_usable(session) and open_ai_scope is not None:

                def cdc_ai_opener(scope: str, facts: str, seed: str) -> None:
                    from dsql_migrator.core.assessment_strategist import (
                        AssessmentStrategist,
                        source_engine_word,
                    )

                    def strategist_now() -> AssessmentStrategist:
                        # Per SEND and through session_source_type, like
                        # ai_error_opener's (see there).
                        return AssessmentStrategist(
                            session.ai_assist, aws_profile=session.aws_profile,
                            source_engine=source_engine_word(session_source_type(session)),
                        )

                    open_ai_scope(
                        scope_id=f"cdc:{scope}",
                        title="AI DBA",
                        subtitle=(
                            "CDC · dead-letter queue"
                            if scope == "dlq"
                            else "CDC · schema drift"
                        ),
                        chip="CDC · monitoring",
                        seed_question=seed,
                        streamer=lambda messages, on_delta: (
                            strategist_now().stream_cdc_chat(
                                facts, messages, on_delta, scope=scope,
                                # Shared read-only tools: look up the affected table's
                                # converted DDL / target schema to root-cause the drift.
                                tools=ai_tools, execute=ai_tool_execute,
                            )
                        ),
                    )

            # The foreign-key actions of the Full Load step (dmshared-04): one bundle, built
            # per render like the handlers it replaces, over this render's refresh.
            _fk = make_fk_actions(
                ui, migration_state, job_manager, session, conv_state,
                inventory=_inventory, migrator_factory=migrator_factory, refresh=refresh,
                count_memo=_fk_count_memo,
            )

            def watch_index_builds(job) -> None:
                """P4b: start the background read of Aurora DSQL's builds of the secondary
                indexes the shown Full Load ``job`` submitted, when one is due (a render while
                a build is pending, or with a failed one not read for a minute). Single
                flight per job; no I/O here."""
                from dsql_migrator.ui.data_migration._index_builds import (
                    index_build_watch_due,
                    start_index_build_watch,
                )

                if not index_build_watch_due(job, job_manager):
                    return
                start_index_build_watch(
                    job_manager, job, connection_factory=_fk.target_connect(), refresh=refresh
                )

            def accept_quarantine_and_continue() -> None:
                # Accept permanently-quarantined rows (>1 MiB values, etc.) as an
                # acknowledged gap and unblock CDC WITHOUT re-running: the loadable
                # rows are already on the target and the dropped rows can never load.
                # Only valid when the incompleteness is quarantine-only (no retryable
                # failures). Marks the step DONE, records the acceptance, and keeps
                # the flag so any later re-run also completes.
                record = _current_job(job_manager, migration_state.job_id)
                # Judged and counted over the CURRENT set (G12): a table no longer selected
                # neither blocks the acceptance nor adds to the gap accepted (and a Full load
                # + CDC table its watermark does not cover yet is unfinished, G17).
                current = scoped_full_load_view(
                    migration_state,
                    job_manager,
                    resolve_migration_selection(
                        inventory, conv_state, migration_state, _target_inventory()
                    ),
                    job=record,
                )
                _accept_tables = _view_tables(record, current)
                if current is None or not _incomplete_is_quarantine_only(
                    current, migration_state.error_log, _accept_tables
                ):
                    return
                quarantined = _quarantined_row_count(
                    current, migration_state.error_log, _accept_tables
                )
                # Record WHAT was accepted, not just that something was. The flag used to be
                # sticky and unscoped, so consenting to a 3-row gap auto-accepted every later
                # run's gap of any size -- a load that dropped thousands then completed as a
                # success nobody had agreed to.
                migration_state.set_accept_quarantined_rows(True, gap=quarantined)
                log_activity(
                    ActivityCategory.FULL_LOAD,
                    "quarantine accepted",
                    status=ActivityStatus.SUCCESS,
                    detail=(
                        f"{quarantined} permanently-quarantined row(s) accepted as an "
                        "acknowledged gap; Full Load marked complete and CDC unblocked."
                    ),
                )
                session.set_workflow(
                    with_status(
                        session.workflow,
                        WorkflowStep.FULL_LOAD,
                        StepStatus.DONE,
                    )
                )
                # Accepting the gap is the moment this quarantined load becomes COMPLETE
                # -- but it happens AFTER _finalize_run, which saw the run as incomplete
                # and skipped the identity-sequence sync. Without this, a GENERATED BY
                # DEFAULT identity key stays at nextval=1 while migrated ids are already
                # present, and the app's first insert after cut-over collides (23505).
                # Quarantined rows are permanently dropped, so MAX(pk) is final now.
                # Run it in the background (a target write) over the migration scope; the
                # catalog's is_identity filter skips non-identity tables.
                target_config = session.target_config
                if target_config is not None and selected_names:
                    _sync_names = list(selected_names)
                    _sync_profile = session.aws_profile

                    def _sync_after_accept(_handle: JobHandle) -> None:
                        # The source floor too, as every post-load sync (read here, in the
                        # job: it reads the source), and one beat per table.
                        sync_identity_sequences_for_tables(
                            target_config, _sync_names, aws_profile=_sync_profile,
                            extras=_post_load_sync_extras(_sync_names),
                            heartbeat=getattr(_handle, "heartbeat", None),
                        )

                    job_manager.submit(_sync_after_accept)
                refresh()

            has_full_load = "full_load" in steps
            has_cdc = "cdc" in steps
            # The Prerequisites "Continue" button targets the first phase step.
            # For the combined type the immediate next phase is Full Load, but the
            # label says "(then CDC)" so the user knows the whole Full load + CDC
            # flow starts here (CDC follows the load, by itself or with Start CDC),
            # not just a stand-alone Full Load.
            first_phase = "full_load" if has_full_load else "cdc"
            if has_full_load and has_cdc and full_load_done:
                # The Full Load is already done (a restored session re-running its checks
                # before CDC): the next step is CDC itself, not the finished load.
                first_phase = "cdc"
                first_phase_label = "Continue to CDC"
            elif has_full_load and has_cdc:
                first_phase_label = "Continue to Full Load (then CDC)"
            elif has_full_load:
                first_phase_label = "Continue to Full Load"
            else:
                first_phase_label = "Continue to CDC"

            # Discover the deployed CDC connectors/stack OFF the event loop, armed
            # BEFORE any sub-step renders. The describe_stacks + list_connectors calls
            # are BLOCKING network I/O; running them during render starved the NiceGUI
            # WebSocket. Render only READS state -- a throttled one-shot timer runs the
            # AWS reads on a worker thread and refreshes when done. The throttle
            # timestamp (set inside _ensure_cdc_controller) gates re-arming, so the
            # refresh does not loop.
            #
            # It is armed here (plan level) rather than inside the CDC sub-step block
            # because the Prerequisites sub-step now renders the first-deploy
            # affordance, and it must not offer a fresh deploy before the account-wide
            # discovery has reported -- otherwise the duplicate-MSK guard (attach to an
            # existing pipeline) is gone and the user can pay for a second cluster.
            # Sub-steps render in order (Prerequisites -> Full Load -> CDC), so arming
            # after them would leave the first pass with an unprobed state.
            # Also while a restored pre-overlay session's exclusions are still being
            # classified: the read-only probe is their stage-2 evidence, and a Full-load-
            # only screen would otherwise never run it.
            if has_cdc or migration_state.exclusion_classification_pending():
                import time as _disc_time
                from nicegui import run as _disc_run

                _last_disc = getattr(
                    migration_state, "_cdc_discovery_monotonic", None
                )
                if (
                    _last_disc is None
                    or (_disc_time.monotonic() - _last_disc)
                    >= _CDC_DISCOVERY_THROTTLE_SECONDS
                ):

                    async def _discover_cdc() -> None:
                        # Refresh only when discovery actually changed something. This
                        # used to refresh unconditionally, which rebuilt every widget
                        # ~0.05s+ after the screen appeared -- so a click on Start /
                        # Re-run Full Load in that window hit an element that no longer
                        # existed and was dropped, and the button appeared to need a
                        # second press. On a revisit discovery usually finds the same
                        # stack and connectors, so the rebuild bought nothing.
                        _before = cdc_discovery_fingerprint(migration_state)
                        # What the screens say of CDC, too: the read can settle that without
                        # finding anything new, as after a Start that was refused.
                        _said = cdc_shown_state(migration_state, job_manager)
                        try:
                            await _disc_run.io_bound(
                                _ensure_cdc_controller, migration_state, session
                            )
                        except Exception:  # noqa: BLE001 - best-effort discovery
                            pass
                        # An attached stack's excluded columns become this session's when
                        # it has none (the deployed value is only known after the probe):
                        # otherwise Start CDC sent the empty set over them. May read the
                        # overlay ledger, so off the event loop; refreshes when it adopts.
                        _adopted = None
                        try:
                            _adopted = await _disc_run.io_bound(
                                adopt_deployed_exclusions_if_safe,
                                migration_state, session, inventory,
                            )
                        except Exception:  # noqa: BLE001 - best-effort adoption
                            _LOGGER.warning("Adopting the stack's excluded columns failed", exc_info=True)
                            _adopted = None
                        if _adopted:
                            _log_cdc_event(
                                "excluded columns adopted",
                                status=ActivityStatus.INFO,
                                detail=_adopted,
                            )
                        # Its tables too, in a session that chose none.
                        _tables_adopted = adopt_stack_tables_if_safe(
                            migration_state, session, inventory
                        )
                        if _tables_adopted:
                            _log_cdc_event(
                                "table set adopted",
                                status=ActivityStatus.INFO,
                                detail=_tables_adopted,
                            )
                        # Prefill the CDC VpcId from the source DB's own DBSubnetGroup.
                        # Runs HERE, off the event loop, because render must not block on a
                        # control-plane round-trip (one asyncio loop serves every browser
                        # session on Fargate). Best effort and only fills an empty field, so
                        # a non-RDS / cross-account / unpermitted source simply leaves it to
                        # the operator -- the flow before this existed.
                        _vpc_derived = False
                        try:
                            _vpc_derived = await _disc_run.io_bound(
                                derive_cdc_vpc_from_source, migration_state, session
                            )
                        except Exception:  # noqa: BLE001 - best-effort prefill
                            _vpc_derived = False
                        # Log any connector RUNNING/FAILED transition (on change).
                        _log_cdc_connector_transitions(migration_state, job_manager)
                        # A real change (first probe reporting, a new stack found, a
                        # connector appearing/going away) still refreshes, so the
                        # duplicate-MSK adopt guard shows up as soon as it is known.
                        if _adopted or _vpc_derived or _tables_adopted or (
                            cdc_discovery_fingerprint(migration_state) != _before
                            or cdc_shown_state(migration_state, job_manager) is not _said
                        ):
                            refresh()

                    ui.timer(0.05, _discover_cdc, once=True)  # type: ignore[attr-defined]

            # Vertical stepper: the sub-steps stack top-to-bottom (Prerequisites
            # -> Full Load -> CDC) and advancing expands the next step inline below
            # the current one instead of swapping the whole panel, so the work reads
            # as one continuous downward flow. Done/upcoming steps stay as collapsed
            # headers (with their status icon) for context. Navigation stays via the
            # explicit Back/Continue buttons (no header-nav) so the user cannot jump
            # forward into a step whose prerequisites are not yet met.
            # Accordion (not a q-stepper): each sub-step is an independently
            # collapsible section, so the user can expand ANY step -- including ones
            # already completed -- to review everything done there, and several at
            # once. The active sub-step opens by default; done steps collapse to a
            # ✓ header. This is the vertical "review the whole journey" flow a
            # q-stepper cannot give (it renders only the single active panel).
            with ui.column().classes("w-full gap-0 dm-substeps-anchor"):
                # Render one accordion section. ``state`` drives the header icon/color
                # (done ✓ green / active ● primary / upcoming ○ grey); the section is
                # open when it is the active sub-step. Returns nothing; the body is
                # built by ``render_body`` inside the expansion.
                def _substep(
                    name, title, *, state, render_body, first=False, expanded=None,
                    on_collapse=None,
                ):
                    icon, color = {
                        "done": ("check_circle", "positive"),
                        "active": ("radio_button_checked", "primary"),
                        "upcoming": ("radio_button_unchecked", "grey"),
                        "bad": ("error", "negative"),
                    }.get(state, ("radio_button_unchecked", "grey"))
                    # Connector line between sections (skipped before the first), so
                    # the column still reads as an ordered Prereq → Full Load → CDC flow.
                    if not first:
                        with ui.row().classes("items-center w-full pl-3 -my-1"):
                            ui.element("div").classes(
                                "w-px h-4 bg-gray-300 ml-[10px]"
                            )
                    # Open the section that is the active sub-step by default; an
                    # explicit ``expanded`` overrides that (e.g. keep Prerequisites
                    # open while its checks run / are still required, even when the
                    # persisted active sub-step is a later one after a reconnect --
                    # otherwise the Check button's re-render would collapse it).
                    open_now = (name == active) if expanded is None else expanded
                    exp = ui.expansion(value=open_now).classes(
                        "w-full border border-gray-200 rounded-md"
                    )
                    if on_collapse is not None:
                        # The header toggles the section in the browser; tell the state
                        # when the operator closes it, so a later re-render (a progress
                        # poll) does not open it again.
                        exp.on_value_change(
                            lambda e: None if getattr(e, "value", True) else on_collapse()
                        )
                    with exp.add_slot("header"):
                        with ui.row().classes("items-center gap-2 no-wrap w-full"):
                            ui.icon(icon, color=color).classes("text-lg")
                            ui.label(title).classes("text-sm font-semibold")
                    with exp:
                        with ui.column().classes("w-full gap-2 p-1"):
                            render_body()
                    return exp

                # --- Prerequisites ---------------------------------------------
                def _prereq_body():
                    # A live CDC *connector* operation (Start/Stop -> update_stack)
                    # or an actually-streaming pipeline means re-checking here is
                    # inert, so the Check button is disabled. The ~15-20 min
                    # infrastructure create (create_stack) is explicitly NOT counted:
                    # nothing streams and no load is running during it, so the
                    # prerequisite checks are precisely what the user should run --
                    # and running them then is what lets the MSK create overlap the
                    # Full Load instead of serializing after it.
                    _stack_status = getattr(
                        migration_state, "cdc_stack_phase_status", None
                    )
                    # A TEARDOWN is excluded for the same reason the infra create is:
                    # a delete runs ~15-25 min during which nothing streams, no
                    # connector exists and no load runs, so re-checking prerequisites is
                    # precisely what that time is for. Blocking it also blocked Full Load
                    # (no prereq report -> full_load_run_guard_reason refuses the start),
                    # so a teardown silently gated the main flow for up to 45 minutes
                    # behind the message "A migration operation is in progress".
                    #
                    # Both halves need the exclusion: the STATUS is DELETE_IN_PROGRESS,
                    # and an in-session delete records kind="delete", which
                    # cdc_streaming_started counts as streaming (it excludes only
                    # "infra"). Stop CDC (UPDATE_IN_PROGRESS) keeps blocking -- it leaves
                    # MSK, the topics and the immutable partition plan in place, so it
                    # really is a live pipeline operation.
                    _cdc_tearing_down = is_stack_teardown_status(
                        _stack_status
                    ) or cdc_delete_in_flight(migration_state, job_manager)
                    _cdc_deploying = (
                        (
                            _is_inflight_stack_status(_stack_status)
                            and not is_infra_create_stack_status(_stack_status)
                        )
                        or cdc_streaming_started(migration_state, job_manager)
                    ) and not _cdc_tearing_down
                    # Held while a connection is unverified in this session (a restored
                    # session after a restart/redeploy has no source password; an edited
                    # one still holds the last-tested values). run_checks re-checks it.
                    _conn_block = prereq_connection_block(session)
                    _load_running = status is StepStatus.IN_PROGRESS or _cdc_deploying
                    # The panel shows the reconnect notice only while nothing runs, so
                    # the two "the notice above explains it" branches below follow it.
                    _conn_notice = (
                        _conn_block is not None
                        and not _load_running
                        and not migration_state.is_prereq_running(prereq_mode)
                    )
                    _route_choice_pending = _render_prerequisites_panel(
                        ui,
                        migration_state,
                        run_checks,
                        mode=prereq_mode,
                        combined=(
                            migration_type is MigrationType.FULL_LOAD_AND_CDC
                        ),
                        load_running=_load_running,
                        refresh=refresh,
                        connections_block=_conn_block,
                    )
                    # Right-align ONLY when this row holds the primary action (design
                    # system: primary actions sit on the right of a button row). The
                    # guard message that replaces it is a full sentence, and inheriting
                    # justify-end ragged it against the right edge, away from the
                    # content it explains -- prose reads left.
                    _nav_justify = (
                        "justify-end" if guard_reason is None else "justify-start"
                    )
                    with ui.row().classes(
                        f"!flex w-full {_nav_justify} items-center"
                    ):
                        if guard_reason is None:
                            ui.button(
                                first_phase_label,
                                on_click=lambda t=first_phase: go(t),
                                icon="arrow_forward",
                            ).props("color=primary")
                        elif (
                            _conn_notice
                            and _exclusion_block is None
                            and inventory is not None
                            and inventory.tables
                            and migration_state.get_prereq_report(prereq_mode) is None
                        ):
                            # The guard here would only say "run the prerequisite
                            # checks", under a Check button the notice above has just
                            # disabled and explained. The next action is the re-test that
                            # notice names, so nothing is added here.
                            pass
                        elif _route_choice_pending and _conn_notice:
                            # Both routes are disabled while a connection is unverified,
                            # and the amber notice above already names the next action.
                            pass
                        elif _route_choice_pending:
                            # The panel just rendered the two routes WITH their buttons.
                            # Repeating the block reason here would state one failure's
                            # severity a fourth time (Blocked badge, the category's "1
                            # failed" badge, the situation notice, this line) and put
                            # "you must resolve it" BELOW the thing that resolves it. Say
                            # only what this empty spot means: the next action is one of
                            # the two above.
                            inline_hint(
                                ui,
                                "Pick one of the two routes above to continue.",
                                tone="info",
                                classes="text-sm",
                            )
                        else:
                            inline_hint(
                                ui, guard_reason, tone="warning", classes="text-sm"
                            )
                    _exclusion_hint = prereq_exclusion_change_hint(
                        migration_state, prereq_mode
                    )
                    if _exclusion_hint:
                        inline_hint(ui, _exclusion_hint, tone="info", classes="text-sm")
                    # CDC infrastructure prep, offered HERE (bottom of Prerequisites)
                    # rather than only deep inside the CDC sub-step: the ~15-20 min MSK
                    # create should overlap the Full Load, so it must be reachable
                    # before the load starts -- and by this point the checks have
                    # pinned a real table set for the connector/partition plan.
                    #
                    # EXCEPT for CDC only, where the CDC step renders it instead: with no
                    # Full Load there is nothing to overlap, and splitting one continuous
                    # task across two sections meant the operator deployed here and then
                    # had to hunt for Start CDC in a different section. Rendering it in
                    # both places would duplicate a billable deploy form.
                    if has_cdc and migration_type is not MigrationType.CDC_ONLY:
                        _render_cdc_infra_prep_section(
                            ui,
                            migration_state,
                            job_manager,
                            refresh,
                            inventory=inventory,
                            session=session,
                        )

                # Keep Prerequisites expanded while it is the actionable section:
                # its checks are running, or it still blocks (guard not cleared).
                # Without this a reconnected session (whose persisted active
                # sub-step is a later one) would collapse this section the instant
                # the "Check" button triggers a re-render, hiding the running
                # spinner and results the user just asked for.
                prereq_expanded = prerequisites_section_expanded(
                    active_substep=active,
                    running=migration_state.is_prereq_running(prereq_mode),
                    done=prereq_done,
                    reviewing=bool(getattr(migration_state, "prereq_review_open", False)),
                )
                _substep(
                    "prerequisites",
                    "Prerequisites",
                    state=(
                        "done" if prereq_done
                        else "active" if active == "prerequisites"
                        else "upcoming"
                    ),
                    render_body=_prereq_body,
                    first=True,
                    expanded=prereq_expanded,
                    on_collapse=migration_state.close_prereq_review,
                )

                # --- Full Load -------------------------------------------------
                if has_full_load:
                    _overlay_providers = make_overlay_dialog_providers(
                        migration_state, job_manager, session, _inventory
                    )

                    def _full_load_body():
                        _render_full_load_step(
                            ui,
                            migration_state,
                            job_manager,
                            session,
                            job=job,
                            status=status,
                            selected_names=selected_names,
                            guard_reason=guard_reason,
                            pre_load_warning=_table_list_warning,
                            pre_load_topic_warning=_topic_name_warning,
                            pre_load_network_warning=_network_type_warning,
                            pre_load_inet_key_warning=_inet_key_warning,
                            pre_load_edited_type_warning=_edited_type_warning,
                            start_full_load=start_full_load,
                            open_cdc_deploy=open_cdc_deploy,
                            inventory=inventory,
                            shown_error=shown_error,
                            retry_failed_load=retry_failed_load,
                            retry_tables=retry_tables,
                            reload_table=reload_table,
                            # Recovery for rows quarantined over the ~1 MiB per-value
                            # limit: exclude the column that cannot fit and reload the
                            # table as ONE action, so the exclusion never applies to
                            # rows that are already loaded.
                            lob_candidates_for=lob_candidates_for,
                            exclusion_route=exclusion_route,
                            exclusion_route_block=quarantine_route_block(_exclusion_ctx),
                            accept_quarantine_and_continue=accept_quarantine_and_continue,
                            # Foreign keys are an explicit action, not part of the load --
                            # the same flow a CDC migration uses at cut over.
                            apply_foreign_keys=_fk.apply_now,
                            # PROVIDERS, not values. The FK card is rendered inside the
                            # step's @ui.refreshable live region, so a value evaluated here
                            # is captured when the PAGE renders and then frozen: refreshing
                            # the region re-ran the render with the same stale "not running,
                            # no result" it had before the button was ever clicked. That is
                            # why the card stayed on its spinner even after all the
                            # constraints existed on the target, and only a manual page
                            # reload showed "6 applied". A callable is re-read on every
                            # refresh, so the region reflects the job as it advances.
                            foreign_keys_pending=_fk.pending_count,
                            foreign_keys_applied=lambda: migration_state.fk_apply_result,
                            foreign_keys_running=_fk.running,
                            foreign_keys_progress=lambda: migration_state.fk_apply_progress,
                            cancel_foreign_keys=_fk.cancel,
                            # G142: Aurora DSQL's verdict on the keys in place, read back
                            # from the target by the recorded job ids.
                            foreign_keys_validation=migration_state.fk_validation_view,
                            validate_foreign_keys_again=_fk.validate_again,
                            foreign_keys_revalidating=_fk.revalidating,
                            watch_foreign_keys=_fk.progress_watch,
                            # P4b: Aurora DSQL's builds of the secondary indexes the run
                            # submitted, read back by job id while the page is open.
                            watch_index_builds=watch_index_builds,
                            stop_full_load=stop_full_load,
                            refresh=refresh,
                            ai_error_opener=ai_error_opener,
                            # Tables the load will recreate to apply a primary key that
                            # differs from the source, so the confirm dialog can disclose
                            # the DDL step before it runs. Passed as a THUNK, not a list:
                            # the inventory and applied conversions live in this scope,
                            # but the answer also depends on the targets' REAL primary
                            # keys, which are only known after the dialog's pre-open
                            # probe. Calling it there (not here) is what stops the dialog
                            # announcing a recreate for a table that already carries the
                            # applied key.
                            schema_recreate_candidates=lambda: schema_recreate_tables(
                                selected_names,
                                table_conversions=(
                                    # The one restored-session-safe derivation. This
                                    # site only reads the target PRIMARY KEY
                                    # (schema_recreate_tables -> parse_target_primary_key),
                                    # which does not diverge by engine -- it shares it so
                                    # one rule holds for every engine read.
                                    session_applied_conversions(
                                        session, inventory, conv_state
                                    )[1]
                                    if inventory is not None
                                    else {}
                                ),
                                inventory=inventory,
                                tables_with_data=migration_state.tables_with_data,
                                # Cached by the pre-dialog probe, so no target I/O here.
                                target_keys=migration_state.target_primary_keys,
                            ),
                            # The column-exclusion overlay: the dialog reads the ledger
                            # (off the loop) and learns which tables must be dropped and
                            # reloaded, and which ALTERs run, before the operator starts.
                            overlay_ledger_read=_overlay_providers[0],
                            exclusion_overlay_view=_overlay_providers[1],
                            # The source floor for the identity sync a narrowed set's DONE
                            # submits (read on that job's thread).
                            identity_extras=_post_load_sync_extras,
                            # The views a Drop & reload re-creates with its tables: the
                            # dialog lists their triggers too.
                            dependent_views=_views_dropped_with,
                        )
                        with ui.row().classes(
                            "!flex w-full justify-between items-center"
                        ):
                            ui.button(
                                "Back: Prerequisites",
                                on_click=lambda: go("prerequisites"),
                                icon="arrow_back",
                            ).props("color=primary outline")
                            if has_cdc:
                                with ui.row().classes("items-center gap-2"):
                                    if full_load_phase is StepStatus.DONE:
                                        inline_hint(
                                            ui,
                                            "Full Load complete -- review the results "
                                            "above, then continue when ready.",
                                            tone="success",
                                        )
                                        ui.button(
                                            "Continue to CDC",
                                            on_click=lambda: go("cdc"),
                                            icon="arrow_forward",
                                        ).props("color=primary")
                                    elif status is StepStatus.FAILED:
                                        held = scoped_full_load_view(
                                            migration_state,
                                            job_manager,
                                            selected_names,
                                            job=job,
                                        )
                                        only_dropped = any(
                                            chunk.rows_quarantined
                                            for chunk in getattr(held, "chunks", None) or ()
                                        ) and not (
                                            unsettled_table_names(held)
                                            or index_pending_tables(held)
                                        )
                                        inline_hint(
                                            ui,
                                            (
                                                # No table failed, so a retry would do nothing.
                                                "Accept the dropped rows, or reload their "
                                                "tables, before starting CDC."
                                                if only_dropped
                                                else "Retry the failed tables before "
                                                "starting CDC -- streaming resumes from "
                                                "the snapshot, so it must not start on "
                                                "partial data."
                                            )
                                            # G16: until CDC starts, a failed table can
                                            # also leave the migration instead -- unless
                                            # every selected table loaded (a run-level
                                            # failure stays Failed whatever is unticked).
                                            + (
                                                CONTINUE_HINT_FL_CDC
                                                if migration_type
                                                is MigrationType.FULL_LOAD_AND_CDC
                                                # This render's table-picker lock (each
                                                # re-read copies the Full Load record).
                                                and selection_lock is None
                                                and untick_can_settle(held, None)
                                                # G137: not while an unfinished table was
                                                # read in parts -- its untick is refused.
                                                and not untick_can_settle(
                                                    job, split_read_tables(job)
                                                )
                                                else ""
                                            ),
                                            tone="warning",
                                        )
                                        ui.button(
                                            "Continue to CDC", icon="arrow_forward"
                                        ).props("color=primary").props("disable")
                                    else:
                                        ui.label(
                                            "Continue to CDC unlocks when the Full "
                                            "Load finishes."
                                        ).classes("text-xs text-gray-500")
                                        ui.button(
                                            "Continue to CDC", icon="arrow_forward"
                                        ).props("color=primary").props("disable")
                            elif full_load_phase is StepStatus.DONE:
                                # Full-load-ONLY finished: the type has no CDC phase,
                                # so there is no "Continue to CDC" button. A user who
                                # now wants to keep the target in sync must switch the
                                # type to "CDC only" (NOT "Full load + CDC", which
                                # would re-run the snapshot) -- it attaches streaming
                                # to the already-loaded target from the Full Load
                                # watermark. Point them at the migration-type selector
                                # above, and note the infra may need deploying first
                                # (a Full-load-only plan typically has no CDC stack) --
                                # said only once the CDC state is read (G26, below).
                                infra_ready = getattr(
                                    migration_state, "cdc_stack_phase", None
                                ) in ("infra", "running", "unstable")
                                # session_source_type: a restored PostgreSQL session
                                # (no source_config) gets the PostgreSQL wording too.
                                _is_pg = session_source_type(session) is SourceType.POSTGRES
                                # G12: a table was selected after this load, so its
                                # watermark does not cover it and the type selector is
                                # locked (migration_type_lock_reason): say how to add CDC
                                # instead of pointing at a selector that will not move. (A
                                # removal alone keeps the notice below while CDC never
                                # started: CDC captures the loaded tables still selected,
                                # G16. Once it has started, a removal locks too.)
                                _coverage_gap = _type_switch_coverage_gap(
                                    migration_state, job_manager
                                )
                                # ENGINE-SPLIT. The MySQL wording is byte-identical and
                                # true: its binlog retains history with no consumer, so a
                                # later CDC-only start really does resume from this
                                # watermark with no re-snapshot. For PostgreSQL it is
                                # false on BOTH counts -- only a replication slot retains
                                # WAL, a Full-load-only run created none, and a slot
                                # cannot be created at a past position -- so recommending
                                # it here handed the operator a one-click route into a
                                # dead start. (The app already says as much 1100 lines
                                # away in _cdc_ui's start-point card.)
                                # G25 (decision A2): a CDC stack that has streamed, or
                                # rolled back a Start, continues only from where it stopped.
                                # MySQL: Start CDC refuses on it a start point newer than
                                # the one it streamed from (its sink would apply the changes
                                # it had not applied over the reload). PostgreSQL: this run
                                # did not touch the stack's slot, so CDC only continues
                                # from it -- gapless only while the CDC topics retain what
                                # the sink had not applied, and with a snapshot first when
                                # its source connector never completed one. Full load only
                                # has no CDC step, so the type switch always comes before a
                                # Delete CDC infrastructure (rule F); and CDC from a Full
                                # Load's watermark needs a copy Drop & reload made when
                                # the run appended to rows already there (rule E).
                                from dsql_migrator.ui.data_migration._cdc_status import (
                                    cdc_stack_has_streamed,
                                )

                                _streamed = cdc_stack_has_streamed(migration_state)
                                # G26: Full load only never arms the stack-phase probe, so
                                # after an app restart (or a failed probe) the CDC state is
                                # unread, and an unread state reads as never started -- on
                                # a stack that streamed or rolled back a Start too. Unread,
                                # the notice states nothing about that stack: its CDC step
                                # reads it once the type is switched.
                                _read = bool(
                                    getattr(migration_state, "cdc_stack_phase_checked", False)
                                )
                                # G147: CDC from this run's watermark (a Full load only run
                                # never fences it) is exact only on a GTID point.
                                _fl_unfenced = not _is_pg and start_point_unfenced(
                                    getattr(
                                        _current_job(
                                            job_manager,
                                            getattr(migration_state, "job_id", None),
                                        ),
                                        "watermark",
                                        None,
                                    )
                                )
                                if _coverage_gap is not None:
                                    _started = _cdc_started_for_migration(
                                        migration_state, job_manager
                                    )
                                    body = (
                                        COVERAGE_GAP_NOTICE_BODY_STARTED
                                        if _started
                                        else COVERAGE_GAP_NOTICE_BODY
                                    ) + (
                                        (
                                            COVERAGE_GAP_NOTICE_PG_SUFFIX_STARTED
                                            if _started
                                            else COVERAGE_GAP_NOTICE_PG_SUFFIX
                                        )
                                        if _is_pg
                                        else ""
                                    )
                                elif not _read:
                                    body = (
                                        _CDC_NEXT_UNREAD_PG
                                        if _is_pg
                                        else _CDC_NEXT_UNREAD_MYSQL
                                        + (FULL_LOAD_ONLY_UNFENCED_NOTE if _fl_unfenced else "")
                                    )
                                elif _is_pg and _streamed:
                                    from dsql_migrator.core.cdc_pg_slot import pg_cdc_route

                                    # No unconditional "no re-snapshot": this run recorded no
                                    # slot, so the Start sends snapshot.mode=initial, which
                                    # snapshots every selected table first when the stack's
                                    # source connector never completed its initial snapshot
                                    # (_cdc_ui._pg_resume_continues).
                                    body = (
                                        "To keep the target in sync with ongoing source "
                                        "changes, set the migration type to \"CDC only\". "
                                        "This migration's CDC stack was started before, so "
                                        "Start CDC on its CDC step continues from that "
                                        "stack's replication slot if its source connector "
                                        "streamed (otherwise Debezium snapshots every "
                                        "selected table first): gapless only while the CDC "
                                        "topics still retain what the sink had not "
                                        "applied; past that, "
                                        + pg_cdc_route(None, started=True, cdc_only=True)
                                        + ". Use the link below to jump to that setting."
                                    )
                                elif _streamed:
                                    from dsql_migrator.ui.data_migration._cdc_ui import (
                                        cdc_start_resumes,
                                    )

                                    _job_wm = getattr(
                                        _current_job(
                                            job_manager,
                                            getattr(migration_state, "job_id", None),
                                        ),
                                        "watermark",
                                        None,
                                    )
                                    if cdc_start_resumes(
                                        migration_state, _job_wm, SourceType.MYSQL
                                    ):
                                        body = (
                                            "To keep the target in sync with ongoing "
                                            "source changes, set the migration type to "
                                            "\"CDC only\": this Full Load's start point is "
                                            "not newer than the one this migration's CDC "
                                            "stack streamed from, so CDC continues from "
                                            "where streaming stopped (gapless only while "
                                            "the CDC topics still retain what the sink had "
                                            "not applied). Use the link below to jump to "
                                            "that setting."
                                        )
                                    else:
                                        # A newer watermark, or a stack whose last Start
                                        # rolled back (no position to compare): the safe
                                        # route is a new stack either way, seeded from a
                                        # copy Drop & reload made (rule E: this target held
                                        # the old stream's rows, which an append keeps as
                                        # they were). A Full load only re-run is not gated,
                                        # so that re-run comes here, before the type switch;
                                        # then the CDC step's Delete and deploy (rule F).
                                        body = (
                                            "This migration's CDC stack has streamed, or "
                                            "rolled back a Start, so CDC from this Full "
                                            "Load's watermark needs a new stack (that "
                                            "stack's sink would apply the changes it had "
                                            "not applied over the reload, and Start CDC "
                                            "refuses a start point newer than the one it "
                                            "streamed from) and a copy made with Drop & "
                                            "reload: if this run appended, first Re-run "
                                            "Full Load choosing 'Drop & reload' (an append "
                                            "keeps the rows already on the target as they "
                                            "were, and CDC from a watermark carries only the "
                                            "changes after it). Then set the migration type "
                                            "to \"CDC only\" (use the link below to jump to "
                                            "that setting), and on its CDC step Delete CDC "
                                            "infrastructure and deploy it again, then Start "
                                            "CDC: the new stack streams from the Full Load's "
                                            "watermark onto the loaded target."
                                        ) + (FULL_LOAD_ONLY_UNFENCED_NOTE if _fl_unfenced else "")
                                elif _is_pg:
                                    body = (
                                        "This run created no replication slot, so there "
                                        "is no retained WAL to stream from: on PostgreSQL "
                                        "a gapless handoff needs the slot to exist BEFORE "
                                        "the load. To add replication now, \"CDC only\" "
                                        "can still do it by re-snapshotting every selected "
                                        "table (nothing is lost, but the source is read "
                                        "again); to avoid the re-read, start over as "
                                        "\"Full load + CDC\", which creates the slot at "
                                        "the snapshot point. Use the link below to jump to that "
                                        "setting."
                                    )
                                else:
                                    # Rule E: CDC from this watermark replays only the
                                    # changes after it, so a run that appended to an
                                    # earlier load's rows needs a Drop & reload re-run first.
                                    body = (
                                        "To keep the target in sync with ongoing source "
                                        "changes, set the migration type to "
                                        "\"CDC only\" — it streams from this Full Load's "
                                        "watermark onto the already-loaded target (no "
                                        "re-snapshot). If this run appended to rows an "
                                        "earlier load left on the target, first Re-run "
                                        "Full Load choosing 'Drop & reload': an append "
                                        "keeps those rows as they were, and CDC from a "
                                        "watermark carries only the changes after it. Use "
                                        "the link below to jump to that setting."
                                    ) + (FULL_LOAD_ONLY_UNFENCED_NOTE if _fl_unfenced else "")
                                if _read and not infra_ready:
                                    body += (
                                        " CDC streaming infrastructure isn't deployed "
                                        "yet, so you'll deploy it first (usually "
                                        f"{CDC_DEPLOY_TIME}) "
                                        "on the CDC step."
                                    )
                                render_notice(
                                    ui,
                                    tone="info",
                                    header="Full Load complete — want continuous "
                                    "replication (CDC) next?",
                                    body=body,
                                )
                                # The selector this refers to is at the top of the
                                # page; after a Full Load the notice can sit well below
                                # the fold, so "change the migration type above" asked
                                # the user to go find a control they could not see.
                                # Jump to it instead of only naming it -- unless it is
                                # locked by the coverage gap (nothing to change there).
                                if _coverage_gap is None:
                                    _scroll_to_migration_type_button(ui)

                    _substep(
                        "full_load",
                        "Full Load",
                        state=(
                            "done" if full_load_done
                            else "active" if active == "full_load"
                            else "upcoming"
                        ),
                        render_body=_full_load_body,
                    )

                # --- CDC -------------------------------------------------------
                if has_cdc:
                    def _cdc_body():
                        _render_cdc_step(
                            ui,
                            migration_state,
                            job_manager,
                            refresh,
                            inventory=inventory,
                            migration_type=migration_type,
                            run_checks=run_checks,
                            session=session,
                            # AI DBA opener for the DLQ / schema-drift diagnosis chat +
                            # the activity-event seam for CDC transitions.
                            cdc_ai_opener=cdc_ai_opener,
                            ai_post_event=ai_post_event,
                            # The DLQ's in-app recovery for rows dropped over DSQL's
                            # per-value limit: the candidate lookup needs the inventory and
                            # the exclusion writes migration-wide state, so both come from
                            # here rather than being re-derived in the monitoring panel.
                            lob_candidates_for=lob_candidates_for,
                            exclude_columns=exclude_cdc_capture_columns,
                        )
                        with ui.row().classes(
                            "!flex w-full justify-start items-center"
                        ):
                            back_target = (
                                "full_load" if has_full_load else "prerequisites"
                            )
                            back_label = (
                                "Back: Full Load" if has_full_load
                                else "Back: Prerequisites"
                            )
                            ui.button(
                                back_label,
                                on_click=lambda t=back_target: go(t),
                                icon="arrow_back",
                            ).props("color=primary outline")

                    _substep(
                        "cdc",
                        "CDC",
                        state=(
                            "done" if cdc_shown is CdcShown.STREAMING
                            else "bad" if cdc_shown.tone == "bad"
                            else "active" if active == "cdc"
                            else "upcoming"
                        ),
                        render_body=_cdc_body,
                    )

    def header_runner() -> None:
        """The page header's Start migration / Re-run migration. When the migration type has
        a Full Load step it only asks that step to open its Start dialog, first run included,
        as the step's own Start Full Load does: the run gets the same Append / Drop & reload
        choice, forced reloads (a table read in parts, the column-exclusion overlay's), new
        CDC start point line and trigger lists, and the dialog discloses the one-way DROP NOT
        NULL and the dropped DEFAULTs before anything happens. CDC only has no such step, so
        it never asks for the dialog: it runs directly, but refuses with a toast naming the
        route through Full load + CDC a run only that dialog makes safe
        (:func:`cdc_only_header_refusal`)."""
        classify_restored_exclusions(migration_state, job_manager)
        if "full_load" in substeps_for_type(migration_state.migration_type):
            migration_state.set_active_substep("full_load")
            migration_state.pending_full_load_confirm = True
            return
        # While CDC holds every Full Load (G129), runner() names that wait first: the CDC lock
        # holds the migration type, so the route through Full load + CDC is not open yet.
        refusal = (
            None
            if cdc_load_hold(migration_state, job_manager, keeps_watermark=False)
            else cdc_only_header_refusal(migration_state, job_manager, _inventory())
        )
        if refusal is not None:
            ui.notify(refusal, type="warning", position="top", multi_line=True)
            return
        # A direct run never takes a forced set a lost dialog left behind.
        migration_state.clear_exclusion_forced_replace()
        runner()

    return content, header_runner


@dataclass(frozen=True)
class FkActions:
    """The Full Load step's foreign-key actions (:func:`make_fk_actions`), as the FK card is
    given them: PROVIDERS, not values -- the card renders inside a refreshable region, so a
    value read when the page renders would freeze there."""

    apply_inputs: "Callable[[], DataMigrationInputs]"
    pending_count: "Callable[[], int]"
    running: "Callable[[], bool]"
    progress_watch: "Callable[..., None]"
    cancel: "Callable[[], None]"
    apply_now: "Callable[[], None]"
    revalidating: "Callable[[], bool]"
    validate_again: "Callable[[object], None]"
    target_connect: "Callable[[], Optional[Callable[[], object]]]"


def make_fk_actions(
    ui,
    migration_state,
    job_manager,
    session,
    conv_state,
    *,
    inventory,
    migrator_factory,
    refresh,
    count_memo,
) -> FkActions:
    """The Full Load step's foreign-key actions, for the screen that renders its card.

    Lifted out of ``build_data_migration_screen``'s render closure unchanged (dmshared-04),
    so each one is reachable on its own: the load inputs the pass applies, this run's
    pending-key count (memoised in ``count_memo``, the dict the screen keeps across
    renders), the running / revalidating predicates, Stop, "Apply foreign keys",
    "Validate again" and the background watch of Aurora DSQL's verdict. ``inventory`` is the
    screen's inventory provider (called, never a value: a re-read is a new object) and
    ``refresh`` the render's own refresh. Built per render, as the handlers were.

    ``target_connect`` is the fresh-DSQL-connection factory the FK watch runs on; the step's
    index-build watch (P4b), which is not an FK action, takes it from here too.
    """
    # Under the names the handlers read in the closure they came from.
    _inventory, _fk_count_memo = inventory, count_memo

    def _fk_apply_inputs():
        """Rebuild the load inputs so the FK action applies the SAME conversions."""
        _src = session.source_config
        _tgt = session.target_config
        _inv = _inventory()
        # The session's engine (session_source_type), not _src's: a RESTORED
        # session has no source_config, and reading it raised -- which the card's
        # count swallowed as 0 pending keys.
        _conv, _applied_conv = session_applied_conversions(session, _inv, conv_state)
        # The migration's keys (a key is on its child) plus keys INTO it from an
        # unselected child -- the ones a replace pre-drop or the CDC precondition
        # may have removed. The pinned selection, not the live picker: a stale
        # target inventory must not hide pending keys.
        _fk_tables = getattr(migration_state.selection, "selected_tables", None)
        _fk_scoped = foreign_keys_in_scope(_applied_conv, _fk_tables)
        _fk_inputs = DataMigrationInputs(
            source_config=_src,
            source_password=session.source_password,
            target_config=_tgt,
            inventory=_inv,
            aws_profile=session.aws_profile,
            replace_tables=frozenset(),      # no data movement: DDL only
            is_cdc_migration=migration_state.migration_type
            is MigrationType.FULL_LOAD_AND_CDC,
            # Only the migrated tables' keys (a key is on its child): a table the
            # migration never loaded is not altered. The pinned selection, not the
            # live picker: a stale target inventory must not hide pending keys.
            table_conversions=_fk_scoped,
            # Already computed: saves re-deriving it on every 1.5 s poll.
            index_renames=_conv.index_renames,
            fk_optional_tables=foreign_keys_pointing_in(_fk_scoped, _fk_tables),
            # The EFFECTIVE set (key columns dropped): see effective_lob_exclusions.
            excluded_lob_columns=effective_lob_exclusions(
                migration_state,
                _inv,
                applied_conversions=_applied_conv,
                preserve_foreign_keys=conv_state.preserve_foreign_keys,
            ),
        )
        # G142: the keys whose parent side is incomplete by design keep the orphan
        # count before their ADD; every other key is added at once.
        return dataclasses.replace(
            _fk_inputs,
            fk_counted_before_add=foreign_keys_counted_before_add(
                _fk_scoped, _fk_tables, _fk_inputs.excluded_lob_columns
            ),
        )

    def fk_pending_count() -> int:
        """This run's TOTAL preserved-foreign-key count (static; no DB access).

        It used to return 0 as soon as ``fk_apply_result`` was set, which hid a
        STOPPED pass completely: the card reads this to work out how many foreign
        keys a finished pass never reached (total - applied - skipped - failed), so
        zeroing it made a 2-of-6 stop render as a green "2 applied / referential
        integrity is in place" with the Apply button withdrawn -- and nothing ever
        clears the result, so that screen was terminal. The renderer decides what to
        SHOW; this only reports the denominator.
        """
        # Recomputed only when what it is derived from changes (the inventory is
        # compared by identity: a re-read is a new object).
        _absent = migration_state.fk_absent_children()
        _key = (
            session_source_type(session),
            conv_state.preserve_foreign_keys,
            tuple(sorted((conv_state.edited_target_ddls or {}).items())),
            tuple(getattr(migration_state.selection, "selected_tables", None) or ()),
            migration_state.migration_type,
            # The children the last pass left out as absent: the pass's and Cut
            # over's own key set (foreign_keys_to_apply), so a clean pass leaves
            # nothing "NOT reached".
            tuple(sorted(_absent)),
        )
        _inv = _inventory()
        if _fk_count_memo.get("inventory") is _inv and _fk_count_memo.get("key") == _key:
            return _fk_count_memo["count"]
        try:
            count = pending_foreign_key_count(
                migrator_factory(_fk_apply_inputs()), absent=_absent
            )
        except Exception:  # noqa: BLE001 - advisory count; never break the panel
            return 0
        _fk_count_memo.update(inventory=_inv, key=_key, count=count)
        return count

    def cancel_foreign_keys() -> None:
        """Stop the FK pass. Already-applied constraints stay; the rest remain
        pending and the action can be run again (a duplicate ADD is a no-op, 42710).

        A sibling of the action, not nested inside it: the renderer needs it, and a
        nested definition is invisible there (the undefined-global guard caught that).
        """
        jid = migration_state.fk_apply_job_id
        if jid:
            job_manager.request_cancel(jid)
        refresh()

    def _fk_target_connect():
        """A fresh-DSQL-connection factory for the FK validation watch, or None."""
        if getattr(session, "target_config", None) is None:
            return None
        return DsqlConnector(
            session.target_config, aws_profile=session.aws_profile
        ).connect

    def _fk_defs():
        """The FK metadata the watch explains a failure with (resolved in its job)."""
        from dsql_migrator.ui.data_migration._fk_validation import foreign_key_defs

        return foreign_key_defs(_fk_apply_inputs().table_conversions)

    def watch_foreign_key_validation(force: bool = False) -> None:
        """Start the background read of Aurora DSQL's verdict when one is due (a
        render: something is still unread or being validated) or right after a pass
        (``force``). Single flight; no I/O here."""
        from dsql_migrator.ui.data_migration._fk_validation import (
            fk_watch_due,
            start_fk_validation_watch,
        )

        if not force and not fk_watch_due(
            migration_state, migration_state.fk_validation_view(), job_manager
        ):
            return
        start_fk_validation_watch(
            migration_state, job_manager, connection_factory=_fk_target_connect(),
            fk_defs=_fk_defs, category=ActivityCategory.FULL_LOAD, refresh=refresh,
        )

    def _fk_revalidating() -> bool:
        """Is a "Validate again" submission still running?"""
        from dsql_migrator.ui.data_migration._fk_validation import _job_live

        return _job_live(job_manager, migration_state.fk_revalidation_job_id)

    def validate_foreign_keys_again(keys) -> None:
        """"Validate again": Aurora DSQL checks the keys' rows anew (no DDL, no
        drained attestation: every key in place already enforces new writes)."""
        from dsql_migrator.ui.data_migration._fk_validation import (
            submit_fk_revalidation,
        )

        submit_fk_revalidation(
            migration_state, job_manager, connection_factory=_fk_target_connect(),
            keys=list(keys), fk_defs=_fk_defs,
            category=ActivityCategory.FULL_LOAD, refresh=refresh,
        )
        refresh()

    def apply_foreign_keys_now() -> None:
        """Apply the preserved foreign keys -- an explicit operator action.

        Foreign keys are not applied as part of the load: this is the same flow a
        CDC migration uses at cut over. G142: each key is added ``NOT VALID`` at
        once (seconds; it enforces every new write from then on) and Aurora DSQL
        validates the rows already loaded as an async job, whose id is recorded on
        the session and read back by the background watch -- a failed validation
        IS observable (sys.jobs, convalidated), and only then are its rows counted.
        """
        fk_inputs = _fk_apply_inputs()
        fk_migrator = migrator_factory(fk_inputs)

        total = pending_foreign_key_count(
            fk_migrator, absent=migration_state.fk_absent_children()
        )
        # CLEAR THE PREVIOUS RESULT, and do it BEFORE submitting. _fk_apply_running()
        # returns False while a result exists, so a RESUMED pass (now reachable: the
        # card keeps the action when a stopped pass left foreign keys unreached) would
        # report as not-running for its whole duration -- stale summary, no spinner, no
        # per-FK progress, no "Stop applying" (that branch owns the cancel), no poll
        # re-arm, and an ENABLED Apply button the operator could click again to submit a
        # second concurrent pass. Ordering is load-bearing: clearing AFTER submit can
        # wipe a fast worker's fresh result and strand the card on "not yet applied".
        # Placed after the inputs/count so a raise in migrator_factory leaves the
        # previous result intact.
        migration_state.set_fk_apply_result(None)
        migration_state.set_fk_apply_progress(0, total)

        def work(handle: JobHandle) -> None:
            # PER-FK progress. Before this the card only ever showed two values --
            # (0, total) written before submit and (total, total) written in a
            # finally -- so an operator watching a multi-minute pass saw
            # "0 of N done" the whole way and concluded it had hung, which is the
            # very thing the explicit action was introduced to stop. The engine now
            # reports each FK as it settles, and re-publishes the total, so a
            # denominator that disagreed with the pass is corrected too.
            #
            # No finally that forces (total, total): the card reads progress ONLY
            # while the job is running, so a terminal write is never displayed --
            # and forcing it would misreport a pass cut short by Stop as complete.
            result = _apply_foreign_keys_for(
                fk_migrator, handle,
                on_progress=migration_state.set_fk_apply_progress,
                # G142: the recorded VALIDATE jobs in (a running one is kept), the
                # submitted ones out, then the watch reads Aurora DSQL's verdict.
                validation_jobs={
                    key: rec.job_id
                    for key, rec in migration_state.fk_validation_records().items()
                    if rec.job_id
                },
                on_validation=migration_state.record_fk_validation,
            )
            migration_state.set_fk_apply_result(result)
            watch_foreign_key_validation(force=True)

        # Its OWN slot. Writing `migration_state.job_id` here (copied from the
        # retry path, where the new job IS the load) made the Full Load panel read
        # this job instead: per-table rows, the completion badge and the EXPORT
        # WATERMARK all disappeared, and CDC then had "no usable Full Load
        # watermark" -- the load's own result destroyed by the action the tool told
        # the operator to run.
        migration_state.set_fk_apply_job(job_manager.submit(work))
        ui.notify(
            f"Adding {total} foreign key(s) — progress below. Each one is added at "
            "once and enforces every new write; Aurora DSQL then validates the rows "
            "already loaded in the background.",
            type="positive", position="top",
        )
        refresh()

    def _fk_apply_running() -> bool:
        """Is the FK action's OWN job still running? (:func:`fk_apply_running`)"""
        return fk_apply_running(migration_state, job_manager)

    return FkActions(
        apply_inputs=_fk_apply_inputs,
        pending_count=fk_pending_count,
        running=_fk_apply_running,
        progress_watch=watch_foreign_key_validation,
        cancel=cancel_foreign_keys,
        apply_now=apply_foreign_keys_now,
        revalidating=_fk_revalidating,
        validate_again=validate_foreign_keys_again,
        target_connect=_fk_target_connect,
    )


def overlay_in_play(migration_state, inventory) -> bool:
    """Whether a Full Load of this session involves the column-exclusion overlay: an
    overlay column is excluded, or the session has used the ledger (a table can owe a
    DEFAULT or hold NULL under an earlier set)."""
    if bool(getattr(migration_state, "overlay_ledger_in_use", False)):
        return True
    return bool(overlay_lob_exclusions(migration_state, inventory))


def cdc_only_header_overlay_refusal(*, streamed: bool = False) -> str:
    """The page header's run in CDC only while the overlay is in play (cdc_only_header_refusal);
    ``streamed``: the CDC stack has streamed (:func:`cdc_only_header_route`)."""
    return (
        "Column exclusions are in play (a column excluded now, or by an earlier run), so a Full "
        "Load first changes the Aurora DSQL tables (the one-way DROP NOT NULL, the dropped "
        "DEFAULTs), and only the Full Load step's Start dialog shows those changes before they "
        f"are made: CDC only has no Full Load step. {cdc_only_header_route(streamed)} and start "
        "the run there."
    )


CDC_ONLY_HEADER_OVERLAY_REFUSAL = cdc_only_header_overlay_refusal()


def cdc_only_header_refusal(migration_state, job_manager, inventory) -> Optional[str]:
    """Why the page header's Start migration / Re-run migration may not run its Full Load in
    CDC only, or ``None``. CDC only has no Full Load step, so that run gets no Start dialog,
    and two runs need what only the dialog does: a table the last MySQL Full Load read in
    parts (:func:`cdc_only_header_split_refusal`: the dialog drops and reloads it), and the
    column-exclusion overlay in play (:func:`overlay_in_play`: the dialog discloses its
    changes first, :func:`cdc_only_header_overlay_refusal`). Each names the route through Full
    load + CDC, new CDC topics first on a stack that has streamed. Pure apart from the job
    read."""
    from dsql_migrator.ui.data_migration._cdc_status import cdc_stack_has_streamed

    streamed = bool(cdc_stack_has_streamed(migration_state))
    names = split_read_tables(_current_job(job_manager, getattr(migration_state, "job_id", None)))
    if names:
        return cdc_only_header_split_refusal(names, streamed=streamed)
    if overlay_in_play(migration_state, inventory):
        return cdc_only_header_overlay_refusal(streamed=streamed)
    return None


def full_load_error_migration_context(
    migration_state,
    *,
    table_name: str,
    cdc_live: bool,
) -> str:
    """Assemble a credential-free description of the CURRENT migration situation.

    Fed to the Full Load "AI Assist" grounding so the reply is specific to THIS
    migration (its type, whether CDC is part of the plan / already streaming,
    whether the failed table was a DROP+recreate of an existing target) rather than
    generic. Contains only tool state -- migration type, CDC status, and whether
    the target table pre-existed -- never any connection/credential detail
    (Property 7). NiceGUI-agnostic for tests.
    """
    mt = getattr(migration_state, "migration_type", None)
    mt_value = getattr(mt, "value", mt)
    type_label = {
        "full_load_only": "Full Load only (no CDC in this plan)",
        "cdc_only": "CDC only",
        "full_load_and_cdc": "Full Load + CDC (change data capture will follow)",
    }.get(str(mt_value), str(mt_value))
    replace_targets = set(getattr(migration_state, "replace_targets", set()) or set())
    lines = [
        f"Migration type: {type_label}",
        (
            f"Target table '{table_name}' already existed and was being "
            "DROP+recreated"
            if table_name in replace_targets
            else f"Target table '{table_name}' was being created fresh "
            "(no pre-existing target table)"
        ),
    ]
    if "cdc" in str(mt_value):
        # G129 / G132: ``cdc_live`` is cdc_streaming_started -- streaming, or a Start CDC,
        # Stop CDC or Delete CDC infrastructure in progress -- and the Full Load step then
        # runs no load at all, a Retry or a Reload included.
        lines.append(
            "CDC is currently streaming (or a Start CDC, Stop CDC or Delete CDC "
            "infrastructure is in progress), so the Full Load step runs no load now: Retry "
            "unfinished tables is disabled, and so is every reload, because a load beside the "
            "live sink could write back rows CDC deletes meanwhile. The way on is Stop CDC (or "
            "wait for that operation to finish), then retry or reload, then Start CDC again."
            if cdc_live
            else "CDC has not started streaming yet."
        )
    return "\n".join(lines)


def prerequisites_section_expanded(
    *, active_substep: Optional[str], running: bool, done: bool, reviewing: bool = False
) -> bool:
    """Whether the Prerequisites sub-step section should render expanded.

    The section normally follows the active sub-step (open only when it is the
    active one). But it must ALSO stay open while it is the actionable section --
    its checks are ``running``, or it is not yet ``done`` (the run guard still
    blocks). This is what keeps it expanded through the "Check" button's
    re-render in a reconnected session, whose persisted ``active_substep`` may be
    a later step (e.g. ``"full_load"``): without it, clicking Check would collapse
    the section and hide the running spinner / results. ``reviewing`` keeps it open on
    the results of a run that just ended until the operator moves on: a PASSING run is
    ``done`` and no longer ``running``, so without it the section collapsed the moment the
    run finished wherever a later sub-step is active (a restored session, or a pinned
    CDC step). NiceGUI-agnostic for tests.
    """
    return active_substep == "prerequisites" or running or not done or reviewing


def resolve_migration_selection(
    inventory, conv_state, migration_state, target_inventory
) -> list[str]:
    """The tables a Full Load will migrate: the picker, else the Schema Conversion default.

    ONE formula for the screen (the card, the picker's confirmation) and the live
    exclusion inputs every gate reads (:func:`make_exclusion_inputs_resolver`).
    """
    migratable = migratable_table_names(
        inventory, conv_state.generated_node_ids, target_inventory
    )
    return effective_migration_selection(
        migratable,
        migration_state.selection,
        touched=migration_state.selection_touched,
        default=default_migration_selection(
            inventory,
            conv_state.generated_node_ids,
            target_inventory,
            conv_state.ticked_node_ids,
        ),
    )


def _conversion_signature(conv_state, session) -> tuple:
    return (
        session_source_type(session),
        tuple(sorted((getattr(conv_state, "edited_target_ddls", None) or {}).items())),
        bool(getattr(conv_state, "preserve_foreign_keys", True)),
    )


def make_exclusion_inputs_resolver(
    migration_state, *, inventory_fn, target_inventory_fn, conv_state, session
):
    """The live source of :class:`ExclusionInputs` the screen registers on the state.

    The selection is resolved on every call (cheap), so a picker tick reaches the gates
    without a re-render. The applied conversion is the session's one
    (:func:`~dsql_migrator.ui.data_migration._models.applied_schema`), which the render and
    the later steps read too, so nothing is converted twice. Its two mappings are the same
    objects until their content changes: ``popup_resolution`` keeps its result by them.
    """
    memo: dict = {}

    def resolve():
        inventory = inventory_fn()
        if inventory is None or not getattr(inventory, "tables", None):
            return None
        target_inventory = target_inventory_fn()
        signature = _conversion_signature(conv_state, session)
        conversion, applied, view_ddls = applied_schema(inventory, conv_state, signature[0])
        if (
            memo.get("conversion") is not conversion
            or memo["applied"] != applied
            or memo["view_ddls"] != view_ddls
        ):
            memo.update(conversion=conversion, applied=applied, view_ddls=view_ddls)
        if "target" not in memo or memo["target"] is not target_inventory:
            memo.update(
                target=target_inventory,
                live=live_target_columns_of(target_inventory),
                live_types=live_target_column_types_of(target_inventory),
            )
        return ExclusionInputs(
            selected=resolve_migration_selection(
                inventory, conv_state, migration_state, target_inventory
            ),
            applied=memo["applied"],
            preserve_foreign_keys=bool(conv_state.preserve_foreign_keys),
            live_columns=memo["live"],
            migratable=migratable_table_names(
                inventory, conv_state.generated_node_ids, target_inventory
            ),
            view_ddls=memo["view_ddls"],
            signature=signature,
            live_column_types=memo["live_types"],
            source_views=tuple(view.name for view in inventory.views),
        )

    return resolve


def exclusion_card_locked(migration_state, job_manager, session=None) -> bool:
    """The oversized-LOB card's own ``locked`` flag, for every migration type.

    The ONE definition the card and every gate that names its Remove share, so a gate can
    never hold a button on an entry the frozen card cannot remove (a dead end), nor let a
    button through while the unlocked card shows the entry as blocking.

    "A Full Load committed data under this set" is ``job_id`` being set -- persisted,
    surviving a pruned job record and a type switch, cleared only by Start over -- and NOT
    the FULL_LOAD step being DONE: CDC alone promotes that step to DONE once it streams
    (``data_migration_step_after_cdc``), so keying on it left every CDC-only session that
    had streamed locked after its stack was deleted, with a false "a Full Load already
    loaded data" and no way to change the columns. ``session`` is accepted for callers'
    symmetry and unused.
    """
    return exclusion_lock_state(migration_state, job_manager).locked


def _table_tree_hint(
    migration_state, job_manager, *, job, locked: bool, migration_type
) -> Optional[str]:
    """The neutral line under the table picker after a Full Load, while the set can still
    change (:func:`table_set_editable_after_load`), else ``None``: Full load only says what
    a tick or an untick does (G12); Full load + CDC that an untick drops a table, a tick of
    a table the Full Load did not load has it loaded on the Full Load step (by Retry, or by
    Re-run all tables where Retry cannot add it) before CDC captures it, and a lock marks a
    rule-held table (G16, G17) -- or a table the Full Load read in parts (G137), when there is
    one."""
    if job is None or locked or not table_set_editable_after_load(migration_state, job_manager):
        return None
    if migration_type is MigrationType.FULL_LOAD_AND_CDC:
        return TREE_HINT_FL_CDC + (TREE_HINT_SPLIT if split_read_tables(job) else "")
    return (
        "A Full Load has run. A table you untick is left as is on Aurora "
        "DSQL (not dropped); a table you tick that is not loaded yet is "
        "loaded with Retry unfinished tables on the Full Load step (one "
        "already loaded is kept as is)."
    )


def table_set_lock_reason(migration_state, job_manager, session) -> Optional[str]:
    """The table picker's own lock reason (``selection_lock_reason``) for this session."""
    workflow = getattr(session, "workflow", None)
    status = get_status(workflow, WorkflowStep.FULL_LOAD) if workflow is not None else None
    job = _current_job(job_manager, getattr(migration_state, "job_id", None))
    return selection_lock_reason(
        migration_state,
        job_manager,
        status=status,
        migration_type=migration_state.migration_type,
        has_job=job is not None,
    )


def _overlay_inputs(
    migration_state, inventory, applied_conversions, preserve_foreign_keys, *, tables=None,
) -> dict:
    """The column-exclusion overlay fields of a load's DataMigrationInputs, scoped to the
    run's ``tables``: THE overlay set (the columns made nullable with no DEFAULT), the
    omit-only legacy set, the ledger handle, whether the session uses it (or this run
    will), and the engine's callback for a ledger read that finds records. One place for
    the Start and retry builders, so both runs overlay the same columns."""
    scope = None if tables is None else set(tables)

    def _scoped(sets):
        return {t: c for t, c in sets.items() if scope is None or t in scope}

    overlay = _scoped(overlay_lob_exclusions(
        migration_state, inventory, applied_conversions=applied_conversions,
        preserve_foreign_keys=preserve_foreign_keys,
    ))
    mark = getattr(migration_state, "mark_overlay_ledger_in_use", None)
    return {
        "overlay_columns": overlay,
        "legacy_exclusions": _scoped(legacy_lob_exclusions(
            migration_state, inventory, applied_conversions=applied_conversions,
            preserve_foreign_keys=preserve_foreign_keys,
        )),
        "overlay_ledger": getattr(migration_state, "overlay_ledger", None),
        "overlay_ledger_in_use": bool(getattr(migration_state, "overlay_ledger_in_use", False))
        or bool(overlay),
        "on_overlay_ledger_used": mark if callable(mark) else None,
    }


def reset_stale_manual_start_point(
    migration_state, migration_type, source_type, *, log=None
) -> bool:
    """At a Full load + CDC run's Full Load (Start or Retry): drop a MySQL Manual CDC start
    point entered before it, so the job watermark -- the one this load captures, or the
    original one a Retry or a Reload keeps -- is what Start CDC offers.

    A Manual binlog point is seeded instead of the job watermark (it is what the card
    shows), so one left over from an earlier CDC-only attempt or a restored session would
    otherwise silently replace the new snapshot's end. The operator can still choose
    Manual after the load. PostgreSQL is untouched (Manual there means re-snapshot, a
    separate, deliberate route). Returns whether it reset.
    """
    if migration_type is not MigrationType.FULL_LOAD_AND_CDC or source_type is SourceType.POSTGRES:
        return False
    if migration_state.cdc_start_mode() != "manual":
        return False
    point = migration_state.cdc_start_override()
    migration_state.set_cdc_start_mode("auto")
    coord = (
        f"{point.binlog_file}:{point.binlog_position}"
        if point is not None and point.binlog_file and point.binlog_position is not None
        else "(no binlog position)"
    )
    # G25: a Retry or a Reload resets it too, and captures no watermark; and on a stack that
    # has streamed the next Start continues from its committed position (decision A2).
    detail = (
        f"the Manual CDC start point {coord} was set before this Full Load, so CDC start is "
        "back to Automatic (this load's start point; a Retry or Reload keeps the original "
        "one); on a stack that has streamed, Start CDC continues from its committed position "
        "and refuses a newer start point"
    )
    if log is None:
        log_activity(
            ActivityCategory.CDC, "CDC start point reset", status=ActivityStatus.INFO,
            detail=detail,
        )
    else:
        log(status=ActivityStatus.INFO, detail=detail)
    return True


def _disclosed_differs(disclosed, overlay_columns, tables) -> bool:
    """Whether a confirmed dialog disclosed a different overlay than the run would apply
    (a restored classification that settled after the dialog opened)."""
    if disclosed is None:
        return False
    scope = set(tables)
    shown = {t: frozenset(c) for t, c in disclosed.items() if t in scope and c}
    will = {t: frozenset(c) for t, c in overlay_columns.items() if t in scope and c}
    return shown != will


def _mark_overlay_use(migration_state, overlay_columns) -> None:
    """Just before a run that overlays is submitted: from now on the session's runs consult
    the ledger (the run may leave a record behind)."""
    if overlay_columns:
        mark = getattr(migration_state, "mark_overlay_ledger_in_use", None)
        if callable(mark):
            mark()


@dataclass(frozen=True)
class OverlayDialogView:
    """What the Start dialog needs about the overlay, computed on the loop with no I/O."""

    overlay_by_table: "Mapping[str, frozenset[str]]"
    excluded_by_table: "Mapping[str, frozenset[str]]"
    source_columns_for: "Callable[[str], Sequence[str]]"
    ddl_facts_for: "Callable[[str], Optional[dict]]"
    index_ddls_for: "Callable[[str], Sequence[str]]"
    recreated_unfinished: "frozenset[str]"


def make_overlay_dialog_providers(migration_state, job_manager, session, inventory_fn):
    """``(ledger_read, overlay_view)`` for the Start dialog.

    ``ledger_read`` is BLOCKING (run it off the loop): the ledger record of the connected
    target, or ``None`` when no ledger is configured. ``overlay_view(action_tables)`` is
    cheap: the overlay / excluded sets, the applied DDL's facts and index DDLs (from the
    conversion the render recorded) and the tables the tool recreated and did not finish.
    """
    from dsql_migrator.core.overlay_ledger import overlay_ledger_key
    from dsql_migrator.core.exclusion_overlay import ddl_column_facts

    def ledger_read():
        ledger = getattr(migration_state, "overlay_ledger", None)
        if ledger is None:
            return None
        target = getattr(session, "target_config", None)
        if target is None:
            raise RuntimeError("no target connection to read the overlay ledger for")
        return ledger.read(overlay_ledger_key(target))

    def overlay_view(action_tables):
        inventory = inventory_fn()
        wanted = set(action_tables)
        overlay = {
            t: c for t, c in overlay_lob_exclusions(migration_state, inventory).items()
            if t in wanted
        }
        excluded = {
            t: c for t, c in effective_lob_exclusions(migration_state, inventory).items()
            if t in wanted
        }
        tables = {t.name: t for t in (getattr(inventory, "tables", None) or ())}
        applied, _preserve = migration_state.applied_conversions()

        def source_columns_for(name):
            table = tables.get(name)
            return [c.name for c in table.columns] if table is not None else []

        def ddl_facts_for(name):
            conversion = applied.get(name)
            ddl = getattr(conversion, "target_ddl", None)
            return ddl_column_facts(ddl, sorted(overlay.get(name, ()))) if ddl else None

        def index_ddls_for(name):
            return list(getattr(applied.get(name), "index_ddls", None) or ())

        current = _current_job(job_manager, getattr(migration_state, "job_id", None))
        unfinished = frozenset(recreated_unfinished(current)) & wanted if current else frozenset()
        return OverlayDialogView(
            overlay, excluded, source_columns_for, ddl_facts_for, index_ddls_for, unfinished,
        )

    return ledger_read, overlay_view


def data_migration_exclusion_block(
    migration_state, job_manager, session, inventory, *, capture=None
) -> Optional[str]:
    """The column-exclusion gate for Continue / Start Full Load, from EVERY entry point.

    The in-content guard, the page header's Run (``app.data_migration_run_guard``) and
    ``runner()`` itself all read this, so none can start a load the others hold. Before the
    card locks: a saved exclusion that no longer applies, then a source column the applied
    target DDL lacks (42703). Full load + CDC, before any load, also holds a capture list
    CDC could not carry afterwards -- but neither a table set too large for one CDC pipeline
    nor a table whose name CDC cannot stream: the load may take every table and the ones
    CDC does not need or cannot stream are unticked before CDC starts, so those are
    warnings on the Full Load card (:func:`pre_load_table_list_warning`,
    :func:`pre_load_topic_name_warning`) and holds only at Deploy CDC infrastructure and
    Start CDC. ``None`` for CDC only, whose card sits inside the CDC sub-step that Continue
    leads to -- its Deploy/Attach buttons carry the same gate there.
    """
    # The first gate: settle a restored pre-overlay session's exclusions before any set
    # is read (a safety net for callers that restored without the app).
    classify_restored_exclusions(migration_state, job_manager)
    if migration_state.migration_type is MigrationType.CDC_ONLY:
        return None
    committed = exclusion_card_locked(migration_state, job_manager, session)
    blocked = stored_exclusion_block_reason(
        stored_exclusion_issues(migration_state, inventory, committed=committed)
    ) or missing_column_block_reason(migration_state, inventory, job_manager=job_manager)
    if (
        blocked
        or getattr(migration_state, "job_id", None) is not None
        or migration_state.migration_type is not MigrationType.FULL_LOAD_AND_CDC
    ):
        return blocked
    # Full load + CDC, before any load: the capture list must fit the CDC stack's one
    # parameter, and this is the last point at which the exclusions can still change --
    # afterwards Deploy / Start CDC would refuse with only Start over left. Judged even
    # when a stack (deployed early, or attached) already locks the card: the remedy is
    # then the lock's own (delete, change, redeploy), which is still possible pre-load.
    if capture is None:
        capture = _pre_load_capture(migration_state, inventory)
    if capture is None:
        return None
    if not capture.error:
        # An attached stack that streamed with another set: the load would write under
        # this session's set, then Start CDC refuses it (capture_exclusion_mismatch) --
        # refuse here, before the load, where the same remedy still applies.
        scope = exclusion_scope(migration_state)
        wanted = None if scope is None else set(scope)
        tables = [t for t in inventory.tables if wanted is None or t.name in wanted]
        return capture_exclusion_mismatch(migration_state, inventory, capture, tables)
    # When the generated columns alone exceed the limit, no exclusion change fixes it and
    # 0.1.561 let this load run: warn on the card (capture_pre_load_notices), do not hold.
    if capture.generated_bytes > CDC_PARAMETER_BYTE_LIMIT:
        return None
    return capture_error_with_remedy(migration_state, job_manager, capture)


def pre_load_table_list_warning(
    migration_state, job_manager, session, inventory
) -> Optional[tuple[str, str]]:
    """Full load + CDC, before any load: ``(header, body)`` of the Full Load card's warning
    that one CDC pipeline cannot capture every selected table
    (:func:`cdc_pre_load_table_list_warning`), or ``None``.

    Not a hold (:func:`data_migration_exclusion_block` does not read it): the load may take
    every table and, until CDC starts, the tables CDC does not need are unticked (G16); the
    Deploy CDC infrastructure and Start CDC holds judge that real capture. Judged as the next
    CDC operation sends the lists: Start CDC's when a cdc-stack already owns the partition
    plan (deployed, or deploying), else the deploy's. ``None`` too once CDC has started for
    this migration: its set is fixed then, and the CDC step's holds say so.
    """
    return _pre_load_cdc_warning(
        cdc_pre_load_table_list_warning, migration_state, job_manager, session, inventory
    )


def pre_load_topic_name_warning(
    migration_state, job_manager, session, inventory
) -> Optional[tuple[str, str]]:
    """Full load + CDC, before any load: ``(header, body)`` of the Full Load card's warning
    that a selected table's name is one CDC cannot stream
    (:func:`cdc_pre_load_topic_name_warning`), or ``None``.

    Not a hold, like :func:`pre_load_table_list_warning` and under the same gate: the load
    may take such a table and, until CDC starts, it is unticked (G16); the Deploy CDC
    infrastructure and Start CDC holds judge the real capture.
    """
    return _pre_load_cdc_warning(
        cdc_pre_load_topic_name_warning, migration_state, job_manager, session, inventory,
        topic_names=True,
    )


def pre_load_network_type_warning(
    migration_state, job_manager, session, inventory
) -> Optional[tuple[str, str]]:
    """Full load + CDC, before any load: ``(header, body)`` of the Full Load card's warning
    that a selected table has a network-address column the deployed CDC infrastructure's sink
    plugin cannot stream (:func:`cdc_pre_load_network_type_warning`), or ``None``.

    Not a hold, like :func:`pre_load_topic_name_warning` and under the same gate: before the
    load a Delete + Deploy of CDC infrastructure costs no stream position, after it (on
    PostgreSQL the teardown drops the replication slot) it costs a reload; Start CDC and
    Retry CDC hold on the capture they really send.
    """
    return _pre_load_cdc_warning(
        cdc_pre_load_network_type_warning, migration_state, job_manager, session, inventory,
        network_types=True,
    )


def pre_load_inet_text_key_warning(
    migration_state, job_manager, session, inventory
) -> Optional[tuple[str, str]]:
    """Full load + CDC with a PostgreSQL source, before any load: ``(header, body)`` of the
    Full Load card's warning that a selected table's inet primary key is text on Aurora DSQL
    or in Schema Conversion's DDL (:func:`cdc_pre_load_inet_text_key_warning`), or ``None``.

    Not a hold, under the same gate as :func:`pre_load_network_type_warning`: CDC streams such
    a table but does not find the rows this load writes, so an update inserts a second copy
    and a delete leaves the row. Which keys that is true of depends on the sink plugin CDC
    will run on (``_models.split_inet_key_entries``).
    """
    return _pre_load_cdc_warning(
        cdc_pre_load_inet_text_key_warning, migration_state, job_manager, session, inventory,
        inet_text_key=True,
    )


def pre_load_edited_type_warning(
    migration_state, job_manager, session, inventory
) -> Optional[tuple[str, str]]:
    """Full load + CDC, before any load: ``(header, body)`` of the Full Load card's warning
    that a selected table has a column whose edited type the deployed CDC infrastructure's sink
    plugin cannot write (:func:`cdc_pre_load_edited_type_warning`), or ``None``. Not a hold,
    under the same gate as :func:`pre_load_network_type_warning`."""
    return _pre_load_cdc_warning(
        cdc_pre_load_edited_type_warning, migration_state, job_manager, session, inventory,
        edited_types=True,
    )


def _pre_load_cdc_warning(
    warning, migration_state, job_manager, session, inventory, *, topic_names: bool = False,
    network_types: bool = False, inet_text_key: bool = False, edited_types: bool = False,
):
    """The one gate of the Full Load card's CDC warnings (:func:`pre_load_table_list_warning`,
    :func:`pre_load_topic_name_warning`, :func:`pre_load_network_type_warning`,
    :func:`pre_load_inet_text_key_warning`, :func:`pre_load_edited_type_warning`), so they
    cannot drift apart: Full load + CDC, no
    load yet, a selection, and CDC never started for this migration. Then ``warning`` (a
    ``_models`` pre-load warning) over the load's selection, ``planned`` when a cdc-stack
    already owns the partition plan (deployed, or deploying), with the table picker's lock and
    whether the load may read a table in parts. Else ``None``.

    ``topic_names`` (the topic-name warning) also judges the names for the stack the next
    CDC operation judges them for (``_cdc_ui._topic_name_context``): a deployed stack's
    sink plugin, which Start CDC keeps; else the one this version bundles -- no stack yet,
    one being deleted, or the one this session's deploy is creating, which records it.
    ``network_types`` (the network-type warning) judges the tables for the same stack, with
    the applied DDL and the target catalog's column types (``_cdc_ui._network_type_context``),
    not counting a column CDC will not send (``_cdc_ui._network_uncaptured``: the selection's
    column exclusions and STORED generated columns), and the source inventory, by which a
    reloaded table with an inet primary key held as text is told the inet-key warning's route.
    ``inet_text_key`` (the inet-key warning, a PostgreSQL source only) is judged for the same
    stack and reads its own inputs on every sink plugin: the source inventory, the applied DDL and the target catalog's
    column types. The network-type context reads neither of the last two on a plugin that
    streams network types, which is where such a key loses its changes. ``edited_types`` (the
    edited-type warning) reads the same, and does not count a column CDC will not send.
    """
    if inet_text_key and session_source_type(session) is not SourceType.POSTGRES:
        return None
    if (
        migration_state.migration_type is not MigrationType.FULL_LOAD_AND_CDC
        or getattr(migration_state, "job_id", None) is not None
        or inventory is None
        or not getattr(inventory, "tables", None)
        or _cdc_started_for_migration(migration_state, job_manager)
    ):
        return None
    scope = exclusion_scope(migration_state)
    wanted = None if scope is None else set(scope)
    selected = [t for t in inventory.tables if wanted is None or t.name in wanted]
    prep = cdc_infra_prep_state(migration_state, job_manager)
    planned = prep in ("ready", "deploying") and not cdc_stack_being_deleted(
        migration_state, job_manager
    )
    context = (
        _topic_name_context(migration_state, deploy=not (planned and prep == "ready"))
        if topic_names
        else _network_type_context(migration_state, deploy=not (planned and prep == "ready"))
        if network_types
        else {}
    )
    if network_types:
        from dsql_migrator.core.cdc import plugin_streams_network_types

        # Read only for a stack whose plugin cannot stream them: else nothing is judged.
        if not plugin_streams_network_types(context["sink_plugin"]):
            context["uncaptured"] = _network_uncaptured(migration_state, inventory, selected)
        # A reloaded table with an inet key held as text gets the inet-key warning's route.
        context["inventory"] = inventory
    if inet_text_key or edited_types:
        live_getter = getattr(migration_state, "live_target_column_types", None)
        context = {
            "inventory": inventory,
            "applied": applied_conversions_of(migration_state),
            "live_column_types": live_getter() if callable(live_getter) else None,
            "sink_plugin": _judged_sink_plugin(
                migration_state, deploy=not (planned and prep == "ready")
            ),
        }
    if edited_types:
        from dsql_migrator.core.cdc import plugin_writes_full_load_forms

        if plugin_writes_full_load_forms(context["sink_plugin"]):
            return None
        context["uncaptured"] = _network_uncaptured(migration_state, inventory, selected)
    return warning(
        [t.name for t in selected],
        planned=planned,
        table_lock=table_set_lock_reason(migration_state, job_manager, session),
        # G137: a table the load reads in parts is carved out of the untick route.
        split=mysql_reads_may_split(session_source_type(session)),
        **context,
    )


def _pre_load_capture(migration_state, inventory):
    """The capture exclusions CDC will send after this migration's Full Load, or None."""
    if inventory is None or not getattr(inventory, "tables", None):
        return None
    scope = exclusion_scope(migration_state)
    wanted = None if scope is None else set(scope)
    tables = [t for t in inventory.tables if wanted is None or t.name in wanted]
    return cdc_capture_exclusions(migration_state, inventory, tables)


def full_load_run_guard_reason(
    state: DataMigrationState,
    inventory: Optional[SourceInventory],
    *,
    prereq_mode: MigrationMode = MigrationMode.FULL_LOAD,
    has_run: bool = False,
    exclusion_block: Optional[str] = None,
    added_since_run: Sequence[str] = (),
    plugin_tier: Optional[str] = None,
) -> Optional[str]:
    """Return a disable reason for the Data Migration Run button, or ``None``.

    Gates the step's Run button on the prerequisite report for ``prereq_mode``
    (Property 14): runnable only once the user has run the checks for that mode
    and every required check passed. ``prereq_mode`` is the mode the selected
    migration type checks (Full load only -> FULL_LOAD; CDC only / combined ->
    CDC, whose checks are a superset). Returns guidance otherwise (no inventory,
    checks not yet run, or a failed required check). NiceGUI-agnostic for tests.

    ``has_run`` says a Full Load already ran for this migration (a job exists or
    the workflow's Full Load step reached DONE). A run can only have started once
    the prerequisite checks passed (the Prerequisites "Continue" gate), so when
    ``has_run`` is set and the in-memory report is simply absent -- e.g. after a
    session restore, which does NOT persist the report -- we do not re-block the
    (re-)run button. This is what lets a reconnected user navigate Back to a
    finished Full Load and re-run it. A report that is present but failing still
    blocks, since that is a live signal worth surfacing.

    That excuse is scoped to the mode that ACTUALLY cleared the gate
    (``state.prereq_gated_mode``). A Full-load-only run passed only the
    ``FULL_LOAD`` checks, so a user who finishes it and then switches the type to
    add CDC must not inherit that pass for ``CDC`` mode -- the CDC-only checks
    (binlog ``ROW``/``FULL`` row image, the replication grants) were never run. This
    is the "add CDC later" path the docs advertise as reversible, and it previously
    reached the CDC sub-step with the binlog format unverified, so a source on
    ``STATEMENT``/``MIXED`` was only discovered as an undiagnosed connector failure
    ~26 min into a billable create. When the modes differ the checks are required
    again, worded for the mode that is now missing.

    The message distinguishes a *reconnected* user who had already cleared the
    prerequisites (but hadn't started the load yet) from a first-time user who
    never ran them. The persisted ``active_substep`` is the tell: the "Continue
    to Full Load/CDC" button that advances it past ``"prerequisites"`` is only
    reachable once the checks passed, and it survives a restart -- yet the report
    itself does not. So ``report is None`` together with an advanced
    ``active_substep`` (and no started run) means "reconnected, checks just need a
    quick re-run", which we word accordingly instead of the blunt first-run
    prompt. Either way the run stays gated until the read-only checks are re-run
    (the connection was re-established on reconnect, so the old result can't be
    trusted).

    ``exclusion_block`` is the stored-entry gate (``stored_exclusion_block_reason``): a
    saved column exclusion that no longer applies holds the run while the LOB card can
    still remove it. It is independent of the report, so it comes first.

    ``added_since_run`` names tables selected AFTER the last Full Load (Full load only lets
    the set change, G12). The ``has_run`` excuse vouches only for the tables that run
    covered, so with no report to check them these require the checks again -- a
    never-checked table can fail the whole run (FullLoadIncompleteError).

    ``plugin_tier`` is what :func:`prereq_judged_other_sink` compares the report with.
    """
    if inventory is None or not inventory.tables:
        return "Run Step 1 (Evaluation) first to introspect the source schema."
    if exclusion_block:
        return exclusion_block
    report = state.get_prereq_report(prereq_mode)
    if report is None:
        # Only excuse the absent report when the completed run was gated by THIS
        # mode. An unknown gated mode (older session, or a snapshot written before
        # the field existed) keeps the previous lenient behavior so a reconnect is
        # never hard-blocked; a KNOWN but different mode means these checks have
        # genuinely never run.
        gated_mode = getattr(state, "prereq_gated_mode", None)
        if has_run and (gated_mode is None or gated_mode is prereq_mode):
            if added_since_run:
                return added_since_run_reason(list(added_since_run))
            return None
        if has_run:
            return (
                "Run the prerequisite checks for this migration type first — "
                "adding CDC needs checks the completed Full Load never ran "
                "(binary-log format and replication grants)."
            )
        if getattr(state, "active_substep", None) in ("full_load", "cdc"):
            return (
                "Reconnected — re-run the prerequisite checks (Prerequisites "
                "step) to resume. They're read-only and quick; your progress "
                "wasn't lost, but the results aren't kept across an app restart."
            )
        return "Run the prerequisite checks first (Prerequisites tab)."
    # A report can outlive the selection it covered: a tick does not clear it, and (since the
    # lock only holds once inputs are committed) the picker is editable while the checks are
    # just a preview. Block on tables ADDED since -- they never saw TARGET_SCHEMA_READY, and
    # run_full_load raises FullLoadIncompleteError on any per-table failure, so one unchecked
    # table fails the whole job. Removing tables is NOT a gap: the report is then a superset,
    # so everything still selected was checked and passed.
    added = prereq_scope_gap(report, state.selection.selected_tables)
    if added:
        # The same words as the no-report case (after the last Full Load), pronoun by count.
        return added_since_run_reason(added, since="the checks ran")
    other_sink = prereq_judged_other_sink(report, plugin_tier)
    if other_sink:
        return other_sink
    # A column excluded AFTER the checks no longer blocks: the load's overlay makes it
    # nullable with no DEFAULT before the first write, so it cannot turn a passed
    # loadability check into a mid-load 23502. The screen shows a neutral hint instead
    # (prereq_exclusion_change_hint): the size results describe the earlier set.
    # Pass the mode so the reason names the action it gates: on this screen "before
    # running" could mean the Full Load, the billable CDC infrastructure deploy or Start
    # CDC, and the operator cannot tell which is held.
    return prerequisite_block_reason(report, mode=prereq_mode)


def _cdc_addition_guard(
    migration_state, job_manager, record, added: Sequence[str], session
) -> Optional[str]:
    """The Full load + CDC half of the Retry guard for tables the watermark does not cover
    yet (G17), at the click, before the prerequisite guard: CDC must still be known never to
    have started (:func:`cdc_addition_block_reason`), and on MySQL each table needs a
    start-point definition recorded with the watermark (:func:`cdc_addition_has_start_point`).
    ``None`` = they may load (the engine runs the source-side guards). No I/O."""
    reason = cdc_addition_block_reason(migration_state, job_manager, added, job=record)
    if reason:
        return reason
    watermark = getattr(record, "watermark", None)
    engine = session_source_type(session)
    not_addable = [
        n for n in added if not cdc_addition_has_start_point(watermark, n, engine)
    ]
    if not_addable:
        return cdc_not_addable_refusal(not_addable)
    return None


def retry_added_tables_guard(
    migration_state, job_manager, session, inventory, added: Sequence[str]
) -> Optional[str]:
    """The run guard for tables a retry would load for the FIRST time (selected after the
    load: Full load only, G12; in Full load + CDC the tables its watermark does not cover,
    G17), evaluated at the click: they never passed the prerequisite checks the load's own
    pass vouches for. ``None`` = they may load."""
    return full_load_run_guard_reason(
        migration_state,
        inventory,
        prereq_mode=prereq_mode_for_type(migration_state.migration_type),
        has_run=True,
        exclusion_block=data_migration_exclusion_block(
            migration_state, job_manager, session, inventory
        ),
        added_since_run=list(added),
        plugin_tier=cdc_plugin_tier(migration_state, job_manager),
    )


def prereq_exclusion_change_hint(state, prereq_mode) -> Optional[str]:
    """A neutral note when the exclusions changed after the prerequisite checks ran (the
    size results describe the earlier set), else ``None``. Never blocking: the overlay
    keeps a newly excluded column loadable."""
    getter = getattr(state, "get_prereq_report", None)
    if not callable(getter) or getter(prereq_mode) is None:
        return None
    checked = state.prereq_report_lob_exclusions(prereq_mode)
    current = {t: frozenset(c) for t, c in state.lob_exclusions().items() if c}
    if {t: c for t, c in checked.items() if c} == current:
        return None
    at = state.prereq_report_checked_at(prereq_mode)
    when = f" at {at.strftime('%H:%M')} UTC" if at is not None else ""
    return (
        f"Exclusions changed since these checks ran{when}; their size and column results "
        "describe the earlier set -- run the checks again to judge the current one (a "
        "column now excluded no longer fails them)."
    )


# MigrationType, its resolvers (prereq_mode_for_type / substeps_for_type /
# resolve_active_substep[_for_type]) and the selector metadata are pure (no
# NiceGUI), so they live in ._models and are re-imported below with the other
# view-models. _migration_resumed_committed / migration_type_locked stay here
# (they read migration_state / job_manager).

# CSS marker on the "Migration type" heading, used as a scroll target. The
# post-Full-Load "want CDC next?" notice renders far below the selector it refers to
# ("change the migration type above"), which on a long Data Migration page can be off
# screen -- so the notice offers a jump link instead of leaving the user to scroll and
# find it. Kept as a named constant so the anchor and the querySelector cannot drift.
from dsql_migrator.ui.data_migration._models import (  # noqa: E402
    MIGRATION_TYPE_ANCHOR,
    SCROLL_TO_MIGRATION_TYPE_JS,
    cdc_stack_has_lambda,
)

# G26: the Full load only "want CDC next?" notice while this migration's CDC state is UNREAD
# (``cdc_stack_phase_checked`` False). Full load only never arms the stack-phase probe, so after
# an app restart -- or a probe that failed -- nothing says whether the cdc-stack streamed or
# rolled back a Start, and the never-started wording ("streams from this Full Load's watermark",
# "infrastructure isn't deployed yet") was false on such a stack. These state only what holds
# for any stack: the CDC step reads the infrastructure once the type is switched (the plan-level
# discovery arms for every CDC type) and says what Start CDC will do there; what a stack never
# started does comes only under that condition; and rule E's Drop & reload advice, which holds
# either way (CDC from this watermark -- a never-started stack's, or a new stack's after a
# refused newer start point -- carries only the changes after it).
_CDC_NEXT_UNREAD = (
    "To keep the target in sync with ongoing source changes, set the migration type to "
    "\"CDC only\": its CDC step reads this migration's CDC infrastructure and says what Start "
    "CDC will do there (deploy the infrastructure first if there is none)."
)
_CDC_NEXT_UNREAD_MYSQL = (
    _CDC_NEXT_UNREAD
    + " Unless this migration's CDC stack was started before, CDC streams from this Full "
    "Load's watermark onto the already-loaded target (no re-snapshot). If this run appended "
    "to rows an earlier load left on the target, first Re-run Full Load choosing 'Drop & "
    "reload': an append keeps those rows as they were, and CDC from a watermark carries only "
    "the changes after it. Use the link below to jump to that setting."
)
# G147: a Full load only run records its binlog position without the commit fence, so a CDC
# start from it can miss a transaction still committing then (start_point_unfenced) -- said
# after each route this notice gives from that watermark, with the check and the exact route.
FULL_LOAD_ONLY_UNFENCED_NOTE = (
    " This Full Load recorded its binlog position without waiting for in-flight commits, so a "
    "transaction still committing at that instant can be missing from both the copy and CDC: "
    "validate in CHECKSUM mode once CDC has caught up, or, for an exact start point, switch "
    "the migration type to Full load + CDC instead and Re-run Full Load there choosing 'Drop "
    "& reload'."
)
_CDC_NEXT_UNREAD_PG = (
    "This run created no replication slot (a Full load only run never does). "
    + _CDC_NEXT_UNREAD
    + " Unless this migration's CDC stack was started before, Start CDC re-snapshots every "
    "selected table first (nothing is lost, but the source is read again). Use the link "
    "below to jump to that setting."
)


def _scroll_to_migration_type_button(
    ui, *, label: str = "Change migration type"
) -> None:
    """Render a link-style button that scrolls to the migration-type selector.

    Mirrors the sub-step scroll already used on this screen (querySelector on a CSS
    marker + ``scrollIntoView``) so the behaviour is consistent. A brief ring is drawn
    around the heading after the scroll: landing at the top of a long page without it,
    the user still has to work out WHICH control the notice meant.

    Purely navigational -- it changes no migration state, so the type is still chosen by
    deliberately clicking a tile.
    """
    ui.button(  # type: ignore[attr-defined]
        label,
        icon="arrow_upward",
        # Tailwind ring utilities, added then removed, so the highlight needs no stylesheet
        # and leaves no residue on the element (the shared script).
        on_click=lambda: ui.run_javascript(SCROLL_TO_MIGRATION_TYPE_JS),  # type: ignore[attr-defined]
    ).props("outline no-caps color=primary")


def migration_type_locked(migration_state, job_manager, *, status) -> bool:
    """True once CDC has been committed/started, so the type must not change.

    Thin boolean over :func:`migration_type_lock_reason` (the single source of
    truth for *why* the type is locked). ``job_manager`` is needed to see an
    IN-FLIGHT connector start: the connectors do not exist yet and the stack phase
    is not "running", so state alone cannot tell that CDC is already committed.
    """
    return (
        migration_type_lock_reason(
            migration_state, status=status, job_manager=job_manager
        )
        is not None
    )


def migration_type_lock_reason(
    migration_state, *, status, job_manager=None
) -> Optional[str]:
    """Why the migration type is locked, or ``None`` if it can still be changed.

    Separates two distinct sources so the UI can explain the lock clearly:

    * **Owned** — a migration this session is actively running
      (``StepStatus.IN_PROGRESS``). Changing the type mid-run is incoherent.
    * **Discovered** — CDC connectors / a running cdc-stack were found on AWS
      (possibly deployed in a previous session; ``cdc_connector_names`` survives a
      restore). Switching the type would orphan/break that live pipeline.
    * **Starting** — a connector start is IN FLIGHT (``kind="start"``). This is the
      gap the first two miss: the connectors do not exist yet (so
      ``cdc_connector_names`` is empty and the phase is not yet "running"), and on a
      CDC-only plan the ``full_load`` step is not IN_PROGRESS either -- so the type
      selector stayed live while Start CDC was already running. The user could switch
      to Full load + CDC and watch it lock immediately afterwards, once the connectors
      appeared. The start point and table set are committed the moment Start is
      pressed, so the choice must freeze then, not when the connectors finish. The
      text names the CDC state the lock rests on (G27, :func:`_cdc_started_type_lock`):
      "starting" only while that Start job runs -- it said so while CDC streamed too.

    * **Provisioning** — a cdc-stack CREATE is IN FLIGHT (``kind="infra"``). This one
      used to be deliberately excluded, on the grounds that the create makes no
      connectors and streams nothing (see :func:`cdc_streaming_started`, which still
      excludes it for exactly that reason -- it answers "are the inputs committed?").
      But "nothing is streaming" is not the same as "the choice is free". The create is
      a ~15-20 min CloudFormation run that provisions a BILLABLE MSK Serverless cluster,
      and every way to watch or undo it (the stage progress, the event log, Delete CDC
      infrastructure) lives on the CDC sub-step. Switching to Full load only removes
      that sub-step outright (:func:`substeps_for_type`), so the user is left with an
      MSK cluster building in their account with no progress, no completion signal and
      no teardown control on screen. The tool also already treats this moment as
      committed elsewhere: the oversized-LOB exclusions lock during an ``infra`` job
      because ``ColumnExcludeList`` is baked into the stack at create time -- and those
      exclusions are a CDC-only setting, so freezing them while leaving the type itself
      switchable was internally inconsistent.

    * **Coverage** (Full load only, last) -- a table was selected after the Full Load, so
      its watermark does not cover it and a CDC type has no gapless start point for it. The
      remedy is in Full load only: Re-run Full Load (a fresh watermark over the current
      set) or untick it again. A removal alone does not lock while CDC never started for
      this migration: CDC captures the loaded tables still selected (``cdc_capture_names``,
      G16). Once CDC has started -- even if stopped and deleted since -- a removal locks
      too, so a detour through Full load only cannot narrow the set a started CDC captured.

    Each legitimately freezes the choice, but the reason (and the remedy) differ.
    Reads ``status`` and already-populated state; ``job_manager`` (optional) is only
    consulted to see the in-flight job. No AWS I/O, so it is safe to call during render
    and is unit-testable.
    """
    if status is StepStatus.IN_PROGRESS:
        return (
            "Locked while a migration is in progress — finish or cancel it to "
            "change the type."
        )
    if job_manager is not None and cdc_streaming_started(migration_state, job_manager):
        return _cdc_started_type_lock(migration_state, job_manager)
    if getattr(migration_state, "cdc_stack_phase", None) == "running" or getattr(
        migration_state, "cdc_connector_names", None
    ):
        return (
            "Locked because CDC connectors from a previous run are still deployed "
            "(Start over does not delete them). To change the type, use 'Delete "
            "CDC infrastructure' on the CDC step first."
        )
    # A cdc-stack CREATE in flight: billable MSK is provisioning, and the only progress
    # view / teardown control lives on the CDC sub-step that a type switch would remove.
    if job_manager is not None and cdc_infra_deploy_in_flight(
        migration_state, job_manager
    ):
        return (
            "Locked while the CDC streaming infrastructure is being created — it is "
            "provisioning a billable Amazon MSK cluster, and its progress and 'Delete "
            "CDC infrastructure' control live on the CDC step. Wait for it to finish "
            "(or delete it there) to change the type."
        )
    # Full load only after a table-set change (G12): CDC captures the watermark's tables
    # still selected (cdc_capture_names via _cdc_tables_for_config, for Start CDC and the
    # infra deploy, G16), so a table selected since would have no gapless start point -- a
    # table unselected since is simply not captured, which locks only once CDC has started
    # for this migration (its set is fixed then). Both remedies exist in Full load only, and
    # this covers the Full load + CDC -> Full load only -> change -> back path as well.
    gap = _type_switch_coverage_gap(migration_state, job_manager)
    if gap is not None:
        return coverage_lock_reason(
            gap, started=_cdc_started_for_migration(migration_state, job_manager)
        )
    return None


def full_load_only_switch_refusal(migration_state, job_manager, job) -> Optional[str]:
    """Why the migration type may not switch to Full load only now (G137), or ``None``.

    A table the MySQL Full Load read in parts holds rows from several snapshots, and only
    CDC replaying it from the start point taken before the load makes its copy consistent;
    Full load only replays nothing. So while the Full Load record ``job`` (the one the render
    holds; ``None`` = none) marks such a table -- until a CHECKSUM match proves its copy or a
    reload recreates it (``_models.split_read_tables``), whether or not a Start CDC was
    submitted or CDC streamed since -- the switch is refused with the routes: one reader and
    a reload that recreates those tables, through the control the Full Load step shows for
    each over the view it renders (from CDC only, through Full load + CDC), then the switch;
    or the CHECKSUM match. While a CDC lock holds the type, its own reason applies (the tile
    shows no route then). Pure apart from the CDC-state job reads.
    """
    if job is None or job_manager is None:
        return None
    current = getattr(migration_state, "migration_type", None)
    if current is MigrationType.FULL_LOAD_ONLY:
        return None
    names = split_read_tables(job)
    if not names:
        return None
    return split_read_refusal(
        names,
        operation="Switching to Full load only",
        then="switch the migration type",
        job=split_route_view(migration_state, job_manager, job),
        cdc_only=current is MigrationType.CDC_ONLY,
    )


def _cdc_started_type_lock(migration_state, job_manager) -> str:
    """The type lock once :func:`cdc_streaming_started` holds, worded for the CDC state it
    rests on (G27). That predicate covers a live pipeline AND a Start / Stop / Delete job in
    flight, and its one sentence said "CDC is starting" for all of them -- also while the
    connectors streamed. "Starting" only while the Start job runs, "started" once the
    pipeline is live (both: Stop CDC is the remedy), and a running Stop or Delete is a wait,
    as in the table-set lock. Pure apart from the job reads."""
    if cdc_stack_being_deleted(migration_state, job_manager):
        estimate, _why = cdc_delete_eta(migration_state)
        return (
            "Locked while the CDC infrastructure is being deleted (a cdc-stack delete "
            f"takes {estimate}). Wait for the deletion to finish to change the type."
        )
    if cdc_stop_in_flight(migration_state, job_manager):
        return (
            "Locked while CDC is being stopped. Wait for the Stop CDC that is running to "
            "finish to change the type."
        )
    start_job = (
        _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
        if getattr(migration_state, "cdc_action_kind", None) == "start"
        else None
    )
    state = (
        "is starting"
        if start_job is not None and start_job.status in ("PENDING", "RUNNING")
        else "has started"
    )
    return (
        f"Locked because CDC {state} — the start point and table set are already "
        "committed. Stop CDC on the CDC step to change the type."
    )


def _type_switch_coverage_gap(migration_state, job_manager):
    """``(selected since, unselected since)`` when a Full load only set left its watermark
    behind, else ``None``. While CDC never started for this migration only a table selected
    since is a gap -- a removal alone is none (G16: CDC captures the covered tables still
    selected); once it has started (:func:`_cdc_started_for_migration`: even if stopped and
    deleted since), a removal is one too, as before G16. "Covered" includes a table a guarded
    Full load + CDC load added (G17, :func:`watermark_coverage_gap`); one loaded only by a
    Full load only retry never is. Touched selections only (an untouched default that
    drifted is no decision); the live exclusion inputs, else the last render's selection."""
    if job_manager is None:
        return None
    if getattr(migration_state, "migration_type", None) is not MigrationType.FULL_LOAD_ONLY:
        return None
    if not getattr(migration_state, "selection_touched", False):
        return None
    job = _current_job(job_manager, getattr(migration_state, "job_id", None))
    if job is None:
        return None
    getter = getattr(migration_state, "exclusion_inputs", None)
    inputs = getter() if callable(getter) else None
    if inputs is not None:
        selected, migratable = list(inputs.selected), list(inputs.migratable)
    else:
        resolved = getattr(migration_state, "resolved_selection", None)
        selected = resolved() if callable(resolved) else None
        if selected is None:
            return None
        migratable = []
    gap = watermark_coverage_gap(job, selected, migratable)
    if gap is None or not (gap[0] or gap[1]):
        return None
    if not gap[0] and not _cdc_started_for_migration(migration_state, job_manager):
        return None
    return gap


def selection_lock_reason(
    migration_state,
    job_manager,
    *,
    status,
    migration_type: MigrationType,
    has_job: bool,
) -> Optional[str]:
    """Why the table picker is frozen, or ``None`` while the selection can still change.

    The picker locks once the selection has been COMMITTED to something irreversible --
    not merely once the read-only prerequisite checks have run. It used to lock on "a
    prerequisite report exists", which was both too early and a dead end. Too early: the
    checks are a preview, so locking on them froze the scope before any migration began.
    A dead end: the lock's tooltip told the user to "re-run the checks to change which
    tables are migrated", but ``run_checks`` pins the checked set via ``set_selection``
    and then re-reads that pinned set (``touched=True``), so a re-run yields the SAME
    set -- and nothing clears a report. The only real exits were Start over or an
    undocumented migration-type flip (``prereq_mode`` is type-derived, so switching the
    type unlocked the picker and left a stale-scoped report satisfying the run guard).
    A late edit is instead caught by :func:`prereq_scope_gap` on the run guard.

    The three commits that DO fix the table set, each with its own remedy:

    * **A Full Load exists or finished** -- the export ran against this set (the job
      survives as ``status DONE`` even after the job record is pruned). Full load only
      lifts this clause (:func:`table_set_editable_after_load`: the job record is found and
      no CDC stack exists): a table can then be unselected (left as is on Aurora DSQL) or
      selected (loaded by Retry unfinished tables), and the lock only WAITS while a load, a
      foreign-key pass or a cut-over DEFAULT restore runs (:func:`table_set_wait_reason`).
      Nothing feeds a CDC capture list there; the migration-type lock keeps a CDC type off
      while a table selected since the load is not covered by a fresh watermark. A pruned
      record or CDC evidence keeps the lock as before. Full load + CDC lifts it too, until
      CDC first starts for this migration (G16, G17, the same predicate): a table can then
      be unselected (left as is on Aurora DSQL, and CDC no longer captures it), and any
      migratable table selected but one an exclude table rule holds
      (:func:`table_set_add_lock`) -- one the Full Load did not load is loaded by Retry
      unfinished tables under its guards, and only then captured. It also WAITS while the
      CDC infrastructure is created or deleted, a failed create is still in the account, or
      the CDC state has not been read yet. Once CDC has started -- even if stopped since --
      this clause's text below applies again, unchanged. CDC only keeps the lock; while Full
      load + CDC could still change the set (and the type may change), its text names that
      route too.
    * **CDC is streaming** -- the running source connector's table list is fixed;
      ticking the picker cannot add or remove a streamed table.
    * **CDC infrastructure is deployed or deploying** -- the subtle one. The immutable
      topic-partition plan is baked at infra create (``core/cdc.py``), and the deploy
      button lives on the PREREQUISITES step so the ~15-20 min MSK create can overlap
      the load. A table added after that gets its topic created with 1 partition,
      permanently. :func:`cdc_streaming_started` deliberately excludes an in-flight
      ``kind="infra"`` job (counting it once froze this picker for 20 minutes), so
      without this clause that whole window would be unguarded. Scoped to CDC-bearing
      types so a Full-load-only run is not frozen by a CDC stack that merely exists in
      the account. The G16/G17 clause above takes precedence after a Full load + CDC load:
      a never-started stack has no topics yet -- Start CDC re-sends the table list and
      creates each captured table's topic from the partition plan the stack was deployed
      with, so a table ticked before CDC first starts (one ticked back, or one added and
      loaded under the guards) gets the plan's default count, as every table the plan does
      not single out does.

    Pure: reads ``status`` plus already-populated state (``job_manager`` is only used for
    the job-id lookups the CDC helpers already do) -- no AWS I/O, so it is safe during
    render and unit-testable.
    """
    if has_job or status is StepStatus.DONE:
        # G12: Full load only, record found, no CDC stack -- the set may change after the
        # load; only a running load / FK pass / DEFAULT restore holds it (a wait). G16/G17:
        # Full load + CDC, record found, CDC never started for this migration -- tables may
        # be dropped or added; the CDC infrastructure being created or deleted, a failed
        # create and an unread CDC state are waits too.
        if migration_type in (
            MigrationType.FULL_LOAD_ONLY,
            MigrationType.FULL_LOAD_AND_CDC,
        ) and table_set_editable_after_load(migration_state, job_manager):
            return table_set_wait_reason(migration_state, job_manager, status=status)
        # The FULL_LOAD step is ALSO promoted to DONE by CDC alone once it streams
        # (data_migration_step_after_cdc). The lock is right either way -- the set was
        # committed -- but with no recorded Full Load (no job, no job_id) the cause is CDC,
        # and saying "a Full Load has already run" is false for a CDC-only session. (Full
        # load only has no CDC to promote the step, so a Full Load is its only cause.)
        if (
            not has_job
            and getattr(migration_state, "job_id", None) is None
            and migration_type is not MigrationType.FULL_LOAD_ONLY
        ):
            return (
                "Locked — CDC has already streamed this table set. Use 'Start over' "
                "to migrate a different set of tables."
            )
        full_load_ran = (
            "Locked — a Full Load has already run for this table set. Use 'Start over' "
            "to migrate a different set of tables."
        )
        # CDC only after a recorded Full Load (G16): while Full load + CDC could still change
        # the set -- the CDC state read, CDC never started for this migration, and the type
        # free to change -- name that non-destructive route beside Start over.
        if (
            migration_type is MigrationType.CDC_ONLY
            and job_manager is not None
            and getattr(migration_state, "cdc_stack_phase_checked", False)
            and _fl_cdc_narrowing_open(migration_state, job_manager)
            and migration_type_lock_reason(
                migration_state, status=status, job_manager=job_manager
            )
            is None
        ):
            return full_load_ran + CDC_ONLY_NARROWING_SENTENCE
        return full_load_ran
    if cdc_streaming_started(migration_state, job_manager):
        # A running Delete makes cdc_streaming_started True too: say it is a wait, not
        # "stop CDC". Nested HERE (not above the clause) so a restored DELETE_IN_PROGRESS
        # with no live connectors still reaches the infra clause below, which unlocks.
        if cdc_stack_being_deleted(migration_state, job_manager):
            return table_set_delete_wait(migration_state)
        return (
            "Locked — CDC is running and its source connector streams a fixed table "
            "set. To change it, stop CDC, then delete the CDC infrastructure on the CDC "
            "step."
        )
    # cdc_infra_prep_state folds EVERY non-stable stack status into "ready", so a stack
    # being TORN DOWN reached this clause and the remedy read "delete the CDC
    # infrastructure on the CDC step first" -- instructing the operator to start the
    # deletion that was already running, with no way to comply and no explanation when it
    # unlocked ~15-25 min later. The lock's own premise does not hold for a deleting stack
    # either: it exists because the stack OWNS each table's immutable Kafka topic
    # partition count, and a stack on its way out owns nothing.
    #
    # Narrowed to the DELETE_IN_PROGRESS literal, not generalised to "any teardown": Stop
    # CDC is an UPDATE that leaves MSK, the topics and that partition plan in place, so
    # unlocking there would let a table be added and then streamed on the plan's lowest
    # partition count forever -- the exact harm this lock prevents.
    if (
        "cdc" in substeps_for_type(migration_type)
        and cdc_infra_prep_state(migration_state, job_manager)
        in ("ready", "deploying")
        and not cdc_stack_being_deleted(migration_state, job_manager)
    ):
        # G16 found the old sentence ("A table added now would stream on a single
        # partition") false for the common UNIFORM plan: a topic absent from
        # SinkTopicPartitions takes TopicDefaultPartitions, which there is every table's
        # count, not 1. It is only the lowest count when the plan gave some tables more
        # (compute_cdc_partition_plan). Both counts, and the sink's total task budget, were
        # sized for the tables selected at create (compute_cdc_scaling_defaults) -- which is
        # what the lock really rests on, so say that instead of a partition number.
        return (
            "Locked — CDC infrastructure is deployed for this table set, and each "
            "table's Kafka topic partitions are fixed when it is created (so is the "
            "sink's task budget), sized for the tables selected then. A table added now "
            "would stream on the plan's lowest partition count. To change the set, "
            "delete the CDC infrastructure on the CDC step first."
        )
    return None


def _render_unused_cdc_slot(ui, migration_state, session, job) -> None:
    """Full load only, after a PostgreSQL Full Load that prepared CDC: its replication slot
    has no reader any more, so say that it holds WAL and how to drop it.

    Read off the job's watermark: no AWS or source read, so it cannot say that the slot is
    still there."""
    if (
        migration_state.migration_type is not MigrationType.FULL_LOAD_ONLY
        or session_source_type(session) is not SourceType.POSTGRES
    ):
        return
    watermark = getattr(job, "watermark", None)
    slot = getattr(watermark, "slot_name", None)
    if not slot or slot in migration_state.cdc_dropped_slots:
        return
    publication = getattr(watermark, "publication_name", None) or pg_publication_name(
        migration_state.cdc_stack_name
    )
    render_notice(
        ui,
        tone="warning",
        header="The replication slot of your last Full Load is not used by this migration type",
        body=(
            f"That Full Load created the replication slot '{slot}' on the PostgreSQL source "
            "for CDC. Without CDC nothing reads it, and it keeps holding WAL until it is "
            "dropped, which can fill the source's disk. Start over offers to drop it, or to "
            "delete the CDC infrastructure that uses it. To keep this session instead, and if "
            "no CDC infrastructure uses the slot, run on the source: "
            f"{manual_drop_sql(slot, publication)}"
        ),
    )


def _render_cdc_existing_infra_banner(
    ui, migration_state, refresh, *, job_manager=None, inventory=None, session=None
) -> None:
    """Plan-level banner: existing CDC infrastructure was found in the account under a
    name this (reset) session does not target -- offer to ATTACH here, next to the
    migration-type choice, so the user need not reach the deep CDC substep to avoid a
    duplicate deploy.

    Driven by ``cdc_other_stacks`` (populated by the CDC discovery that runs whenever
    the plan includes CDC), so it appears as soon as the user picks a CDC-inclusive
    type. Renders nothing when no other stacks exist. Attaching is read/attach-only:
    it points the session at the stack and forces a fresh probe, so a running pipeline
    opens straight to its monitoring view in the CDC step; starting fresh stays the
    explicit Stop/Delete path. Deploying a deliberate SECOND pipeline (a different
    suffix) is still possible from the CDC step, so this surfaces a CHOICE, never a
    hard block.
    """
    others = getattr(migration_state, "cdc_other_stacks", []) or []
    if not others:
        return
    # A stack in a failed / rolled-back / deleting state must NOT be offered for
    # attach: its resources are partly gone, so it can never stream -- attaching only
    # produces a dead session. Worse, "Attach to <stack> (DELETE_FAILED)" buried the
    # fact that actually matters: a teardown did not finish, so its MSK / NAT may
    # still be BILLING with nothing tracking it.
    attachable, needs_cleanup = split_attachable_stacks(others)

    if needs_cleanup:
        # Same split as the CDC step's adopt panel: an in-flight delete is not a failed
        # one, and recommending 'Retain resources' for it would abandon the resources it
        # is about to remove cleanly.
        _in_flight, _terminal = split_cleanup_by_progress(
            render_stacks_to_undo(ui, needs_cleanup, session)
        )
        if _in_flight:
            _busy = ", ".join(f"{name} ({status})" for name, status in _in_flight)
            _has_lambda = any(
                cdc_stack_has_lambda(migration_state, name) for name, _status in _in_flight
            )
            _render_notice(
                ui,
                tone="warning",
                header="CDC infrastructure is still being removed",
                body=(
                    f"{_busy}. This is in progress, not stuck: a cdc-stack delete takes "
                    f"{cdc_teardown_estimate(has_seeder_lambda=_has_lambda)} because "
                    f"{cdc_teardown_reason(has_seeder_lambda=_has_lambda)}. It cannot be "
                    "attached to or replaced while it runs, and MSK / NAT billing stops "
                    "when it completes. No action is needed."
                ),
            )
        if _terminal:
            listed = ", ".join(f"{name} ({status})" for name, status in _terminal)
            _render_notice(
                ui,
                tone="error",
                header=(
                    "Leftover CDC infrastructure needs cleanup — it may still be billing"
                ),
                body=(
                    f"{listed}. A previous teardown did not finish, so this stack cannot "
                    "be used (it is partly deleted) and cannot be attached to — but its "
                    "Amazon MSK / NAT resources may still be incurring cost. Remove it "
                    f"before deploying anything new. {FAILED_STACK_DELETE_ADVICE}"
                ),
            )

    # A pipeline that reads another source is not offered: Attach would take its changes for
    # this migration's.
    attachable, _withheld = split_attachable_by_source(
        ui, migration_state, session, attachable, refresh
    )

    # Withhold attach for a pipeline that does not cover THIS session's tables. Attaching
    # promotes Data Migration to DONE and unlocks Validation, so attaching a stack that
    # streams a different table set would report the migration complete while every table
    # this session loaded had no CDC at all -- silently losing each source change after the
    # watermark, and letting the operator proceed to cut over on that. Scope is checked
    # against the loaded/selected set; an unknown set on either side does not block (see
    # cdc_attach_scope_mismatch).
    loaded_tables = cdc_attach_scope_tables(migration_state)
    tables_by_stack = getattr(migration_state, "cdc_other_stack_tables", None) or {}
    in_scope: "list[tuple[str, str]]" = []
    out_of_scope: "list[tuple[str, str, list[str]]]" = []
    for name, status in attachable:
        missing = cdc_attach_scope_mismatch(
            tables_by_stack.get(name, ()), loaded_tables
        )
        if missing:
            out_of_scope.append((name, status, missing))
        else:
            in_scope.append((name, status))

    # A pipeline that writes to the selected tables now blocks their Full Load (the check at
    # the Start click), so say it before the operator gets there.
    if "full_load" in substeps_for_type(migration_state.migration_type):
        selected = exclusion_scope(migration_state)
        if selected is None:
            selected = [t.name for t in getattr(inventory, "tables", None) or ()]
        status_of = dict(others)
        for name in sorted(getattr(migration_state, "cdc_other_stack_writers", None) or ()):
            written = {str(t).lower() for t in tables_by_stack.get(name, ())}
            shared = [t for t in selected if t.lower() in written]
            if shared:
                render_writing_banner(
                    ui, migration_state,
                    cdc_writer(
                        session, migration_state, name, shared,
                        streamed=tables_by_stack.get(name, ()),
                        source=(
                            getattr(migration_state, "cdc_other_stack_sources", None) or {}
                        ).get(name),
                        status=status_of.get(name),
                    ),
                    attachable=name in {n for n, _status in in_scope},
                )

    if out_of_scope:
        for name, status, missing in out_of_scope:
            listed = ", ".join(missing[:6]) + (
                f" +{len(missing) - 6} more" if len(missing) > 6 else ""
            )
            noun = "table" if len(missing) == 1 else "tables"
            _render_notice(
                ui,
                tone="warning",
                header=(
                    f"{name} streams a different set of tables — not safe to attach"
                ),
                body=(
                    f"That pipeline does not replicate {len(missing)} {noun} this "
                    f"session loaded ({listed}). Attaching would mark the migration "
                    "complete while those tables received no ongoing changes at all. "
                    "Either deploy CDC for this table set, or (if that pipeline is the "
                    "one you want) change the table selection to match it. "
                    f"{OTHER_STACK_DELETE_ADVICE}"
                ),
            )

    if in_scope:
        listed = ", ".join(f"{name} ({status})" for name, status in in_scope)
        _render_notice(
            ui,
            tone="warning",
            header="Existing CDC infrastructure found",
            body=(
                f"This account already has CDC infrastructure: {listed}. Attach to it "
                "instead of deploying a new one — a second Amazon MSK cluster is "
                "costly. Attaching re-reads its live state; a running pipeline opens "
                "straight to monitoring in the CDC step."
            ),
        )
        # The SAME attach row as the CDC step (gated on the saved column exclusions). The
        # exclusion card is BELOW this banner for a type with a Full Load, and inside the
        # CDC sub-step for CDC only -- say so, not "above".
        _render_cdc_attach_row(
            ui, migration_state, job_manager, refresh, in_scope,
            inventory=inventory, session=session,
            where="in Exclude tables & columns (under the table list)",
        )


def _pg_cdc_handoff_stack(migration_state, source_config, job_manager):
    """Return the CDC stack name for a PostgreSQL Full-Load->CDC gapless handoff, else None.

    When set on :class:`DataMigrationInputs`, the Full Load watermark capture creates a
    logical replication slot + publication on the source at the consistency point (named
    for this stack), so CDC resumes with no gap (see ``_capture_postgres_watermark``).

    Returns the stack name ONLY for a PostgreSQL source on the combined ``Full load + CDC``
    type while CDC is not yet streaming (PostgreSQL is Full-Load-first: the slot bridges to
    a CDC that starts afterward). Returns None for MySQL (which hands off via the recorded
    binlog position, not a slot), a Full-Load-only run, or once CDC is already streaming --
    a slot with no consumer would pin the source WAL. Pure.
    """
    if getattr(source_config, "source_type", None) is not SourceType.POSTGRES:
        return None
    if migration_state.migration_type is not MigrationType.FULL_LOAD_AND_CDC:
        return None
    if cdc_streaming_started(migration_state, job_manager):
        return None
    return getattr(migration_state, "cdc_stack_name", None) or None


def _render_migration_type_selector(
    ui,
    migration_state,
    *,
    status,
    refresh,
    locked: Optional[bool] = None,
    lock_reason: Optional[str] = None,
    source_type: SourceType = SourceType.MYSQL,
    type_refusals: Optional[Mapping[MigrationType, str]] = None,
) -> None:
    """Render the migration type as AWS-console-style radio tiles.

    Each type is a selectable card (radio + icon + title + description), matching
    the Cloudscape "tiles" pattern AWS uses for migration-type choices. The
    selected tile is highlighted (primary border + tint); changing the type
    resets the active sub-step and re-renders. ``locked`` (computed by the caller
    via :func:`migration_type_locked`) disables the whole group so the type
    cannot change once a migration has started; when ``None`` it falls back to
    locking only while this step is ``IN_PROGRESS``.

    ``source_type`` gates the CDC tiles by :func:`source_supports_cdc` (the single
    CDC-by-engine allowlist). MySQL and PostgreSQL both support CDC today, so all
    three tiles are enabled for them; the gate remains as a defensive default so any
    future source engine without CDC renders its CDC tiles disabled (with a note)
    rather than offering a non-functional deploy. Full load only is always
    available. Defaults to MySQL so existing callers keep all three tiles.

    ``type_refusals`` (G137, :func:`full_load_only_switch_refusal`) maps a type the
    migration may not switch to now to its refusal: that tile carries a lock line in the
    error tone and stays clickable, and a click on it changes nothing and shows the refusal
    (an error notify: the switch would leave a table's copy torn). While the selector is
    locked (``locked``) no tile shows it: every tile is muted then, and the lock's reason is
    the one that applies.
    """
    running = locked if locked is not None else (status is StepStatus.IN_PROGRESS)
    selected = migration_state.migration_type
    cdc_available = source_supports_cdc(source_type)
    refusals = dict(type_refusals or {})

    def _gated(mt: MigrationType) -> bool:
        # A CDC-bearing type on a source whose CDC is not yet supported: disabled.
        return not cdc_available and mt in _CDC_MIGRATION_TYPES

    def _select(new_type: MigrationType) -> None:
        if running:
            return
        if _gated(new_type):
            # CDC is not available for this source engine yet; ignore the click so
            # the type cannot become a non-functional CDC selection.
            return
        if new_type is not selected and refusals.get(new_type):
            ui.notify(  # type: ignore[attr-defined]
                f"{refusals[new_type]} The migration type was not changed.",
                type="negative",
                multi_line=True,
            )
            return
        # Re-selecting the SAME tile still has to record the choice: the type has a
        # default (Full load only), so clicking that tile is how a user confirms it --
        # and the journey header keeps its migration-type banner hidden until an
        # explicit choice exists. Bailing out on "no change" left that user with no
        # banner at all. The substep reset / re-render stay scoped to a real change,
        # so confirming the current type does not disturb the screen.
        changed = new_type is not selected
        migration_state.set_migration_type(new_type)
        if changed:
            migration_state.set_active_substep(None)  # default for the new type
            # Record the migration-type choice in the audit trail: it is the decision
            # that shapes the whole journey (Full Load only / CDC only / both), and it
            # is chosen HERE, not at assessment time (where the default is not yet a
            # real choice). Logged only on an actual change, so re-confirming the
            # current tile on a refresh never spams the log.
            log_activity(
                # The category has to follow the CHOICE: fixed at FULL_LOAD, picking
                # "CDC only" was filed under [full_load], so filtering the log by area
                # hid the decision that defines a CDC migration. A combined run touches
                # both, and the load is what it starts with, so it stays FULL_LOAD.
                ActivityCategory.CDC
                if new_type is MigrationType.CDC_ONLY
                else ActivityCategory.FULL_LOAD,
                "migration type selected",
                status=ActivityStatus.INFO,
                detail=f"migration type set to {new_type.value}",
            )
        refresh()

    # Scroll anchor: the post-Full-Load "want CDC next?" notice sits far below this
    # selector and tells the user to change the type "above". Its jump-link targets this
    # class (see MIGRATION_TYPE_ANCHOR) so they do not have to hunt for the control.
    ui.label("Migration type").classes(  # type: ignore[attr-defined]
        f"text-sm font-semibold {MIGRATION_TYPE_ANCHOR}"
    )
    # Explain WHY the choice is locked (a dead, silently-disabled control looked
    # like a bug). Prefer the reason the CALLER computed alongside ``locked``: it is
    # the same evaluation that produced the lock, so the message and the disabled
    # state cannot drift. Recomputing here without the caller's job_manager would
    # miss an in-flight connector start and leave the tiles locked with no
    # explanation. The local fallback keeps older callers working.
    if lock_reason is None:
        lock_reason = migration_type_lock_reason(migration_state, status=status)
    if running and lock_reason:
        ui.label(lock_reason).classes(  # type: ignore[attr-defined]
            "text-xs text-amber-700 mb-1"
        )
    with ui.row().classes("w-full gap-3 items-stretch no-wrap"):  # type: ignore[attr-defined]
        for mt in MigrationType:
            meta = _MIGRATION_TYPE_META[mt]
            is_selected = mt is selected
            gated = _gated(mt)
            # G137: a type this migration may not switch to now (tables read in parts). Its
            # tile stays clickable -- the click is what shows the route -- and is marked by
            # its lock line instead. Not while the whole selector is locked: every tile is
            # muted and ignores a click then, and the selector's own lock reason applies.
            refused = None if is_selected or running else refusals.get(mt)
            # Non-interactive while a job runs (whole group locked) OR when this is a
            # CDC tile the source engine cannot yet use (PostgreSQL CDC not shipped).
            disabled = running or gated
            # Cloudscape-tile look: bordered card, primary border + tint when
            # selected, muted + non-interactive while a job runs.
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
            # _select refuses gated/running clicks, so attaching it unconditionally is
            # safe and keeps the disabled tile inert rather than silently missing.
            tile.on("click", lambda _e=None, _mt=mt: _select(_mt))
            with tile:
                with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon(  # type: ignore[attr-defined]
                        "radio_button_checked"
                        if is_selected
                        else "radio_button_unchecked",
                        color="primary" if is_selected else "grey-6",
                    ).classes("text-lg")
                    ui.icon(  # type: ignore[attr-defined]
                        meta.icon,
                        color="primary" if is_selected else "grey-7",
                    ).classes("text-lg")
                    ui.label(meta.label).classes(  # type: ignore[attr-defined]
                        "text-sm font-semibold"
                    )
                ui.label(  # type: ignore[attr-defined]
                    migration_type_blurb(mt, source_type)
                ).classes("text-xs text-gray-600")
                # The "choose this when…" cue. Source-aware for the same reason the blurb
                # is: on PostgreSQL the CDC-only cue recommended this tile for an
                # "already-loaded target", the one case it cannot attach to without a slot
                # -- it re-snapshots instead.
                when_cue = migration_type_when(mt, source_type)
                if when_cue:
                    ui.label(when_cue).classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-700 font-medium mt-1"
                    )
                if gated:
                    # This CDC tile is disabled because CDC is not available for the
                    # selected source engine. Say so where the user clicks (a silently
                    # dead tile reads as a bug), and steer them to Full load only. The
                    # MySQL binlog/MSK requirements note would be misleading here, so it
                    # is replaced by this one. (MySQL and PostgreSQL both support CDC, so
                    # this only shows for a future engine that does not.)
                    with ui.row().classes("items-start gap-1 no-wrap mt-1"):  # type: ignore[attr-defined]
                        ui.icon("schedule").classes(  # type: ignore[attr-defined]
                            "text-amber-600 text-xs mt-0.5"
                        )
                        ui.label(  # type: ignore[attr-defined]
                            "CDC is not available for this source engine — use Full load only."
                        ).classes("text-xs text-amber-700")
                elif meta.requirements:
                    # Purely informational: what the mode needs (verified later by
                    # the Prerequisites step). Kept a calm neutral gray -- NOT a
                    # warning/error color -- so it reads as a heads-up at decision
                    # time, not an alarm before anything has run. The icon still
                    # distinguishes "needs infra" (info) from "no extra infra"
                    # (check_circle), but both use the same quiet tone. The CDC
                    # requirement is source-aware (MySQL binlog vs. PostgreSQL logical
                    # replication), so a PG source never sees MySQL-only wording.
                    requirements = migration_type_requirements(mt, source_type)
                    needs_infra = "MSK" in requirements
                    with ui.row().classes("items-start gap-1 no-wrap mt-1"):  # type: ignore[attr-defined]
                        ui.icon(  # type: ignore[attr-defined]
                            "info" if needs_infra else "check_circle",
                        ).classes("text-gray-500 text-xs mt-0.5")
                        ui.label(requirements).classes("text-xs text-gray-500")
                # The consequence of this tile that its own copy cannot show, stated where
                # the choice is made. Amber (a real, non-blocking cost) rather than the
                # gray requirements tone: "Full load only" on PostgreSQL is the one option
                # that forfeits a gapless CDC handoff permanently, and an operator reading
                # only this tile -- the cheap, no-infrastructure one -- had no way to know.
                # Empty for every other tile/engine, so nothing else gains a line.
                tradeoff = migration_type_tradeoff(mt, source_type)
                if tradeoff and not gated:
                    with ui.row().classes("items-start gap-1 no-wrap mt-1"):  # type: ignore[attr-defined]
                        ui.icon("history_toggle_off").classes(  # type: ignore[attr-defined]
                            "text-amber-600 text-xs mt-0.5"
                        )
                        ui.label(tradeoff).classes("text-xs text-amber-700")  # type: ignore[attr-defined]
                if refused and not gated:
                    # G137: the switch is refused, so the line carries the click's tone (error,
                    # as its notify); the click shows the refusal and the route.
                    with ui.row().classes("items-start gap-1 no-wrap mt-1"):  # type: ignore[attr-defined]
                        ui.icon("lock").classes(  # type: ignore[attr-defined]
                            f"{NOTICE_STYLE['error'][2]} text-xs mt-0.5"
                        )
                        inline_hint(
                            ui,
                            "Not available now: tables the Full Load read in parts need "
                            "CDC (click for the route).",
                            tone="error",
                        ).tooltip(refused)
    if running:
        ui.label(  # type: ignore[attr-defined]
            "Migration type is locked once the migration has started."
        ).classes("text-xs text-gray-500")


def _log_cdc_connector_transitions(migration_state, job_manager) -> None:
    """Log connector RUNNING/FAILED state transitions to the activity log.

    Discrete + de-duplicated: only a CHANGE from the last-seen state is logged
    (RUNNING -> SUCCESS event, FAILED -> FAILURE event), so the rotated log gets a
    milestone per transition, never a per-poll stream. Other intermediate states
    (PROVISIONING, etc.) are tracked but not logged. Advisory: never raises.
    """
    try:
        view = _cdc_status_view(migration_state, job_manager)
        states = dict(getattr(view, "connector_states", None) or {})
    except Exception:  # noqa: BLE001 - advisory; never break discovery
        return
    if not states:
        return
    last = getattr(migration_state, "_last_logged_connector_states", None)
    if last is None:
        # FIRST observation of this session: SEED, do not log. "No last-seen state" was
        # being treated as "changed", so the very first poll of a session wrote
        # "connector X running" -- a positive factual claim, at that timestamp, about a
        # connector nobody had seen change. Observed live: a fresh page render logged two
        # connectors RUNNING for a cdc-stack that had been DELETE_COMPLETE for twelve
        # hours, and the activity log is an AUDIT TRAIL, so an investigation starts from
        # that false line. The docstring's promise -- only a CHANGE is logged -- is now
        # actually kept; a genuine transition after this seed still logs.
        migration_state._last_logged_connector_states = {
            n: str(st).upper() for n, st in states.items()
        }
        return
    for name, state in states.items():
        norm = str(state).upper()
        if last.get(name) == norm:
            continue
        if norm in ("RUNNING", "FAILED"):
            # A bare "connector X failed" is useless for troubleshooting -- it says a
            # failure happened but nothing about WHY, and the reason lives only in
            # CloudWatch/the in-memory error summary (gone after a restart). Attach the
            # per-connector task trace / DLQ context when the poll captured it, so the
            # durable log carries the cause and where to look next.
            detail = None
            if norm == "FAILED":
                detail = _connector_failure_detail(migration_state, view, name)
            _log_cdc_event(
                f"connector {name} {norm.lower()}",
                status=(
                    ActivityStatus.SUCCESS
                    if norm == "RUNNING"
                    else ActivityStatus.FAILURE
                ),
                detail=detail,
            )
    migration_state._last_logged_connector_states = {
        n: str(s).upper() for n, s in states.items()
    }


def _connector_failure_detail(migration_state, view, name: str) -> str:
    """Build the troubleshooting detail for a FAILED connector activity entry.

    Gathers whatever the last poll captured -- the connector's task error trace, the DLQ
    depth, and the latest per-table data errors -- into one durable line. Best-effort by
    design: every source is optional (a poll may not have reached CloudWatch yet), so a
    missing piece degrades the message instead of dropping the entry. Credential-free
    (Property 7): reasons and counts only, never row values.
    """
    parts: list[str] = []
    # Peer connector states: a sink failure while the source still runs (or vice versa)
    # localizes the fault to one side of the pipeline, which is the first thing you want
    # to know when reading this entry weeks later.
    peers = {
        peer: str(state).upper()
        for peer, state in (getattr(view, "connector_states", None) or {}).items()
        if peer != name
    }
    if peers:
        parts.append(
            "other connectors: "
            + ", ".join(f"{p}={s}" for p, s in sorted(peers.items()))
        )
    depth = getattr(view, "dlq_depth", None)
    if depth:
        parts.append(
            f"{depth} record(s) in the DLQ (rejected permanently, e.g. a value over "
            "DSQL's ~1 MiB per-value limit)"
        )
    summary = getattr(view, "error_summary", None)
    by_table = dict(getattr(summary, "errors_by_table", None) or {})
    if by_table:
        listed = ", ".join(
            f"{table}={count}" for table, count in sorted(by_table.items())[:5]
        )
        parts.append(f"data errors by table: {listed}")
    # NAME the log group instead of promising a link that does not exist: nothing in the
    # UI ever rendered one (grep for msk-connect/ finds only the deployer's own read), so
    # "linked on the CDC step" sent the operator looking for something that was not there.
    # The name is deterministic -- cdc-stack.yaml creates /msk-connect/<stack>-cdc.
    _stack = getattr(migration_state, "cdc_stack_name", "") or CDC_DEFAULT_STACK_NAME
    parts.append(
        f"see CloudWatch log group /msk-connect/{_stack}-cdc for the task stack trace"
    )
    return "; ".join(parts)


# -- Infrastructure input form (BYO-VPC) ------------------------------------


# AWS Console (Cloudscape) "Alert" notice: the renderer lives in the shared design
# module (single source of truth so every page reads the same). This module-level
# alias preserves the existing in-file call sites and the name ``_cdc_ui`` imports back.
_render_notice = render_notice


__all__ = [
    "DataMigrationInputs",
    "DataMigrator",
    "MigratorFactory",
    "run_full_load",
    "job_status_to_step_status",
    "reconcile_full_load_step",
    "MigrationProgress",
    "summarize_progress",
    "build_full_load_status_view",
    "build_full_load_table_rows",
    "FullLoadTableRow",
    "failed_table_names",
    "quarantined_rows_by_table",
    "recreated_unfinished",
    "split_read_tables",
    "unsettled_table_names",
    "index_pending_tables",
    "RestoredExclusionFacts",
    "classify_restored_exclusions",
    "legacy_lob_exclusions",
    "overlay_lob_exclusions",
    "full_load_completeness",
    "FullLoadCompleteness",
    "build_migration_table_status",
    "MigrationTableStatus",
    "summarize_table_states",
    "run_full_load_retry",
    "prerequisite_block_reason",
    "prereq_connection_block",
    "resnapshot_resolvable_failures",
    "group_prereq_results",
    "PrereqCategory",
    "PrereqCategoryGroup",
    "format_error_summary",
    "full_load_run_guard_reason",
    "prereq_exclusion_change_hint",
    "OverlayDialogView",
    "make_overlay_dialog_providers",
    "overlay_in_play",
    "data_migration_exclusion_block",
    "pre_load_table_list_warning",
    "pre_load_topic_name_warning",
    "pre_load_network_type_warning",
    "pre_load_edited_type_warning",
    "pre_load_inet_text_key_warning",
    "exclusion_card_locked",
    "table_set_lock_reason",
    "make_exclusion_inputs_resolver",
    "reset_stale_manual_start_point",
    "resolve_migration_selection",
    "full_load_progress_caption",
    "generated_table_names",
    "target_existing_table_names",
    "migratable_table_names",
    "resolve_active_substep",
    "MigrationType",
    "source_supports_cdc",
    "prereq_mode_for_type",
    "migration_type_requirements",
    "migration_type_when",
    "migration_type_tradeoff",
    "substeps_for_type",
    "resolve_active_substep_for_type",
    "prerequisites_section_expanded",
    "full_load_error_migration_context",
    "prereq_phase_tag",
    "PrereqPhaseVerdict",
    "prereq_phase_verdicts",
    "format_selected_workloads",
    "effective_migration_selection",
    "build_migration_table_tree",
    "WatermarkDisplay",
    "format_binlog_coordinate",
    "format_watermark",
    "LobExclusionCandidate",
    "lob_exclusion_candidates",
    "scope_lob_candidates",
    "format_column_exclude_list",
    "DlqHealth",
    "assess_dlq_health",
    "ConnectorHealthRow",
    "connector_health_rows",
    "classify_cdc_card_phase",
    "cdc_unstable_message",
    "CdcActivitySummary",
    "cdc_activity_summary",
    "CdcHandlingFact",
    "cdc_cascade_gap_tables",
    "cdc_rule_tables",
    "cdc_handling_facts",
    "cdc_prerequisite_block_header",
    "cdc_prerequisite_block_reason",
    "ImporterFactory",
    "BatchedTableMigrator",
    "default_migrator_factory",
    "DataMigrationState",
    "DataMigrationStore",
    "build_data_migration_screen",
]


# ---------------------------------------------------------------------------
# CDC data-plane UI (moved to ``_cdc_ui`` for file size; see that module's docstring).
# ``_cdc_ui`` imports nothing back from this package at its top level (dmshared-05: the
# activity-log anchor comes from the leaf ``_cdc_log``, the logger and the notice renderer
# it binds itself), so this import no longer depends on sitting below any definition --
# it stays at the bottom only because the modules imported with it render the screen code
# above. Re-exported for that screen code and the ``dm.<name>`` readers only: rebinding
# ``dm.<name>`` does not change what ``_cdc_ui`` calls, so tests patch ``_cdc_ui`` itself.
# ---------------------------------------------------------------------------
from dsql_migrator.ui.data_migration._cdc_ui import (  # noqa: E402
    # CDC-domain constants re-exported from ``core.cdc`` via ``_cdc_ui`` so the
    # package's import surface is unchanged (e.g. ``from ...data_migration import
    # CDC_DEFAULT_STACK_NAME`` still resolves after the CDC UI move).
    CDC_DEFAULT_STACK_NAME,
    _cdc_infra_prefill,
    derive_cdc_vpc_from_source,
    _cdc_tables_for_config,
    _cdc_watermark,
    _diagnose_for_dialog,
    _open_cdc_infra_dialog,
    _render_cdc_infra_form,
    cdc_infra_can_deploy_now,
    full_load_running,
    open_cdc_infra_deploy,
    _render_cdc_infra_prep_section,
    _render_cdc_attach_row,
    cdc_infra_prep_state,
    cdc_plugin_tier,
    _render_cdc_least_privilege_note,
    _topic_name_context,
    _judged_sink_plugin,
    _network_type_context,
    _network_uncaptured,
    START_TOOLTIP_NARROWING,
    WILL_STREAM_NONE,
    WILL_STREAM_NONE_LOCKED_LIST,
    DEPLOY_EMPTY_CAPTURE,
    will_stream_none,
    _render_cdc_step,
    _render_deploy_log,
    _resolve_cdc_source_secret,
    _start_cdc_infra_deploy,
    cdc_deploy_card_superseded,
    cdc_deploy_connection_blocker,
    cdc_unstable_message,
    render_stacks_to_undo,
)
# cdcui-10: the CDC phase predicates, the dead-letter-queue panel and the column-exclusion /
# table-set locks come from the modules that define them, not relayed through _cdc_ui.
from dsql_migrator.ui.data_migration._cdc_state import (  # noqa: E402
    CdcShown,
    _cdc_is_streaming,
    cdc_delete_in_flight,
    cdc_evidence_unverified,
    cdc_live_running_names,
    cdc_pipeline_live,
    cdc_infra_deploy_in_flight,
    cdc_shown_state,
    cdc_streaming_started,
    classify_cdc_card_phase,
)
from dsql_migrator.ui.data_migration._cdc_auto_start import follow_job  # noqa: E402
from dsql_migrator.ui.data_migration._step_view import (  # noqa: E402
    data_migration_step_view,
    rows_dropped_by_a_complete_load,
)
from dsql_migrator.ui.data_migration._cdc_monitoring import _render_cdc_dlq_panel  # noqa: E402
from dsql_migrator.ui.data_migration._table_set_lock import (  # noqa: E402
    exclusion_lock_state,
    fk_apply_running,
    table_set_editable_after_load,
    table_set_wait_reason,
    TABLE_SET_WAIT_LOAD,
    TABLE_SET_WAIT_FK,
    TABLE_SET_WAIT_RESTORE,
    TABLE_SET_WAIT_INFRA,
    TABLE_SET_WAIT_CDC_CHECK,
    TABLE_SET_WAIT_CDC_UNREAD,
    table_set_failed_create_wait,
    table_set_delete_wait,
    TableSetAddLock,
    table_set_add_lock,
    cdc_uncovered_selection,
    fl_cdc_pending_additions,
    cdc_addition_block_reason,
    LOCK_TIP_RULE,
    LOCK_TIP_SPLIT,
    TREE_HINT_FL_CDC,
    TREE_HINT_SPLIT,
    CDC_ONLY_NARROWING_SENTENCE,
    R4_FL_CDC_NARROWING,
    R1_FL_CDC_SENTENCE,
    CONTINUE_HINT_FL_CDC,
    capture_error_with_remedy,
    cdc_stack_being_deleted,
    cdc_delete_eta,
    # G16's CDC-evidence reads, shared with the type-switch lock and CDC only's lock text
    # (cdc_stop_in_flight: the type lock's Stop wait, G27).
    _cdc_started_for_migration,
    _fl_cdc_narrowing_open,
    cdc_stop_in_flight,
)



# The Full Load render cluster was extracted to _full_load_ui.py for maintainability
# (mirrors the _cdc_ui.py split above). Re-exported here for the screen code above
# (content()'s calls resolve as module globals) and the dm.<name> readers.
from dsql_migrator.ui.data_migration._full_load_ui import (  # noqa: E402,F401
    FULL_LOAD_RECORD_LOST,
    cdc_load_hold,
    full_load_step_for_scope,
    submit_scope_identity_sync,
    _view_tables,
    _QUARANTINE_PK_CHIP_LIMIT,
    _abbrev_count,
    _format_attempts_cell,
    _format_rows_on_target_cell,
    _group_quarantine_entries,
    _incomplete_is_quarantine_only,
    _parse_quarantined_pk,
    _quarantine_detail_row,
    _quarantined_cell_tooltip,
    _quarantined_reason,
    _quarantined_row_count,
    _render_accept_quarantine_action,
    view_gap_accepted,
    _render_completeness_banner,
    _render_error_log,
    _render_full_load_progress,
    _render_full_load_step,
    _render_table_state_summary,
    _render_watermark,
    _rows_breakdown_tooltip,
    _rows_target_source_cell,
    format_selected_workloads,
    undo_refused_load,
)


# The table picker (with the table-name helpers it is built from) and the prerequisites panel
# were extracted to _selection_ui.py and _prereq_ui.py (dmshared-06), as the Full Load render
# cluster was above. Re-exported here, every name, private ones included, for the code above
# (the screen builder and the selection resolvers read six of them as module globals) and the
# dm.<name> readers. Neither module imports this package or _cdc_ui. A patch on dm.<name>
# reaches this module's calls only: the two modules' own calls read their own names, so a
# test patches them there.
from dsql_migrator.ui.data_migration._selection_ui import (  # noqa: E402,F401
    _split_migration_schema,
    generated_table_names,
    target_existing_table_names,
    migratable_table_names,
    default_migration_selection,
    effective_migration_selection,
    build_migration_table_tree,
    _header_table_slot_with_locks,
    _render_table_selection,
)
from dsql_migrator.ui.data_migration._prereq_ui import (  # noqa: E402,F401
    _CDC_ONLY_CHECK_IDS,
    prereq_phase_tag,
    PrereqPhaseVerdict,
    prereq_phase_verdicts,
    _render_prerequisites_panel,
    _render_gapless_choice,
    _PREREQ_RESULT_STATES,
    _to_fix_first,
    _render_prereq_results,
    _render_prereq_phase_verdicts,
    _render_prereq_category,
    _render_prereq_table,
)
