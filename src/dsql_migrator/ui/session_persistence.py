# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Capture/restore a UI session's workbench state for reconnect/resume.

These pure helpers translate between the in-memory per-session state objects
(:class:`~dsql_migrator.ui.session.SessionConnectionState`,
:class:`~dsql_migrator.ui.evaluation.EvaluationState`,
:class:`~dsql_migrator.ui.schema_conversion.SchemaConversionState`,
:class:`~dsql_migrator.ui.data_migration.DataMigrationState`) and the durable,
non-secret :class:`~dsql_migrator.core.session_state_store.SessionSnapshot`.

They are NiceGUI-agnostic so the capture/apply/dirty-check logic is unit
testable. The :func:`session_signature` lets the persistence hook skip writes
when only background job *progress* changed (that is persisted separately by the
:class:`~dsql_migrator.core.job_store.JobStore`), so a large inventory is never
re-serialized on every UI poll (large-scale: avoid O(rows) repeated work).
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from dsql_migrator.core.models import SourceType, StepStatus
from dsql_migrator.core.session_state_store import SessionSnapshot
from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status


# Upper bound on the AI transcript persisted in a snapshot. The conversation is
# durable so it survives an app restart, but it must not grow the snapshot without
# limit; keep the most recent messages (the tail is what the operator is reading).
_MAX_PERSISTED_AI_MESSAGES = 500


def _capture_ai_conversation(session: object) -> object:
    """Return a bounded, deep copy of the session's AI transcript to persist (or None).

    Deep-copied so a later in-memory mutation never rewrites an already-captured
    snapshot; trimmed to the most recent ``_MAX_PERSISTED_AI_MESSAGES`` so the snapshot
    stays bounded. Credential-free / row-data-free by construction (Property 7)."""
    conv = getattr(session, "ai_conversation", None)
    if conv is None:
        return None
    copy = conv.model_copy(deep=True)
    if len(copy.messages) > _MAX_PERSISTED_AI_MESSAGES:
        copy.messages = copy.messages[-_MAX_PERSISTED_AI_MESSAGES:]
    return copy


def _flatten_lob_exclusions(exclusions: dict) -> list[str]:
    """Flatten ``{table: {col, ...}}`` to sorted ``"table:column"`` strings."""
    flat = [
        f"{table}:{column}"
        for table, columns in exclusions.items()
        for column in columns
    ]
    return sorted(flat)


def _mode_value(mode: object) -> Optional[str]:
    """Return a ``MigrationMode``'s string value (or ``None``), enum-or-str safe."""
    if mode is None:
        return None
    return str(getattr(mode, "value", mode))


def _restored_source_type(raw: Optional[str]) -> SourceType:
    """The engine a snapshot's persisted ``source_type`` string names (MySQL by default).

    ONE rule for every restore path: an absent value (a snapshot older than the field) or
    an unknown one restores as MySQL, the historical default. The restored connection
    and the restored report's address both take their default port from the engine this
    returns (``dialect_for(...).default_port``), so the two cannot disagree again -- they
    did: the connection used ``or 3306`` for every engine, so a PostgreSQL session saved
    without a port came back on 3306 while the report's header said 5432.
    """
    try:
        return SourceType(raw) if raw else SourceType.MYSQL
    except ValueError:
        return SourceType.MYSQL


def _restore_prereq_gated_mode(migration_state: object, raw: Optional[str]) -> None:
    """Restore the prerequisite mode that gated the last started Full Load.

    An unknown/absent value restores as ``None``, which keeps the run-guard's
    lenient "a run exists, so don't re-block an absent report" behavior for older
    snapshots -- a reconnect is never hard-blocked by this field.
    """
    setter = getattr(migration_state, "set_prereq_gated_mode", None)
    if setter is None:
        return
    if not raw:
        setter(None)
        return
    from dsql_migrator.core.models import MigrationMode

    try:
        setter(MigrationMode(raw))
    except ValueError:
        setter(None)


def _restore_lob_exclusions(migration_state: object, flat: list) -> None:
    """Restore ``"table:column"`` strings onto the state's LOB exclusions.

    Through the RAW store (no operator semantics): a restore must not mark the overlay
    ledger in use, and the entries' semantics are settled from the stamp afterwards.
    """
    restore = getattr(migration_state, "restore_lob_exclusion", None)
    for entry in flat or []:
        table, sep, column = entry.partition(":")
        if sep and table and column:
            if callable(restore):
                restore(table, column)
            else:
                migration_state.set_lob_exclusion(table, column, True)  # type: ignore[attr-defined]


def _restore_exclusion_semantics(
    snapshot: SessionSnapshot, migration_state: object, job_manager: object
) -> None:
    """Settle what the restored exclusions mean (after they were restored).

    Stamped (1): the legacy list verbatim, no classification. Unstamped with entries (a
    pre-overlay session): pending until classified by evidence of writes, judged against
    the job store now when one is given. Any other stamp (a future build): every entry
    omit-only, the conservative reading.
    """
    from dsql_migrator.core.column_exclusion import EXCLUSION_SEMANTICS_VERSION
    from dsql_migrator.ui.data_migration._models import (
        RestoredExclusionFacts,
        classify_restored_exclusions,
    )

    if not hasattr(migration_state, "restore_overlay_ledger_in_use"):
        return
    migration_state.restore_overlay_ledger_in_use(snapshot.overlay_ledger_in_use)  # type: ignore[attr-defined]
    if snapshot.exclusion_semantics == EXCLUSION_SEMANTICS_VERSION:
        migration_state.restore_legacy_exclusions(snapshot.legacy_column_exclusions)  # type: ignore[attr-defined]
        return
    if not snapshot.cdc_lob_exclusions:
        return
    if snapshot.exclusion_semantics is not None:
        migration_state.restore_legacy_exclusions(snapshot.cdc_lob_exclusions)  # type: ignore[attr-defined]
        return
    # A snapshot saved while a classification was pending names exactly its candidates;
    # an entry ticked since is an overlay entry. A genuine pre-overlay snapshot has none:
    # every entry is a candidate.
    candidates = (
        snapshot.pending_legacy_candidates
        if snapshot.pending_legacy_candidates is not None
        else snapshot.cdc_lob_exclusions
    )
    stored = set(snapshot.cdc_lob_exclusions)
    entries = frozenset(
        (table, column)
        for table, sep, column in (e.partition(":") for e in candidates if e in stored)
        if sep and table and column
    )
    if not entries:
        return
    stack_possible = (
        snapshot.migration_type in ("cdc_only", "full_load_and_cdc")
        or bool(snapshot.cdc_deploy_job_id)
        or bool(snapshot.cdc_action_kind)
    )
    migration_state.set_restored_exclusion_facts(  # type: ignore[attr-defined]
        RestoredExclusionFacts(
            entries=entries,
            job_id=snapshot.migration_job_id,
            # The RAW list, even for a finished Stop / Delete: connectors existed.
            connector_names=tuple(snapshot.cdc_connector_names or ()),
            cdc_started=snapshot.cdc_ops_window_start is not None,
            stack_possible=stack_possible,
        )
    )
    if job_manager is not None:
        classify_restored_exclusions(migration_state, job_manager)


def _exclusion_semantics_version() -> int:
    from dsql_migrator.core.column_exclusion import EXCLUSION_SEMANTICS_VERSION

    return EXCLUSION_SEMANTICS_VERSION


def _pending_legacy_candidates(migration_state: object) -> "Optional[list[str]]":
    """The restored pre-overlay entries still awaiting classification, flattened; None
    when nothing is pending."""
    pending = getattr(migration_state, "exclusion_classification_pending", lambda: False)()
    if not pending:
        return None
    facts = migration_state.restored_exclusion_facts()  # type: ignore[attr-defined]
    stored = migration_state.lob_exclusions()  # type: ignore[attr-defined]
    return sorted(
        f"{table}:{column}"
        for table, column in (getattr(facts, "entries", ()) or ())
        if column in stored.get(table, set())
    )


def _exclusion_semantics_sig(migration_state: object) -> tuple:
    """Cheap dirty-check part: finalizing a classification, a legacy-set change, the
    in-use flag flipping, a rules Save or a new pending line must be saved."""
    pending = getattr(migration_state, "exclusion_classification_pending", lambda: False)()
    legacy = getattr(migration_state, "final_legacy_exclusions", dict)()
    return (
        bool(pending),
        tuple(_flatten_lob_exclusions(legacy)),
        bool(getattr(migration_state, "overlay_ledger_in_use", False)),
        tuple(_pending_legacy_candidates(migration_state) or ()),
        getattr(migration_state, "exclusion_rules_text", lambda: None)(),
        tuple(sorted(getattr(migration_state, "rule_excluded_tables", frozenset)())),
        tuple(getattr(migration_state, "pending_rules", list)()),
        tuple(sorted(getattr(migration_state, "rule_reticked_tables", frozenset)())),
    )


def capture_session_snapshot(
    session_id: str,
    session: object,
    eval_state: object,
    conv_state: object,
    migration_state: object,
    validation_state: object = None,
) -> SessionSnapshot:
    """Build a non-secret :class:`SessionSnapshot` from the live session state."""
    entered_gtid, entered_file, entered_pos = migration_state.cdc_start_entered()  # type: ignore[attr-defined]
    snapshot = SessionSnapshot(
        session_id=session_id,
        workflow=session.workflow.model_copy(deep=True),  # type: ignore[attr-defined]
        generated_node_ids=(
            list(conv_state.generated_node_ids)  # type: ignore[attr-defined]
            if conv_state.generated_node_ids is not None  # type: ignore[attr-defined]
            else None
        ),
        # [] is a selection the user emptied; None, that they never chose one: the screen
        # selects everything for None only.
        ticked_node_ids=(
            list(conv_state.ticked_node_ids)  # type: ignore[attr-defined]
            if conv_state.ticked_node_ids  # type: ignore[attr-defined]
            or getattr(conv_state, "selection_touched", False)
            else None
        ),
        edited_target_ddls=dict(conv_state.edited_target_ddls),  # type: ignore[attr-defined]
        preserve_foreign_keys=bool(
            getattr(conv_state, "preserve_foreign_keys", True)  # type: ignore[attr-defined]
        ),
        migration_job_id=migration_state.job_id,  # type: ignore[attr-defined]
        migration_selection=migration_state.selection.model_copy(deep=True),  # type: ignore[attr-defined]
        migration_selection_touched=migration_state.selection_touched,  # type: ignore[attr-defined]
        migration_selection_cdc_stack=getattr(migration_state, "selection_cdc_stack", None),
        migration_active_substep=migration_state.active_substep,  # type: ignore[attr-defined]
        migration_prereq_gated_mode=_mode_value(
            getattr(migration_state, "prereq_gated_mode", None)
        ),
        migration_type=migration_state.migration_type.value,  # type: ignore[attr-defined]
        migration_type_chosen=bool(
            getattr(session, "migration_type_chosen", lambda: False)()
        ),
        cdc_start_mode=migration_state.cdc_start_mode(),  # type: ignore[attr-defined]
        cdc_start_gtid=entered_gtid,
        cdc_start_binlog_file=entered_file,
        cdc_start_binlog_pos=entered_pos,
        cdc_start_fingerprints=dict(
            getattr(migration_state, "cdc_start_fingerprints", dict)()
        ),
        # This build's card keeps a GTID set only with the position it belongs to.
        cdc_start_gtid_bound=bool(entered_gtid),
        cdc_history_missing=bool(getattr(migration_state, "cdc_history_missing", False)),
        cdc_lob_exclusions=_flatten_lob_exclusions(
            migration_state.lob_exclusions()  # type: ignore[attr-defined]
        ),
        exclusion_semantics=(
            None
            if getattr(migration_state, "exclusion_classification_pending", lambda: False)()
            else _exclusion_semantics_version()
        ),
        legacy_column_exclusions=_flatten_lob_exclusions(
            getattr(migration_state, "final_legacy_exclusions", dict)()
        ),
        overlay_ledger_in_use=bool(getattr(migration_state, "overlay_ledger_in_use", False)),
        pending_legacy_candidates=_pending_legacy_candidates(migration_state),
        exclusion_rules_text=getattr(migration_state, "exclusion_rules_text", lambda: None)(),
        rule_excluded_tables=sorted(
            getattr(migration_state, "rule_excluded_tables", frozenset)()
        ),
        exclusion_pending_rules=list(getattr(migration_state, "pending_rules", list)()),
        rule_reticked_tables=sorted(
            getattr(migration_state, "rule_reticked_tables", frozenset)()
        ),
        cdc_connector_names=list(
            getattr(migration_state, "cdc_connector_names", []) or []
        ),
        cdc_deploy_job_id=getattr(migration_state, "cdc_deploy_job_id", None),
        cdc_action_kind=getattr(migration_state, "cdc_action_kind", None),
        cdc_ops_window_start=getattr(migration_state, "cdc_ops_window_start", None),
        cdc_last_start_at=getattr(migration_state, "cdc_last_start_at", None),
        cdc_stack_name=getattr(migration_state, "cdc_stack_name", None),
        cdc_infra_inputs=dict(migration_state.cdc_infra_inputs()),  # type: ignore[attr-defined]
        cdc_cleanup_records={
            stack: dict(record)
            for stack, record in dict(
                getattr(migration_state, "cdc_cleanup_records", None) or {}
            ).items()
        },
        source_secret_id=getattr(session, "source_secret_id", None),
        full_load_quarantine_accepted=bool(
            getattr(migration_state, "accept_quarantined_rows", False)
        ),
        full_load_accepted_quarantine_rows=getattr(
            migration_state, "accepted_quarantine_rows", None
        ),
        full_load_accepted_quarantine_tables=sorted(
            getattr(migration_state, "accepted_quarantine_tables", None) or ()
        )
        or None,
        # Aurora DSQL's validation of each foreign key in place (G142): the job ids it is
        # read back by, and what the watch last saw (see SessionSnapshot).
        foreign_key_validation=_fk_validation_records(migration_state),
        foreign_key_absent_children=_fk_absent_children(migration_state),
        cdc_dlq_cursor_ms={
            str(group): int(value)
            for group, value in (
                getattr(migration_state, "cdc_dlq_cursor_ms", None) or {}
            ).items()
            if value is not None
        },
        # The cut-over gate's dead-letter memory (see SessionSnapshot.cdc_dlq_ledger).
        cdc_dlq_ledger=dict(getattr(migration_state, "cdc_dlq_ledger", None) or {}),
        cdc_dlq_read_from_ms={
            str(group): int(value)
            for group, value in (
                getattr(migration_state, "cdc_dlq_read_from_ms", None) or {}
            ).items()
            if value is not None
        },
        # The runtime REPLICA IDENTITY re-check's findings and the deployed re-key map it
        # scopes to (see SessionSnapshot.cdc_replica_identity_findings).
        cdc_replica_identity_findings=dict(
            getattr(migration_state, "cdc_replica_identity_findings", None) or {}
        ),
        cdc_deployed_message_key_columns=_deployed_keys(migration_state),
        # The runtime source-schema re-check's findings, its baseline digests and the
        # columns Fix target schema added (see SessionSnapshot.cdc_catalog_drift_findings).
        cdc_catalog_drift_findings=dict(
            getattr(migration_state, "cdc_catalog_drift_findings", None) or {}
        ),
        cdc_catalog_drift_digests={
            str(t): str(d)
            for t, d in (getattr(migration_state, "cdc_catalog_drift_digests", None) or {}).items()
        },
        cdc_target_added_columns=_target_added(migration_state),
        ai_assist_enabled=bool(getattr(session.ai_assist, "enabled", False)),  # type: ignore[attr-defined]
        ai_assist_model_id=getattr(session.ai_assist, "model_id", None),  # type: ignore[attr-defined]
        ai_assist_region=getattr(session.ai_assist, "region", None),  # type: ignore[attr-defined]
        aws_profile=getattr(session, "aws_profile", None),
        ai_conversation=_capture_ai_conversation(session),
        workflow_unlocked=bool(session.workflow_unlocked()),  # type: ignore[attr-defined]
        active_view=getattr(session, "active_view", None),
    )
    # Non-secret target connection (DSQL = IAM auth) so a reconnect can re-probe.
    target = getattr(session, "target_config", None)
    if target is not None:
        snapshot.target_endpoint = getattr(target, "cluster_endpoint", None)
        snapshot.target_region = getattr(target, "region", None)
        snapshot.target_database = getattr(target, "database", None)
        snapshot.target_username = getattr(target, "username", None)
    # The source ENGINE kind only (never the source connection/secret) so a restore can
    # pre-select the right engine on Connect. Store its plain string value. A session
    # restored from a host-less snapshot has no source_config but still knows its engine
    # (restored_source_type): without that fallback the first save after the restore
    # wrote None over the old snapshot, and the next restart brought it back as MySQL.
    source = getattr(session, "source_config", None)
    source_type = getattr(source, "source_type", None) or getattr(
        session, "restored_source_type", None
    )
    if source_type is not None:
        snapshot.source_type = getattr(source_type, "value", source_type)
    # The NON-SECRET source coordinates (never the password -- it lives only in the
    # in-memory SecretValue, Property 7), so a reconnect pre-fills the Connect form and
    # the user re-enters only the password. Mirrors the target connection above.
    if source is not None:
        snapshot.source_host = getattr(source, "host", None)
        snapshot.source_port = getattr(source, "port", None)
        snapshot.source_database = getattr(source, "database", None)
        snapshot.source_username = getattr(source, "username", None)
        snapshot.source_require_tls = bool(getattr(source, "require_tls", False))
    result = eval_state.result  # type: ignore[attr-defined]
    if result is not None:
        snapshot.inventory = result.inventory
        snapshot.assessment = result.assessment
        snapshot.target_inventory = result.target_inventory
        snapshot.target_inventory_endpoint = result.target_endpoint
        snapshot.target_conflicts = list(result.target_conflicts)
        # What the report was read from, kept only when it is not the connected source
        # (whose coordinates the restore otherwise labels the report with).
        from dsql_migrator.ui.evaluation import (
            describe_source,
            same_source_address,
            source_address,
        )

        label = getattr(result, "source_label", None)
        engine = getattr(getattr(result, "source_type", None), "value", None)
        # Each kept on its own: an engine switch at the same host:port/database (a fixed
        # local port-forward) restored the report under the connected engine's rules.
        other_engine = bool(engine) and engine != snapshot.source_type
        if label and (
            other_engine
            or not same_source_address(source_address(label), describe_source(source))
        ):
            snapshot.evaluation_source_label = label
        if other_engine:
            snapshot.evaluation_source_type = engine
    # Step 4 (Validation): persist the last completed report so a reconnect reopens
    # the result page (credential-free; mirrors the Evaluation result restore).
    if validation_state is not None:
        # Also without a report: Start CDC waits for a load of a table that was re-created.
        snapshot.validation_tables_recreated_at = dict(
            getattr(validation_state, "tables_recreated_at", None) or {}
        )
        v_report = getattr(validation_state, "result", None)
        if v_report is not None:
            snapshot.validation_report = v_report
            snapshot.validation_completed_at = getattr(
                validation_state, "completed_at", None
            )
            snapshot.validation_identity_sync = str(
                getattr(validation_state, "identity_sync_open", "") or ""
            )
            # Keep the per-table re-check marks with the report, so a reconnected
            # merged report still says which rows are newer than the run.
            snapshot.validation_rechecked_tables = list(
                getattr(validation_state, "rechecked_tables", ()) or ()
            )
            snapshot.validation_rechecked_at = getattr(
                validation_state, "rechecked_at", None
            )
            # The CDC dead-letter gate's evidence for this report (when each table's
            # comparison started) and any recorded waiver.
            snapshot.validation_run_started_at = getattr(
                validation_state, "compared_run_start", None
            )
            snapshot.validation_compared_from = dict(
                getattr(validation_state, "compared_overrides", None) or {}
            )
            snapshot.validation_cdc_dlq_waiver = getattr(
                validation_state, "cutover_dlq_waiver", None
            )
            snapshot.validation_cdc_replica_identity_waiver = getattr(
                validation_state, "cutover_replica_identity_waiver", None
            )
            snapshot.validation_cdc_catalog_drift_waiver = getattr(
                validation_state, "cutover_catalog_drift_waiver", None
            )
    return snapshot


def _fk_validation_records(migration_state: object) -> list:
    """The persisted foreign-key validation record, in key order (``[]`` without one)."""
    records = getattr(migration_state, "fk_validation_records", None)
    if not callable(records):
        return []
    found = records()
    return [found[key] for key in sorted(found)]


def _fk_absent_children(migration_state: object) -> list:
    """The children the last foreign-key pass left out as absent, sorted (``[]``)."""
    absent = getattr(migration_state, "fk_absent_children", None)
    return sorted(absent()) if callable(absent) else []


def _target_added(migration_state: object) -> "dict[str, dict[str, str]]":
    added = getattr(migration_state, "cdc_target_added_columns", None) or {}
    return {
        str(t): {str(c): str(v) for c, v in dict(cols or {}).items()}
        for t, cols in added.items()
    }


def _deployed_keys(migration_state: object) -> "Optional[dict[str, list[str]]]":
    keys = getattr(migration_state, "cdc_deployed_message_key_columns", None)
    if keys is None:
        return None
    return {str(t): [str(c) for c in (cols or ())] for t, cols in dict(keys).items()}


def _qualify_restored_table_names(snapshot: "SessionSnapshot") -> None:
    """Prefix a pre-upgrade snapshot's BARE table names with its source database, in place.

    Single-database mode (a ``Database`` set on Connect) used to keep inventory names
    UNQUALIFIED, which is why the converted tables landed in the target's ``public``
    schema. It now qualifies them (``ecommerce.orders``), so a snapshot written by an
    older build carries names of the wrong vintage: the restored selection would resolve
    against nothing (``TableSelectionError``), the per-object conversion edits would
    orphan, and the Validation report would name tables that no longer exist.

    Rewriting them here -- once, before any of the snapshot is applied -- means every
    downstream restore sees one consistent naming and the session simply continues. Only
    BARE names are touched, so a snapshot from cluster-wide mode (already qualified) and
    one written by the current build are both left exactly as they are; and it only runs
    when a source database is recorded, which is precisely the mode that produced bare
    names.

    Tables already loaded into ``public`` by the older build are deliberately NOT
    reconciled: that placement was the defect, not a state worth preserving.
    """
    database = (getattr(snapshot, "source_database", None) or "").strip()
    if not database:
        return

    def _q(name: object) -> object:
        if isinstance(name, str) and name and "." not in name:
            return f"{database}.{name}"
        return name

    inventory = getattr(snapshot, "inventory", None)
    if inventory is not None:
        for group in ("tables", "views", "triggers", "routines", "events"):
            for obj in getattr(inventory, group, None) or ():
                obj.name = _q(getattr(obj, "name", None))
            # A table's FK parent has to move with it, or the child is qualified while
            # the parent still resolves through the target's default search_path.
        for table in getattr(inventory, "tables", None) or ():
            for fk in getattr(table, "foreign_keys", None) or ():
                fk.referenced_table = _q(getattr(fk, "referenced_table", None))

    selection = getattr(snapshot, "migration_selection", None)
    selected = getattr(selection, "selected_tables", None)
    if selected:
        selection.selected_tables = [_q(name) for name in selected]

    edited = getattr(snapshot, "edited_target_ddls", None)
    if edited:
        snapshot.edited_target_ddls = {_q(k): v for k, v in edited.items()}

    report = getattr(snapshot, "validation_report", None)
    for item in getattr(report, "items", None) or ():
        item.table = _q(getattr(item, "table", None))


def apply_session_snapshot(
    snapshot: SessionSnapshot,
    session: object,
    eval_state: object,
    conv_state: object,
    migration_state: object,
    validation_state: object = None,
    *,
    job_manager: object = None,
) -> None:
    """Restore a :class:`SessionSnapshot` onto the live (fresh) session state.

    The Evaluation result is rebuilt only when its inventory, assessment and
    target catalog are all present. The last Validation report is re-hydrated
    (flagged restored, with its completion time) so the result page reopens.
    Source credentials are not restored -- the user re-enters them on Connect to
    resume.
    """
    # A pre-upgrade snapshot from single-database mode holds BARE names; bring them to the
    # current qualified vintage before anything reads them (see the helper).
    _qualify_restored_table_names(snapshot)

    from types import SimpleNamespace

    from dsql_migrator.core.source_dialect import dialect_for
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.evaluation import EvaluationResult, describe_source

    # The port the restored connection takes, and the restored report's address with it:
    # the engine's own default when the snapshot has none (an older one).
    restored_source_port = (
        snapshot.source_port
        or dialect_for(_restored_source_type(snapshot.source_type)).default_port
    )
    session.set_workflow(snapshot.workflow.model_copy(deep=True))  # type: ignore[attr-defined]
    # Restore the NON-SECRET source connection (host/port/database/username + engine)
    # so Connect pre-fills it, exactly like the target above -- the user re-enters ONLY
    # the password (never persisted; Property 7), then re-tests. source_verified stays
    # False (a fresh session), so the nav gate still requires that re-test. Older
    # snapshots have no source_host: fall back to just the engine hint (prior behavior).
    if snapshot.source_host and hasattr(session, "set_source"):
        from dsql_migrator.core.models import SourceConnectionConfig

        session.set_source(  # type: ignore[attr-defined]
            SourceConnectionConfig(
                source_type=_restored_source_type(snapshot.source_type),
                host=snapshot.source_host,
                port=restored_source_port,
                database=snapshot.source_database,
                username=snapshot.source_username,
                require_tls=snapshot.source_require_tls,
            ),
            None,  # password is re-entered by the user; never persisted (Property 7)
        )
    elif snapshot.source_type and hasattr(session, "set_restored_source_type"):
        # No persisted coordinates (older snapshot): pre-select the engine only, so a
        # PostgreSQL operator does not have to re-pick it. Unknown values -> MySQL.
        try:
            session.set_restored_source_type(SourceType(snapshot.source_type))  # type: ignore[attr-defined]
        except ValueError:
            pass
    # When Schema Conversion last re-created each table: with the report below, or on its own.
    recreated_at = snapshot.validation_tables_recreated_at or {}
    note_recreated = getattr(validation_state, "note_tables_recreated", None)
    if snapshot.validation_report is None and callable(note_recreated):
        for table, at in recreated_at.items():
            note_recreated([table], at=at)
    # Step 4 (Validation): re-hydrate the last report so a reconnect reopens the
    # result page instead of resetting to "Re-run". Marked restored so the UI can
    # note it is as-of the saved time (re-validate if the source has since changed).
    if validation_state is not None and snapshot.validation_report is not None:
        restore = getattr(validation_state, "restore", None)
        if callable(restore):
            restore(
                snapshot.validation_report.model_copy(deep=True),
                snapshot.validation_completed_at,
                rechecked_tables=tuple(snapshot.validation_rechecked_tables or ()),
                rechecked_at=snapshot.validation_rechecked_at,
                compared_run_start=snapshot.validation_run_started_at,
                compared_overrides=dict(snapshot.validation_compared_from or {}),
                tables_recreated_at=dict(recreated_at),
                identity_sync=snapshot.validation_identity_sync,
                cdc_dlq_waiver=snapshot.validation_cdc_dlq_waiver,
                replica_identity_waiver=getattr(
                    snapshot, "validation_cdc_replica_identity_waiver", None
                ),
                catalog_drift_waiver=getattr(
                    snapshot, "validation_cdc_catalog_drift_waiver", None
                ),
            )
        # A step that reads IN_PROGRESS but has a restored report has NO live job
        # after a reconnect (the validation job id is not persisted, so it can never
        # resume) -- the run actually FINISHED (the report proves it). Reconcile to
        # DONE HERE, before the workflow shell renders, so the header shows the
        # completed result with an ENABLED "Re-run validation" button. Without this,
        # the step is stuck showing an "In progress" badge over a completed report
        # with a permanently-locked Re-run: the in-content reconcile runs too late --
        # after the shell header/button already drew the stale IN_PROGRESS state, and
        # nothing re-renders the shell. (A genuinely in-flight run has NO report --
        # clear_outputs() wipes it at run start -- so this never hides a live run.)
        if get_status(session.workflow, WorkflowStep.VALIDATION) is StepStatus.IN_PROGRESS:
            session.set_workflow(
                with_status(
                    session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE
                )
            )

    # Step 2 (Schema Conversion): the same stale-IN_PROGRESS trap, and here it had no
    # escape at all. The apply runs IN-PROCESS, and its job id is deliberately never
    # persisted -- so a restart mid-apply kills the work AND loses the handle. On
    # reconnect the step still reads IN_PROGRESS from the snapshot, which renders the
    # "Applying converted DDL to the target..." spinner; the poll timer that would
    # normally finalize the status returns immediately when ``job_id is None`` (and
    # would raise JobNotFoundError even if it were set), so nothing ever clears it. The
    # spinner span forever with the Apply button locked behind it.
    #
    # Reconcile to FAILED, not DONE: unlike Validation there is no restored report
    # proving the run finished, and it demonstrably did NOT -- the process that was
    # applying DDL is gone. FAILED is the honest state and re-enables the Apply
    # controls; the apply is idempotent per object (SKIP_IF_EXISTS skips what already
    # landed), so re-running is safe and finishes whatever was interrupted.
    if (
        get_status(session.workflow, WorkflowStep.SCHEMA_CONVERSION)
        is StepStatus.IN_PROGRESS
        and getattr(conv_state, "job_id", None) is None
    ):
        session.set_workflow(
            with_status(
                session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.FAILED
            )
        )
        set_error = getattr(conv_state, "set_error", None)
        if callable(set_error):
            set_error(
                "The app restarted while converted DDL was being applied, so the "
                "apply was interrupted. Objects created before the restart are "
                "already on the target. Re-run the apply to finish the rest — with "
                '"Skip if exists" it leaves existing objects untouched.'
            )

    # Reopen the last-viewed step on reconnect (app.py applies a back-compat
    # redirect for the retired standalone "cdc" view afterwards).
    if snapshot.active_view and hasattr(session, "set_active_view"):
        session.set_active_view(snapshot.active_view)  # type: ignore[attr-defined]
        if snapshot.active_view != "connect":
            session.resume_view = snapshot.active_view  # type: ignore[attr-defined]

    # Restore the AI transcript so it survives an app restart / crash (a browser
    # refresh already kept it via the in-memory session). Deep-copied so the session
    # owns its instance. Runs before the panel is built, so the panel replays it. A
    # missing field (older snapshot) simply leaves the fresh empty conversation.
    conv = getattr(snapshot, "ai_conversation", None)
    if conv is not None and hasattr(session, "ai_conversation"):
        session.ai_conversation = conv.model_copy(deep=True)  # type: ignore[attr-defined]

    if (
        snapshot.inventory is not None
        and snapshot.assessment is not None
        and snapshot.target_inventory is not None
    ):
        # The engine has to be restored too, or a restored PostgreSQL session exports an
        # Evaluation report titled "MySQL to Aurora DSQL...". The report's own engine
        # first (it may describe another source), else the connected one.
        restored_source_type = _restored_source_type(
            snapshot.evaluation_source_type or snapshot.source_type
        )
        restored = EvaluationResult(
            inventory=snapshot.inventory,
            assessment=snapshot.assessment,
            target_inventory=snapshot.target_inventory,
            target_conflicts=list(snapshot.target_conflicts),
            source_type=restored_source_type,
            target_endpoint=snapshot.target_inventory_endpoint,
            # What the report was read from when that was not the connected source, else
            # the address only: the engine version is read again by the next source test.
            source_label=snapshot.evaluation_source_label
            or describe_source(
                SimpleNamespace(
                    host=snapshot.source_host,
                    # As the restored connection takes it (an older snapshot has none).
                    port=restored_source_port,
                    database=snapshot.source_database,
                )
            ),
        )
        # Re-graded with this version's rules, as every refresh is: a snapshot saved by an
        # earlier version carries that version's verdict (no BYTEA_KEY, no schema-limit
        # item) and conflict rule, next to blocked-name notices computed with the new one.
        # Pure and cheap (~0.04 s per 1,000 tables); a failure keeps the snapshot's own.
        try:
            from dsql_migrator.ui.evaluation import with_refreshed_catalogs

            restored = with_refreshed_catalogs(
                restored,
                inventory=snapshot.inventory,
                target_inventory=snapshot.target_inventory,
                target_endpoint=snapshot.target_inventory_endpoint,
                source_type=restored_source_type,
            )
        except Exception:  # noqa: BLE001 - the saved assessment is still a valid one
            pass
        eval_state.set_result(restored)  # type: ignore[attr-defined]
        # As for Validation below: the job id is not persisted, so an IN_PROGRESS step has
        # no live job after a restart, and a restored report means a run finished (or a
        # re-run was interrupted with the previous report kept). Reconcile to DONE HERE,
        # before the workflow shell renders, or the header shows "In progress" over it.
        if get_status(session.workflow, WorkflowStep.EVALUATION) is StepStatus.IN_PROGRESS:
            session.set_workflow(
                with_status(session.workflow, WorkflowStep.EVALUATION, StepStatus.DONE)
            )
            # A finished run records DONE itself, so this is a RE-run the restart stopped:
            # say the report is the previous one, or it reads as the re-run's.
            eval_state.run_notice = (  # type: ignore[attr-defined]
                "warning",
                "The re-run was interrupted by a restart",
                "The app restarted while the evaluation was running again, so it stopped. "
                "The assessment below is from the previous run; run it again to refresh it.",
            )

    if snapshot.generated_node_ids is not None:
        conv_state.generated_node_ids = list(snapshot.generated_node_ids)  # type: ignore[attr-defined]
    if snapshot.ticked_node_ids is not None:
        conv_state.ticked_node_ids = list(snapshot.ticked_node_ids)  # type: ignore[attr-defined]
    if snapshot.generated_node_ids is not None or snapshot.ticked_node_ids is not None:
        conv_state.selection_touched = True  # type: ignore[attr-defined]
    if snapshot.edited_target_ddls:
        from dsql_migrator.core.converter import without_composite_placeholder

        # Restore the customized target DDLs so a re-run recreates tables with the
        # user's schema (e.g. a smallint remap), not the deterministic conversion -- but
        # never the refusal comment 0.1.570's picker stored for a composite key it could
        # not build: as the table's only DDL Schema Apply rejected it, and Full Load lost
        # the table's indexes and foreign keys. The table takes its generated DDL again;
        # statements typed beneath the comment are kept, without it.
        kept = {
            name: without_composite_placeholder(ddl)
            for name, ddl in snapshot.edited_target_ddls.items()
        }
        conv_state.edited_target_ddls = {  # type: ignore[attr-defined]
            name: ddl for name, ddl in kept.items() if ddl.strip()
        }
    # Restore the "Preserve foreign keys" choice so a strip-FKs decision survives a
    # reconnect/restart (older snapshots default True = preserve). Applied
    # unconditionally: unlike the collections above, a False must overwrite the
    # preserve-by-default so the post-load / cut-over FK pass honors the choice.
    conv_state.preserve_foreign_keys = bool(  # type: ignore[attr-defined]
        getattr(snapshot, "preserve_foreign_keys", True)
    )

    migration_state.job_id = snapshot.migration_job_id  # type: ignore[attr-defined]
    migration_state.selection = snapshot.migration_selection.model_copy(deep=True)  # type: ignore[attr-defined]
    migration_state.selection_touched = snapshot.migration_selection_touched  # type: ignore[attr-defined]
    migration_state.selection_cdc_stack = snapshot.migration_selection_cdc_stack  # type: ignore[attr-defined]
    migration_state.active_substep = snapshot.migration_active_substep  # type: ignore[attr-defined]
    _restore_prereq_gated_mode(
        migration_state, snapshot.migration_prereq_gated_mode
    )
    # Bind the session so the migration_type restore writes through to it (the
    # session is the authoritative store now that the mode is chosen early).
    if hasattr(migration_state, "bind_session"):
        migration_state.bind_session(session)  # type: ignore[attr-defined]
    # Restore the migration type; older snapshots (or an unrecognized value)
    # default to Full-load-only.
    try:
        restored_type = (
            MigrationType(snapshot.migration_type)
            if snapshot.migration_type is not None
            else MigrationType.FULL_LOAD_ONLY
        )
    except ValueError:
        restored_type = MigrationType.FULL_LOAD_ONLY
    migration_state.migration_type = restored_type  # type: ignore[attr-defined]
    # Also set directly on the session in case no migration_state is bound.
    if hasattr(session, "set_migration_type"):
        session.set_migration_type(restored_type)  # type: ignore[attr-defined]
    # set_migration_type latches "the user chose this", so a session that never made
    # a choice would come back from a restore looking as if it had. Re-assert the
    # persisted flag afterwards (older snapshots carry False, which correctly hides
    # the banner until the type is actually picked).
    if hasattr(session, "set_migration_type_chosen"):
        session.set_migration_type_chosen(  # type: ignore[attr-defined]
            bool(getattr(snapshot, "migration_type_chosen", False))
        )

    # Restore the CDC operator choices (start mode + manual position, LOB
    # exclusions, tracked connector names). All optional -- older snapshots leave
    # them unset and default to Automatic.
    migration_state.set_cdc_start_position(  # type: ignore[attr-defined]
        # A Manual GTID set saved by 0.1.565 or earlier (unstamped) is dropped: that card
        # kept a fetched set beside any position typed after the fetch, and never seeded it,
        # while this build seeds it -- on a gtid_mode=ON source Debezium would start after a
        # set read somewhere else and skip changes with no error. Without it Start CDC asks
        # for the set on such a source (and nothing changes on any other mode).
        gtid=snapshot.cdc_start_gtid if snapshot.cdc_start_gtid_bound else None,
        binlog_file=snapshot.cdc_start_binlog_file,
        binlog_pos=snapshot.cdc_start_binlog_pos,
        # Bound to the coordinates restored with them (set_cdc_start_position drops them
        # when there is no binlog file:position).
        fingerprints=snapshot.cdc_start_fingerprints,
    )
    migration_state.set_cdc_start_mode(  # type: ignore[attr-defined]
        snapshot.cdc_start_mode or "auto"
    )
    _restore_lob_exclusions(migration_state, snapshot.cdc_lob_exclusions)
    _restore_exclusion_semantics(snapshot, migration_state, job_manager)
    if hasattr(migration_state, "restore_exclusion_rules"):
        migration_state.restore_exclusion_rules(  # type: ignore[attr-defined]
            snapshot.exclusion_rules_text,
            snapshot.rule_excluded_tables,
            snapshot.exclusion_pending_rules,
            reticked=snapshot.rule_reticked_tables,
        )
    # A COMPLETED teardown (Stop / Delete) leaves NO live connectors and no operation
    # worth resume-displaying. Restoring its stale connector names or its finished
    # lifecycle-job link on RECONNECT makes the CDC card cling to that prior state --
    # e.g. after a Delete, the card kept showing the old "Infrastructure deleted" log
    # (from the restored job) and/or classified the pipeline off stale connector
    # names, so it never surfaced the "Deploy CDC infrastructure" action. Skip both
    # for a teardown so the fresh read-only AWS phase probe drives the card (absent ->
    # Deploy, infra -> Start); a still-in-flight teardown is reflected by the probe's
    # live stack status, not a stale job.
    _cdc_teardown = snapshot.cdc_action_kind in ("delete", "stop")
    if snapshot.cdc_connector_names and not _cdc_teardown:
        migration_state.set_cdc_connector_names(snapshot.cdc_connector_names)  # type: ignore[attr-defined]

    # Restore the in-flight/just-finished CDC lifecycle job link so the CDC card
    # keeps showing that operation's ordered stages (and terminal message) after a
    # restart, instead of dropping them. The JobManager has already reconciled the
    # job itself (a RUNNING one became FAILED on restore); this only re-points the
    # UI at it. Guarded by hasattr so a session double without the setter is fine.
    # Skipped after a teardown (see above): a finished Stop/Delete's log must not
    # dominate the reconnected card.
    if snapshot.cdc_deploy_job_id and not _cdc_teardown and hasattr(
        migration_state, "set_cdc_deploy_job_id"
    ):
        migration_state.set_cdc_deploy_job_id(  # type: ignore[attr-defined]
            snapshot.cdc_deploy_job_id, kind=snapshot.cdc_action_kind
        )

    # Restore the CDC applied-ops window start (Full Load watermark) so per-table
    # I/U/D counts keep measuring post-Full-Load events after a reconnect, not a fixed
    # trailing window. Only when present (the setter would otherwise reset it to now).
    if snapshot.cdc_ops_window_start is not None and hasattr(
        migration_state, "set_cdc_ops_window_start"
    ):
        migration_state.set_cdc_ops_window_start(  # type: ignore[attr-defined]
            snapshot.cdc_ops_window_start
        )
    migration_state.cdc_last_start_at = snapshot.cdc_last_start_at  # type: ignore[attr-defined]

    # Restore the CDC infrastructure identity + inputs so the lifecycle card knows
    # which cdc-stack this session owns and the VpcId/subnet it deployed with. On
    # the next render (after the user re-verifies the target connection), the
    # read-only AWS probe recovers the live phase (Infra ready / Streaming).
    # The source auth METHOD is inferred from this reference, so restoring it is what
    # keeps a Secrets-Manager session from coming back as username/password.
    if getattr(snapshot, "source_secret_id", None) and hasattr(
        session, "set_source_secret_id"
    ):
        session.set_source_secret_id(snapshot.source_secret_id)  # type: ignore[attr-defined]
    # The accepted-quarantine decision, or the restored run reads as "finished with
    # issues" and a re-run fails the step outright.
    if getattr(snapshot, "full_load_quarantine_accepted", False) and hasattr(
        migration_state, "set_accept_quarantined_rows"
    ):
        migration_state.set_accept_quarantined_rows(  # type: ignore[attr-defined]
            True,
            gap=snapshot.full_load_accepted_quarantine_rows,
            tables=snapshot.full_load_accepted_quarantine_tables,
        )
    # The foreign-key validation record (G142): the screens read each key's verdict back from
    # Aurora DSQL by these job ids, so a restart does not forget a validation in flight or a
    # failure Aurora DSQL no longer reports.
    _fk_records = getattr(snapshot, "foreign_key_validation", None) or ()
    _fk_absent = getattr(snapshot, "foreign_key_absent_children", None) or ()
    if (_fk_records or _fk_absent) and hasattr(migration_state, "restore_fk_validation"):
        migration_state.restore_fk_validation(_fk_records, _fk_absent)  # type: ignore[attr-defined]
    # What an earlier CDC delete left to clean up. After the lifecycle-job link above, which
    # drops the record of a stack this session deployed again.
    if getattr(snapshot, "cdc_cleanup_records", None):
        migration_state.restore_cdc_cleanup(snapshot.cdc_cleanup_records)  # type: ignore[attr-defined]
    # Restore the DLQ read position BEFORE any poll rebuilds the controller: without it a
    # restarted task re-reads only its blind look-back window and the quarantine count
    # silently loses everything older (see SessionSnapshot.cdc_dlq_cursor_ms).
    if getattr(snapshot, "cdc_dlq_cursor_ms", None):
        migration_state.cdc_dlq_cursor_ms = dict(snapshot.cdc_dlq_cursor_ms)  # type: ignore[attr-defined]
    # ...and, with it, the dead-letter ledger and its coverage start -- also before any poll,
    # so the cut-over gate never sees a restored cursor without the dead letters it skips.
    if getattr(snapshot, "cdc_dlq_ledger", None) and hasattr(migration_state, "cdc_dlq_ledger"):
        migration_state.cdc_dlq_ledger = dict(snapshot.cdc_dlq_ledger)  # type: ignore[attr-defined]
    if getattr(snapshot, "cdc_dlq_read_from_ms", None) and hasattr(
        migration_state, "cdc_dlq_read_from_ms"
    ):
        migration_state.cdc_dlq_read_from_ms = dict(snapshot.cdc_dlq_read_from_ms)  # type: ignore[attr-defined]
    # ...and the REPLICA IDENTITY findings, before any poll too. Direct assignment, never the
    # setters: a restore must not close a finding (the de-scope rule) or log a transition.
    if getattr(snapshot, "cdc_replica_identity_findings", None) and hasattr(
        migration_state, "cdc_replica_identity_findings"
    ):
        migration_state.cdc_replica_identity_findings = dict(  # type: ignore[attr-defined]
            snapshot.cdc_replica_identity_findings
        )
    # ...and the source-schema re-check's findings, digests and Fix-added columns, likewise
    # before any poll and by direct assignment (a restore never closes or logs a finding).
    if getattr(snapshot, "cdc_catalog_drift_findings", None) and hasattr(
        migration_state, "cdc_catalog_drift_findings"
    ):
        migration_state.cdc_catalog_drift_findings = dict(  # type: ignore[attr-defined]
            snapshot.cdc_catalog_drift_findings
        )
    if getattr(snapshot, "cdc_catalog_drift_digests", None) and hasattr(
        migration_state, "cdc_catalog_drift_digests"
    ):
        migration_state.cdc_catalog_drift_digests = dict(  # type: ignore[attr-defined]
            snapshot.cdc_catalog_drift_digests
        )
    if getattr(snapshot, "cdc_target_added_columns", None) and hasattr(
        migration_state, "cdc_target_added_columns"
    ):
        migration_state.cdc_target_added_columns = {  # type: ignore[attr-defined]
            str(t): dict(cols) for t, cols in snapshot.cdc_target_added_columns.items()
        }
    if snapshot.cdc_stack_name and hasattr(migration_state, "set_cdc_stack_name"):
        migration_state.set_cdc_stack_name(snapshot.cdc_stack_name)  # type: ignore[attr-defined]
    # The deployed re-key map AFTER the stack name: a name change resets it (it belongs to
    # the previously-targeted stack), and this map is the restored stack's own.
    if getattr(snapshot, "cdc_deployed_message_key_columns", None) is not None and hasattr(
        migration_state, "cdc_deployed_message_key_columns"
    ):
        migration_state.cdc_deployed_message_key_columns = {  # type: ignore[attr-defined]
            str(t): [str(c) for c in (cols or ())]
            for t, cols in snapshot.cdc_deployed_message_key_columns.items()
        }
    # The history-missing flag AFTER the stack name too: a name change clears it, and this
    # flag is the restored stack's own.
    _note_history = getattr(migration_state, "note_cdc_history_missing", None)
    if callable(_note_history):
        _note_history(bool(getattr(snapshot, "cdc_history_missing", False)))
    if snapshot.cdc_infra_inputs:
        migration_state.set_cdc_infra_inputs(dict(snapshot.cdc_infra_inputs))  # type: ignore[attr-defined]

    # Restore the non-secret target connection so the CDC card can re-probe the
    # live cdc-stack phase on reconnect (DSQL is IAM-token auth -- endpoint +
    # region suffice to describe). Source is not restored (it carries a secret);
    # the user re-tests connections on Connect, but the workbench resumes. The
    # unlock latch is restored too so already-entered steps stay navigable.
    if snapshot.target_endpoint and snapshot.target_region and hasattr(
        session, "set_target"
    ):
        from dsql_migrator.core.models import TargetConnectionConfig

        try:
            session.set_target(  # type: ignore[attr-defined]
                TargetConnectionConfig(
                    cluster_endpoint=snapshot.target_endpoint,
                    region=snapshot.target_region,
                    database=snapshot.target_database or "postgres",
                    username=snapshot.target_username or "admin",
                )
            )
        except Exception:  # noqa: BLE001 - a malformed persisted target is non-fatal
            pass
    if getattr(snapshot, "workflow_unlocked", False) and hasattr(
        session, "restore_workflow_unlock"
    ):
        session.restore_workflow_unlock(True)  # type: ignore[attr-defined]

    # Restore the AI Assist preference (toggle + Bedrock model/region) so a
    # reconnecting session keeps it on instead of resetting to off. Non-secret, so
    # it is safe to persist/restore (the credential comes from the AWS profile /
    # env chain at call time, never from here). The user still re-tests the source/
    # target connections on Connect, but the AI toggle should not flip back off.
    # Restore the AWS profile FIRST: it is the credential identity every AWS client
    # (including Bedrock) is built with, so restoring "AI on" without it would resume
    # against a different identity than the one the user had working.
    restored_profile = getattr(snapshot, "aws_profile", None)
    if restored_profile and hasattr(session, "set_aws_profile"):
        session.set_aws_profile(restored_profile)  # type: ignore[attr-defined]

    if getattr(snapshot, "ai_assist_enabled", False) and hasattr(
        session, "set_ai_assist"
    ):
        from dsql_migrator.ui.ai_assist import build_ai_assist_config

        session.set_ai_assist(  # type: ignore[attr-defined]
            build_ai_assist_config(
                enabled=True,
                model_id=snapshot.ai_assist_model_id,
                region=snapshot.ai_assist_region,
            )
        )
        # The PREFERENCE is restored; the CAPABILITY is not. Authorization is a
        # point-in-time fact about the current credentials (which may have expired, or
        # lost the bedrock:InvokeModel grant, while the snapshot sat on disk), so the
        # session comes back "unverified" -- the header chip reads a neutral
        # "AI assist: On (unverified)" instead of an affirmative green claim, exactly
        # like source/target coming back needing a re-test.
        #
        # No explicit reset is needed (and one would be HARMFUL): ai_verified is not
        # persisted, so a cross-process restore already lands on None, while
        # set_ai_assist above clears it whenever the restored preference differs from
        # what is in memory. Resetting unconditionally would instead wipe a verdict just
        # earned IN THIS process -- restore re-runs on every page build while the session
        # looks fresh, so verifying AI on Connect and then navigating would have dropped
        # the green badge, which is one of the bugs this change exists to fix.


def session_is_fresh(
    session: object, eval_state: object, migration_state: object
) -> bool:
    """Return whether the in-memory session looks uninitialized (safe to restore).

    A restore must not clobber a live in-process session on a mere page reload.
    The session is "fresh" only when no step has started, no evaluation result
    exists, no migration job is linked and no connection is set -- i.e. a brand-new
    process. A connection tested before the first Evaluation counts: the snapshot has no
    password, and can hold an older source or target.
    """
    workflow = session.workflow  # type: ignore[attr-defined]
    any_started = any(
        getattr(workflow, step.value) != "NOT_STARTED" for step in WorkflowStep
    )
    return (
        not any_started
        and eval_state.result is None  # type: ignore[attr-defined]
        and migration_state.job_id is None  # type: ignore[attr-defined]
        and session.source_config is None  # type: ignore[attr-defined]
        and session.target_config is None  # type: ignore[attr-defined]
    )


def _ai_conversation_sig(conv: object) -> tuple:
    """A cheap signature of the AI transcript (no text): message count + last-message
    length + visibility + active scope id. Changes on a new turn / event / open-close
    so the persistence dirty-check saves it, without hashing the whole transcript."""
    if conv is None:
        return (0,)
    messages = getattr(conv, "messages", []) or []
    last_len = len(str((messages[-1] or {}).get("text", ""))) if messages else 0
    scope = getattr(conv, "active_scope", None)
    return (
        len(messages),
        last_len,
        bool(getattr(conv, "visible", False)),
        getattr(scope, "scope_id", None),
    )


def _conversion_edit_sig(conv_state: object) -> tuple:
    """A cheap signature of the Schema-Conversion EDITS (no DDL text copied).

    ``capture_session_snapshot`` persists ``edited_target_ddls``,
    ``preserve_foreign_keys`` and ``ticked_node_ids``, but the dirty-check used to omit
    all three -- so a change to any of them did not make the signature move and
    ``_persist_session`` skipped the write entirely. The per-table PK-strategy picker
    stores its answer ONLY in ``edited_target_ddls`` (and the cut-over "Sync identity
    sequences" gate is derived from it), so choosing a server-generated IDENTITY key was
    silently lost on a task replacement unless some unrelated state happened to change
    too; the same held for turning FK preservation off, which came back on.

    Cheap by construction: key names plus ``hash`` of the (key, ddl) pairs -- CPython
    caches ``str.__hash__``, so after the first signature per edit this is a dict walk,
    never a re-hash of the DDL text. The tuple is only ever compared with another tuple
    from the SAME process (``_LAST_SESSION_SIGNATURE`` is a module-level dict), so
    per-process hash randomization is irrelevant.
    """
    if conv_state is None:
        return (0,)
    edited = getattr(conv_state, "edited_target_ddls", None) or {}
    ticked = getattr(conv_state, "ticked_node_ids", None)
    touched = getattr(conv_state, "selection_touched", False)
    return (
        len(edited),
        tuple(sorted(edited)),
        hash(frozenset(edited.items())),
        bool(getattr(conv_state, "preserve_foreign_keys", True)),
        tuple(ticked or ()) if ticked or touched else None,
    )


def session_signature(
    session: object,
    eval_state: object,
    conv_state: object,
    migration_state: object,
    validation_state: object = None,
) -> tuple:
    """Return a cheap signature of the persistable linkage (no serialization).

    Changes only when the workflow status, evaluation-result presence/shape,
    generated objects, or migration linkage/selection change -- NOT when a
    background job's row counts advance (those are persisted by the JobStore).
    Used to skip redundant snapshot writes so a large inventory is not
    re-serialized on every poll.
    """
    workflow = session.workflow  # type: ignore[attr-defined]
    workflow_sig = tuple(getattr(workflow, step.value) for step in WorkflowStep)
    result = eval_state.result  # type: ignore[attr-defined]
    if result is None:
        eval_sig: tuple = (False,)
    else:
        eval_sig = (
            True,
            len(result.inventory.tables),
            len(result.inventory.views),
            sum(len(s.tables) for s in result.target_inventory.schemas),
            # Part of the dirty-check: a target refresh that only re-stamps the
            # provenance (same catalog, different cluster read) must still persist, or
            # the restored session keeps reporting the pair as stale.
            result.target_endpoint,
            # ... and so must a source refresh that only re-stamps which source (and
            # engine) the report describes.
            getattr(result, "source_label", None),
            _mode_value(getattr(result, "source_type", None)),
        )
    generated = conv_state.generated_node_ids  # type: ignore[attr-defined]
    generated_sig = tuple(generated) if generated is not None else None
    selection = tuple(migration_state.selection.selected_tables)  # type: ignore[attr-defined]
    lob_sig = tuple(
        _flatten_lob_exclusions(migration_state.lob_exclusions())  # type: ignore[attr-defined]
    )
    # Every target coordinate the snapshot stores (DSQL is IAM-token auth, so none is a
    # credential): a username-only edit on Connect must persist too, or the restore
    # pre-fills the old one. The database is not editable on Connect (it is fixed at
    # "postgres"); it is a term only so no persisted field sits outside the dirty-check.
    target = getattr(session, "target_config", None)  # type: ignore[attr-defined]
    target_sig = (
        getattr(target, "cluster_endpoint", None),
        getattr(target, "region", None),
        getattr(target, "database", None),
        getattr(target, "username", None),
    )
    # The source coordinates the snapshot stores (and the evaluation_source_* fields are
    # derived against): a source switch on Connect alone must persist too, and so must a
    # username-only edit. NON-SECRET only (Property 7): never the password, which lives
    # only in the session's SecretValue; the secret REFERENCE is in auth_sig below.
    source = getattr(session, "source_config", None)  # type: ignore[attr-defined]
    source_sig = (
        _mode_value(getattr(source, "source_type", None)),
        getattr(source, "host", None),
        getattr(source, "port", None),
        getattr(source, "database", None),
        getattr(source, "username", None),
        bool(getattr(source, "require_tls", False)),
    )
    # Part of the dirty-check, or a newly-recorded secret reference / a just-accepted
    # quarantine gap would never be written and the restore would lose it again.
    auth_sig = (
        getattr(session, "source_secret_id", None),  # type: ignore[attr-defined]
        bool(getattr(migration_state, "accept_quarantined_rows", False)),
        getattr(migration_state, "accepted_quarantine_rows", None),
        getattr(migration_state, "accepted_quarantine_tables", None),
    )
    infra = migration_state.cdc_infra_inputs()  # type: ignore[attr-defined]
    infra_sig = tuple(sorted(infra.items()))
    return (
        workflow_sig,
        eval_sig,
        source_sig,
        generated_sig,
        migration_state.job_id,  # type: ignore[attr-defined]
        selection,
        migration_state.selection_touched,  # type: ignore[attr-defined]
        getattr(migration_state, "selection_cdc_stack", None),
        migration_state.active_substep,  # type: ignore[attr-defined]
        _mode_value(getattr(migration_state, "prereq_gated_mode", None)),
        migration_state.migration_type.value,  # type: ignore[attr-defined]
        bool(getattr(session, "migration_type_chosen", lambda: False)()),
        migration_state.cdc_start_mode(),  # type: ignore[attr-defined]
        *migration_state.cdc_start_entered(),  # type: ignore[attr-defined]
        tuple(sorted(getattr(migration_state, "cdc_start_fingerprints", dict)().items())),
        bool(getattr(migration_state, "cdc_history_missing", False)),
        lob_sig,
        _exclusion_semantics_sig(migration_state),
        # Reconnect-relevant fields so a change to any of them triggers a save.
        getattr(session, "active_view", None),  # type: ignore[attr-defined]
        getattr(session, "workflow_unlocked", lambda: False)(),  # type: ignore[attr-defined]
        getattr(migration_state, "cdc_stack_name", None),  # type: ignore[attr-defined]
        infra_sig,
        target_sig,
        auth_sig,
        # CDC lifecycle-job link, so starting/finishing a CDC operation triggers a
        # save and the deploy-stage view survives a reconnect.
        getattr(migration_state, "cdc_deploy_job_id", None),  # type: ignore[attr-defined]
        getattr(migration_state, "cdc_action_kind", None),  # type: ignore[attr-defined]
        # The tracked connector names -- a discovery can add the sink's, or clear a stack
        # deleted from the console, with no job id moving -- and the applied-ops window
        # start, so neither is saved only when some neighbouring field happens to move.
        tuple(getattr(migration_state, "cdc_connector_names", None) or ()),
        getattr(migration_state, "cdc_ops_window_start", None),
        getattr(migration_state, "cdc_last_start_at", None),
        # A step of a CDC delete that is cleaned up, or left, on the job thread.
        repr(getattr(migration_state, "cdc_cleanup_records", None) or {}),
        # AI Assist preference, so toggling it (or changing the model/region)
        # triggers a save and the choice survives a reconnect.
        bool(getattr(getattr(session, "ai_assist", None), "enabled", False)),  # type: ignore[attr-defined]
        getattr(getattr(session, "ai_assist", None), "model_id", None),  # type: ignore[attr-defined]
        getattr(getattr(session, "ai_assist", None), "region", None),  # type: ignore[attr-defined]
        # The AWS profile, so switching credential identity triggers a save (it is now
        # persisted, and it decides whether Bedrock/DSQL calls work on resume).
        getattr(session, "aws_profile", None),
        # AI transcript state, so a new chat turn / activity event / open-close
        # triggers a snapshot save (else the dirty-check would skip persisting it).
        # Cheap: message count + last message length + visibility + active scope id --
        # never the transcript text itself.
        _ai_conversation_sig(getattr(session, "ai_conversation", None)),
        # Validation result presence + completion time, so a finished validation
        # triggers a snapshot save (and a re-run that replaces it does too). Cheap:
        # a bool + timestamp, never the report itself.
        _validation_sig(validation_state),
        # The dead-letter ledger's size and coverage start, so a NEW dead letter (or the
        # first proven read) is saved -- together with the cursor that skips it on a
        # restart. The cursor itself stays out: it moves every poll.
        _cdc_dlq_sig(migration_state),
        # The REPLICA IDENTITY findings and the deployed re-key map, so an opened / restored /
        # de-scoped finding is saved (a silent identical re-read changes nothing).
        _cdc_replica_identity_sig(migration_state),
        # The source-schema findings, digests and Fix-added columns, so an opened / resolved
        # finding, a re-baselined table or a recorded Fix column is saved.
        _cdc_catalog_drift_sig(migration_state),
        # The foreign-key validation record (G142), so a submitted job id, a status the watch
        # saw or a failure's orphan count is saved.
        _fk_validation_sig(migration_state),
        # Schema-Conversion edits (edited DDLs, the preserve-FK toggle, ticked nodes).
        # Without this the snapshot was never written for an edit-only change, so a PK
        # strategy chosen in Step 2 -- and with it the cut-over "Sync identity sequences"
        # action -- silently reverted on a task replacement.
        _conversion_edit_sig(conv_state),
    )


def _validation_sig(validation_state: object) -> tuple:
    """Cheap signature of the persistable validation result (presence + finish time).

    Also folds in the last per-table RE-CHECK time: a re-check merges fresh results
    into the existing report WITHOUT changing the run's ``completed_at``, so keying
    on that alone would leave a merged report unsaved (the reconnect would restore
    the pre-re-check verdict). Still cheap -- two timestamps, never the report.
    """
    if validation_state is None:
        return (False,)
    recreated = getattr(validation_state, "tables_recreated_at", None) or {}
    # A schema REPLACE since: the restored session must keep holding Start CDC and Cut over.
    last_recreated = max((at.isoformat() for at in recreated.values()), default=None)
    report = getattr(validation_state, "result", None)
    if report is None:
        return (False, last_recreated)
    completed = getattr(validation_state, "completed_at", None)
    rechecked = getattr(validation_state, "rechecked_at", None)
    waiver = getattr(validation_state, "cutover_dlq_waiver", None)
    waived_at = getattr(waiver, "waived_at", None)
    ri_waiver = getattr(validation_state, "cutover_replica_identity_waiver", None)
    ri_waived_at = getattr(ri_waiver, "waived_at", None)
    g4_waiver = getattr(validation_state, "cutover_catalog_drift_waiver", None)
    g4_waived_at = getattr(g4_waiver, "waived_at", None)
    return (
        True,
        completed.isoformat() if completed is not None else None,
        rechecked.isoformat() if rechecked is not None else None,
        # A recorded CDC dead-letter waiver is a sign-off decision: save it.
        waived_at.isoformat() if waived_at is not None else None,
        # ...and so is a REPLICA IDENTITY CHECKSUM-proof waiver.
        ri_waived_at.isoformat() if ri_waived_at is not None else None,
        # ...and a source-schema CHECKSUM-proof waiver.
        g4_waived_at.isoformat() if g4_waived_at is not None else None,
        last_recreated,
        # ...and where the identity sequences of this report stand.
        getattr(validation_state, "identity_sync_open", ""),
    )


def _cdc_dlq_sig(migration_state: object) -> tuple:
    """Cheap signature of the persisted dead-letter ledger (never the entries)."""
    ledger = getattr(migration_state, "cdc_dlq_ledger", None) or {}
    read_from = getattr(migration_state, "cdc_dlq_read_from_ms", None) or {}
    return (
        len(ledger),
        sum(int(getattr(entry, "count", 0) or 0) for entry in ledger.values()),
        tuple(sorted(read_from.items())),
    )


def _cdc_replica_identity_sig(migration_state: object) -> tuple:
    """Cheap signature of the REPLICA IDENTITY findings and the deployed re-key map."""
    findings = getattr(migration_state, "cdc_replica_identity_findings", None) or {}
    deployed = getattr(migration_state, "cdc_deployed_message_key_columns", None)
    if deployed is None:
        deployed_sig = None
    else:
        from dsql_migrator.core.cdc import format_message_key_columns

        deployed_sig = format_message_key_columns(deployed)
    return (
        tuple(
            sorted(
                (
                    str(table),
                    _iso(getattr(f, "first_weak_at", None)),
                    _iso(getattr(f, "restored_at", None)),
                    getattr(f, "identity", ""),
                    int(getattr(f, "weak_partitions", 0) or 0),
                    tuple(getattr(f, "key_columns", None) or ()),
                )
                for table, f in findings.items()
            )
        ),
        deployed_sig,
    )


def _cdc_catalog_drift_sig(migration_state: object) -> tuple:
    """Cheap signature of the source-schema findings, digests and Fix-added columns."""
    findings = getattr(migration_state, "cdc_catalog_drift_findings", None) or {}
    digests = getattr(migration_state, "cdc_catalog_drift_digests", None) or {}
    added = getattr(migration_state, "cdc_target_added_columns", None) or {}
    return (
        tuple(
            sorted(
                (
                    str(table),
                    _iso(getattr(f, "first_seen_at", None)),
                    _iso(getattr(f, "resolved_at", None)),
                    getattr(f, "resolved_by", None),
                    tuple(getattr(f, "kinds", None) or ()),
                    len(getattr(f, "changes", None) or ()),
                    int(getattr(f, "more_changes", 0) or 0),
                )
                for table, f in findings.items()
            )
        ),
        len(digests),
        hash(frozenset(digests.items())),
        tuple(
            sorted(
                (str(t), tuple(sorted(dict(cols or {}).items()))) for t, cols in added.items()
            )
        ),
    )


def _fk_validation_sig(migration_state: object) -> tuple:
    """Cheap signature of the foreign-key validation record (ids, statuses, counts, the
    children left out as absent)."""
    return tuple(
        (
            rec.table,
            rec.constraint,
            rec.job_id,
            rec.status,
            rec.orphan_count,
            bool(rec.details),
            bool(rec.listing_sql),
        )
        for rec in _fk_validation_records(migration_state)
    ) + tuple(_fk_absent_children(migration_state))


def _iso(value: object) -> Optional[str]:
    return value.isoformat() if isinstance(value, datetime) else None


__all__ = [
    "capture_session_snapshot",
    "apply_session_snapshot",
    "session_is_fresh",
    "session_signature",
]
