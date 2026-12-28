# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Durable per-session workbench state for reconnect/resume (Property 4).

The web UI keeps each session's progress in process memory (the workflow step
statuses, the Step-1 evaluation result, the Step-2 generated objects, and the
Data Migration job linkage). That memory is lost when the single-task app
restarts, so a reconnecting browser would otherwise start over even though the
durable :class:`~dsql_migrator.core.job_store.JobStore` (step A) still holds the
job. This module persists a **non-secret** snapshot of that session state keyed
by the stable browser ``session_id`` and reloads it on reconnect, so the user
returns to the same step with the same evaluation/selection and re-attaches to
their (possibly interrupted) Full Load job.

Only serializable, non-secret state is stored (Property 7): source credentials
are never captured here -- the user re-enters them on the Connect screen to
resume a run. The deterministic inventory/assessment/target catalog are kept so
the downstream screens are fully functional after a restore.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional, Protocol

_LOGGER = logging.getLogger(__name__)

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from dsql_migrator.core.activity_log import ActivityCategory, ActivityStatus, log_activity
from dsql_migrator.core.models import (
    AiConversation,
    AssessmentReport,
    CdcDlqLedgerEntry,
    CdcCatalogDriftFinding,
    CdcCatalogDriftWaiver,
    CdcDlqWaiver,
    CdcReplicaIdentityFinding,
    CdcReplicaIdentityWaiver,
    ForeignKeyValidationJob,
    SourceInventory,
    TableSelection,
    TargetInventory,
    ValidationReport,
    WorkflowState,
)
from dsql_migrator.core.s3_ownership import (
    CallerAccountError,
    OwnedBucket,
    error_code,
    refusal_text,
    session_caller_account,
)
from dsql_migrator.core.s3_provision import state_bucket


class SessionSnapshot(BaseModel):
    """A persisted, non-secret snapshot of one UI session's workbench state."""

    model_config = ConfigDict(extra="forbid")

    session_id: str = Field(min_length=1)
    workflow: WorkflowState = Field(default_factory=WorkflowState)
    # Step 1 (Evaluation) deterministic result -- the keystone the downstream
    # screens depend on. Persisted so a restore does not require re-introspection.
    inventory: Optional[SourceInventory] = None
    assessment: Optional[AssessmentReport] = None
    target_inventory: Optional[TargetInventory] = None
    # WHICH DSQL cluster ``target_inventory`` / ``target_conflicts`` were read from.
    # Without it a restored session re-creates the mismatched pair (a catalog from
    # cluster A alongside a configured endpoint B) with no Connect event to notice it --
    # the one path a Connect-side invalidation could never have covered. Additive and
    # defaulted, so snapshots written before 0.1.524 restore unchanged (``None`` = unknown
    # provenance, which is trusted).
    target_inventory_endpoint: Optional[str] = None
    target_conflicts: list[str] = Field(default_factory=list)
    # Step 2 (Schema Conversion): object-leaf node ids whose DDL was generated.
    generated_node_ids: Optional[list[str]] = None
    # Step 2 (Schema Conversion): object-leaf node ids currently ticked in the
    # source object browser. Persisted separately from generated_node_ids so a
    # restored session restores the user's checkbox selection (not only the
    # already-generated set), matching what they had selected before a restart.
    ticked_node_ids: Optional[list[str]] = None
    # Step 2 (Schema Conversion): per-object EDITED target DDL (qualified object
    # name -> the user's customized CREATE DDL). Persisted so a Full Load re-run
    # after a reconnect/restart recreates a table with the customized schema (e.g.
    # a TINYINT(1)->smallint remap) instead of reverting to the deterministic
    # conversion and clobbering the applied target schema.
    edited_target_ddls: dict[str, str] = Field(default_factory=dict)
    # Step 2 (Schema Conversion): the "Preserve foreign keys" toggle. Persisted so a
    # reconnect/restart REMEMBERS a strip-FKs choice instead of reverting to the
    # preserve default -- otherwise a restored session silently re-enables FK
    # preservation and the post-load / cut-over pass would (re)create foreign keys
    # the user deliberately dropped. Non-secret. Older snapshots lack it and restore
    # as True (the app's preserve-by-default), matching pre-persistence behavior.
    preserve_foreign_keys: bool = True
    # Step 3 (Data Migration) job linkage + table selection.
    migration_job_id: Optional[str] = None
    migration_selection: TableSelection = Field(default_factory=TableSelection)
    migration_selection_touched: bool = False
    # The cdc-stack that selection was taken from; None when the operator chose it. Left out
    # of the payload while None, so an older build still loads the snapshot.
    migration_selection_cdc_stack: Optional[str] = Field(
        default=None, exclude_if=lambda v: not v
    )
    migration_active_substep: Optional[str] = None
    # The prerequisite mode ("FULL_LOAD" / "CDC") that gated the most recent
    # started Full Load. The reports themselves are deliberately not persisted, so
    # the run-guard excuses an absent report once a run exists; this scopes that
    # excuse to the mode that actually cleared the gate, so switching the type to
    # add CDC afterwards does not inherit a Full-load-only pass. Optional/string
    # for compatibility: older snapshots lack it and restore as None, which keeps
    # the previous lenient behavior (never hard-blocks a reconnect).
    migration_prereq_gated_mode: Optional[str] = None
    # Selected migration type ("full_load_only" / "cdc_only" /
    # "full_load_and_cdc"). Optional/string for forward+backward compatibility:
    # older snapshots lack it and restore as the Full-load-only default.
    migration_type: Optional[str] = None
    # Whether the user EXPLICITLY chose that type (vs. still sitting on the
    # default). ``migration_type`` always has a value, so this is the only way to
    # tell the two apart; the journey header hides its migration-type banner until
    # a real choice exists. Older snapshots lack it and restore as False, which is
    # the safe direction (the banner reappears as soon as the type is re-picked).
    migration_type_chosen: bool = False
    # CDC pipeline state (Phase 5). All optional with defaults so snapshots
    # written before CDC persistence restore cleanly. The manual start-position
    # override (GTID / binlog file:position) and the oversized-LOB exclusions are
    # operator choices that must survive a restart; the connector names link the
    # session back to the deployed pipeline for live monitoring.
    # "auto" (gapless from watermark) or "manual" (explicit coordinates).
    cdc_start_mode: Optional[str] = None
    cdc_start_gtid: Optional[str] = None
    cdc_start_binlog_file: Optional[str] = None
    cdc_start_binlog_pos: Optional[int] = None
    # The Manual point's start-point fingerprints (table -> short digest, recorded by Fetch
    # current position for exactly the coordinates above), and whether a schema_only
    # resume found the stack's Debezium schema history missing (the next Start rebuilds
    # it). Additive and left OUT of the payload while empty/False, so a snapshot without
    # them still loads on an older build (this model is extra="forbid").
    cdc_start_fingerprints: dict[str, str] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    cdc_history_missing: bool = Field(default=False, exclude_if=lambda v: not v)
    # True when ``cdc_start_gtid`` was saved by a build that keeps a Manual GTID set only
    # with the binlog position it was read at (or typed with). 0.1.565 and earlier kept a
    # fetched set beside ANY position typed after the fetch and never seeded it; a later
    # build seeds it, and on a gtid_mode=ON source Debezium starts after it -- so an
    # unstamped set is dropped on restore (position and fingerprints kept). Left OUT of the
    # payload while False, like the fields above.
    cdc_start_gtid_bound: bool = Field(default=False, exclude_if=lambda v: not v)
    # LOB exclusions flattened to "table:column" strings (stable, sorted).
    cdc_lob_exclusions: list[str] = Field(default_factory=list)
    cdc_connector_names: list[str] = Field(default_factory=list)
    # The exclusion semantics the entries above were written under
    # (core.column_exclusion.EXCLUSION_SEMANTICS_VERSION). None = written before the NULL
    # overlay (or its classification was still pending): the entries are classified by
    # evidence of writes on restore.
    exclusion_semantics: Optional[int] = None
    # The entries classified legacy (omitted only, never ALTERed), "table:column" like
    # cdc_lob_exclusions; never re-derived once stamped.
    legacy_column_exclusions: list[str] = Field(default_factory=list)
    # True once the session used the overlay ledger (a table can owe a DEFAULT at cut
    # over even with no exclusion left). Cleared only by Start over.
    overlay_ledger_in_use: bool = False
    # While a restored pre-overlay session's classification is still pending: exactly the
    # entries that came from that old snapshot ("table:column"). An exclusion ticked since
    # is a new-semantics entry and must not become a legacy candidate on the next restore.
    # None = not pending (or a genuine pre-overlay snapshot, where every entry is one).
    pending_legacy_candidates: Optional[list[str]] = None
    # The exclusion RULES, for re-editing only (no loader reads them): the saved rule text
    # (None = never saved), the tables the rules unselected (provenance) and suggested
    # lines waiting for the popup.
    exclusion_rules_text: Optional[str] = None
    rule_excluded_tables: list[str] = Field(default_factory=list)
    exclusion_pending_rules: list[str] = Field(default_factory=list)
    # Rule-excluded tables re-ticked in the tree since the last Save (a deliberate override,
    # kept until the next Save so a reconnect does not turn it into drift).
    rule_reticked_tables: list[str] = Field(default_factory=list)
    # The in-flight (or just-finished) CDC lifecycle job (deploy-infra / start /
    # stop / delete) and which operation it is, so a reconnecting session can keep
    # showing that job's ordered stages instead of dropping them on a restart. The
    # job itself is reconciled by the JobManager on restore (a RUNNING one becomes
    # FAILED); persisting the id+kind lets the CDC card still render its stage
    # breakdown and terminal message. Optional/defaulted so older snapshots
    # restore cleanly.
    cdc_deploy_job_id: Optional[str] = None
    cdc_action_kind: Optional[str] = None
    # Start of the per-table CDC applied-ops (I/U/D) window -- the Full Load watermark
    # -- so a reconnecting session keeps counting only post-Full-Load events instead of
    # falling back to the metric's fixed trailing window (which includes prior CDC runs
    # on the same stack). Optional/defaulted so older snapshots restore cleanly.
    cdc_ops_window_start: Optional[datetime] = None
    # CDC infrastructure identity + inputs so a reconnecting session knows which
    # cdc-stack it owns and the VpcId/subnet inputs it deployed with. With these
    # restored, re-probing AWS (describe_stacks) recovers the live phase (Infra
    # ready / Streaming) instead of showing a blank Deploy form. Optional/defaulted
    # so older snapshots restore cleanly.
    cdc_stack_name: Optional[str] = None
    cdc_infra_inputs: dict[str, str] = Field(default_factory=dict)
    # What a CDC delete still has to clean up, per cdc-stack: the replication slot, the
    # source-credentials secret, a resource CloudFormation left behind. Kept across a restart
    # because the stack may be gone by then, and nothing else says that these remain. Names
    # and coordinates only, never a credential. Left OUT of the payload while empty.
    cdc_cleanup_records: dict[str, dict] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    # The DLQ read position, per CloudWatch log group. Held only in process memory before,
    # so a Fargate task replacement (or any app restart) left the rebuilt controller
    # cursor-less -- and a cursor-less first read can look back no further than its blind
    # window, permanently losing every quarantine older than that from the count a
    # cut-over decision turns on. Only the cursor is persisted, not the seen-id sets: with
    # the cursor restored there is no re-read of old events to de-duplicate, and the sets
    # are bounded at thousands of ids (snapshot bloat for no gain).
    cdc_dlq_cursor_ms: dict[str, int] = Field(default_factory=dict)
    # The per-table dead-letter LEDGER ({table: count, latest time, drift kinds}). The
    # restored cursor above stops a restarted session from re-reading old dead letters, and
    # the records themselves live only in memory -- so without this the cut-over gate would
    # forget every dead letter read before a restart (fail open). O(tables).
    cdc_dlq_ledger: dict[str, CdcDlqLedgerEntry] = Field(default_factory=dict)
    # Per log group, where the tool's continuous dead-letter coverage began (epoch ms). An
    # older snapshot has none; the rebuilt controller's coverage then starts at the restored
    # cursor, after the CDC start, so the gate reports the history as unconfirmed (fail
    # closed) until one full CHECKSUM run or a recorded waiver.
    cdc_dlq_read_from_ms: dict[str, int] = Field(default_factory=dict)
    # Re-keyed PostgreSQL tables whose REPLICA IDENTITY was read below FULL while CDC ran
    # (ui/cdc_replica_identity_gate.py): a DELETE lost then is never replayed, so the finding
    # must outlive a restart or Cut over would forget it. O(re-keyed tables). Cleared only by
    # Start over. An older snapshot has none (nothing was ever recorded).
    cdc_replica_identity_findings: dict[str, CdcReplicaIdentityFinding] = Field(
        default_factory=dict
    )
    # The DEPLOYED stack's re-keyed tables (table -> composite key columns: MessageKeyColumns
    # united with SinkKeyColumns), read on CDC discovery, so Validation and Cut over can scope
    # the re-check after a restore before Data Migration renders. None = unknown / no stack.
    cdc_deployed_message_key_columns: Optional[dict[str, list[str]]] = None
    # Captured tables whose SOURCE definition stopped matching the Step 1 inventory while CDC
    # ran (ui/cdc_catalog_drift_gate.py): a change no rejected row reveals, so the finding
    # must outlive a restart or Cut over would forget it. O(changed tables x 6 changes).
    # Cleared only by Start over. An older snapshot has none (nothing was ever recorded).
    cdc_catalog_drift_findings: dict[str, CdcCatalogDriftFinding] = Field(
        default_factory=dict
    )
    # Per captured table, a 16-hex digest of the baseline facts the re-check last compared
    # with, so a Step 1 re-run that changed a table's definition is noticed after a restart.
    cdc_catalog_drift_digests: dict[str, str] = Field(default_factory=dict)
    # Columns added to Aurora DSQL through Fix target schema ({table: {column: source catalog
    # type}}): part of the baseline, so the re-check does not report them as new drift.
    cdc_target_added_columns: dict[str, dict[str, str]] = Field(default_factory=dict)
    # The NON-SECRET Secrets Manager reference the operator authenticated the source with.
    # Not a credential (the password is never persisted), and without it a restored session
    # forgot the auth METHOD as well as the reference -- and the CDC deploy/teardown reads
    # it to decide whether the tool owns a secret it may delete.
    source_secret_id: Optional[str] = None
    # The operator's explicit "accept the quarantined rows and continue" decision, and the
    # gap size they signed off on. Held only in memory before, so a restored session came
    # back as if the decision had never been made: the panel reverted from "complete -- with
    # an accepted gap" to the amber issues alarm, and a re-run then raised
    # FullLoadIncompleteError, flipped the step to FAILED and SKIPPED the identity-sequence
    # sync the accepted path performs.
    full_load_quarantine_accepted: bool = False
    full_load_accepted_quarantine_rows: Optional[int] = None
    # Aurora DSQL's validation of each foreign key "Apply foreign keys" put in place (G142):
    # the VALIDATE job id, the job status and failure details last seen, and the orphan count
    # explaining a failure. The verdict is read back from the target by these ids, so it
    # survives a re-render, a Validation re-run and an app restart; Aurora DSQL forgets a
    # finished job after about 30 minutes. Left OUT of the payload while empty, so a snapshot
    # without it still loads on an older build (this model is extra="forbid").
    foreign_key_validation: list[ForeignKeyValidationJob] = Field(
        default_factory=list, exclude_if=lambda v: not v
    )
    # The unselected tables with a key into the migration that the same pass found absent
    # from Aurora DSQL and left out (nothing to re-create there), so Cut over's Finish still
    # waits for none of their keys after a restart. Left out of the payload while empty.
    foreign_key_absent_children: list[str] = Field(
        default_factory=list, exclude_if=lambda v: not v
    )
    # Non-secret target (Aurora DSQL) connection so a reconnecting session can
    # re-probe the cdc-stack phase WITHOUT the user re-entering the target first
    # (DSQL auth is IAM-token based, so endpoint + region are enough to describe).
    # The NON-SECRET source + target connection coordinates. Persisted so a
    # reconnecting/restarted session pre-fills the Connect form instead of a blank one
    # -- the user only re-enters the source PASSWORD (the one secret, kept in memory
    # only, Property 7). ``*_verified`` is deliberately NOT persisted: the user still
    # re-tests on Connect to confirm live access, but the workbench resumes. The sticky
    # workflow-unlock latch is persisted so restored steps stay navigable.
    target_endpoint: Optional[str] = None
    target_region: Optional[str] = None
    target_database: Optional[str] = None
    target_username: Optional[str] = None
    # Source connection coordinates. ``SourceConnectionConfig`` is by design safe to
    # serialize (the password is NOT on it -- it lives only in the in-memory
    # SecretValue), so host/port/database/username are as non-secret as the target's
    # above and are persisted for the same reason. ``source_type`` is the engine kind
    # ("mysql" / "postgres"). Optional/None on older snapshots -> Connect stays blank
    # for that field (unchanged behavior for pre-persistence snapshots).
    source_type: Optional[str] = None
    source_host: Optional[str] = None
    source_port: Optional[int] = None
    source_database: Optional[str] = None
    source_username: Optional[str] = None
    # Left out of the payload while False, so an older build still loads the snapshot.
    source_require_tls: bool = Field(default=False, exclude_if=lambda v: not v)
    # The source the Evaluation result was read from (``EvaluationResult.source_label``:
    # engine plus host:port/database, no credential) when it is NOT the connected source
    # above -- the operator switched host or database on Connect after evaluating. The
    # restore labelled the report with the live coordinates instead, which hid the
    # "describes another source" notice and named the wrong database in every export.
    # Left OUT of the payload while the two agree (the usual case), so a snapshot without
    # it still loads on an older build (this model is extra="forbid").
    evaluation_source_label: Optional[str] = Field(
        default=None, exclude_if=lambda v: not v
    )
    # ... and its ENGINE when that is not the connected one's (``source_type`` above): a
    # MySQL report restored under a PostgreSQL connection was re-graded by PostgreSQL
    # rules under its MySQL label. Left OUT of the payload otherwise, like the label.
    evaluation_source_type: Optional[str] = Field(
        default=None, exclude_if=lambda v: not v
    )
    # AI Assist preference (non-secret: a toggle + Bedrock model id/region, never a
    # credential). Persisted so a reconnecting session keeps the user's choice
    # instead of resetting the toggle to off on every restart. Optional/defaulted
    # so older snapshots restore as AI-off (the safe opt-in default).
    ai_assist_enabled: bool = False
    ai_assist_model_id: Optional[str] = None
    ai_assist_region: Optional[str] = None
    # The optional global AWS named PROFILE (a name, never a credential -- Property 7),
    # applied to every AWS client including Bedrock. Persisted alongside the AI
    # preference because restoring "AI on" WITHOUT it silently changed the credential
    # identity on resume: a session whose AI worked under a named profile came back
    # invoking Bedrock through the environment chain and every reply failed AccessDenied.
    # None on older snapshots (and for the env-chain default) -> unchanged behavior.
    aws_profile: Optional[str] = None
    # The persistent AI-assistant transcript (messages + active scope + open/closed),
    # so the conversation survives an app restart / crash -- not just a browser
    # refresh. Credential-free and row-data-free (Property 7); "Start over" deletes the
    # whole snapshot, so an intentional reset still clears it. None on older snapshots.
    ai_conversation: Optional[AiConversation] = None
    workflow_unlocked: bool = False
    # The workflow view the user was last looking at ("connect" or a WorkflowStep
    # value) so a reconnect reopens the same step instead of resetting to Connect.
    active_view: Optional[str] = None
    # Step 4 (Validation) last report + when it finished, so a reconnect reopens
    # the same result page instead of resetting to "Re-run" (mirrors the Evaluation
    # result restore). Credential-free by construction (counts / PK summaries /
    # SQLSTATE only -- Property 7). ``None`` until a validation has completed; the
    # restore surfaces a "restored as-of <time>; re-validate if the source changed"
    # note since a stored verdict can go stale as the source advances.
    validation_report: Optional[ValidationReport] = None
    validation_completed_at: Optional[datetime] = None
    # Tables in ``validation_report`` whose result came from a later per-table
    # re-check, and when that re-check finished. Persisted so the reconnected report
    # can still state that those rows are NEWER than the rest of the run -- without
    # them a merged report would silently read as one uniform comparison. Empty /
    # ``None`` for a report that was never partially re-checked (the usual case).
    validation_rechecked_tables: list[str] = Field(default_factory=list)
    validation_rechecked_at: Optional[datetime] = None
    # The CDC dead-letter gate's evidence for ``validation_report``: when the run started
    # and, per table, when a later re-check / the run's CHECKSUM pass started (overrides
    # only, so it stays compact), plus the operator's recorded waiver. An older snapshot has
    # none, which the gate reads as "compare time unknown" -- unproven, never resolved.
    validation_run_started_at: Optional[datetime] = None
    validation_compared_from: dict[str, datetime] = Field(default_factory=dict)
    # When a schema REPLACE last ran on each table: a comparison from before it may no longer
    # describe the table.
    validation_tables_recreated_at: dict[str, datetime] = Field(default_factory=dict)
    validation_cdc_dlq_waiver: Optional[CdcDlqWaiver] = None
    # The operator's recorded decision to cut over without CHECKSUM proof for re-keyed tables
    # whose REPLICA IDENTITY was below FULL earlier (scoped to each table's restore time).
    validation_cdc_replica_identity_waiver: Optional[CdcReplicaIdentityWaiver] = None
    # ...and for tables whose source schema changed while CDC ran (scoped to each table's
    # resolve time).
    validation_cdc_catalog_drift_waiver: Optional[CdcCatalogDriftWaiver] = None


class SessionStateStore(Protocol):
    """Durable store for :class:`SessionSnapshot` keyed by session id."""

    def save(self, snapshot: SessionSnapshot) -> None:
        """Persist (upsert) ``snapshot`` for its session."""

    def load(self, session_id: str) -> Optional[SessionSnapshot]:
        """Return the persisted snapshot for ``session_id``, or ``None``."""

    def delete(self, session_id: str) -> None:
        """Remove a session's persisted snapshot, if present."""

    def prune(self, keep_most_recent: int) -> list[str]:
        """Delete all but the ``keep_most_recent`` most recently saved sessions.

        Returns the ids of the snapshots that were deleted.
        """


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _snapshot_from_payload(payload: str, session_id: str) -> SessionSnapshot:
    """Validate a persisted snapshot, keeping it when its only problem is fields this build
    does not know -- saved by a later version (an image rolled back), or one since removed.

    The models are ``extra="forbid"``, so such a payload used to be discarded whole: a
    rollback started every session fresh and its next save overwrote the snapshot, losing
    the Evaluation result, the edited target DDL and the job, CDC and validation linkage.
    It is restored without those fields instead (their names are logged, never their
    values). Any other error is raised, and the caller ignores the snapshot as before.
    """
    try:
        return SessionSnapshot.model_validate_json(payload)
    except ValidationError as exc:
        errors = exc.errors(include_input=False, include_url=False)
        if any(error["type"] != "extra_forbidden" for error in errors):
            raise
    snapshot = SessionSnapshot.model_validate_json(payload, extra="ignore")
    unknown = {
        ".".join(str(part) for part in error["loc"] if not isinstance(part, int))
        for error in errors
    }
    _LOGGER.warning(
        "Session %s was saved by another version of the tool; restored it without the "
        "fields this version does not know: %s",
        session_id,
        ", ".join(sorted(unknown)),
    )
    return snapshot


class InMemorySessionStateStore:
    """A non-durable :class:`SessionStateStore` for tests (no disk)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._snapshots: dict[str, str] = {}

    def save(self, snapshot: SessionSnapshot) -> None:
        with self._lock:
            # Pop+set so the newest save is last (recency order for prune).
            self._snapshots.pop(snapshot.session_id, None)
            self._snapshots[snapshot.session_id] = snapshot.model_dump_json()

    def load(self, session_id: str) -> Optional[SessionSnapshot]:
        with self._lock:
            payload = self._snapshots.get(session_id)
        return SessionSnapshot.model_validate_json(payload) if payload else None

    def delete(self, session_id: str) -> None:
        with self._lock:
            self._snapshots.pop(session_id, None)

    def prune(self, keep_most_recent: int) -> list[str]:
        with self._lock:
            ids = list(self._snapshots.keys())
            to_delete = ids if keep_most_recent <= 0 else ids[:-keep_most_recent]
            for session_id in to_delete:
                self._snapshots.pop(session_id, None)
        return list(to_delete)


class SqliteSessionStateStore:
    """A SQLite-backed :class:`SessionStateStore` at a local file."""

    def __init__(self, path: str) -> None:
        """Open (creating if needed) the session-state database at ``path``."""
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS sessions ("
            "session_id TEXT PRIMARY KEY, "
            "payload TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        self._conn.commit()

    def save(self, snapshot: SessionSnapshot) -> None:
        payload = snapshot.model_dump_json()
        with self._lock:
            self._conn.execute(
                "INSERT INTO sessions (session_id, payload, updated_at) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(session_id) DO UPDATE SET "
                "payload = excluded.payload, updated_at = excluded.updated_at",
                (snapshot.session_id, payload, _now_iso()),
            )
            self._conn.commit()

    def load(self, session_id: str) -> Optional[SessionSnapshot]:
        """Return the persisted snapshot, or ``None`` when absent/unreadable.

        A snapshot that no longer validates must DEGRADE, not crash: with the exception
        propagating, the whole page build failed and the user was locked out of the tool
        rather than merely losing the restored progress. Mirrors the S3 store, which
        already warns and returns ``None``. A payload whose only problem is fields this
        build does not know (written by a newer build, or naming a field since removed)
        is restored without them (:func:`_snapshot_from_payload`).
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
        if not row:
            return None
        try:
            return _snapshot_from_payload(row[0], session_id)
        except Exception:  # noqa: BLE001 - unreadable snapshot: start fresh, don't crash
            _LOGGER.warning(
                "Could not parse persisted session %s; ignoring it", session_id,
                exc_info=True,
            )
            return None

    def delete(self, session_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM sessions WHERE session_id = ?", (session_id,)
            )
            self._conn.commit()

    def prune(self, keep_most_recent: int) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT session_id FROM sessions ORDER BY updated_at DESC"
            ).fetchall()
            keep = max(keep_most_recent, 0)
            to_delete = [row[0] for row in rows[keep:]]
            for session_id in to_delete:
                self._conn.execute(
                    "DELETE FROM sessions WHERE session_id = ?", (session_id,)
                )
            self._conn.commit()
        return to_delete

    def close(self) -> None:
        """Close the underlying connection (mainly for tests/teardown)."""
        with self._lock:
            self._conn.close()


class S3SessionStateStore:
    """An S3-backed :class:`SessionStateStore`: one JSON object per session.

    Durable across a Fargate **task replacement** (unlike :class:`SqliteSessionStateStore`,
    whose file lives on the task's EPHEMERAL disk and is lost on redeploy/restart),
    so a reconnecting browser resumes its workbench even after a new image is
    deployed. Stores only the non-secret :class:`SessionSnapshot` (Property 7 --
    source credentials are never in it). Reuses the tool's managed plugin bucket
    (deterministic per-account/region name, auto-provisioned), so it adds NO
    customer setup -- the same "the tool provisions its own S3" convenience the
    plugin/staging paths already use.

    Best-effort by design: a transient S3 / permission error is logged and never
    raised to the caller, so persistence degrades to "resume may not work" instead
    of breaking the live migration UI (the in-process session still functions).
    Concurrency: the control plane runs as a single task and boto3 clients are
    thread-safe, so only the lazy client build + one-time bucket ensure are guarded.

    ``background``: :meth:`save` only hands the snapshot to one writer thread, which
    serializes and uploads it. The UI saved on its event loop on every navigation and AI
    turn, re-serializing the whole Evaluation result and waiting for the PUT each time,
    which stalled every session's page. Saves of one session coalesce (only the newest
    is written); :meth:`load` reads a pending one; :meth:`delete` and :meth:`prune` wait
    for the writer first, so a Start over is never undone by a late upload.

    **Bucket ownership (fail closed).** The bucket's name is derived (the app template sets
    it to the managed plugin bucket's), so another account can own a bucket by that name.
    Every request asserts the caller's own account (``sts:GetCallerIdentity``, read once)
    as the bucket's owner (:class:`~dsql_migrator.core.s3_ownership.OwnedBucket`): a bucket
    another account owns gets no snapshot and gives none back (a reconnecting browser starts
    fresh rather than restoring what that account wrote), and the refusal is logged at ERROR,
    kept in :attr:`bucket_refusal` (the app shows it above every screen) and recorded in the
    activity log (at startup, by the prune), once for each kind of refusal, and the next save
    or prune checks the bucket again first. That holds for a bucket another account creates
    while the app runs, after this account's was deleted: the first 403 is checked with an
    owner-checked HeadBucket (``refusal_text``).
    """

    #: The setting that names this store's bucket (what a refusal of a bucket the
    #: operator named says to change).
    SETTING = "DSQL_MIGRATOR_SESSION_STATE_BUCKET"

    def __init__(
        self,
        bucket: str,
        *,
        region: Optional[str] = None,
        aws_profile: Optional[str] = None,
        prefix: str = "sessions/",
        s3_client: object = None,
        sts_client: object = None,
        background: bool = False,
    ) -> None:
        self._bucket = bucket
        self._region = region
        self._aws_profile = aws_profile
        self._prefix = prefix if prefix.endswith("/") else prefix + "/"
        self._lock = threading.Lock()
        self._client = s3_client  # injected in tests; else built lazily
        # The account that must own the bucket: sts:GetCallerIdentity of the same
        # credential context (``sts_client`` is the test seam), read once.
        self._owner = session_caller_account(aws_profile, region, sts_client=sts_client)
        self._owned: Optional[OwnedBucket] = None
        #: Why the bucket was last refused (another account owns it, this identity cannot
        #: reach it, or its account could not be read); ``None`` once it is usable.
        self.bucket_refusal: Optional[str] = None
        # The activity-log entries recorded since the bucket was last usable (one per kind of
        # refusal, see _log_refusal).
        self._recorded: set[str] = set()
        self._ensured = False
        self._background = background
        # session id -> its newest snapshot not yet uploaded, and the one being uploaded.
        self._pending: dict[str, SessionSnapshot] = {}
        self._inflight: Optional[tuple[str, SessionSnapshot]] = None
        self._writer_cv = threading.Condition()
        self._writer: Optional[threading.Thread] = None

    # -- internals --------------------------------------------------------- #
    def _s3(self):
        """Return the boto3 S3 client, building it lazily (benign build race)."""
        client = self._client
        if client is None:
            # Build through the shared session factory so this S3 client shares the
            # one credential context (profile-or-default chain) as every other AWS
            # client in the tool, instead of re-implementing that selection here.
            from dsql_migrator.core.aws_session import build_session

            client = build_session(self._aws_profile).client(
                "s3", region_name=self._region
            )
            self._client = client
        return client

    def _key(self, session_id: str) -> str:
        return f"{self._prefix}{session_id}.json"

    def _session_id_from_key(self, key: str) -> Optional[str]:
        if key.startswith(self._prefix) and key.endswith(".json"):
            return key[len(self._prefix) : -len(".json")]
        return None

    def _ops(self) -> OwnedBucket:
        """The bucket bound to the account that must own it: every request through it
        asserts that account (raises ``BucketOwnershipError`` while it cannot be read). The
        managed bucket when the configured name is its earlier name for this account and
        Region (:func:`~dsql_migrator.core.s3_provision.state_bucket`)."""
        owned = self._owned
        if owned is None:
            owned = state_bucket(self._s3(), self._bucket, self._owner.get(), self._region,
                                 setting=self.SETTING)
            self._owned = owned
        return owned

    def _bucket_name(self) -> str:
        """The bucket in use (the managed bucket's chosen name, once bound), for messages."""
        owned = self._owned
        return owned.name if owned is not None else self._bucket

    def _ensure_bucket(self) -> None:
        """Create the bucket if absent and confirm this account owns it (idempotent): a
        bucket another account owns raises ``BucketOwnershipError`` and is never used.
        Caller must hold ``_lock``."""
        if self._ensured:
            return
        self._ops().ensure(self._region)
        self._ensured = True
        self.bucket_refusal = None
        self._recorded.clear()

    def _log_refusal(self, message: str, exc: BaseException) -> bool:
        """Log ``exc`` at ERROR, with what to do about it, when it is the bucket being refused
        (``message`` says which call failed); ``False`` for any other error.

        Each kind of refusal is recorded in the activity log too, the first time it is met
        since the bucket was last usable: this identity's account could not be read (no
        request was sent), or S3 refused the bucket (at startup, the prune's; while the app
        runs, that of a bucket another account took over). So a bucket another account owns is
        recorded after an STS failure at startup as well. The next save or prune checks the
        bucket again (``_ensure_bucket``) instead of trusting the earlier check, so the bucket
        is used again once this account owns it.

        A bucket deleted while the app runs (NoSuchBucket) is checked again too: the managed
        bucket is then chosen again (an earlier-named one is never created again), and a
        bucket set by name is created again, as at startup."""
        if error_code(exc) == "NoSuchBucket":
            with self._lock:
                self._ensured = False
        refusal = refusal_text(exc, self._owned)
        if refusal is None:
            return False
        action = (
            "Session state is not saved: AWS account ID unreadable"
            if isinstance(exc, CallerAccountError)
            else "Session state is not saved: S3 bucket refused"
        )
        with self._lock:
            self._ensured = False
            first = action not in self._recorded
            self._recorded.add(action)
            self.bucket_refusal = refusal
        _LOGGER.error(
            "%s: session state is not saved to or restored from this bucket, so a "
            "reconnecting browser starts over after a restart. %s",
            message, refusal,
        )
        if first:
            log_activity(
                ActivityCategory.SYSTEM,
                action,
                status=ActivityStatus.FAILURE,
                detail=refusal,
            )
        return True

    @staticmethod
    def _is_absent(exc: Exception) -> bool:
        """True when an S3 error means the object/bucket simply does not exist."""
        code = ""
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            code = str(response.get("Error", {}).get("Code", ""))
        blob = f"{code} {exc}"
        return any(
            marker in blob
            for marker in ("NoSuchKey", "NoSuchBucket", "404", "Not Found")
        )

    # -- SessionStateStore protocol --------------------------------------- #
    def save(self, snapshot: SessionSnapshot) -> None:
        if not self._background:
            self._upload(snapshot)
            return
        with self._writer_cv:
            self._pending[snapshot.session_id] = snapshot
            if self._writer is None or not self._writer.is_alive():
                self._writer = threading.Thread(
                    target=self._drain, name="session-snapshot-writer", daemon=True
                )
                self._writer.start()
            self._writer_cv.notify_all()

    def _upload(self, snapshot: SessionSnapshot) -> None:
        try:
            # Serialize INSIDE the guard: SessionSnapshot has no validate_assignment,
            # so a caller that set a field post-construction could (in theory) make
            # model_dump_json raise -- and this store's contract is that save() never
            # raises to the caller (persistence is best-effort; the UI must not break).
            payload = snapshot.model_dump_json()
            with self._lock:
                self._ensure_bucket()
            self._ops().put(
                self._key(snapshot.session_id),
                payload.encode("utf-8"),
                ContentType="application/json",
            )
        except Exception as exc:  # noqa: BLE001 - best-effort; must never break the UI
            if not self._log_refusal(
                f"Could not persist session {snapshot.session_id} to "
                f"s3://{self._bucket_name()}",
                exc,
            ):
                _LOGGER.warning(
                    "Could not persist session %s to s3://%s (resume may not work "
                    "after a restart)",
                    snapshot.session_id,
                    self._bucket_name(),
                    exc_info=True,
                )

    def _drain(self) -> None:
        """The writer thread: upload each session's newest pending snapshot, in turn."""
        while True:
            with self._writer_cv:
                while not self._pending:
                    self._writer_cv.wait()
                session_id = next(iter(self._pending))
                snapshot = self._pending.pop(session_id)
                self._inflight = (session_id, snapshot)
            try:
                self._upload(snapshot)
            finally:
                with self._writer_cv:
                    self._inflight = None
                    self._writer_cv.notify_all()

    def flush(self, timeout: Optional[float] = None) -> bool:
        """Wait until every pending snapshot is uploaded; ``False`` on timeout -- logged with
        the sessions still unwritten (at exit they are lost, and nothing else says why a
        resumed session came back older)."""
        with self._writer_cv:
            done = self._writer_cv.wait_for(
                lambda: not self._pending and self._inflight is None, timeout=timeout
            )
            unwritten = sorted(
                {*self._pending, *([self._inflight[0]] if self._inflight is not None else [])}
            )
        if not done:
            _LOGGER.warning(
                "Session snapshots not uploaded to s3://%s within %ss: %s",
                self._bucket_name(), timeout, ", ".join(unwritten),
            )
        return done

    def _unwritten(self, session_id: str) -> Optional[SessionSnapshot]:
        """A snapshot of ``session_id`` saved but not uploaded yet (newest first)."""
        with self._writer_cv:
            pending = self._pending.get(session_id)
            if pending is None and self._inflight is not None and self._inflight[0] == session_id:
                pending = self._inflight[1]
        return pending

    def load(self, session_id: str) -> Optional[SessionSnapshot]:
        unwritten = self._unwritten(session_id) if self._background else None
        if unwritten is not None:
            try:  # a detached copy, as a read from S3 would give
                return SessionSnapshot.model_validate_json(unwritten.model_dump_json())
            except Exception:  # noqa: BLE001 - fall back to what S3 holds
                pass
        try:
            obj = self._ops().get(self._key(session_id))
            payload = obj["Body"].read().decode("utf-8")
        except Exception as exc:  # noqa: BLE001
            if self._log_refusal(
                f"Could not read session {session_id} from s3://{self._bucket_name()}", exc
            ):
                return None
            if not self._is_absent(exc):
                _LOGGER.warning(
                    "Could not read session %s from s3://%s",
                    session_id,
                    self._bucket_name(),
                    exc_info=True,
                )
            return None
        try:
            return _snapshot_from_payload(payload, session_id)
        except Exception:  # noqa: BLE001 - corrupt / incompatible snapshot
            _LOGGER.warning("Ignoring unreadable session snapshot %s", session_id)
            return None

    def delete(self, session_id: str) -> None:
        if self._background:
            with self._writer_cv:
                self._pending.pop(session_id, None)
                # An upload already under way would land after the DELETE.
                self._writer_cv.wait_for(
                    lambda: self._inflight is None or self._inflight[0] != session_id,
                    timeout=30,
                )
        try:
            self._ops().delete(self._key(session_id))
        except Exception as exc:  # noqa: BLE001 - best-effort
            if not self._log_refusal(
                f"Could not delete session {session_id} from s3://{self._bucket_name()}", exc
            ):
                _LOGGER.warning(
                    "Could not delete session %s from s3://%s",
                    session_id,
                    self._bucket_name(),
                    exc_info=True,
                )

    def prune(self, keep_most_recent: int) -> list[str]:
        if self._background:
            self.flush(timeout=30)  # the listing must see what was saved
        try:
            with self._lock:
                self._ensure_bucket()
            ops = self._ops()
            objects: list[tuple[str, datetime]] = []
            epoch = datetime.min.replace(tzinfo=timezone.utc)
            for page in ops.pages(self._prefix):
                for obj in page.get("Contents", []):
                    objects.append((obj["Key"], obj.get("LastModified") or epoch))
            # Newest first; keep the most-recent N, delete the older remainder.
            objects.sort(key=lambda kv: kv[1], reverse=True)
            keep = max(keep_most_recent, 0)
            deleted: list[str] = []
            for key, _ in objects[keep:]:
                ops.delete(key)
                session_id = self._session_id_from_key(key)
                if session_id is not None:
                    deleted.append(session_id)
            return deleted
        except Exception as exc:  # noqa: BLE001 - best-effort; skip pruning on error
            if not self._log_refusal(
                f"Could not prune sessions in s3://{self._bucket_name()}", exc
            ):
                _LOGGER.warning(
                    "Could not prune sessions in s3://%s", self._bucket_name(), exc_info=True
                )
            return []


__all__ = [
    "SessionSnapshot",
    "SessionStateStore",
    "InMemorySessionStateStore",
    "SqliteSessionStateStore",
    "S3SessionStateStore",
]
