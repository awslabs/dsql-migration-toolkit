# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CDC status / controller / deploy-formatting logic + shared job & error-log views (NiceGUI-free).

The heavy CDC status, network-probe, classification, teardown-planning, and
deploy-stage *formatting* logic lives here, apart from the NiceGUI render code.
Everything here is pure or read-only network I/O; nothing builds NiceGUI widgets.

Two things here are NOT CDC-specific but live here by COHESION, not by feature:

- ``_current_job`` -- the shared :class:`~dsql_migrator.core.job_manager.JobManager`
  snapshot accessor. Its primary user is this module (the teardown/status logic); the
  rest of the package imports it from here.
- The error-log *partitioning* views. Full Load and CDC share one error log, so
  ``full_load_error_records`` (the Full Load's own records) and ``cdc_dlq_records``
  (CDC's own) are two sides of the SAME split and both depend on
  ``is_cdc_error_record``. Keeping them together is what makes the Full Load error
  panel and the CDC DLQ panel add up to the whole log; splitting the FL readers into
  the FL engine would fragment that and drag a CDC predicate into the FL module.

The package ``__init__`` imports the names its render code resolves and re-exports
the ones its readers reach through ``dsql_migrator.ui.data_migration``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Mapping, NamedTuple, Optional, Sequence

_logger = logging.getLogger(__name__)

from dsql_migrator.core.cdc import (
    CDC_DEFAULT_STACK_NAME,
    ConnectorState,
    ConnectorStatus,
    build_cdc_status_view,
    cdc_expected_connector_names,
    stack_has_seeder_lambda,
    unescape_include_entry,
)
from dsql_migrator.core.cdc_stack_deployer import NOTHING_OFFERED
from dsql_migrator.core.dsql_metadata import parse_dsql_cluster_id
from dsql_migrator.core.job_manager import JobManager, JobNotFoundError
from dsql_migrator.core.msk_connect_controller import LAG_BUCKET_SECONDS
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.core.target_introspector import count_target_rows
from dsql_migrator.core.models import (
    LoadStatusView,
    MigrationJob,
    StepStatus,
)
from dsql_migrator.ui.connect import make_source_engine_factory
from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status

# Min seconds between render-time CDC discovery reads (describe_stacks +
# list_connectors). Re-renders within this window reuse the cached CDC state.
_CDC_DISCOVERY_THROTTLE_SECONDS = 5.0

# Pure formatters/view-models from the sibling submodule (NiceGUI-free).
from dsql_migrator.ui.data_migration._cdc_source_check import (
    cdc_stack_source,
    cluster_of_another_migration,
    own_cdc_source_block,
    stack_of_another_cluster,
    stack_writes_elsewhere,
)
from dsql_migrator.ui.data_migration._models import MigrationType, format_duration


def _current_job(
    job_manager: JobManager, job_id: Optional[str]
) -> Optional[MigrationJob]:
    """Return the current job snapshot for ``job_id``, or ``None`` if absent."""
    if job_id is None:
        return None
    try:
        return job_manager.get_status(job_id)
    except JobNotFoundError:
        return None


def _read_cdc_template_body() -> Optional[str]:
    """Read the canonical cdc-stack CloudFormation template, or None on failure."""
    from pathlib import Path

    # repo layout: <root>/deploy/cdc-stack/cdc-stack.yaml; this file is at
    # <root>/src/dsql_migrator/ui/data_migration/_status.py → parents[4] is the
    # repo root (data_migration is now a package, one level deeper than before).
    try:
        root = Path(__file__).resolve().parents[4]
        template = root / "deploy" / "cdc-stack" / "cdc-stack.yaml"
        return template.read_text(encoding="utf-8")
    except Exception:  # noqa: BLE001
        return None


# Per-operation terminal notice headers (kind -> (done_header, fail_header)) and
# bodies. The header carries the verdict ("… complete"/"… failed"); the body gives
# the next step. Rendered as AWS-style success/error notices.
_CDC_ACTION_NOUN = {
    "infra": ("Infrastructure deploy", "Infrastructure deploy"),
    "start": ("CDC start", "CDC start"),
    "stop": ("Stop CDC", "Stop CDC"),
    "delete": ("Delete infrastructure", "Delete infrastructure"),
}
_CDC_ACTION_TERMINAL = {
    "infra": (
        "Infrastructure is ready. Start CDC creates the connectors.",
        "See the log above. If the stack rolled back, use Delete CDC "
        "infrastructure before retrying.",
    ),
    "start": (
        "Connectors should appear in live status below.",
        "See the log above for the cause. The cdc-stack rolls back automatically; "
        "fix the cause and retry Start CDC.",
    ),
    "stop": (
        "Connectors removed. MSK and infrastructure are preserved.",
        "See the log above and retry.",
    ),
    "delete": (
        "The cdc-stack and its MSK/VPC resources were torn down.",
        "See the log above. You may need to delete the stack from the "
        "CloudFormation console.",
    ),
}


# How to remove a cdc-stack this session did not deploy: no Delete button here targets it, on
# the plan banner or on the CDC step.
FAILED_STACK_DELETE_ADVICE = (
    "Delete it in the CloudFormation console (a DELETE_FAILED stack usually needs 'Retain "
    "resources' on whatever is stuck). If it reads a PostgreSQL source, then drop its "
    "replication slot on that source: it keeps holding WAL."
)
OTHER_STACK_DELETE_ADVICE = (
    "That stack keeps billing meanwhile. If it is no longer needed, delete it from the "
    "session that created it. Or use Start over (at the bottom of the sidebar) and choose to "
    "delete all CDC infrastructure: that resets this session and deletes every cdc-stack it lists. Or "
    "delete it in the CloudFormation console and, if it reads a PostgreSQL source, drop its "
    "replication slot on that source yourself."
)


# Display labels per stage id, grouped by operation kind. Keys cover every
# chunk_id the four orchestration functions emit (see core/cdc_deployer.py).
_CDC_STAGE_LABELS = {
    "infra": {
        "check_existing": "Checking for existing stack",
        "validate_params": "Validating infrastructure parameters",
        "create_stack": "Submitting stack creation",
        "stack_create": "Creating infrastructure",
        "infra_ready": "Infrastructure ready",
    },
    "start": {
        "discover_stack": "Discovering cdc-stack",
        "validate_params": "Validating configuration",
        "fetch_bootstrap": "Fetching MSK bootstrap brokers",
        "submit_connectors": "Submitting the connectors (source + sink)",
        "stack_connectors": "Creating the CDC topics and both connectors",
        "connectors_running": "Waiting for connectors (source + sink)",
        "pipeline_running": "Pipeline running",
    },
    "stop": {
        "discover_stack": "Discovering cdc-stack",
        "submit_stop": "Submitting connector removal",
        "stack_stop": "Removing connectors",
        "connectors_gone": "CDC stopped",
    },
    "delete": {
        "discover_stack": "Discovering cdc-stack",
        "submit_delete": "Submitting stack deletion",
        "stack_delete": "Deleting infrastructure",
        "deleted": "Infrastructure deleted",
    },
}
# Shown under that stage while it runs.
CDC_MANY_TOPICS_HINT = (
    "The connectors create the CDC topics before they start. With many tables this takes a few "
    "minutes longer: Kafka creates about 250 partitions in 5 minutes."
)
_CDC_ACTION_TITLE = {
    "infra": "Deploy progress",
    "start": "Start CDC progress",
    "stop": "Stop CDC progress",
    "delete": "Delete progress",
}

# Rough per-stage time estimates (seconds), shown beside each stage so the user
# knows what to expect. From live stacks (core/cdc.py: CDC_DEPLOY_TIME, CDC_START_TIME).
# These are ballpark hints, not guarantees -- actual
# time varies with AWS provisioning and table count. Stages absent from a kind's
# map (or estimated at 0) show no hint.
_CDC_STAGE_ETA_SECONDS = {
    "infra": {
        # The first two stages were previously unestimated, so the total ETA
        # under-reported the wait. They upload the two bundled plugins (Debezium ~31 MiB +
        # DSQL sink ~11 MiB); already up-to-date objects are skipped, so this is the
        # cold-start estimate.
        "ensure_bucket": 10,
        "upload_plugins": 60,
        "check_existing": 5,
        "validate_params": 2,
        "create_stack": 10,
        # Almost all of it is the MSK Serverless cluster: 112 s typical, 203 s the longest
        # of 14 live stacks. A slower run overruns the hint.
        "stack_create": 3 * 60,
        "infra_ready": 2,
    },
    "start": {
        # MSK Connect creates both connectors at the same time, and the stack update ends
        # when both run: 320-355 s on live stacks. So the stage after it has nothing left to
        # wait for. With many tables it takes longer: CDC_MANY_TOPICS_HINT says why.
        "discover_stack": 5,
        "validate_params": 2,
        "fetch_bootstrap": 5,
        "submit_connectors": 10,
        "stack_connectors": 340,  # both connectors, which create the CDC topics
        "connectors_running": 5,
        "pipeline_running": 5,
    },
    "stop": {
        "discover_stack": 5,
        "submit_stop": 10,
        "stack_stop": 2 * 60,
        "connectors_gone": 5,
    },
    "delete": {
        "discover_stack": 5,
        "submit_delete": 10,
        "stack_delete": 5 * 60,
        "cleanup_secret": 5,
        "deleted": 2,
    },
}


def _format_eta_hint(seconds: int) -> str:
    """Return a short '~N min'/'~N sec' ETA hint for a stage, or '' for trivial."""
    if seconds <= 0 or seconds < 10:
        return ""  # sub-10s stages aren't worth a hint
    if seconds < 60:
        return f"~{seconds}s"
    minutes = round(seconds / 60)
    return f"~{minutes} min"
_CDC_DEPLOY_STAGE_STYLE = {
    "PENDING": ("radio_button_unchecked", "grey"),
    "IN_PROGRESS": ("hourglass_top", "primary"),
    "DONE": ("check_circle", "positive"),
    "FAILED": ("error", "negative"),
}


def _deploy_total_duration(job) -> str:
    """Return the whole operation's wall-clock duration (e.g. '4m 12s'), or ''.

    Derived from the chunk timestamps: earliest ``started_at`` to latest
    ``finished_at`` across all stages. Returns '' when timings are unavailable
    (e.g. an interrupted-then-restored job with no reliable start/finish).
    """
    starts = [c.started_at for c in job.chunks if getattr(c, "started_at", None)]
    ends = [c.finished_at for c in job.chunks if getattr(c, "finished_at", None)]
    if not starts or not ends:
        return ""
    seconds = (max(ends) - min(starts)).total_seconds()
    return format_duration(seconds) if seconds >= 0 else ""


# Non-ASCII punctuation that some monospace fonts lack a glyph for (rendered as a
# tofu box in the deploy log). Mapped to safe ASCII equivalents at render time.
_LOG_GLYPH_FALLBACKS = {
    "…": "...",  # … horizontal ellipsis
    "—": "-",   # — em dash
    "–": "-",   # – en dash
    "‘": "'",   # ‘ left single quote
    "’": "'",   # ’ right single quote
    "“": '"',   # " left double quote
    "”": '"',   # " right double quote
    " ": " ",   # non-breaking space
}


def _ascii_log(message: str) -> str:
    """Replace non-ASCII punctuation in a deploy-log message with ASCII fallbacks.

    The deploy log renders in a monospace ``ui.code`` block; on some systems that
    font has no glyph for characters like the em-dash or ellipsis, so they show as
    a missing-glyph box. Substituting plain ASCII keeps the log readable everywhere
    without changing the meaning.
    """
    for fancy, plain in _LOG_GLYPH_FALLBACKS.items():
        if fancy in message:
            message = message.replace(fancy, plain)
    return message


def _migration_status_tables(migration_state, job_manager) -> list[str]:
    """The table names to show in the per-table migration-status view.

    Prefers the Full Load job's chunk ids (the tables actually migrated) -- the
    authoritative set across Full Load + CDC -- narrowed to the ones still selected when a
    Full load + CDC set dropped tables after its load (G16: those are neither captured nor
    counted, so their exact target COUNT(*) and CDC metric reads are skipped too). But CDC
    commonly runs WITHOUT a Full Load job in this session (reconnected to an
    already-running pipeline, or a CDC-only run), so fall back to the tables reconciled
    from the live stack's config. Without this fallback the per-table view -- and its
    scan-free CDC metrics (net rows, stream lag, and the live lag chart, all scoped to this
    set) -- would be empty even while the pipeline is actively streaming. ``[]`` only when
    neither the job nor a reconciled set is known.
    """
    from dsql_migrator.ui.data_migration._models import narrowed_record_names

    job = _current_job(job_manager, migration_state.job_id)
    if job is not None:
        narrowed = narrowed_record_names(migration_state, job)
        return narrowed if narrowed is not None else [c.chunk_id for c in job.chunks]
    return list(getattr(migration_state, "cdc_reconciled_table_names", []) or [])


def _single_int_pk_by_table(inventory, table_names) -> dict[str, str]:
    """Map each table to its single integer-PK column, for the watermark compare.

    Only single-column PKs qualify (a MAX over a composite key is meaningless for
    a high-water comparison); tables without one map to "" (skipped by the max-PK
    readers). Read from the source inventory's TableDef.primary_key. Pure.
    """
    out: dict[str, str] = {name: "" for name in table_names}
    if inventory is None:
        return out
    by_name = {t.name: t for t in getattr(inventory, "tables", [])}
    for name in table_names:
        tbl = by_name.get(name)
        pk = list(getattr(tbl, "primary_key", []) or []) if tbl is not None else []
        if len(pk) == 1:
            out[name] = pk[0]
    return out


def _refresh_pg_slot_health(migration_state, source_config, connection) -> None:
    """Read the PostgreSQL replication slot's WAL health onto ``migration_state``.

    PostgreSQL-only and best-effort: reuses the already-open read-only source
    ``connection`` to read ``pg_replication_slots`` for this session's CDC slot, and stores
    the :class:`SlotHealth` (or None) via :meth:`set_cdc_slot_health`. A MySQL source
    (dialect returns None) or any failure leaves it None. Never raises -- it must not
    disturb the row-count read.

    Resolves the slot name the way every other PostgreSQL path does -- the DEPLOYED
    ``PgSlotName`` first, the name derived from this session's stack name only as a
    fallback (compare ``cdc_postgres.dispatch_source_config`` and
    ``cdc_deployer._drop_pg_source_replication``). The derived name embeds a hash of the
    stack name, so deriving it unconditionally meant that after the stack name drifted the
    read looked for a slot that never existed, ``exists=False``, and the WAL-pressure
    panel silently vanished -- for a live, healthy slot that was accumulating WAL.

    The empty-name guard is defensive only: ``cdc_stack_name`` defaults to
    ``CDC_DEFAULT_STACK_NAME``, so in the running app there is always a name to derive
    from. It exists so that if that ever stops being true the result is left ``None``
    ("not known") instead of probing a guessed name, whose absence would be
    indistinguishable from a real slot having been lost.
    """
    try:
        from dsql_migrator.core.models import SourceType

        if getattr(source_config, "source_type", None) is not SourceType.POSTGRES:
            migration_state.set_cdc_slot_health(None)
            return
        from dsql_migrator.core.cdc_pg_slot import pg_slot_name
        from dsql_migrator.core.source_dialect import dialect_for

        slot = (getattr(migration_state, "cdc_deployed_slot_name", None) or "").strip()
        if not slot:
            stack_name = (getattr(migration_state, "cdc_stack_name", None) or "").strip()
            slot = pg_slot_name(stack_name) if stack_name else ""
        if not slot:
            migration_state.set_cdc_slot_health(None)
            return
        dialect = dialect_for(SourceType.POSTGRES)
        migration_state.set_cdc_slot_health(
            dialect.read_replication_slot_health(connection, slot)
        )
    except Exception:  # noqa: BLE001 - best-effort; never disturb the counts read
        pass


def _autocommit(connection):
    """``connection`` in autocommit (each read its own transaction), or as it is when it
    cannot be (a test double)."""
    try:
        return connection.execution_options(isolation_level="AUTOCOMMIT")
    except Exception:  # noqa: BLE001 - keep the shared transaction
        return connection


def _fetch_migration_row_counts(migration_state, session, table_names, inventory=None):
    """Read the source row ESTIMATE, the exact target ``COUNT(*)``, and ``MAX(pk)`` per table.

    BLOCKING, read-only. The source side is deliberately NOT a ``COUNT(*)``: a scan-free
    catalog estimate (see below) plus an index-only ``MAX(pk)``, because this runs on an
    operator click against a live production source. Only the TARGET is counted exactly.

    Runs on a worker thread (the caller uses ``run.io_bound``). Source uses the
    same read-only source engine the loader uses; target uses the DSQL IAM
    connector. The ``MAX(pk)`` per side is the stream high-water mark: comparing
    them tells whether CDC's leading edge has caught up (no lag) independently of
    the row COUNT, so a mid-stream gap is distinguishable from a lagging stream.
    Either side degrades to all-``None`` on failure so the view still renders.
    Returns ``(source_counts, target_counts, source_max_pk, target_max_pk, now,
    source_available)`` -- ``source_available`` is False when the source could not
    be read (no connection/password after a restore), so the UI can explain why
    the source columns are blank rather than showing a misleading dash.
    """
    from datetime import datetime, timezone

    source_counts: dict[str, Optional[int]] = {name: None for name in table_names}
    target_counts: dict[str, Optional[int]] = {name: None for name in table_names}
    source_max_pk: dict[str, Optional[int]] = {name: None for name in table_names}
    target_max_pk: dict[str, Optional[int]] = {name: None for name in table_names}
    pk_by_table = _single_int_pk_by_table(inventory, table_names)
    # Whether the source side could be read at all. Credentials are never persisted
    # (Property 7), so after a session restore the source connection/password may be
    # gone even though the target (IAM, no password) still works -- in that case the
    # source columns stay blank and the UI must say WHY (re-enter the source
    # connection), instead of silently showing a dash that looks like a bug.
    source_available = False
    stats_at: dict = {}
    # Stamped BEFORE the reads: the marks may not claim to cover a change applied while
    # they were read (they are compared with the last lag datapoint's time).
    fetched_at = datetime.now(timezone.utc)
    # Source side (MySQL): a scan-free row ESTIMATE (information_schema) + an
    # index-only MAX(pk). Both are negligible-load even on large-scale tables, so the
    # consistency view never runs a COUNT(*) full scan against the live production
    # source. The estimate is a baseline (can drift under heavy writes); Validation
    # (Step 4) does the exact COUNT(*)/checksum reconciliation when needed.
    try:
        from sqlalchemy import text  # noqa: F401 - ensure SQLAlchemy present
        from dsql_migrator.core.watermark import estimate_source_rows, max_pk_source

        source_config = getattr(session, "source_config", None)
        has_password = getattr(session, "source_password", None) is not None
        if source_config is not None and session.has_source() and has_password:
            # Thread the SOURCE-engine dialect so the scan-free estimate + max-PK reads use
            # PostgreSQL SQL (pg_class.reltuples, double-quoted idents) for a PG source, not
            # the MySQL default (information_schema.table_rows, backticks). Without it these
            # reads raise on PG and the broad `except` below silently returns None -- the
            # CDC-convergence monitor goes blind and could green-light a premature cutover.
            from dsql_migrator.core.source_dialect import dialect_for

            dialect = dialect_for(source_config.source_type)
            engine_factory = make_source_engine_factory(session.source_password)
            engine = engine_factory(source_config)
            # Disposed on every exit: a QueuePool engine left to the GC kept its pooled
            # connection to the (production) source open after every Refresh click.
            try:
                with engine.connect() as connection:
                    # Autocommit, so one refused read cannot fail the ones after it: a table
                    # whose row-level security refuses this user (row_security = off makes
                    # PostgreSQL raise rather than filter) failed its MAX(pk) inside one shared
                    # transaction, which every later table's MAX(pk) and the slot-health read
                    # then found ABORTED -- the WAL-retention panel disappeared with them.
                    connection = _autocommit(connection)
                    # MySQL 8.0+: the estimate from InnoDB, not the statistics cache (up to a
                    # day old), as the Full Load reads its own; nothing is sent to 5.7.
                    dialect.prepare_estimate_session(connection)
                    source_counts = estimate_source_rows(connection, list(table_names), dialect)
                    source_max_pk = max_pk_source(connection, pk_by_table, dialect)
                    # PostgreSQL CDC only: piggyback the source read-only connection to read
                    # the replication slot's WAL-retention health (a cheap pg_replication_slots
                    # SELECT), so the monitor can warn about WAL pressure before the source
                    # disk fills. Best-effort; MySQL's dialect returns None (no slot).
                    _refresh_pg_slot_health(migration_state, source_config, connection)
                    # How old each estimate is (PostgreSQL: last ANALYZE/VACUUM stamps via the
                    # per-OID statistics functions -- no scan). Kept the LAST read on this
                    # connection, for a connection that could not be made autocommit (a failed
                    # statement then leaves the transaction ABORTED for the reads after it).
                    # Display-only, so it can never cost the counts either.
                    try:
                        stats_at = dict(dialect.estimate_stats_at(connection, list(table_names)))
                    except Exception:  # noqa: BLE001 - display metadata only
                        stats_at = {}
            finally:
                engine.dispose()
            source_available = True
    except Exception:  # noqa: BLE001 - read-only best effort; keep None on failure
        pass
    # ALWAYS replaced, including with {} when the source could not be read this time: the
    # counts view then falls back to the Full Load watermark figure, and keeping the previous
    # refresh's ANALYZE times would date that different figure with a time it never had.
    migration_state.set_source_estimate_stats_at(stats_at)
    # Target side (DSQL): IAM connector, exact COUNT(*) + MAX(pk) per table.
    try:
        from dsql_migrator.core.target_introspector import max_pk_target

        target_config = getattr(session, "target_config", None)
        if target_config is not None and session.has_target():
            connector = DsqlConnector(
                target_config, aws_profile=getattr(session, "aws_profile", None)
            )
            target_counts = count_target_rows(
                list(table_names), connection_factory=connector.connect
            )
            target_max_pk = max_pk_target(
                pk_by_table, connection_factory=connector.connect
            )
    except Exception:  # noqa: BLE001 - read-only best effort
        pass
    return (
        source_counts,
        target_counts,
        source_max_pk,
        target_max_pk,
        fetched_at,
        source_available,
    )


def _cdc_status_view(migration_state, job_manager) -> Optional[LoadStatusView]:
    """Return the current CDC :class:`LoadStatusView`, or ``None`` if unavailable.

    The view is rebuilt by the CDC poller from the controller's read-only signals
    and stored on the session-scoped ``migration_state`` (not on ``MigrationJob``,
    which is a durable ``extra="forbid"`` model). Until a controller is wired and
    a poll has run there is no signal, so the live panels are skipped. Defensive:
    any access error degrades to ``None`` so the screen still renders.
    """
    view = getattr(migration_state, "cdc_status_view", None)
    return view if isinstance(view, LoadStatusView) else None


def _filter_mine(raw_connectors, stack_name: str) -> list[str]:
    """Return only the connector names this tool's cdc-stack would create.

    Scopes region-wide ``list_connectors()`` output down to the two names a
    cdc-stack with ``stack_name`` deploys (``cdc_expected_connector_names``), so
    an unrelated connector in the same account/region is never mistaken for "my
    CDC". Returns names in data-flow order (source, then sink) for the ones found
    -- so a partial deploy (only the source up yet) is reported honestly. Pure.
    """
    expected = cdc_expected_connector_names(stack_name)
    present = {
        c.get("connectorName")
        for c in raw_connectors
        if c.get("connectorName")
    }
    return [name for name in expected if name in present]


def _running_mine(raw_connectors, stack_name: str) -> list[str]:
    """Return my detected connectors whose MSK ``connectorState`` is ``RUNNING``.

    MSK Connect reports a connector as ``CREATING``/``UPDATING`` for ~10-20 min
    while it provisions, then ``RUNNING`` once it is actually streaming. The
    lifecycle card uses this (vs :func:`_filter_mine`, which only checks
    existence) so a still-provisioning sink is shown as "Provisioning" rather than
    a misleading "Streaming". In data-flow order; pure (no AWS I/O of its own).
    """
    expected = cdc_expected_connector_names(stack_name)
    running = {
        c.get("connectorName")
        for c in raw_connectors
        if c.get("connectorName")
        and str(c.get("connectorState", "")).upper() == "RUNNING"
    }
    return [name for name in expected if name in running]


# CloudFormation statuses a discovered cdc-stack must NOT be offered for "attach".
# Attaching points the session at a stack and re-reads its live state, so it only makes
# sense for a stack that is (or can become) a working pipeline. A half-deleted or
# rolled-back stack is the opposite: its resources are partly gone, so streaming from it
# is impossible -- and offering "Attach" hides the real problem, which is that MSK/NAT
# may still be BILLING with no session tracking it. These need cleanup, not adoption.
# Not UPDATE_ROLLBACK_COMPLETE: the rollback of a failed UPDATE restores the whole stack, and
# after a failed connector update its pipeline typically streams on.
_UNATTACHABLE_STACK_STATUSES = frozenset(
    {
        "DELETE_FAILED",
        "DELETE_IN_PROGRESS",
        "ROLLBACK_COMPLETE",
        "ROLLBACK_FAILED",
        "ROLLBACK_IN_PROGRESS",
        "CREATE_FAILED",
        "UPDATE_FAILED",
        "UPDATE_ROLLBACK_FAILED",
        "UPDATE_ROLLBACK_IN_PROGRESS",
    }
)


def settled_teardown_banner_state(status: Optional[str]) -> Optional[str]:
    """Banner state for a teardown whose JOB has settled, from the last probed status.

    ``None`` means the stack is gone / clean and the banner should clear. Otherwise:

    * ``"running"`` -- the stack is still ``*_IN_PROGRESS``. The job ending is not the
      same as the stack being gone (a job can time out, or be reconciled after a
      restart, while CloudFormation is still working), and ``stack_status_needs_cleanup``
      is True for the in-flight statuses too -- so a delete that was simply still running
      was announced as "CDC teardown failed - action needed".
    * ``"failed"`` -- a terminal state that needs an operator action.

    Extracted from the banner getter so this one decision is testable: inside the closure
    the wrong branch was unreachable from any test.
    """
    if not stack_status_needs_cleanup(status):
        return None
    return "running" if _is_inflight_stack_status(status) else "failed"


def split_cleanup_by_progress(
    needs_cleanup: "Sequence[tuple[str, str]]",
) -> "tuple[list[tuple[str, str]], list[tuple[str, str]]]":
    """Split a needs-cleanup list into ``(in_flight, terminal)`` by stack status.

    ``_UNATTACHABLE_STACK_STATUSES`` deliberately mixes two very different things: a
    stack that is being torn down RIGHT NOW (``DELETE_IN_PROGRESS`` and the rollback
    ``*_IN_PROGRESS`` states) and one that is stuck and will not clear on its own
    (``DELETE_FAILED`` / ``ROLLBACK_COMPLETE`` / ``CREATE_FAILED`` / ...). Both are
    correctly un-attachable, so folding them was right for that decision -- but the copy
    that followed diagnosed BOTH as "a previous teardown did not finish" and recommended
    'Retain resources' in the CloudFormation console. For a delete that is simply still
    running that is wrong twice over: it is not a
    failure, and the recommended remedy would abandon live resources that are about to
    be removed cleanly -- the opposite of the stated goal of stopping the billing.

    Pure; preserves input order within each bucket.
    """
    in_flight: "list[tuple[str, str]]" = []
    terminal: "list[tuple[str, str]]" = []
    for name, status in needs_cleanup:
        (in_flight if _is_inflight_stack_status(status) else terminal).append(
            (name, status)
        )
    return in_flight, terminal


def stack_status_needs_cleanup(status: Optional[str]) -> bool:
    """True when a cdc-stack is in a state that leaves resources needing cleanup.

    A teardown JOB finishing is not the same as the STACK being gone: a delete can end
    in ``DELETE_FAILED`` (typically network interfaces that still hold the subnets), and a
    job record can vanish with an app restart. In both cases the cross-view banner used
    to go silent while the leftover Amazon MSK / NAT kept BILLING with nothing in the UI
    saying so. This lets the banner stay on the (cached) stack status instead of only
    the job's. A Stop that CloudFormation rolled back (``UPDATE_ROLLBACK_COMPLETE``) stopped
    nothing, so it counts here although the stack itself is whole. Pure.
    """
    current = str(status or "").upper()
    return current in _UNATTACHABLE_STACK_STATUSES or current == "UPDATE_ROLLBACK_COMPLETE"


def teardown_stack_confirmed_gone(deployer, stack_name: Optional[str]) -> bool:
    """True ONLY when CloudFormation DEFINITIVELY reports the stack does not exist.

    Self-heal for the stale "CDC teardown failed" banner: after a DELETE_FAILED the
    marker is kept (job record / cached status both frozen at failed), so if the
    operator finishes the cleanup out of band (e.g. terminates the ENI-pinning
    bastion and re-runs delete-stack from the CLI) nothing in the UI ever re-reads
    the live stack, and the banner lingers forever.

    Reuses the existing read-only ``describe_stack_or_none`` probe (the same
    ``cloudformation:DescribeStacks`` read behind the restored-session re-verify
    notice), which returns ``None`` only for a true does-not-exist and RAISES on any
    unexpected/permission/throttle error. This helper is deliberately conservative:
    it returns ``True`` (safe to clear the failed banner) ONLY on that definitive
    ``None``. A stack still present in ANY state (including ``DELETE_FAILED``), a
    missing deployer/stack name, or ANY error -> ``False`` (keep the banner), so a
    real, still-billing failure is never wrongly cleared. Pure aside from the one
    injected read.
    """
    if deployer is None or not stack_name:
        return False
    try:
        return deployer.describe_stack_or_none(stack_name) is None
    except Exception:  # noqa: BLE001 - any ambiguous/errored read keeps the banner
        return False


def cdc_attach_scope_mismatch(
    streamed_tables: "Sequence[str]", loaded_tables: "Sequence[str]"
) -> "list[str]":
    """Return the loaded tables a candidate stack does NOT stream, sorted; ``[]`` if fine.

    Attaching points the session at a live pipeline and, because the pipeline is streaming,
    promotes Data Migration to ``DONE`` and unlocks Validation. That is only sound when the
    pipeline actually covers what this session loaded. A stack streaming a DIFFERENT table
    set (e.g. ``ecommerce_demo.*`` while this session loaded ``ecommerce.*``) would leave
    every loaded table with no CDC at all -- silently losing every source change after the
    watermark -- while the UI reported the migration as complete and let the operator
    proceed to cut over.

    Asymmetric on purpose. Tables the stack streams but this session did NOT load are NOT
    a mismatch: the pipeline is simply broader (it may serve another table set in parallel),
    and nothing this session owns is left uncovered. Only the reverse -- a loaded table the
    pipeline ignores -- is a real gap.

    Returns ``[]`` when either side is unknown (an un-probed stack has no
    ``TableIncludeList``; a session with no confirmed selection has nothing to check), so
    this only blocks a mismatch it can actually prove. Comparison is case-insensitive on
    the qualified ``schema.table`` name, matching how the connector's
    ``table.include.list`` is written.
    """
    streamed = {str(name).strip().lower() for name in streamed_tables if str(name).strip()}
    loaded = [str(name).strip() for name in loaded_tables if str(name).strip()]
    if not streamed or not loaded:
        return []
    return sorted(name for name in loaded if name.lower() not in streamed)


def cdc_attach_scope_tables(migration_state) -> "list[str]":
    """The tables an attach candidate must stream: this session's selection, but not one taken
    from another cdc-stack while no Full Load ran -- nothing was loaded and no table was
    chosen, so it must not hold the attach. Pure."""
    if (
        getattr(migration_state, "selection_cdc_stack", None) is not None
        and getattr(migration_state, "job_id", None) is None
    ):
        return []
    return list(migration_state.selection.selected_tables)


def cdc_teardown_stack_names(
    *,
    own_stack_name: "Optional[str]",
    stack_phase: "Optional[str]",
    connector_names: "Sequence[str]" = (),
    other_stacks: "Sequence[tuple[str, str]]" = (),
) -> "list[str]":
    """The names of the cdc-stacks that exist, as Start over lists them, in order.

    Start over previously resolved a SINGLE name and adopted a discovered stack only when
    there was exactly one: with two or more it fell back to this session's own name, which in
    that branch does not exist -- so the delete found nothing, and the operator was left with
    MSK / NAT billing and a success toast. Which of them a teardown acts on is the
    operator's choice (:func:`listed_cdc_stacks` says whose each one is).

    ``own_stack_name`` is included when this session actually targets a live stack --
    i.e. the probe found a non-``absent`` phase, or connectors exist under that name.
    Discovered stacks under other names (``other_stacks``) follow, de-duplicated and
    order-stable. Pure.
    """
    names: list[str] = []
    own = (own_stack_name or "").strip()
    own_is_live = (stack_phase is not None and stack_phase != "absent") or bool(
        [n for n in connector_names if n]
    )
    if own and own_is_live:
        names.append(own)
    for name, _status in other_stacks:
        candidate = str(name).strip()
        if candidate and candidate not in names:
            names.append(candidate)
    return names


class ListedCdcStack(NamedTuple):
    """A cdc-stack of the Region, as Start over lists it."""

    name: str
    cluster: str  # the id of the Aurora DSQL cluster it writes to; "" when not read
    source: str  # the source database it reads; "" when not known
    ours: bool  # it writes to the cluster this session is connected to


def listed_cdc_stacks(
    names: "Sequence[str]",
    *,
    clusters: "Mapping[str, str]",
    sources: "Mapping[str, object]",
    cluster_id: "Optional[str]",
) -> "list[ListedCdcStack]":
    """``names`` with what each stack replicates, and whether it is this session's.

    The target cluster decides that, not the name: the default stack name is the same in
    every copy of the app, so a stack with this session's name can belong to another
    migration. A stack that was not read, and every stack while no target is connected
    (``cluster_id`` ``None``), is not this session's. Pure."""
    connected = (cluster_id or "").strip().lower()
    listed: list[ListedCdcStack] = []
    for name in names:
        cluster = clusters.get(name, "")
        listed.append(
            ListedCdcStack(
                name=name,
                cluster=cluster,
                source=getattr(sources.get(name), "label", ""),
                ours=bool(cluster) and cluster == connected,
            )
        )
    return listed


def next_unfinished_teardown(
    job_manager: JobManager, queue: "Sequence[tuple[str, str]]"
) -> "Optional[tuple[str, str, int, int]]":
    """The teardown the banner should follow, as ``(job_id, stack, index, total)``.

    ``queue`` is every ``(job_id, stack)`` one Start-over teardown launched, in order.
    Returns the FIRST entry still PENDING/RUNNING, with its 1-based position and the
    queue length so the banner can say "2 of 3" -- or ``None`` when every entry has
    settled (the caller then clears the marker).

    Needed because the durable marker is a single slot: it was claimed by the first stack
    and never re-pointed, so the banner vanished as soon as that stack finished even
    though the others were still deleting -- MSK / NAT still billing, nothing on screen.
    A job unknown to the manager (record pruned / lost across a restart) counts as
    settled, matching how the single-stack path already treats it.

    Pure apart from the JobManager status reads.
    """
    entries = [(str(j), str(s)) for j, s in (queue or []) if j]
    total = len(entries)
    for index, (job_id, stack) in enumerate(entries, start=1):
        job = _current_job(job_manager, job_id)
        if job is not None and getattr(job, "status", None) in ("PENDING", "RUNNING"):
            return job_id, stack, index, total
    return None


def teardown_queue_progress(
    queue: "Sequence[tuple[str, str]]", job_id: "Optional[str]"
) -> "Optional[tuple[int, int]]":
    """``(position, total)`` of ``job_id`` in a multi-stack teardown queue, else ``None``.

    Returns ``None`` for a single-stack teardown (nothing to disambiguate) or a job that is
    not in the queue. The banner names ONE stack, so without this a multi-stack teardown
    read as if that stack were the only one -- and appeared to finish early while the rest
    were still deleting and still billing. Pure.
    """
    entries = [(str(j), str(s)) for j, s in (queue or []) if j]
    if len(entries) <= 1 or not job_id:
        return None
    for index, (queued_job, _stack) in enumerate(entries, start=1):
        if queued_job == str(job_id):
            return index, len(entries)
    return None


def finished_teardown_stacks(
    queue: "Sequence[tuple[str, str]]", tracked_stack: "Optional[str]"
) -> "list[str]":
    """Every stack a just-finished teardown covered, for the completion notice.

    Prefers the full queue (a multi-stack teardown surfaced only the tracked stack, so the
    notice would have understated what was torn down) and falls back to the single tracked
    stack. Pure.
    """
    from_queue = [str(s) for _job, s in (queue or []) if s]
    if from_queue:
        return from_queue
    return [str(tracked_stack)] if tracked_stack else []


def cdc_teardown_plan(
    stack_names: "Sequence[str]",
    *,
    cleanup_secret: bool,
    without_secret: Optional[str] = None,
) -> "list[tuple[str, bool]]":
    """Per-stack teardown plan: ``[(stack_name, cleanup_secret), ...]``.

    One entry per stack the operator chose.

    ``cleanup_secret`` applies to every stack: the source-credentials secret is named for its
    stack (``core.secrets.cdc_source_secret_name``), and CloudFormation does not own it.
    ``without_secret``: the session's own stack when its source uses a secret of the
    operator's, so the tool made none for it. Pure.
    """
    plan: list[tuple[str, bool]] = []
    for name in stack_names:
        cleaned = str(name).strip()
        if not cleaned:
            continue
        plan.append((cleaned, cleanup_secret and cleaned != without_secret))
    return plan


def split_attachable_stacks(
    stacks: "Sequence[tuple[str, str]]",
) -> "tuple[list[tuple[str, str]], list[tuple[str, str]]]":
    """Split discovered cdc-stacks into ``(attachable, needs_cleanup)``.

    ``needs_cleanup`` holds stacks in a failed/rolled-back/deleting state
    (:data:`_UNATTACHABLE_STACK_STATUSES`). Offering "Attach to <stack>" for those was
    actively harmful: a ``DELETE_FAILED`` stack cannot stream (its resources are partly
    gone), so attaching produces a dead session -- while the real, urgent fact is that
    its MSK / NAT may still be billing after a teardown that did not finish. Pure.
    """
    attachable: list[tuple[str, str]] = []
    needs_cleanup: list[tuple[str, str]] = []
    for name, status in stacks:
        target = (
            needs_cleanup
            if str(status).upper() in _UNATTACHABLE_STACK_STATUSES
            else attachable
        )
        target.append((name, status))
    return attachable, needs_cleanup


def _is_inflight_stack_status(status: Optional[str]) -> bool:
    """True when a CloudFormation StackStatus is a live, still-running operation.

    CloudFormation in-progress statuses all end in ``_IN_PROGRESS`` (e.g.
    ``CREATE_IN_PROGRESS``, ``UPDATE_ROLLBACK_IN_PROGRESS``). Everything else that
    is not a stable state is terminal-stuck (``ROLLBACK_FAILED``,
    ``ROLLBACK_COMPLETE``, ``UPDATE_ROLLBACK_FAILED``, ``DELETE_FAILED`` …): waiting
    will never clear it, so the user must delete the stack and retry.
    """
    return bool(status) and status.upper().endswith("_IN_PROGRESS")


def is_stack_teardown_status(status: Optional[str]) -> bool:
    """True when the stack status is a CDC-infrastructure TEARDOWN in flight.

    The mirror of :func:`is_infra_create_stack_status`, and for the same reason. A
    delete takes minutes (about 20 for an older stack with a Lambda), and during it nothing
    streams, no connector exists to re-configure and no load is running -- so the
    prerequisite checks are exactly what the operator should be running with that time, not
    the thing to forbid. The generic ``_is_inflight_stack_status`` disabled
    them for the whole teardown and explained it as "a migration operation is in
    progress", which is both false and unactionable: the only way out was to wait
    without being told what for. Pure.
    """
    return bool(status) and status.strip().upper() == "DELETE_IN_PROGRESS"


def is_infra_create_stack_status(status: Optional[str]) -> bool:
    """True when the stack status is the CDC *infrastructure* create in flight.

    Only the first deploy uses ``create_stack``
    (:func:`~dsql_migrator.core.cdc_deployer.run_cdc_infra_deploy`); every later
    connector operation (Start / Stop CDC) goes through ``submit_update``, so it
    reports ``UPDATE_IN_PROGRESS``. That makes ``CREATE_IN_PROGRESS`` an unambiguous
    "MSK/networking is being provisioned, no connector exists yet" signal.

    Used to keep the ~15-20 min infra create from reading as a live *migration*
    operation: during it nothing streams and no Full Load is running, so the
    prerequisite checks are exactly what the user should be doing (the generic
    ``_is_inflight_stack_status`` would disable them for the whole create). Pure.
    """
    return bool(status) and status.upper() == "CREATE_IN_PROGRESS"


def cdc_teardown_in_flight(
    job_manager: JobManager,
    *,
    teardown_job_id: Optional[str],
    deploy_job_id: Optional[str],
    action_kind: Optional[str],
    stack_status: Optional[str],
) -> bool:
    """Pure predicate: is a CDC teardown (stop/delete) currently running?

    Start over must not race an in-flight teardown -- resetting would fire a second
    background teardown and then wipe the session, hiding the running delete (and,
    for a custom stack name, leaving it unre-discoverable). Three signals, first
    match wins:

    (0) the **durable teardown marker** (``teardown_job_id``) is a PENDING/RUNNING
        job. This is set the instant the teardown is submitted and SURVIVES the
        Start-over session reset, so it closes the race window that (a)+(b) alone
        left open: right after Start over → delete, the local ``deploy_job_id`` is
        wiped by the reset and the CloudFormation stack has not yet flipped to
        ``DELETE_IN_PROGRESS``, so a second Start over used to slip through.
    (a) the local lifecycle job (``deploy_job_id``) is a PENDING/RUNNING stop/delete.
    (b) the freshly-probed ``stack_status`` is ``DELETE_IN_PROGRESS`` -- the only
        stack-level status that is an UNAMBIGUOUS teardown. It is deliberately NOT
        any ``*_IN_PROGRESS``: a Deploy (``CREATE_IN_PROGRESS``) or Start CDC
        (``UPDATE_IN_PROGRESS``) drives the SAME stack through a live status for
        ~minutes, and those must NOT hard-block Start over -- they only WARN via
        ``cdc_op_in_flight`` (blocking them would trap a user escaping a stuck run).
        An in-session stop is a benign ``UPDATE`` already covered by (0)/(a); its
        rare cross-session variant is short and low-harm, so not blocking it here is
        preferred over trapping a deploy/start. A settled-but-stuck stack
        (``ROLLBACK_COMPLETE`` / ``DELETE_FAILED``) is likewise NOT blocked -- the
        user should still be able to Start over and delete it.
    """
    tjob = _current_job(job_manager, teardown_job_id)
    if tjob is not None and getattr(tjob, "status", None) in ("PENDING", "RUNNING"):
        return True
    job = _current_job(job_manager, deploy_job_id)
    if (
        job is not None
        and getattr(job, "status", None) in ("PENDING", "RUNNING")
        and action_kind in ("stop", "delete")
    ):
        return True
    return bool(stack_status) and stack_status.upper() == "DELETE_IN_PROGRESS"


def should_replace_teardown_marker(
    job_manager: JobManager,
    current_job_id: Optional[str],
    new_job_id: Optional[str],
) -> bool:
    """Whether a newly submitted teardown may claim the single durable marker.

    The marker is one slot, so a second teardown must NOT clobber a DIFFERENT one
    still running: otherwise the banner switches to the wrong (e.g. shorter stop)
    job and, when THAT settles, ``clear_cdc_teardown`` wipes tracking of the still-
    running delete -- reopening the exact Start-over race the marker was added to
    close. Allow the write when there is no current marker, it is the SAME job, or
    the currently-tracked job has already settled / is unknown to the manager; refuse
    it only while a different tracked teardown is still PENDING/RUNNING (keep the
    first, longer-lived one). This needs two concurrent teardowns on one session
    (e.g. two browser tabs) -- rare; the un-tracked second targets the same stack and
    is redundant, so dropping its tracking is safe.
    """
    if not current_job_id or current_job_id == new_job_id:
        return True
    cur = _current_job(job_manager, current_job_id)
    return not (
        cur is not None and getattr(cur, "status", None) in ("PENDING", "RUNNING")
    )


def cdc_teardown_banner_state(
    job_manager: JobManager, teardown_job_id: Optional[str]
) -> Optional[str]:
    """State of the tracked teardown job, for the persistent banner:

    * ``"running"`` -- PENDING/RUNNING → show the in-progress banner.
    * ``"failed"``  -- FAILED/CANCELLED → show the actionable "teardown failed —
      retry cleanup" banner. The caller does NOT clear the marker (it persists so
      the user can retry or dismiss); MSK/NAT may still be billing.
    * ``None``      -- no marker, or the job is DONE / unknown to the manager (lost
      across a restart) → the caller clears the marker and hides the banner.

    Pure/read-only; the state-clearing side effect stays with the caller.
    """
    if not teardown_job_id:
        return None
    job = _current_job(job_manager, teardown_job_id)
    status = getattr(job, "status", None) if job is not None else None
    if status in ("PENDING", "RUNNING"):
        return "running"
    if status in ("FAILED", "CANCELLED"):
        return "failed"
    return None


def _classify_cdc_stack_phase(discovery) -> tuple[str, Optional[str]]:
    """Map a stack discovery (or None) to a lifecycle phase + raw status.

    Returns one of ``"absent"`` / ``"infra"`` / ``"running"`` / ``"unstable"``.
    ``"infra"`` means the stack is stable but ``MskBootstrapServers`` is blank (no
    connectors yet); ``"running"`` means it carries a bootstrap value (connectors
    deployed). Connector-level detection still overrides this to ``"running"`` in
    :func:`_ensure_cdc_controller`. Pure: no AWS.
    """
    if discovery is None:
        return "absent", None
    status = discovery.stack_status
    if not discovery.is_stable:
        return "unstable", status
    bootstrap = (discovery.current_parameters or {}).get("MskBootstrapServers", "")
    if bootstrap:
        return "running", status
    return "infra", status


# A Start in progress: CloudFormation shows the update's new parameters while it runs.
_CDC_UPDATE_IN_PROGRESS = frozenset(
    {"UPDATE_IN_PROGRESS", "UPDATE_COMPLETE_CLEANUP_IN_PROGRESS"}
)
# After a failed update: the stack is whole, and its connectors run or not as before it.
_CDC_UPDATE_NOT_UNDONE = frozenset(
    {
        "UPDATE_FAILED",
        "UPDATE_ROLLBACK_FAILED",
        "UPDATE_ROLLBACK_IN_PROGRESS",
        "UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS",
    }
)


def cdc_stack_tables(parameters: "Optional[Mapping[str, str]]") -> "list[str]":
    """The tables a described cdc-stack captures (its ``TableIncludeList``, unescaped). Pure."""
    raw = str((parameters or {}).get("TableIncludeList") or "")
    return [unescape_include_entry(n.strip()) for n in raw.split(",") if n.strip()]


def cdc_stack_cluster(parameters: "Optional[Mapping[str, str]]") -> str:
    """The id of the Aurora DSQL cluster a described cdc-stack was deployed for (its
    ``DsqlClusterArn``), ``""`` when its parameters do not say. Pure."""
    arn = str((parameters or {}).get("DsqlClusterArn") or "").strip()
    return arn.rsplit("/", 1)[-1].lower()


def cdc_stack_writes_to(discovery, cluster_id: "Optional[str]") -> "Optional[bool]":
    """Does this described cdc-stack write to the Aurora DSQL cluster ``cluster_id`` now?

    Its ``DsqlClusterArn`` names that cluster, and its connectors are in place (the
    ``running`` phase, or an update that failed on a running pipeline) or a Start is creating
    them (an update in progress that carries the MSK brokers; a Stop's update blanks them). A
    stopped or never started stack also has a ``TableIncludeList`` and writes nothing. ``None``:
    a failed update without the brokers, which may have left a connector running. Otherwise
    unknown is False. Pure."""
    if discovery is None or not cluster_id:
        return False
    params = getattr(discovery, "current_parameters", None) or {}
    if cdc_stack_cluster(params) != cluster_id.lower():
        return False
    phase, status = _classify_cdc_stack_phase(discovery)
    brokers = bool(params.get("MskBootstrapServers"))
    if status in _CDC_UPDATE_NOT_UNDONE:
        return True if brokers else None
    return phase == "running" or (status in _CDC_UPDATE_IN_PROGRESS and brokers)


def cdc_has_committed_offset(parameters: "Optional[Mapping[str, str]]") -> bool:
    """True when this cdc-stack has ALREADY streamed, so its resume offset exists.

    Start CDC does not need a watermark in that case: the source connector's compacted
    offsets topic (pinned to a FIXED name, ``<stack>-debezium-source-offsets``, so it is
    not a per-instance UUID topic) survives a Stop -- a Stop only blanks
    ``MskBootstrapServers``, which deletes the two connectors and leaves MSK and the topics
    in place. On the next Start the source connector keeps that offset when it is at/past the
    start position it is given, so streaming resumes exactly where it stopped. A NEWER point
    (a Manual start point past it, or a newer Full Load watermark) would make it start forward
    from there, which is why "committed" alone does not mean "resumes" (see ``cdc_start_resumes``) --
    and Start CDC refuses such a start (:func:`newer_start_point`, G25), as the Full Load
    step refuses a Full Load that would take one (:func:`cdc_stack_has_streamed`): its sink
    would apply its unapplied tail over the reload. A
    watermark is otherwise needed only for the FIRST start, when the offsets topic is
    empty and the connector would begin at the source's current binlog and silently lose
    everything since the Full Load. On MySQL such a resume runs ``snapshot.mode=
    schema_only`` (``core.cdc.mysql_snapshot_mode``): the schema-history topic survives the
    Stop too, so Debezium replays it rather than rebuilding it from the current tables.

    The signal is ``DeploySink == "true"`` while the bootstrap is blank, and it is
    unambiguous because of how the two writes differ: the infra create pins
    ``DeploySink="false"``, only Start CDC sets it to ``"true"``, and Stop overrides ONLY
    ``MskBootstrapServers`` (everything else is carried forward as
    ``UsePreviousValue``). So that combination is reachable only by "started, then
    stopped" -- never by a fresh infra-only deploy.

    Pure (reads already-fetched CloudFormation parameters); ``None``/missing -> False, so
    an unreadable probe falls back to requiring a start point rather than claiming a
    resume point that may not exist.
    """
    params = parameters or {}
    bootstrap = str(params.get("MskBootstrapServers", "") or "").strip()
    deploy_sink = str(params.get("DeploySink", "") or "").strip().lower()
    return not bootstrap and deploy_sink == "true"


def cdc_start_rolled_back(migration_state) -> bool:
    """Did CloudFormation roll back this cdc-stack's last update -- a Start's? (G25) Its
    status as the stack-phase probe last read it (the same describe as the phase): ANY
    ``UPDATE_ROLLBACK_*`` -- complete, still in progress, or failed. Only a Start updates an
    infra stack, and the rollback restores the parameters it had before, so ``DeploySink`` and
    ``MskBootstrapServers`` no longer say a Start happened: that Start's source connector may
    have streamed into the CDC topics before the rollback deleted it. Not when the stack's
    events say that no Start came as far as the connectors. Either engine. Pure (state reads
    only)."""
    status = str(getattr(migration_state, "cdc_stack_phase_status", None) or "")
    return status.strip().upper().startswith("UPDATE_ROLLBACK") and not getattr(
        migration_state, "cdc_rolled_back_before_connectors", False
    )


def cdc_stack_has_streamed(migration_state) -> bool:
    """Has this cdc-stack ever streamed, or rolled back a Start? (G25) THE one answer, for a
    MySQL and a PostgreSQL source alike, read from the stack-phase probe's cached describe
    (:func:`_probe_cdc_stack_phase`) and the connectors discovery saw -- nothing this process
    keeps beside it. True when any holds:

    * started, then stopped (:func:`cdc_has_committed_offset`: ``DeploySink="true"`` with a
      blank ``MskBootstrapServers``);
    * connectors in place (the ``running`` phase, or this stack's connectors detected on MSK
      Connect, whatever the stack status);
    * a Start whose update CloudFormation rolled back (:func:`cdc_start_rolled_back`).

    Why it matters: Stop CDC and a rolled-back Start remove the connectors without draining
    them, so this stack's CDC topics may hold changes no sink applied, and its sink resumes
    from its last commit. A Full Load that takes a NEW start point (Start Full Load, Re-run
    all tables) would then have those older changes applied over the reloaded tables, while
    the source continues from the new snapshot and skips the changes between the old stop
    point and it -- silently. Such a Full Load needs new topics first: Delete CDC
    infrastructure and deploy it again, then the Full Load, then Start CDC. A Full Load that
    keeps the original start point (Retry unfinished, Reload specific tables, a table added
    under it) converges, and needs nothing.

    False until the probe has described the stack (``cdc_stack_phase_checked``): a gate that
    must not open on an unread stack checks that too. Pure (state reads only)."""
    return (
        bool(getattr(migration_state, "cdc_has_committed_offset", False))
        or getattr(migration_state, "cdc_stack_phase", None) == "running"
        or bool(getattr(migration_state, "cdc_connector_names", None))
        or cdc_start_rolled_back(migration_state)
    )


def _as_utc(moment: datetime) -> datetime:
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def cdc_started_before_load(migration_state, job) -> bool:
    """Was Start CDC submitted in this migration from an EARLIER start point before ``job`` (the
    latest Full Load) took its watermark? ``cdc_ops_window_start`` -- set at every Start CDC
    submission to the job watermark's snapshot time (the time of the Start, without one),
    persisted with the session, cleared only by Start over and an Attach, never by Stop,
    Delete, a redeploy or a type switch -- is earlier than the watermark's
    ``snapshot_timestamp``. Retry and Reload keep the watermark, so the window of a Start from
    it is not earlier; a first Full Load has no Start before it. The first sign of
    :func:`drop_reload_condition_due`, and the fact its notice then leads with
    (``cdc_start_point_gate.reload_condition``, ``started``). Pure."""
    started = getattr(migration_state, "cdc_ops_window_start", None)
    taken = getattr(getattr(job, "watermark", None), "snapshot_timestamp", None)
    if not isinstance(started, datetime) or not isinstance(taken, datetime):
        return False
    return _as_utc(started) < _as_utc(taken)


def drop_reload_condition_due(migration_state, job) -> bool:
    """Is the latest Full Load (``job``) not this migration's first copy, so that a Start from its
    watermark owes the Drop & reload condition (G27, ``cdc_start_point_gate.reload_condition``)?
    Pure (state and job-record reads only). True when either sign shows:

    * Start CDC was submitted from an EARLIER start point before that Full Load ran
      (:func:`cdc_started_before_load`), and that Full Load found rows already on the target:
      a chunk with ``rows_skipped`` (its "already there"). An append counts every key the
      target already holds; a Drop & reload recreates each table it loads, so it finds none
      and keeps the first copy's text. Rows it re-read itself (after a dropped source
      connection) or that a Retry had loaded count too, which can only add the condition where
      it does not apply.
    * (G27 repair) a chunk found rows already on the target on its FIRST attempt:
      ``attempts == 1`` with ``rows_skipped``. A run that takes a new start point seeds each
      chunk at 0 attempts, and each start of a table counts one. Retry unfinished tables, Reload
      specific tables and a G17 addition keep the original watermark: a table they re-run
      starts from its earlier count (``_seed_retry_chunks``), so the rows its re-read finds --
      loaded by an earlier attempt of the same copy -- leave it at 2 or more; a table they
      carry forward keeps the count and the rows of the attempt that recorded them; and a G17
      addition loads only a table its guard found empty, or recreates. So rows found on a
      first attempt were on the target before this copy began (an earlier copy's, which an
      append keeps). This sign needs no Start: it covers an Append re-run made before
      CDC ever started, and a retry after a Start from this watermark that did not stream (that
      Start moved the window, which ends the sign above). A first copy into empty tables finds
      no rows. Three cases can show the condition on a first copy, which its conditional wording
      allows: a first attempt's re-read after a dropped source connection counts its own rows;
      a batch that committed but drew a retryable answer (Aurora DSQL's temporary XX000, or a
      connection dropped after the commit) is retried and finds its own rows; and a re-run
      table whose start the multiprocess progress drain applied only after the table
      finished, or never, keeps its earlier count. A first attempt missed that way stays at 0
      and gives no sign. The sign lives on the chunk, so a Retry unfinished tables or Reload
      specific tables that loads AGAIN every table showing it ends it (their re-read rows
      count toward a later attempt), even when that Full Load appended; chapter 4 says so.

    The same for MySQL and PostgreSQL: one Start stamps the window and one loader counts the
    rows and the attempts, for both. The job record keeps no load mode (G26), so neither sign
    proves an append: the notice states the condition, never the fact. The first sign ends
    with a Start from this watermark (the window moves to it) and with an Attach (it clears the
    window); the second lasts while this record is the latest Full Load."""
    if job is None:
        return False
    chunks = getattr(job, "chunks", None) or ()

    def _skipped(chunk) -> int:
        return int(getattr(chunk, "rows_skipped", 0) or 0)

    if cdc_started_before_load(migration_state, job) and any(_skipped(c) > 0 for c in chunks):
        return True
    return any(
        int(getattr(chunk, "attempts", 0) or 0) == 1 and _skipped(chunk) > 0 for chunk in chunks
    )


def cdc_deployed_watermark(
    parameters: "Optional[Mapping[str, str]]",
) -> "Optional[tuple[str, str]]":
    """The binlog (file, pos) this stack was last started from, or None. Pure.

    Start writes Watermark* when it has a start position (on an older stack also blank ones)
    and Stop carries them forward as UsePreviousValue, so a stopped stack's committed offset is
    at or past it: the connector began there and only advanced.
    """
    params = parameters or {}
    f = str(params.get("WatermarkBinlogFile", "") or "").strip()
    p = str(params.get("WatermarkBinlogPos", "") or "").strip()
    return (f, p) if f and p else None


def cdc_deployed_watermark_gtids(
    parameters: "Optional[Mapping[str, str]]",
) -> Optional[str]:
    """The GTID set the stack's LAST Start offered with :func:`cdc_deployed_watermark`. Pure.

    ``WatermarkGtids`` normalized (``""`` when that offer carried no GTID set), or ``None``
    when the stack records no offered binlog position. On a stopped stack (Stop carries
    Watermark* forward) it tells the MySQL GTID start check whether the stack was started
    from a point WITH a GTID set: one offered a binlog position and no set streamed by
    file:position (or was started by an earlier version), so on a ``gtid_mode=ON`` source
    its committed offset holds no GTID set to continue from. It decides a resume only for a
    stack without a ``gtid_mode`` record (:func:`cdc_deployed_gtid_mode`, G20): a stack
    started by version 0.1.566 or earlier, or whose starts could not read the mode.
    """
    from dsql_migrator.core.cdc_coords import normalize_gtid_set

    if cdc_deployed_watermark(parameters) is None:
        return None
    return normalize_gtid_set(str((parameters or {}).get("WatermarkGtids", "") or ""))


def cdc_deployed_gtid_mode(parameters: "Optional[Mapping[str, str]]") -> Optional[str]:
    """The source ``gtid_mode`` the stack's last MySQL Start positioned under, or None. Pure.

    ``StartGtidMode`` (G20): written by Start CDC from the mode its GTID start check read,
    carried forward by Stop (UsePreviousValue), independent of Watermark* (which a Start
    with no start point blanks on an older stack). Stripped, upper-cased and capped at 32 characters; ``None``
    when absent or blank -- a stack created by version 0.1.566 or earlier, one never
    started, or one whose starts could not read the mode. The GTID start check treats any
    value other than exactly ``ON`` as "not ON" (fail closed), never as ON.
    """
    from dsql_migrator.core.cdc import (
        CDC_START_GTID_MODE_PARAM,
        normalize_start_gtid_mode,
    )

    return normalize_start_gtid_mode((parameters or {}).get(CDC_START_GTID_MODE_PARAM, ""))


def cdc_live_snapshot_mode(parameters: "Optional[Mapping[str, str]]") -> Optional[str]:
    """The SnapshotMode of a stack whose connectors EXIST, else None. Pure.

    Connectors exist exactly while ``MskBootstrapServers`` is set (Stop blanks it, which
    deletes them; the parameter itself is carried forward). Only the two values the
    template allows count; anything else reads as "unknown" (None).
    """
    params = parameters or {}
    if not str(params.get("MskBootstrapServers", "") or "").strip():
        return None
    mode = str(params.get("SnapshotMode", "") or "").strip()
    return mode if mode in ("recovery", "schema_only") else None


def start_resumes_committed_offset(
    seed, *, has_committed_offset: bool, deployed_watermark, source_type
) -> bool:
    """Will a Start RESUME the stack's committed offset rather than seed ``seed``? Pure.

    The truth table behind ``_cdc_ui.cdc_start_resumes``. ``seed`` is the start position the
    Start offers (the job watermark, or a Manual binlog point). The source connector starts
    there unless its stored offset is already at/past it. A stopped stack's offset is at/past
    the position it was last started from (``deployed_watermark``), so the Start is a resume
    when ``seed`` is at or before that one, judged by the connector's own comparison
    (:func:`~dsql_migrator.core.cdc_coords.offset_already_at_or_past`: numeric binlog
    sequence, then position). A newer seed, or one judged against an unknown deployed
    position, is a seeded start. PostgreSQL resumes whenever an offset is committed.
    """
    from dsql_migrator.core.cdc_coords import offset_already_at_or_past
    from dsql_migrator.core.models import SourceType

    if not has_committed_offset:
        return False
    if source_type is SourceType.POSTGRES:
        return True
    f = getattr(seed, "binlog_file", None) if seed is not None else None
    p = getattr(seed, "binlog_position", None) if seed is not None else None
    if not f or p is None:
        return True
    if not deployed_watermark:
        return False
    try:
        return offset_already_at_or_past(
            {"file": deployed_watermark[0], "pos": deployed_watermark[1]},
            {"file": f, "pos": p},
        )
    except (TypeError, ValueError):  # a malformed deployed parameter: not provably a resume
        return False


@dataclass(frozen=True)
class NewerStartPoint:
    """A MySQL Start that would move a streamed stack's position FORWARD (G25, decision A2).

    ``last``: the ``(file, pos)`` start offset this stack's last Start offered -- its
    ``Watermark*`` parameters, or (``rolled_back``) the seed the Start CloudFormation rolled
    back offered, as this process recorded it or read it from the stack's events (G26) -- or
    ``None`` when the stack records none (and, with ``rolled_back``, when neither gives it).
    """

    last: Optional[tuple]
    rolled_back: bool = False


def newer_start_point(
    seed,
    *,
    has_committed_offset: bool,
    connectors_exist: bool,
    rolled_back: bool,
    deployed_watermark,
    offered_seed=None,
    source_type,
) -> Optional[NewerStartPoint]:
    """Would a MySQL Start of ``seed`` move this streamed stack's position FORWARD? (G25, A2)
    Pure; ``None`` when it would not (and always for PostgreSQL, or a Start that seeds
    nothing).

    The backstop of the Full Load step's new-start-point gate, which a detour gets around (the
    migration type switched to Full load only for a Re-run, then back): a stack that has
    streamed keeps its CDC topics, which may hold changes no sink applied, and its sink group
    resumes from its last commit. A seed past the stack's committed position moves the source
    FORWARD to it, so the sink applies that older tail over anything loaded
    since while the source skips every change before the seed -- silently. So Start CDC
    refuses it; a seed at or before it is a resume (the committed offset stays).

    * Started, then stopped (``has_committed_offset``): refused unless it is a resume
      (:func:`start_resumes_committed_offset`) -- a seed past the start offset the last Start
      offered (``deployed_watermark``), or judged against none (that Start had no start
      point, so the position it streamed to cannot be compared).
    * Connectors in place (``connectors_exist``: Retry CDC on an incomplete pipeline):
      refused only when it is provably past ``deployed_watermark``.
    * A first Start CloudFormation rolled back (``rolled_back``, no committed offset): its
      parameters are restored, so they no longer say which seed that Start offered. Judged
      against the record of that seed (``offered_seed``) -- this process's own, or the one
      read from the stack's events (the source connector's properties, G26: by the stack-phase
      probe, and by the Start CDC worker for its own describe), which an app restart or a
      Start made outside this session does not lose: a later seed is refused, the same one
      (a gapless retry: any stored offset at or past it stays) or an earlier one is not
      here (Start's earlier-offer check, ``_cdc_ui.seed_refused_by_an_earlier_offer``,
      refuses an earlier one). With no record -- the events unreadable, or without a start
      position -- no seed can be shown to be at or before it, so any seed is refused (``last`` None), like a stopped stack judged
      against none.

    PostgreSQL is never refused here: its Start continues from the stack's stored offset and
    slot whatever the job watermark says (no offset is seeded), so a Full load only detour --
    which leaves the slot alone -- replays the stream completely and converges. Only a Full
    Load that re-creates the slot moves it, and the Full Load step's gate refuses that one.
    """
    from dsql_migrator.core.cdc_coords import offset_already_at_or_past
    from dsql_migrator.core.models import SourceType

    if source_type is SourceType.POSTGRES:
        return None
    f = getattr(seed, "binlog_file", None) if seed is not None else None
    p = getattr(seed, "binlog_position", None) if seed is not None else None
    if not f or p is None:
        return None

    def _past(last) -> bool:
        try:
            return not offset_already_at_or_past(
                {"file": last[0], "pos": last[1]}, {"file": f, "pos": p}
            )
        except (TypeError, ValueError, IndexError):  # malformed: not provably at/before it
            return True

    deployed = tuple(deployed_watermark) if deployed_watermark else None
    if has_committed_offset:
        if start_resumes_committed_offset(
            seed, has_committed_offset=True, deployed_watermark=deployed,
            source_type=SourceType.MYSQL,
        ):
            return None
        return NewerStartPoint(deployed)
    if connectors_exist:
        return NewerStartPoint(deployed) if deployed and _past(deployed) else None
    if rolled_back:
        if not offered_seed:
            return NewerStartPoint(None, rolled_back=True)
        if _past(offered_seed):
            return NewerStartPoint(tuple(offered_seed), rolled_back=True)
    return None


def mysql_start_facts_from(
    seed, *, has_committed_offset: bool, deployed_watermark, live_mode, history_missing
):
    """The :class:`~dsql_migrator.core.cdc.MysqlStartFacts` for a MySQL Start of ``seed``. Pure."""
    from dsql_migrator.core.cdc import MysqlStartFacts
    from dsql_migrator.core.models import SourceType

    return MysqlStartFacts(
        resumes=start_resumes_committed_offset(
            seed,
            has_committed_offset=bool(has_committed_offset),
            deployed_watermark=deployed_watermark,
            source_type=SourceType.MYSQL,
        ),
        live_mode=live_mode if live_mode in ("recovery", "schema_only") else None,
        history_missing=bool(history_missing),
    )


def mysql_start_facts_from_params(seed, parameters, *, history_missing: bool):
    """:func:`mysql_start_facts_from` over ONE describe's stack parameters. Pure."""
    return mysql_start_facts_from(
        seed,
        has_committed_offset=cdc_has_committed_offset(parameters),
        deployed_watermark=cdc_deployed_watermark(parameters),
        live_mode=cdc_live_snapshot_mode(parameters),
        history_missing=history_missing,
    )


def _rolled_back_offer(deployer, stack_name: str, status: Optional[str]):
    """The ``(file, pos)`` start offset the stack's last Start offered, read from the stack's
    events (``CdcStackDeployer.rolled_back_start_offer``) when ``status`` is a rollback one
    (G26), or its ``NOTHING_OFFERED``; ``None`` for any other status, or when it is unknown.
    Never raises. The stack-phase
    probe reads it for its describe, the Start CDC worker for its own (G26 repair)."""
    if not str(status or "").strip().upper().startswith("UPDATE_ROLLBACK"):
        return None
    read = getattr(deployer, "rolled_back_start_offer", None)
    if not callable(read):
        return None
    try:
        return read(stack_name)
    except Exception:  # noqa: BLE001 - unknown: Start stays refused there (fail closed)
        _logger.warning("Reading the rolled-back CDC Start's start offset failed", exc_info=True)
        return None


def _probe_cdc_stack_phase(migration_state, session) -> None:
    """Probe the cdc-stack's lifecycle phase once and cache it on the state.

    Read-only ``cloudformation:describe_stacks`` via the deployer's non-raising
    ``describe_stack_or_none``, so an absent stack is a normal "Deploy" state, not
    an error. Best-effort: any failure leaves the phase unprobed (the card then
    defaults to the Deploy form). Only probes once per session unless re-triggered
    by a finished lifecycle job (which clears the cache via ``set_cdc_stack_phase``
    on refresh).
    """
    target = getattr(session, "target_config", None)
    region = getattr(target, "region", None) if target else None
    if not region:
        return
    try:
        from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

        deployer = build_cdc_stack_deployer(
            region,
            aws_profile=getattr(session, "aws_profile", None),
            assume_role_arn=getattr(migration_state, "cdc_deploy_role_arn", None),
        )
        mine = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
        described = deployer.describe_stack_or_none(mine)
        # Account-scoped discovery: OTHER cdc-stacks (canonical dsql-cdc-* OR legacy
        # mysql-dsql-cdc-*) this session does not target. Lets the card offer to ADOPT
        # an existing pipeline instead of deploying a duplicate (a reset single-task
        # session forgets which stack it deployed; a pre-existing legacy-named stack is
        # found here so it is never orphaned by the new default name).
        # Best-effort (list_cdc_stacks returns [] on any read error).
        others = [(n, s) for (n, s) in deployer.list_cdc_stacks() if n != mine]
    except Exception as exc:  # noqa: BLE001 - leave unprobed, but RECORD why
        # The read-only describe_stacks failed (bad/expired creds, missing
        # cloudformation:DescribeStacks, wrong region, throttle). Silently returning
        # here left the CDC card stuck "state not determined" with a misleading
        # "session was restored" message and no recovery -- re-verifying the target
        # just re-runs the same failing probe. Record the cause so the notice can name
        # it and offer a re-check, and log it for the activity trail.
        _logger.warning("CDC stack-phase probe failed: %s", exc)
        migration_state.set_cdc_probe_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        return
    own_params = getattr(described, "current_parameters", None) or {}
    # A stack with this session's name that writes to another cluster is another migration's.
    # This session then has no CDC infrastructure, and nothing read below may be taken for its
    # own; only whose stack it is stays known (``stack_of_another_cluster``).
    discovery = (
        described
        if cluster_of_another_migration(session, own_params.get("DsqlClusterArn")) is None
        else None
    )
    phase, status = _classify_cdc_stack_phase(discovery)
    # G26: the rollback of a Start restored the stack's parameters, which then no longer hold
    # the start offset that Start offered -- what a later MySQL Start is judged against
    # (newer_start_point, the earlier-offer check). The stack's events still hold it (the
    # source connector's resource properties): read them (before the facts below are set, so the
    # read does not leave them half-updated), only for a rollback status, and record the offer
    # as this process records one it makes (in memory, cleared with the stack), so an app
    # restart keeps the gapless retry. Unknown: nothing is recorded (fail closed).
    offer = _rolled_back_offer(deployer, mine, status)
    migration_state.set_cdc_stack_phase(
        phase, status=status, rolled_back_before_connectors=offer == NOTHING_OFFERED
    )
    arns = {mine: own_params.get("DsqlClusterArn")}
    _set_arns = getattr(migration_state, "set_cdc_stack_cluster_arns", None)
    if callable(_set_arns):
        # With the phase, which says "absent" of another migration's stack: the describes of
        # the other stacks below take seconds.
        _set_arns({**migration_state.cdc_stack_cluster_arns, **arns})
    if offer:
        migration_state.note_cdc_offered_seed(
            SimpleNamespace(binlog_file=offer[0], binlog_position=offer[1])
        )
    migration_state.set_cdc_other_stacks(others)
    # Has this stack streamed before? If so its resume offset is already committed to
    # the (fixed-name, Stop-surviving) offsets topic, so Start CDC needs no watermark --
    # see cdc_has_committed_offset. Read from the SAME describe as the phase so the two
    # can never disagree about the stack they describe.
    migration_state.set_cdc_has_committed_offset(
        cdc_has_committed_offset(getattr(discovery, "current_parameters", None))
    )
    migration_state.set_cdc_deployed_watermark(
        cdc_deployed_watermark(getattr(discovery, "current_parameters", None)),
        gtids=cdc_deployed_watermark_gtids(getattr(discovery, "current_parameters", None)),
    )
    # ...and the gtid_mode its last MySQL Start positioned under (StartGtidMode, G20), from
    # the SAME describe -- kept apart from Watermark*, which a Start without a start position
    # blanks on an older stack.
    _set_gtid_mode = getattr(migration_state, "set_cdc_deployed_gtid_mode", None)
    if callable(_set_gtid_mode):
        _set_gtid_mode(cdc_deployed_gtid_mode(getattr(discovery, "current_parameters", None)))
    # The live SnapshotMode while connectors exist (MySQL), from the SAME describe: a
    # Start on such a stack keeps it (core.cdc.mysql_snapshot_mode).
    _set_mode = getattr(migration_state, "set_cdc_deployed_snapshot_mode", None)
    if callable(_set_mode):
        _set_mode(cdc_live_snapshot_mode(getattr(discovery, "current_parameters", None)))
    # Reconcile the replicated table set from the live stack's TableIncludeList
    # (source connector's table.include.list = each table's ``.name``), so an
    # ADOPTED / out-of-band pipeline resolves its tables even when this session
    # holds no watermark or in-session selection. Empty when the stack is absent
    # or carries no such param (fresh infra) -- the normal config path then applies.
    # Each entry is read back as the table it captures: Start CDC escapes a '.' inside a
    # table name (core.cdc.table_include_entry, shop\.orders\.v2).
    includes_raw = (
        (getattr(discovery, "current_parameters", None) or {}).get("TableIncludeList", "")
        if discovery is not None
        else ""
    )
    migration_state.set_cdc_reconciled_table_names(
        [unescape_include_entry(n) for n in includes_raw.split(",") if n.strip()]
    )
    # The DEPLOYED PostgreSQL slot name, from the SAME describe, so the slot-health read
    # looks at the slot the connector actually holds instead of re-deriving a name from a
    # stack name that may have drifted (see cdc_deployed_slot_name).
    # (Another migration's too, like the source below: a Start over that deletes that stack
    # because the operator chose it cleans up by them.)
    migration_state.set_cdc_deployed_slot_name(own_params.get("PgSlotName"))
    # The DEPLOYED ColumnExcludeList, from the SAME describe, so the preview can show what
    # Start CDC will send (a stack on the 0.1.561 form keeps it byte-for-byte).
    _deployed_params = (
        getattr(discovery, "current_parameters", None) if discovery is not None else None
    )
    migration_state.set_cdc_deployed_column_exclude_list(
        _deployed_params.get("ColumnExcludeList")
        if _deployed_params and "ColumnExcludeList" in _deployed_params
        else None
    )
    # ...and the source it reads, fixed at its deploy: Start CDC and Attach are held when that
    # is not this session's source (_cdc_source_check).
    _set_source = getattr(migration_state, "set_cdc_deployed_source", None)
    if callable(_set_source):
        _set_source(cdc_stack_source(own_params))
    # ...and its PluginVersion: the CDC step says when this version bundles newer plugins than
    # the stack runs.
    _set_plugin = getattr(migration_state, "set_cdc_deployed_plugin_version", None)
    if callable(_set_plugin):
        _set_plugin((_deployed_params or {}).get("PluginVersion"))
    _set_params = getattr(migration_state, "set_cdc_deployed_parameters", None)
    if callable(_set_params):
        _set_params(_deployed_params)
    # The DEPLOYED re-key map, from the SAME describe: every table CDC re-keys, whether its
    # records are keyed on the composite key (MessageKeyColumns) or on the source primary key
    # with the sink writing the composite key (SinkKeyColumns, G15) -- the runtime REPLICA
    # IDENTITY re-check (ui/cdc_replica_identity_gate.py), the source schema re-check and the
    # cut-over gates scope to it. '' is a real value -- no re-key -- and None means no stack or
    # neither parameter.
    _set_keys = getattr(migration_state, "set_cdc_deployed_message_key_columns", None)
    if callable(_set_keys):
        from dsql_migrator.core.cdc import deployed_rekey_map

        _set_keys(deployed_rekey_map(_deployed_params) if _deployed_params else None)
    # Also read each ATTACH CANDIDATE's replicated table set and source, so the attach offer
    # can be withheld when the pipeline does not cover what this session loaded or reads
    # another source, and whether it writes to this target now (the banner says so).
    # ``list_stacks`` returns no parameters, so this needs one describe per
    # candidate -- bounded by the number of cdc-* stacks in the account (normally 0-2) and
    # only on the throttled discovery, not per render. Best-effort per stack: a candidate
    # whose parameters cannot be read maps to an empty set, which the scope check treats as
    # "unknown" and therefore does NOT block.
    candidate_tables: "dict[str, list[str]]" = {}
    candidate_sources: "dict[str, tuple]" = {}
    candidate_writers: "set[str]" = set()
    lambda_stacks = {mine} if stack_has_seeder_lambda(own_params) else set()
    clusters = {mine: cdc_stack_cluster(own_params)}
    cluster_id = parse_dsql_cluster_id(getattr(target, "cluster_endpoint", None) or "")
    for name, _status in others:
        try:
            candidate = deployer.describe_stack_or_none(name)
        except Exception:  # noqa: BLE001 - one unreadable candidate must not break others
            candidate = None
        candidate_params = getattr(candidate, "current_parameters", None) or {}
        candidate_source = cdc_stack_source(candidate_params)
        if candidate_source is not None:
            candidate_sources[name] = candidate_source
        candidate_tables[name] = cdc_stack_tables(candidate_params)
        clusters[name] = cdc_stack_cluster(candidate_params)
        arns[name] = candidate_params.get("DsqlClusterArn")
        if cdc_stack_writes_to(candidate, cluster_id):
            candidate_writers.add(name)
        if stack_has_seeder_lambda(candidate_params):
            lambda_stacks.add(name)
    migration_state.set_cdc_other_stack_tables(candidate_tables)
    _set_writers = getattr(migration_state, "set_cdc_other_stack_writers", None)
    if callable(_set_writers):
        _set_writers(candidate_writers)
    _set_sources = getattr(migration_state, "set_cdc_other_stack_sources", None)
    if callable(_set_sources):
        _set_sources(candidate_sources)
    _set_lambda_stacks = getattr(migration_state, "set_cdc_lambda_stacks", None)
    if callable(_set_lambda_stacks):
        _set_lambda_stacks(lambda_stacks)
    _set_clusters = getattr(migration_state, "set_cdc_stack_clusters", None)
    if callable(_set_clusters):
        _set_clusters(clusters)
    if callable(_set_arns):
        _set_arns(arns)


def _list_connectors_checked(controller) -> "tuple[bool, list]":
    """``(read_succeeded, connectors)`` from ``controller``, tolerating older controllers.

    A controller without ``list_connectors_checked`` (an injected double, or anything built
    before that method existed) falls back to ``list_connectors()`` and its result is treated
    as a SUCCESSFUL read -- the pre-existing behaviour, so nothing that used to clear stops
    clearing. Only a controller that can actually report failure gets the stronger guarantee.
    """
    checked = getattr(controller, "list_connectors_checked", None)
    if callable(checked):
        ok, connectors = checked()
        return bool(ok), list(connectors or [])
    return True, list(controller.list_connectors() or [])


def _ensure_cdc_controller(migration_state, session) -> None:
    """Wire the read-only MSK Connect controller, probe stack phase, detect connectors
    (see :func:`_discover_cdc_controller`), then -- whatever the probe did -- settle a
    restored pre-overlay session's exclusion semantics if it is still pending (the probe
    is its stage-2 evidence). Never raises for the classification."""
    try:
        _discover_cdc_controller(migration_state, session)
    finally:
        pending = getattr(migration_state, "exclusion_classification_pending", None)
        if callable(pending) and pending():
            try:
                from dsql_migrator.ui.data_migration._models import (
                    classify_restored_exclusions,
                )

                classify_restored_exclusions(migration_state)
            except Exception:  # noqa: BLE001 - classification is best-effort here
                _logger.warning("Exclusion classification after the CDC probe failed", exc_info=True)


# Phases whose stack can still be started: never "unstable" (a DELETE_IN_PROGRESS stack is
# unstable -- adopting its set after Start over would put the old columns back).
_ADOPTABLE_PHASES = ("infra", "running", "provisioning", "partial")


def adopt_deployed_exclusions_if_safe(
    migration_state, session, inventory, *, facts_reader=None
) -> "Optional[str]":
    """Take the attached stack's excluded columns into a session that has none. BLOCKING.

    A fresh session (Attach, the default-named stack, a resume that never adopted) showed
    the stack's exclusions unticked and then SENT its own empty set at Start CDC, so the
    stack stopped excluding columns its streamed rows hold as NULL (live, 2026-10-01).
    Runs after the phase probe (the deployed value is only known then) and only when
    nothing could be overwritten: a probed, startable stack not being torn down that does not
    write to another cluster (:func:`stack_writes_elsewhere`), an empty stored set, no pending
    classification, no Full Load or CDC operation in this session, an inventory, and a value
    :func:`deployed_capture_exclusions` reproduces exactly.

    Overlay (NULL) or omit-only is decided per column from the LIVE target, never from the
    value's form, the migration type or the ledger: overlay where it changes nothing that
    holds data -- the column is already nullable with no DEFAULT (the earlier overlay, or
    naturally), absent, or its table is empty or absent -- and omit-only where the table
    holds rows and the column still has NOT NULL or a DEFAULT (an overlay there would
    ALTER rows loaded under the other semantics). An unreadable target adopts nothing, so
    the next discovery retries. Returns the activity detail when it adopted, else ``None``.
    """
    from dsql_migrator.ui.data_migration._models import deployed_capture_exclusions

    phase = getattr(migration_state, "cdc_stack_phase", None)
    if phase not in _ADOPTABLE_PHASES:
        return None
    if is_stack_teardown_status(getattr(migration_state, "cdc_stack_phase_status", None)):
        return None
    if getattr(migration_state, "cdc_teardown_job_id", None):
        return None
    if getattr(migration_state, "cdc_deploy_job_id", None):
        return None
    if not getattr(migration_state, "cdc_stack_phase_checked", False):
        return None
    if getattr(migration_state, "cdc_probe_error", None):
        return None
    if stack_writes_elsewhere(migration_state, session) is not None:
        return None
    if getattr(migration_state, "job_id", None) is not None:
        return None
    if migration_state.exclusion_classification_pending() or any(
        migration_state.lob_exclusions().values()
    ):
        return None
    if not getattr(inventory, "tables", None):
        return None
    deployed = deployed_capture_exclusions(migration_state, inventory)
    if deployed is None or not deployed.columns:
        return None
    try:
        read = facts_reader or _target_overlay_facts_reader(session)
        if read is None:
            return None
        facts = read(sorted(deployed.columns), deployed.columns)
    except Exception:  # noqa: BLE001 - unreadable target: retry at the next discovery
        _logger.warning("Reading the target for the stack's excluded columns failed", exc_info=True)
        return None
    # An EMPTY table is only "nothing to be inconsistent with" if nothing can write to it
    # before this session's own run applies the overlay: a stack with connectors can.
    can_write = bool(getattr(migration_state, "cdc_connector_names", None)) or phase in (
        "running", "partial"
    )
    ledger_tables = None  # read lazily, only for a nullable column with a DEFAULT
    omit_only: dict[str, list[str]] = {}
    for table, cols in deployed.columns.items():
        table_facts = (facts or {}).get(table)
        if table_facts is None:
            return None  # unknown: never guess
        if not table_facts.exists:
            continue
        if table_facts.has_rows is None:
            return None
        if table_facts.has_rows is False and not can_write:
            continue
        for column in cols:
            col = (table_facts.columns or {}).get(column)
            if col is None or col.generated or col.identity:
                continue
            if not col.not_null and col.default_expr is None:
                continue  # already nullable with no DEFAULT: overlay changes nothing
            if not col.not_null and table_facts.has_rows:
                # Nullable WITH a DEFAULT on a table holding rows: what a cut-over DEFAULT
                # restore leaves behind an overlay. The ledger says which.
                if ledger_tables is None:
                    ledger_tables = _ledger_tables(migration_state, session)
                    if ledger_tables is None:
                        return None  # unreadable: never guess
                record = ledger_tables.get(table)
                if record is not None and (
                    column in set(record.set_columns)
                    or any(c.column == column for c in record.columns)
                ):
                    continue
            omit_only.setdefault(table, []).append(column)
    if not migration_state.adopt_deployed_exclusions(
        deployed.columns,
        legacy_columns=omit_only,
        expect_stack=getattr(migration_state, "cdc_stack_name", None),
        expect_value=getattr(migration_state, "cdc_deployed_column_exclude_list", None),
        startable_phases=_ADOPTABLE_PHASES,
    ):
        return None
    flat = [f"{t}.{c}" for t, cols in sorted(deployed.columns.items()) for c in cols]
    detail = (
        f"took the excluded columns of '{migration_state.cdc_stack_name}' as this session's "
        f"({', '.join(flat)}); Start CDC keeps sending them"
    )
    overlay_n = len(flat) - sum(len(c) for c in omit_only.values())
    if overlay_n:
        detail += (
            "; NULL in every row the tool writes where the target column is already "
            "nullable with no DEFAULT or its table is empty"
        )
    if omit_only:
        kept = ", ".join(f"{t}.{c}" for t, cols in sorted(omit_only.items()) for c in cols)
        detail += (
            f"; omit-only for {kept} (its table holds rows and the column keeps NOT NULL or "
            "a DEFAULT on Aurora DSQL): rows the tool writes leave it out, so it takes the "
            "DEFAULT -- and a NOT NULL column with no DEFAULT rejects the row"
        )
    return detail


def adopt_stack_tables_if_safe(migration_state, session, inventory) -> "Optional[str]":
    """Take the tables this session's cdc-stack streams as the selection of a session that
    has none (:meth:`DataMigrationState.adopt_stack_selection`). No I/O.

    A session with no history showed "all tables selected" beside a running pipeline, so
    Validation and Cut over covered tables this migration does not move. Only a stack that
    streams or has streamed, from this session's source to its cluster: before that its table
    list is a plan. Returns the activity detail when it changed the selection, else ``None``."""
    if getattr(migration_state, "migration_type", None) is MigrationType.FULL_LOAD_ONLY:
        return None
    if not getattr(migration_state, "cdc_stack_phase_checked", False) or getattr(
        migration_state, "cdc_probe_error", None
    ):
        return None
    if not (
        getattr(migration_state, "cdc_stack_phase", None) == "running"
        or getattr(migration_state, "cdc_has_committed_offset", False)
    ):
        return None
    if own_cdc_source_block(migration_state, session) is not None:
        return None
    if stack_writes_elsewhere(migration_state, session) is not None:
        return None
    streamed = set(getattr(migration_state, "cdc_reconciled_table_names", None) or ())
    names = [t.name for t in getattr(inventory, "tables", None) or () if t.name in streamed]
    stack = migration_state.cdc_stack_name
    if not migration_state.adopt_stack_selection(stack, names):
        return None
    return f"selected the {len(names)} table(s) that '{stack}' streams: {', '.join(names)}"


def _ledger_tables(migration_state, session):
    """The target's overlay ledger records ``{table: record}`` (``{}`` when none), or
    ``None`` when it cannot be read. BLOCKING."""
    ledger = getattr(migration_state, "overlay_ledger", None)
    target = getattr(session, "target_config", None)
    if ledger is None or target is None:
        return {}
    try:
        from dsql_migrator.core.overlay_ledger import overlay_ledger_key

        read = ledger.read(overlay_ledger_key(target))
    except Exception:  # noqa: BLE001 - unreadable
        return None
    if read.status == "unreadable":
        return None
    return dict(read.tables or {})


def _target_overlay_facts_reader(session):
    """``(tables, columns_by_table) -> {table: TableOverlayFacts | None}`` on the target,
    or ``None`` without a target. BLOCKING when called."""
    target = getattr(session, "target_config", None)
    if target is None:
        return None
    from dsql_migrator.core.target_connection import DsqlConnector
    from dsql_migrator.core.target_introspector import target_overlay_facts

    connect = DsqlConnector(target, aws_profile=getattr(session, "aws_profile", None)).connect

    def _read(tables, columns_by_table):
        return target_overlay_facts(
            tables, columns_by_table, connection_factory=connect, probe_rows=True
        )

    return _read


def _seed_dlq_cursor_from_state(controller, migration_state) -> None:
    """Restore the DLQ read cursor (and seen ids) from the SESSION onto a new controller.

    A rebuilt controller otherwise starts cursor-less and re-reads the blind look-back
    window, re-writing every already audited dead letter to the durable activity log
    (N records became 2N, 3N lines). Shared by discovery and the cut-over gate's read.
    """
    _seed = getattr(migration_state, "cdc_dlq_cursor_ms", None)
    if _seed:
        try:
            controller.seed_dlq_cursor(
                _seed, dict(getattr(migration_state, "cdc_dlq_seen_ids", None) or {})
            )
        except AttributeError:
            pass


def cdc_dlq_log_group(stack_name: str) -> str:
    """The CloudWatch log group the DSQL sink writes its dead-letter lines to."""
    return f"/msk-connect/{stack_name}-cdc"


# The longest span the per-table change counts cover ("since CDC started streaming"). One
# CloudWatch request returns at most 100,800 data points: 500 metrics by day for ~200 days.
_APPLIED_OPS_MAX_WINDOW_SECONDS = 180 * 24 * 3600


def _dlq_read_kwargs(migration_state, now: "Optional[datetime]" = None) -> dict:
    """The first-read look-back for this session's dead-letter reads (``{}``: the default).

    A read with no cursor can see only its look-back window, and the default (6 h) is
    shorter than a long Full Load: the dead letters CDC logged before that were never
    counted. When the CDC start is known (the Full Load watermark, or the CDC start for CDC
    only) the window reaches 5 minutes before it, clamped to [6 h, 14 d] so the read stays
    bounded. Only affects a read that has no cursor yet.
    """
    start = getattr(migration_state, "cdc_ops_window_start", None)
    if start is None:
        return {}
    try:
        current = now or datetime.now(timezone.utc)
        elapsed = (current - start).total_seconds() + 300
    except Exception:  # noqa: BLE001 - a malformed start falls back to the default window
        return {}
    return {"window_seconds": int(max(6 * 3600, min(elapsed, 14 * 24 * 3600)))}


def _dlq_read_record(controller, group: str, started_at: datetime):
    """The :class:`CdcDlqReadRecord` a just-finished read of ``group`` proved, or ``None``
    when the controller cannot say (an older double without ``dlq_read_state``).

    A read that CONTINUED a page-capped one began at that one's first call, so the record's
    start is the earlier of the two: the gate asks for a read that started after the latest
    validation, and a continuation begun before it must not count as one."""
    from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord

    reader = getattr(controller, "dlq_read_state", None)
    if not callable(reader):
        return None
    state = reader(group)
    if state is None:
        return None
    began_ms = getattr(state, "started_ms", None)
    if isinstance(began_ms, (int, float)):
        began = datetime.fromtimestamp(began_ms / 1000, tz=timezone.utc)
        if began < started_at:
            started_at = began
    return CdcDlqReadRecord(
        log_group=group,
        started_at=started_at,
        ok=bool(getattr(state, "ok", False)),
        complete=bool(getattr(state, "ok", False))
        and not bool(getattr(state, "truncated", False)),
        error_code=getattr(state, "error_code", None),
        history_start_ms=getattr(state, "history_start_ms", None),
    )


def _discover_cdc_controller(migration_state, session) -> None:
    """Wire the read-only MSK Connect controller, probe stack phase, detect connectors.

    Builds the controller from the session's target region + AWS profile and
    lists connectors, but only counts the ones THIS tool's cdc-stack would create
    (see :func:`_filter_mine`) -- so unrelated connectors in the same region do
    not make the CDC step look "already running". When none of mine are present
    (the normal pre-deploy state) ``cdc_connector_names`` stays empty, so the
    lifecycle card uses the probed stack phase (absent → Deploy, infra → Start).
    Best-effort and read-only: it never deploys anything.
    """
    # Throttle: this runs on every CDC-step render and makes blocking AWS reads
    # (describe_stacks + list_connectors) while mutating CDC state. Re-running it
    # on rapid re-renders (typing, refreshes, the deploy poller) is wasteful and
    # couples render latency to AWS. Skip if a discovery ran very recently; live
    # deploy/stop progress has its own poller, so 5s staleness here is harmless.
    import time as _time

    now = _time.monotonic()
    last = getattr(migration_state, "_cdc_discovery_monotonic", None)
    if last is not None and (now - last) < _CDC_DISCOVERY_THROTTLE_SECONDS:
        return
    migration_state._cdc_discovery_monotonic = now
    # Probe the stack phase (cheap describe_stacks) so the lifecycle card reflects
    # the latest state after a deploy/stop/delete completes.
    _probe_cdc_stack_phase(migration_state, session)
    if stack_of_another_cluster(migration_state, session) is not None:
        # Connectors are found by the stack's name, so these would be another migration's.
        migration_state.set_cdc_connector_names([])
        migration_state.set_cdc_connector_running_names([])
        _sync_cdc_step_status(session, streaming=False)
        return

    # The controller holds the region + AWS profile it was built with (it makes its own
    # boto3 session per call), and nothing ever invalidated it -- so switching the AWS
    # profile on Connect, or repointing the target region, left CDC monitoring reading the
    # OLD identity: connector health, DLQ depth and the per-table CDC columns stayed stale
    # or empty (reads fail closed) and the fix the operator had just applied appeared to
    # do nothing. Read-only surface only (Deploy/Start/Stop build their clients at click
    # time), but silently stale.
    _identity = (
        getattr(getattr(session, "target_config", None), "region", None),
        getattr(session, "aws_profile", None),
    )
    _cached = getattr(migration_state, "cdc_controller", None)
    if _cached is not None:
        _known = getattr(migration_state, "cdc_controller_identity", None)
        if _known is None:
            # Injected directly (tests, adopt paths) -- adopt the CURRENT identity rather
            # than discarding a working controller, so only a real later change drops it.
            migration_state.set_cdc_controller(_cached, _identity)
        elif _known != _identity:
            migration_state.set_cdc_controller(None)
    if getattr(migration_state, "cdc_controller", None) is not None:
        # Controller already wired; just refresh connector detection so a Stop that
        # removed connectors flips the phase back off "running".
        controller = migration_state.cdc_controller
        stack = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
        # (read_ok, connectors): "cannot see them" is NOT "they do not exist". The plain
        # list_connectors() folds a missing kafkaconnect:ListConnectors permission into an
        # empty list, so clearing on emptiness would report a LIVE, streaming pipeline as
        # absent -- and an operator who believes nothing is streaming may edit the CDC
        # inputs or apply foreign keys, which makes the sink dead-letter out-of-order child
        # rows (23503). On a failed read, leave the last known names ALONE: unknown, not
        # asserted either way.
        read_ok, names, running = True, [], []
        try:
            read_ok, raw = _list_connectors_checked(controller)
            names = _filter_mine(raw, stack)
            running = _running_mine(raw, stack)
        except Exception:  # noqa: BLE001 - an older/injected controller without the method
            read_ok = False
        if not read_ok:
            _sync_cdc_step_status(
                session,
                streaming=bool(getattr(migration_state, "cdc_connector_names", []) or []),
            )
            return
        migration_state.set_cdc_connector_names(names)
        migration_state.set_cdc_connector_running_names(running)
        # This is the path a Stop/Delete lands on (the controller is already wired), so
        # it is where the step status has to be able to go back DOWN.
        _sync_cdc_step_status(session, streaming=bool(names))
        return
    target = getattr(session, "target_config", None)
    if target is None:
        return
    try:
        from dsql_migrator.core.msk_connect_controller import (
            build_msk_connect_controller,
        )

        controller = build_msk_connect_controller(
            target.region, aws_profile=getattr(session, "aws_profile", None)
        )
        stack = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
        read_ok, raw = _list_connectors_checked(controller)
        names = _filter_mine(raw, stack)
        running = _running_mine(raw, stack)
    except Exception:  # noqa: BLE001 - no controller is a valid (un-provisioned) state
        return
    # Store the controller regardless (the poller needs it after a later deploy);
    # `running` is driven by whether any of MY connectors are present, not by the
    # controller existing -- so an empty match keeps the Start action visible.
    # Record the identity so a later profile/region change drops this cache instead of
    # serving the old account's view.
    migration_state.set_cdc_controller(controller, _identity)
    _seed_dlq_cursor_from_state(controller, migration_state)
    if not names:
        # No connectors of mine: this is also how a Stop/Delete reads once it lands,
        # so the step status must follow (see _sync_cdc_step_status).
        #
        # CLEAR the names -- this branch used to return WITHOUT writing them, which made an
        # empty live listing fail OPEN. The controller is stored just above regardless, so
        # `cdc_controller is not None and cdc_connector_names` (cdc_pipeline_live) stayed
        # TRUE on whatever names were left over -- and after a restart those come from the
        # session snapshot, which restores them with no AWS confirmation at all (it is gated
        # only on the last UI action not being delete/stop, so a stack deleted from the
        # console leaves them). Observed live: the Schema Conversion screen warned "CDC is
        # streaming to the target" for a cdc-stack that had been deleted twelve hours
        # earlier, while this same discovery had just proved the stack absent -- that screen
        # reads cdc_streaming_started with no AWS call of its own, so nothing else could ever
        # correct it. Writing the empty list is what makes "I looked and there are none"
        # beat a remembered value.
        #
        # Only on a SUCCESSFUL read, though. A failed one also arrives here as "no names",
        # and clearing then would report a live pipeline as absent -- the opposite lie, and
        # the more dangerous one (an operator who thinks nothing is streaming may apply
        # foreign keys, which dead-letters out-of-order child rows, 23503). So a failed read
        # leaves the previous names untouched: unknown, not asserted either way.
        if read_ok:
            migration_state.set_cdc_connector_names([])
            migration_state.set_cdc_connector_running_names([])
        _sync_cdc_step_status(
            session,
            streaming=bool(getattr(migration_state, "cdc_connector_names", []) or []),
        )
        return
    migration_state.set_cdc_connector_names(names)
    migration_state.set_cdc_connector_running_names(running)
    _sync_cdc_step_status(session, streaming=True)


def _sync_cdc_step_status(session, *, streaming: bool) -> None:
    """Track the CDC workflow step to whether MY connectors currently exist.

    The workflow is persisted, and a step in it counts as work to resume. What the screens
    say about CDC is not read from here (``_cdc_state.cdc_shown_state``).

    CDC has no terminal DONE (it is continuous replication that ends only by an
    explicit Stop/Delete), so the honest resting state after a teardown is NOT_STARTED:
    nothing is streaming, and Start CDC is the action on offer again.

    Only ever moves between those two values -- a FAILED or DONE recorded elsewhere is
    left alone rather than being overwritten by a routine discovery pass. Best-effort:
    a workflow write must never break a render.
    """
    want = StepStatus.IN_PROGRESS if streaming else StepStatus.NOT_STARTED
    try:
        current = get_status(session.workflow, WorkflowStep.CDC)
        if current is want:
            return
        # Downgrade only from the status this function itself sets; never clobber a
        # FAILED/DONE that some other path recorded deliberately.
        if not streaming and current is not StepStatus.IN_PROGRESS:
            return
        if streaming and current is not StepStatus.NOT_STARTED:
            return
        session.set_workflow(with_status(session.workflow, WorkflowStep.CDC, want))
    except Exception:  # noqa: BLE001 - workflow sync is best-effort
        pass


# A change rate at or below this (events/sec) counts as "no changes flowing".
# Not 0: the source (Debezium) connector never fully goes silent even when the
# captured tables are idle -- heartbeat.interval.ms=300000 emits a heartbeat record
# every 5 min (~0.0033/s), which the CloudWatch moving average blips up to ~0.03/s,
# so SourceRecordPollRate has an irreducible floor. 0.1/s sits well above that
# heartbeat floor yet far below any real migration change traffic (typically >=1/s),
# so a drained pipeline reads as idle instead of lingering as "streaming". Idle still
# requires BOTH rates below this (see cdc_activity_summary), so a stalled sink (source
# still producing, sink not sending) is NOT mislabelled idle.
_CDC_IDLE_RATE_THRESHOLD = 0.1

# How long the source-flowing-but-sink-silent divergence must have been measured, in total
# since the sink last applied a change, before it is reported as a stall. Both rates are
# 60-second CloudWatch datapoints, so they also diverge on a healthy stream when its writes
# end: for the source's one residual minute, and for as long again when the source's
# datapoint is published a minute after the sink's. An open stall ends only on a sign that
# the sink applies again, which a drained sink never gives, so the wait must outlast both. A
# real stall is permanent (an ejected consumer never rejoins by itself): it is only reported
# later. In total, not in one piece: a source that writes in bursts diverges only during each.
_SINK_STALL_CONFIRM = timedelta(seconds=150)
# The time between two diverging polls further apart than one datapoint (the page was closed)
# was not measured, and is not counted.
_SINK_STALL_MAX_POLL_GAP = timedelta(seconds=LAG_BUCKET_SECONDS)


@dataclass(frozen=True)
class CdcActivitySummary:
    """CDC throughput snapshot for the cutover 'no changes flowing' signal.

    ``source_poll_rate``/``sink_send_rate`` are the latest CloudWatch averages
    (events/sec) across the connectors; ``None`` when unknown (no datapoint /
    CloudWatch unreachable). ``idle`` is True ONLY when both rates are known AND
    ~0 -- an unknown rate yields ``idle=None`` (never asserted idle), so the UI
    never tells the operator "no changes flowing" when it actually cannot tell.

    ``sink_stalled`` is the DIVERGENCE signal for THIS poll: the source is producing
    real change traffic while the sink applies nothing. It is deliberately a separate
    field from ``idle`` rather than a change to it -- ``idle`` gates the cut-over
    "drained" judgement and must keep reading False here (a stalled pipeline is not
    drained), which is exactly why the stall was invisible: not-idle renders as the
    reassuring "Streaming -- changes are flowing".

    ``sink_stall_confirmed`` is what the UI acts on: the divergence was measured for
    :data:`_SINK_STALL_CONFIRM` with no change applied meanwhile. A shorter divergence is
    NOT a stall -- both rates are 60-second CloudWatch datapoints,
    and just after a burst of writes finishes the source still carries its residual
    (plus a Debezium heartbeat every 5 min, which is why the idle threshold is 0.1 and
    not 0) while the sink has legitimately gone quiet with nothing left to apply. That
    transient looks identical to a real stall for up to two minutes, and it fired a false
    "Sink stalled" alarm on a healthy pipeline during demo testing. A REAL stall is
    permanent (an ejected consumer does not rejoin on its own), so requiring
    persistence costs nothing in detection and removes the false positive.

    ``sink_stalled_at`` opens a stall EPISODE at its confirmation and stays set until
    something shows that the sink applies again. The divergence alone also ends when the
    SOURCE goes quiet (the user freezes writes, as Cut over asks) or a rate cannot be
    read, and neither is a recovery: see :attr:`sink_stall_unresolved`.
    """

    source_poll_rate: Optional[float] = None
    sink_send_rate: Optional[float] = None
    idle: Optional[bool] = None
    sink_stalled: Optional[bool] = None
    sink_stall_confirmed: bool = False
    # How long the divergence was measured since the sink last applied a change, and when a
    # poll last measured it (both kept when it ends). Carried forward by _apply_cdc_status.
    sink_diverged_for: timedelta = timedelta(0)
    sink_diverged_at: Optional[datetime] = None
    sink_stalled_at: Optional[datetime] = None
    # When the divergence last ended without a sign that the sink applies again.
    sink_stall_quiet_at: Optional[datetime] = None

    @property
    def sink_stall_unresolved(self) -> bool:
        """The stall is no longer measured, but nothing shows that the sink applies again."""
        return self.sink_stalled_at is not None and not self.sink_stall_confirmed


def sink_not_applying(migration_state) -> bool:
    """A sink stall is open: measured now, or over without a sign that the sink applies
    again. Reads state only."""
    activity = getattr(migration_state, "cdc_activity", None)
    return bool(
        getattr(activity, "sink_stall_confirmed", False)
        or getattr(activity, "sink_stall_unresolved", False)
    )


def cdc_activity_summary(
    health: dict,
    *,
    previous: Optional[CdcActivitySummary] = None,
    last_applied_at: Optional[datetime] = None,
    now: Optional[datetime] = None,
) -> CdcActivitySummary:
    """Summarize per-connector health into an aggregate activity signal (pure).

    Takes the max known rate across connectors for each metric (the worst-case
    "still flowing" signal). ``idle`` is True only when BOTH the source poll rate
    and the sink send rate are known and at/below the idle threshold; if either
    is unknown, ``idle`` is None (cannot confirm caught up). Pure: no AWS/NiceGUI.

    ``sink_stalled`` inverts that pairing: True when the source is above the
    threshold (real changes are being produced) and the sink is at/below it (nothing
    is being applied). That combination is the signature of a sink that has stopped
    writing to DSQL -- e.g. a consumer ejected from its group, which keeps the
    connector at RUNNING with no errored task, so no other signal here catches it.
    Both rates must be known; otherwise it is None (never asserted).

    ``previous`` (the prior poll's summary) carries the measured time of the divergence
    forward, so ``sink_stall_confirmed`` only becomes True once it adds up to
    :data:`_SINK_STALL_CONFIRM`. Pass ``None`` for the first poll. Nothing is added while the
    source is quiet, while a rate is unknown (an unreadable metric is not evidence of a stall)
    or over a gap in the polls. While an episode is open, a divergence measured again is the
    same stall: confirmed at once.

    The sum starts again, and a confirmed stall's episode ends, only on evidence that the
    sink applies: a send rate above the floor, or a lag datapoint whose bucket starts after
    the last poll that measured the divergence (``last_applied_at``: the sink emits one only
    while it works on a change). That poll, not this one: the sink can have resumed and
    drained while nobody polled. The applied-row totals are NOT evidence: they carry no time,
    and CloudWatch can deliver the work done before the stall after it.
    """
    polls = [h.poll_rate for h in health.values() if getattr(h, "poll_rate", None) is not None]
    sends = [h.send_rate for h in health.values() if getattr(h, "send_rate", None) is not None]
    source_poll = max(polls) if polls else None
    sink_send = max(sends) if sends else None
    if source_poll is None or sink_send is None:
        idle: Optional[bool] = None
        sink_stalled: Optional[bool] = None
    else:
        idle = source_poll <= _CDC_IDLE_RATE_THRESHOLD and sink_send <= _CDC_IDLE_RATE_THRESHOLD
        sink_stalled = (
            source_poll > _CDC_IDLE_RATE_THRESHOLD
            and sink_send <= _CDC_IDLE_RATE_THRESHOLD
        )
    now = now or datetime.now(timezone.utc)
    stalled_at = getattr(previous, "sink_stalled_at", None)
    quiet_at = getattr(previous, "sink_stall_quiet_at", None)
    diverged_at = getattr(previous, "sink_diverged_at", None)
    diverged_for = getattr(previous, "sink_diverged_for", timedelta(0))
    if (sink_send is not None and sink_send > _CDC_IDLE_RATE_THRESHOLD) or (
        last_applied_at is not None
        and diverged_at is not None
        and last_applied_at > diverged_at
    ):
        stalled_at = quiet_at = diverged_at = None  # the sink applies again
        diverged_for = timedelta(0)
    confirmed = False
    # Only the time between two polls that both measured the divergence counts.
    if sink_stalled:
        if (
            diverged_at is not None
            and previous.sink_stalled
            and now - diverged_at <= _SINK_STALL_MAX_POLL_GAP
        ):
            diverged_for += now - diverged_at
        diverged_at = now
        confirmed = stalled_at is not None or diverged_for >= _SINK_STALL_CONFIRM
        if confirmed:
            stalled_at = stalled_at or now
    elif stalled_at is not None and previous.sink_stall_confirmed:
        quiet_at = now
    return CdcActivitySummary(
        source_poll_rate=source_poll,
        sink_send_rate=sink_send,
        idle=idle,
        sink_stalled=sink_stalled,
        sink_diverged_for=diverged_for,
        sink_diverged_at=diverged_at,
        sink_stall_confirmed=confirmed,
        sink_stalled_at=stalled_at,
        sink_stall_quiet_at=quiet_at,
    )


# How often the poll may re-read a STOPPED connector's worker log while no known cause has
# matched yet (per connector, per session). Two capped CloudWatch Logs calls per read; zero
# while every connector is healthy or once a cause is held.
_CDC_DIAGNOSIS_READ_INTERVAL_SECONDS = 60.0


def _last_connector_states(migration_state) -> "dict[str, str]":
    """The state of each connector as it was last read: by the poll, or by the discovery
    when no poll has read them since the last Start, Stop or Delete. Pure."""
    view = getattr(migration_state, "cdc_status_view", None)
    if view is not None:
        return dict(getattr(view, "connector_states", None) or {})
    running = set(getattr(migration_state, "cdc_connector_running_names", None) or [])
    return {
        name: (ConnectorState.RUNNING if name in running else ConnectorState.UNASSIGNED).value
        for name in getattr(migration_state, "cdc_connector_names", None) or []
    }


def _folded_connector_state(state, health_entry, last=None):
    """A connector's display state with its CloudWatch task health folded in. Pure.

    MSK reports the CONNECTOR resource, not its task: a connector that is RUNNING while
    ``ErroredTaskCount > 0`` is not streaming, so it reads FAILED. FAILED stays FAILED and
    every other state is unchanged. Without a count (the read failed, or CloudWatch has no
    datapoint) nothing says that a stopped task runs again: a connector that was ``last``
    read as FAILED stays FAILED. ONE rule for the status view and the log read below.
    """
    errored = getattr(health_entry, "errored_tasks", None) if health_entry else None
    if state is ConnectorState.RUNNING and (
        last == ConnectorState.FAILED.value if errored is None else errored > 0
    ):
        return ConnectorState.FAILED
    return state


def _read_connector_diagnoses(migration_state, controller, statuses, health, *, now=None):
    """Read and diagnose the worker log of each STOPPED connector (BLOCKING; worker thread).

    Only for a connector whose folded state is FAILED, at most once per
    ``_CDC_DIAGNOSIS_READ_INTERVAL_SECONDS`` each, and never again once a cause is held
    (see ``claim_cdc_diagnosis_read``). The tail is scoped to the latest task run without
    INFO lines (``episode_only``) and dropped right after matching: only the derived,
    value-masked diagnosis is kept on ``migration_state``. A no-op for a controller without
    the reader or a state without the claim.
    """
    reader = getattr(controller, "connector_log_tail", None)
    stack = getattr(migration_state, "cdc_stack_name", None)
    claim = getattr(migration_state, "claim_cdc_diagnosis_read", None)
    record = getattr(migration_state, "record_cdc_connector_diagnosis", None)
    if not callable(reader) or not stack or not callable(claim) or not callable(record):
        return
    import time as _time

    from dsql_migrator.core.cdc_deployer import diagnose_connector_log, name_source_secret

    secret = getattr(getattr(migration_state, "cdc_deployed_source", None), "secret", "")
    when = _time.monotonic() if now is None else now
    last = _last_connector_states(migration_state)
    for status in statuses or []:
        name = getattr(status, "name", None)
        if not name:
            continue
        state = _folded_connector_state(
            status.state, (health or {}).get(name), last.get(name)
        )
        if state is not ConnectorState.FAILED:
            continue
        epoch = claim(name, now=when, interval=_CDC_DIAGNOSIS_READ_INTERVAL_SECONDS)
        if epoch is None:
            continue
        try:
            tail = reader(stack, name)
        except Exception:  # noqa: BLE001 - advisory; the next interval reads again
            tail = ""
        diagnosis = diagnose_connector_log(
            name, tail if isinstance(tail, str) else "", episode_only=True
        )
        del tail
        if diagnosis is not None:
            guidance = name_source_secret(diagnosis.guidance, secret)
            record(name, replace(diagnosis, guidance=guidance), epoch=epoch)


def _settle_cdc_connector_diagnoses(migration_state, adjusted, health) -> None:
    """Apply step for the held stop causes (in-memory; on the event loop).

    * A connector with a POSITIVE healthy signal -- RUNNING and ``errored_tasks == 0`` --
      ends its episode (an unknown task count keeps the cause: absence of evidence is not
      recovery).
    * Each newly held cause gets ONE durable activity line: the headline and the masked
      guidance, never the raw log.
    * A held cause that means the stack's schema history is missing flags it, by the same
      rule as the Start CDC error (``history_missing_after_failure`` on the deployed MySQL
      snapshot mode). Re-applied on every poll, so a Start-success clear that raced the
      first diagnosis is set again.
    """
    held = dict(getattr(migration_state, "cdc_connector_diagnoses", None) or {})
    if not held:
        return
    recovered = []
    for status in adjusted or []:
        if status.name not in held or status.state is not ConnectorState.RUNNING:
            continue
        entry = (health or {}).get(status.name)
        if entry is not None and entry.errored_tasks == 0:
            recovered.append(status.name)
    clear = getattr(migration_state, "clear_cdc_connector_diagnoses", None)
    if recovered and callable(clear):
        clear(recovered)
        for name in recovered:
            held.pop(name, None)
    take = getattr(migration_state, "take_unaudited_cdc_diagnoses", None)
    if callable(take):
        fresh = take()
        if fresh:
            # Function-local, matching the other activity-log writes in this module.
            from dsql_migrator.core.activity_log import (
                ActivityCategory,
                ActivityStatus,
                log_activity,
            )

            for name, diagnosis in fresh:
                log_activity(
                    ActivityCategory.CDC,
                    f"connector {name} stopped: {diagnosis.headline}",
                    status=ActivityStatus.FAILURE,
                    detail=diagnosis.guidance,
                )
    if not held or getattr(migration_state, "cdc_history_missing", False):
        return
    from dsql_migrator.core.cdc_deployer import history_missing_after_failure

    mode = getattr(migration_state, "cdc_deployed_snapshot_mode", None)
    if any(history_missing_after_failure(mode, d.guidance) for d in held.values()):
        note = getattr(migration_state, "note_cdc_history_missing", None)
        if callable(note):
            note(True)


def _fetch_cdc_status(migration_state, tables=None, logs=True):
    """Read connector state + CloudWatch task health (BLOCKING network I/O).

    Returns ``(statuses, health, dlq_errors, applied_ops, lag_points, lag_series)`` from
    the duck-typed ``MskConnectController``, or ``None`` when there is nothing to read
    or the read fails. ``statuses`` is ``None`` when only the connectors could not be listed:
    the other reads still count. This is the only part of the CDC poll that touches the network,
    so the live poller runs it on a worker thread (``run.io_bound``) -- keeping the
    blocking calls off the NiceGUI event loop so the browser's WebSocket keep-alive
    is never starved. It builds no view (the apply step does that on the loop), but it
    is not a pure read: it writes the DLQ read bookkeeping onto ``migration_state`` --
    the cursor and seen ids, the coverage bound, the value-conversion set, and the
    read's outcome as ``cdc_dlq_pending_read``, which :func:`_apply_cdc_status`
    promotes only after folding the records -- and the stop cause of a connector whose
    task stopped (``cdc_connector_diagnoses``, see :func:`_read_connector_diagnoses`).
    ``tables`` (the migrated table set) scopes the scan-free per-table applied-ops
    metrics read; omitted (non-UI callers) -> skipped. The value-conversion read uses
    it to tell a table name holding a '.' from its column, else the reconciled tables.
    ``logs`` off skips the dead-letter and the value-conversion read: a page with its own
    dead-letter check would count a record twice. Whether the connectors and their tasks could
    be read, and when, goes to ``note_cdc_status_read``.
    """
    controller = getattr(migration_state, "cdc_controller", None)
    names = list(getattr(migration_state, "cdc_connector_names", []) or [])
    if controller is None or not names:
        return None
    try:
        statuses = controller.connector_statuses(names)
        health = controller.connector_health(names)
    except Exception as exc:  # noqa: BLE001 - keep the last good view on any error
        migration_state.note_cdc_status_read(
            datetime.now(timezone.utc), (str(exc).splitlines() or [type(exc).__name__])[0][:300]
        )
        return None
    # Best-effort: why a connector stopped, from its worker log -- only for a stopped one,
    # throttled and sticky, so a healthy pipeline makes no log call at all. Never fatal.
    try:
        _read_connector_diagnoses(migration_state, controller, statuses, health)
    except Exception:  # noqa: BLE001 - advisory, never break the poll
        _logger.warning("connector stop-cause read failed", exc_info=True)
    # Best-effort: read the sink's per-table applied-ops (Inserts/Updates/Deletes) so
    # the per-table monitor shows CDC progress WITHOUT a source/target COUNT(*).
    # Only when the controller exposes the reader and we know the table set; never
    # fatal (the COUNT-based fallback still renders if this is empty).
    applied_ops: dict = {}
    stack = getattr(migration_state, "cdc_stack_name", None)
    ops_reader = getattr(controller, "applied_ops_by_table", None)
    if callable(ops_reader) and stack and tables:
        # Scope the applied-ops window to events applied SINCE the Full Load watermark
        # (this migration's gapless resume point), so ops from PRIOR CDC runs still
        # inside the sink metric's long trailing window are excluded -- a clean
        # Full-Load->CDC run with no post-watermark writes then reads 0. Falls back to
        # the reader's default window when the start is unknown.
        _ops_kwargs: dict = {}
        _since = getattr(migration_state, "cdc_ops_window_start", None)
        if _since is not None:
            try:
                _elapsed = (datetime.now(timezone.utc) - _since).total_seconds()
                _ops_kwargs["window_seconds"] = int(
                    max(60, min(_elapsed, _APPLIED_OPS_MAX_WINDOW_SECONDS))
                )
            except Exception:  # noqa: BLE001 - fall back to the default window
                _ops_kwargs = {}
        try:
            applied_ops = dict(ops_reader(stack, list(tables), **_ops_kwargs) or {})
        except Exception:  # noqa: BLE001 - advisory, keep status even if it fails
            applied_ops = {}
    # Best-effort: read per-table end-to-end replication lag (ms) from the sink's
    # ReplicationLagMs metric -- a time-based, PK-agnostic lag for the "Stream lag"
    # column (accurate, unlike the MAX(pk) leading-edge fallback). Never fatal. None = the
    # read failed, which must not read as "the sink applied nothing" ({}).
    lag_points: Optional[dict] = {}
    lag_reader = getattr(controller, "replication_lag_by_table", None)
    if callable(lag_reader) and stack and tables:
        try:
            lag_points = lag_reader(stack, list(tables))
        except Exception:  # noqa: BLE001 - advisory, keep status even if it fails
            lag_points = None
    # Best-effort: pipeline-wide replication-lag TIME SERIES (max across tables per
    # 1-minute bucket over the trailing window) for the "Stream lag over time" trend
    # chart. Reuses the same CloudWatch metric the per-table read fetches; never fatal.
    lag_series: list = []
    series_reader = getattr(controller, "replication_lag_series", None)
    if callable(series_reader) and stack and tables:
        try:
            lag_series = list(series_reader(stack, list(tables)) or [])
        except Exception:  # noqa: BLE001 - advisory, keep status even if it fails
            lag_series = []
    # Best-effort: pull NEW sink dead-letter events from the connector's
    # CloudWatch log group so the DLQ surface reflects the real pipeline (not just
    # in-tool errors). Only when the controller exposes the reader; never fatal.
    dlq_errors: list = []
    stack_name = getattr(migration_state, "cdc_stack_name", None)
    reader = getattr(controller, "dlq_errors", None)
    if callable(reader) and stack_name and logs:
        _group = cdc_dlq_log_group(stack_name)
        # Stamped BEFORE the read: the cut-over gate compares it with the validation
        # finish time, so it must never claim more than the read can have seen.
        _started = datetime.now(timezone.utc)
        try:
            # One instant for both clocks (see read_cdc_dlq_once).
            dlq_errors = list(
                reader(_group, now=_started, **_dlq_read_kwargs(migration_state)) or []
            )
        except Exception as exc:  # noqa: BLE001 - advisory, keep status even if logs fail
            dlq_errors = []
            from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord

            migration_state.cdc_dlq_pending_read = CdcDlqReadRecord(
                log_group=_group,
                started_at=_started,
                ok=False,
                complete=False,
                error_code=type(exc).__name__[:64],
            )
        else:
            # What the read PROVED (ok / complete / coverage start), promoted by the apply
            # step after the fold. None for a controller that cannot say.
            try:
                _record = _dlq_read_record(controller, _group, _started)
            except Exception:  # noqa: BLE001 - advisory bookkeeping only
                _record = None
            if _record is not None:
                migration_state.cdc_dlq_pending_read = _record
            # Persist the read position on the SESSION so a rebuilt controller resumes
            # here instead of re-reading the blind look-back window and re-auditing every
            # dead letter it already wrote.
            try:
                cursor_ms, seen = controller.dlq_cursor_state()
                migration_state.cdc_dlq_cursor_ms = cursor_ms
                migration_state.cdc_dlq_seen_ids = seen
            except Exception:  # noqa: BLE001 - advisory bookkeeping only
                pass
            # Whether that read could see the WHOLE dead-letter history. A bounded read
            # makes the quarantine count a lower bound, and the count is the number a
            # cut-over decision turns on -- so carry the reason to the UI and the log
            # instead of publishing a total-looking number.
            try:
                bound = controller.dlq_coverage_bound(f"/msk-connect/{stack_name}-cdc")
            except Exception:  # noqa: BLE001 - advisory, never break the poll
                bound = None
            migration_state.cdc_dlq_coverage_bound = bound
    # Best-effort: SOURCE-connector value-conversion failures from the SAME log group --
    # a column the connector could not convert and delivered as NULL. Deliberately NOT
    # part of the returned tuple and NOT folded into dlq_errors: the row LANDED, so it
    # must never touch the quarantine count. Merged onto the state here (as the DLQ
    # cursor bookkeeping above is) because the signal is a sticky SET that must survive a
    # poll which read nothing new and a controller rebuild; re-reading is idempotent, so
    # unlike the DLQ count it needs no cursor seeding.
    conv_reader = getattr(controller, "value_conversion_failures", None)
    if callable(conv_reader) and stack_name and logs:
        from dsql_migrator.core.cdc_value_conversion import VALUE_CONVERSION_MAX_TRACKED

        # The streamed names tell a logged "<table>.<column>" apart where a table name
        # holds a '.' (shop.orders.v2.qty is table shop.orders.v2, not orders.v2). The
        # caller's migrated set, else the tables reconciled from the live stack -- the set
        # a session with no table scope still streams.
        _conv_tables = list(
            tables or getattr(migration_state, "cdc_reconciled_table_names", None) or []
        )
        try:
            fresh = list(
                conv_reader(f"/msk-connect/{stack_name}-cdc", tables=_conv_tables) or []
            )
        except Exception:  # noqa: BLE001 - advisory, never break the poll
            fresh = []
        if fresh:
            known = list(
                getattr(migration_state, "cdc_value_conversion_failures", None) or []
            )
            seen_columns = {(f.table, f.column, f.type_name) for f in known}
            for failure in fresh:
                key = (failure.table, failure.column, failure.type_name)
                if key in seen_columns or len(known) >= VALUE_CONVERSION_MAX_TRACKED:
                    continue
                seen_columns.add(key)
                known.append(failure)
            migration_state.cdc_value_conversion_failures = known
    migration_state.note_cdc_status_read(
        datetime.now(timezone.utc),
        getattr(controller, "health_error", None)
        if statuses is not None
        else getattr(controller, "list_error", None) or "The connectors could not be listed.",
    )
    return statuses, health, dlq_errors, applied_ops, lag_points, lag_series


def cdc_error_log_key(migration_state) -> str:
    """Return the error-log key the CDC stream records DLQ events under.

    The single error log is keyed by job id, but CDC commonly runs WITHOUT a Full
    Load job in this session (CDC-only, or a resumed stream), so
    ``migration_state.job_id`` is ``None`` -- and keying off ``"" `` would silently
    drop every quarantined record (the DLQ panel would always read empty even
    though CloudWatch has events). Fall back to a STABLE per-stack key
    (``"cdc:<stack>"``) so DLQ fold, depth, the record list, the activity-log
    lines, and the download all agree on one key whether or not a Full Load ran.
    """
    # PINNED for the life of the migration state. ``migration_state.job_id`` is REPLACED
    # by a Full Load retry ("Retry unfinished tables" / per-table "Reload"; G129: run with
    # CDC stopped, between a Stop CDC and the next Start CDC), so returning it live re-keyed
    # every CDC surface of the migration: the DLQ card fell to a grey "0 quarantined / No
    # records quarantined", its download and Ask-AI-DBA buttons disappeared, the per-table
    # consistency badges flipped to "consistent", and the drift banner cleared -- for
    # records that were still there, under the previous job id. Pinning the FIRST key the
    # session resolves keeps the fold, depth, record list, activity lines and download on
    # one key for the whole run. Start over builds fresh state, so the pin does not outlive
    # a migration.
    pinned = getattr(migration_state, "cdc_log_key", None)
    if pinned:
        return pinned
    job_id = getattr(migration_state, "job_id", None)
    stack = getattr(migration_state, "cdc_stack_name", None) or CDC_DEFAULT_STACK_NAME
    key = job_id if job_id else f"cdc:{stack}"
    try:
        migration_state.cdc_log_key = key
    except Exception:  # noqa: BLE001 - a read-only double just gets the computed key
        pass
    return key


def is_cdc_error_record(record) -> bool:
    """True when this error record came from the CDC stream, not the Full Load.

    ``cdc_error_log_key`` returns the Full Load ``job_id`` whenever one exists, so both
    sources share ONE error-log key -- which put Full Load quarantines inside the
    "Dead-letter queue (poison records)" card. That is wrong three ways: Full Load has
    no DLQ (its batch loader sets a row aside; no message ever reaches a broker), the
    card's copy then claims those rows were "isolated to the DLQ (the pipeline keeps
    running)" when no pipeline existed at the time, and -- worst -- a user who has just
    excluded an oversized column sees a non-zero count and concludes the exclusion
    failed, when a zero CDC count is exactly the proof that it worked.

    The discriminator already exists in the data: the Full Load writers set
    ``chunk_id`` to the table name (``_engine.py``), while CDC's ``surface_errors``
    (``core/cdc.py``) never sets it. So ``chunk_id is None`` means "not from the Full
    Load". Keyed on that rather than on a timestamp cut-off: a "since CDC started"
    filter depends on a start time that a restored session loses, and Full Load
    quarantines minutes before a CDC start would be indistinguishable anyway.

    Pure; a record whose ``chunk_id`` is absent entirely counts as CDC.
    """
    return getattr(record, "chunk_id", None) is None


class CdcDlqRecords(list):
    """The CDC dead letters the error log still holds, oldest first; ``dropped`` counts, per
    table, the older ones it no longer holds (``core.error_log.CDC_RECORDS_KEPT``)."""

    def __init__(self, records=(), dropped=None) -> None:
        super().__init__(records)
        self.dropped: dict[str, int] = dict(dropped or {})


def cdc_dlq_dropped_count(records) -> int:
    """How many older dead letters the log no longer holds beside ``records``. Pure."""
    return sum((getattr(records, "dropped", None) or {}).values())


def cdc_dlq_records(migration_state, log_key: str) -> list:
    """Read the error log for ``log_key`` and keep only the CDC-sourced records.

    The log keeps the newest of them only, so their number is not the depth: that is
    :func:`cdc_dlq_summary`'s, which counts the dropped ones too.

    The one place the CDC/Full-Load split is applied. Every DLQ surface -- the depth
    badge, the per-table chips, the record list and the download -- must go through
    this, because they all read the same key: filtering one of them alone would make
    the count disagree with the rows beneath it.

    Memoized on how many records ARRIVED (``ErrorLogStore.count``, which only grows): the
    CDC poll and the screen re-render call this 4-5 times per ~5 s tick, and each call used
    to copy the whole error log and re-run the per-record CDC/Full-Load predicate. An
    unchanged count means an unchanged view, so the copy+filter runs only when a NEW record
    arrived; a log reset changes the count, and Start over (``reset_in_place`` re-runs the
    state's ``__init__``) drops the memo itself -- a CDC-only log key is the same across it.
    The returned list is a shared READ-ONLY view (all callers iterate it or ``sorted()`` a
    copy -- none mutate it in place).

    Best-effort: an unreadable log yields ``[]`` rather than breaking the panel.
    """
    if not log_key:
        return []
    error_log = getattr(migration_state, "error_log", None)
    if error_log is None:
        return []
    try:
        count = error_log.count(log_key)
    except Exception:  # noqa: BLE001 - advisory list; never break the panel
        return []
    cache = getattr(migration_state, "_cdc_dlq_records_cache", None)
    if cache is not None and cache[0] == log_key and cache[1] == count:
        return cache[2]
    try:
        records, dropped = error_log.held(log_key)
    except Exception:  # noqa: BLE001 - advisory list; never break the panel
        return []
    filtered = CdcDlqRecords((r for r in records or () if is_cdc_error_record(r)), dropped)
    try:
        migration_state._cdc_dlq_records_cache = (log_key, count, filtered)
    except Exception:  # noqa: BLE001 - caching is best-effort; correctness unaffected
        pass
    return filtered


def cdc_dlq_shown_message(record) -> str:
    """A dead-letter record's reason as the CDC step shows it. Pure.

    A source TRUNCATE's reason ends in the sink's own "Recovery: reload this table on the
    Full Load step with 'Drop & reload'" clause, which leaves out Stop CDC and is impossible
    in CDC only (no Full Load step). The drift banner gives the runbook for the run's
    migration type, so every surface built from these records -- the record list, and the AI
    DBA's facts and dead-letter samples -- drops that clause rather than contradicting it.
    Display only: the stored message and the download keep the full text, and deployed sink
    plugins keep emitting the clause, so this stays when the sink rewords it.
    """
    from dsql_migrator.core.cdc_dlq import SOURCE_TRUNCATE_CODE

    message = str(getattr(record, "message", None) or "")
    if getattr(record, "error_code", None) == SOURCE_TRUNCATE_CODE:
        return message.split(" Recovery:", 1)[0]
    return message


def full_load_error_records(error_log, job_id: str) -> list:
    """Read ``job_id``'s error records and keep only the Full Load's own.

    The mirror of :func:`cdc_dlq_records`, and needed for the same reason: CDC records
    under the Full Load's ``job_id`` whenever one ran (see :func:`cdc_error_log_key`),
    so an unfiltered read here counts DEAD-LETTERED rows as Full Load failures. That
    inflates "Download Full Load error log (N errors)" and puts CDC rows in the file --
    the same defect as the DLQ card, pointing the other way, and it reads at cut-over as
    "the Full Load lost N rows" when it did not.

    Filtering both directions is what makes the two screens add up to the whole log.

    Best-effort: an unreadable log yields ``[]`` rather than breaking the panel.
    """
    if not job_id:
        return []
    try:
        records = error_log.records(job_id)
    except Exception:  # noqa: BLE001 - advisory; never break the panel
        return []
    return [r for r in records or () if not is_cdc_error_record(r)]


def full_load_error_records_for(error_log, job) -> list:
    """Full Load error records for ``job``, resolved across its retry lineage.

    A retry runs under a NEW job id (the job manager enforces uniqueness), so reading
    ``job.job_id`` alone returns nothing for the tables the retry did NOT re-run: their
    chunk -- and its quarantined-row count -- was carried forward, but their per-row
    records stayed under the prior job id. That rendered a count with no reason, and the
    oversized-LOB recovery action (keyed on those records) disappeared for exactly the
    table that still needed it.

    ``job.table_error_job_ids`` maps table -> the job id that owns its records; anything
    absent belongs to ``job.job_id``. Retried tables are deliberately NOT in the map, so
    they get a clean slate -- a successful re-load must not resurrect its old reasons.

    Records are returned oldest-first by ``occurred_at`` so the merged view (and the
    downloadable log) has one deterministic order regardless of which job wrote what.
    """
    job_id = getattr(job, "job_id", None) or ""
    owners = dict(getattr(job, "table_error_job_ids", None) or {})
    if not owners:
        return full_load_error_records(error_log, job_id)   # first run: unchanged path
    merged: list = []
    for key in [job_id, *sorted(set(owners.values()))]:
        if not key:
            continue
        for record in full_load_error_records(error_log, key):
            # A record counts only from the job that OWNS its table, so a retried
            # table's superseded records stay invisible even though they still exist.
            if (owners.get(record.table) or job_id) == key:
                merged.append(record)
    def _when(record):
        # Never compares a datetime against a placeholder: records with no stamp sort
        # last as a group instead of raising TypeError mid-render.
        stamp = getattr(record, "occurred_at", None)
        return (0, stamp) if stamp is not None else (1, None)

    merged.sort(key=_when)
    return merged


def full_load_error_summary_for(error_log, job):
    """:func:`full_load_error_summary` over the retry lineage (see
    :func:`full_load_error_records_for`)."""
    from dsql_migrator.core.models import ErrorLogSummary

    records = full_load_error_records_for(error_log, job)
    by_table: dict[str, int] = {}
    for record in records:
        by_table[record.table] = by_table.get(record.table, 0) + 1
    return ErrorLogSummary(
        total_errors=len(records),
        errors_by_table=by_table,
        log_available=bool(records),
    )


def full_load_latest_messages_for(error_log, job) -> dict:
    """:func:`full_load_latest_messages` over the retry lineage (see
    :func:`full_load_error_records_for`)."""
    messages: dict[str, str] = {}
    for record in full_load_error_records_for(error_log, job):
        messages[record.table] = record.message
    return messages


def full_load_error_summary(error_log, job_id: str):
    """Summarize ONLY the Full Load's own error records under ``job_id``.

    Same shape as ``ErrorLogStore.summary`` so it drops into the existing Full Load
    consumers (count badge, per-table rows, download label). See
    :func:`full_load_error_records`.
    """
    from dsql_migrator.core.models import ErrorLogSummary

    records = full_load_error_records(error_log, job_id)
    by_table: dict[str, int] = {}
    for record in records:
        by_table[record.table] = by_table.get(record.table, 0) + 1
    return ErrorLogSummary(
        total_errors=len(records),
        errors_by_table=by_table,
        log_available=bool(records),
    )


def full_load_latest_messages(error_log, job_id: str) -> dict:
    """Latest message per table, from the Full Load's own records only.

    Drives the per-table failure reason in the Full Load table; without the filter a
    dead-lettered CDC row could supply the "why" for a table the Full Load loaded fine.
    """
    messages: dict[str, str] = {}
    for record in full_load_error_records(error_log, job_id):
        messages[record.table] = record.message
    return messages


def cdc_dlq_summary(migration_state, log_key: str):
    """Summarize ONLY the CDC-sourced records under ``log_key``.

    Same shape as ``ErrorLogStore.summary`` (total + per-table counts +
    ``log_available``) so it drops into the DLQ panel's existing consumers, but built
    from :func:`cdc_dlq_records` so Full Load quarantines never inflate the DLQ depth
    or add a table chip. See :func:`is_cdc_error_record` for why they were mixed. The
    counts include the older records the log no longer holds.
    """
    from dsql_migrator.core.models import ErrorLogSummary

    records = cdc_dlq_records(migration_state, log_key)
    by_table: dict[str, int] = dict(getattr(records, "dropped", None) or {})
    for record in records:
        by_table[record.table] = by_table.get(record.table, 0) + 1
    return ErrorLogSummary(
        total_errors=sum(by_table.values()),
        errors_by_table=by_table,
        log_available=bool(records),
    )


def cdc_schema_drift_summary(migration_state, log_key: str) -> list:
    """Group the CDC DLQ records that a drift kind explains.

    Reads the SAME CDC-filtered records as :func:`cdc_dlq_summary` (so the drift
    banner and the DLQ depth agree), classifies each record via
    :func:`~dsql_migrator.core.cdc.classify_schema_drift` (its code, and for a 23502 the
    record shape the reason proves), and returns one :class:`SchemaDriftSummary` per
    (table, kind) that had at least one such record. Ordinary poison rows (no drift kind)
    are skipped, so an empty list means "nothing classified". The count is cumulative: every
    fold calls this (:func:`_fold_cdc_dlq_errors`), so each record is counted while the log
    still holds it.
    Best-effort and pure; never raises into the poller.

    Each group also carries its distinct normalized ``codes`` and the value-free names its
    reasons give (at most :data:`_VALUE_FIT_COLUMN_LIMIT`, first-seen order): a value-fit
    refusal's ``"<column> <type>"`` (and each one the column note of a 22001 / 22003 names,
    sink plugin v59+), the column a NULL-sent 23502 named, the column a 23502
    proves was not sent, a 23514's constraint, the unique index a 23505 names. Other kinds
    carry none. A value-fit group also keeps apart the names the sink's own refusals gave
    (``sink_columns``, under a cap of its own of the same size), which its "why" is chosen by;
    its ``columns`` list those first and fill the rest of the cap with the notes' names, so
    the column a TIME "why" speaks of is always among the ones the banner shows.

    INCREMENTAL: the CDC poll and the AI tool call this every few seconds over a log that
    drops its oldest records, so the fold is memoized on
    ``migration_state._cdc_drift_summary_cache`` by (log key, processed count, identity of the
    last processed record), the count including the dropped ones. An unchanged log
    returns the stored groups; a longer one parses only the new tail; anything else (a reset,
    another key, or new record objects under the same key and count) rebuilds from the start,
    and Start over drops the memo with the state's ``__init__``. No I/O; memory is O(groups).
    The groups returned are a shared READ-ONLY view.
    """
    from dsql_migrator.core.cdc import (
        SchemaDriftKind,
        classify_schema_drift,
        not_null_evidence,
    )
    from dsql_migrator.core.cdc_dlq import (
        check_constraint_from_reason,
        value_fit_column_from_reason,
        value_fit_columns_from_reason,
    )
    from dsql_migrator.core.models import SchemaDriftSummary

    records = cdc_dlq_records(migration_state, log_key)
    if not records:
        return []
    # Positions count from the first record that ever arrived: ``records`` starts after the
    # dropped ones.
    dropped = cdc_dlq_dropped_count(records)
    total = dropped + len(records)
    counts: dict[tuple[str, str], int] = {}
    names: dict[tuple[str, str], list[str]] = {}
    sink_names: dict[tuple[str, str], list[str]] = {}
    codes: dict[tuple[str, str], set[str]] = {}
    start = dropped
    cache = getattr(migration_state, "_cdc_drift_summary_cache", None)
    if isinstance(cache, tuple) and (len(cache) != 8 or cache[0] != log_key):
        cache = None
    if cache is not None and 0 < dropped and cache[1] > total:
        # A later fold already counted more than this (older) view holds: a rebuild from it
        # would lose what was dropped.
        return list(cache[7])
    if cache is not None and 0 < cache[1] <= total and (
        cache[1] <= dropped or records[cache[1] - dropped - 1] is cache[2]
    ):
        if cache[1] == total:
            return list(cache[7])
        # Copy-then-extend: a reader holding the stored tuple keeps a consistent view.
        counts = dict(cache[3])
        names = {key: list(value) for key, value in cache[4].items()}
        codes = {key: set(value) for key, value in cache[5].items()}
        sink_names = {key: list(value) for key, value in cache[6].items()}
        start = max(cache[1], dropped)
    for record in records[start - dropped:]:
        code = getattr(record, "error_code", None)
        message = getattr(record, "message", None)
        kind = classify_schema_drift(code, message)
        if kind is None:
            continue
        key = (record.table, kind.value)
        counts[key] = counts.get(key, 0) + 1
        codes.setdefault(key, set()).add(str(code).strip().upper())
        seen = names.setdefault(key, [])
        if kind is SchemaDriftKind.VALUE_DOES_NOT_FIT:
            # The sink's own refusal names one column; Aurora DSQL's 22001 / 22003 (sink
            # plugin v59+) every column that cannot hold its value. The sink's are also kept
            # apart, under their own cap: the group's "why" is chosen by them alone, and they
            # are listed ahead of the notes' names (below), so notes never push them out.
            own = sink_names.setdefault(key, [])
            if len(seen) >= _VALUE_FIT_COLUMN_LIMIT and len(own) >= _VALUE_FIT_COLUMN_LIMIT:
                continue  # both caps are reached: no more parsing for this group
            sink = value_fit_column_from_reason(message)
            if sink is not None and sink not in own and len(own) < _VALUE_FIT_COLUMN_LIMIT:
                own.append(sink)
            for named in (sink,) if sink is not None else value_fit_columns_from_reason(message):
                if named not in seen and len(seen) < _VALUE_FIT_COLUMN_LIMIT:
                    seen.append(named)
            continue
        if len(seen) >= _VALUE_FIT_COLUMN_LIMIT:
            continue  # the per-group cap is reached: no more parsing for this group
        name = None
        if kind in (SchemaDriftKind.DROP_COLUMN, SchemaDriftKind.NULLABILITY_CHANGE):
            column, sent = not_null_evidence(message)
            # A drop-column group names the column only when the record PROVES it was not
            # sent; an evidence-free one names none rather than guessing.
            if kind is SchemaDriftKind.NULLABILITY_CHANGE or sent is False:
                name = column
        elif kind in (SchemaDriftKind.CHECK_VIOLATION, SchemaDriftKind.UNIQUE_CONFLICT):
            # The sink's " [constraint: <name>]" suffix names a unique index (23505) the same
            # way it names a CHECK (23514): an identifier, never a value.
            name = check_constraint_from_reason(message)
        if name and name not in seen:
            seen.append(name)
    result = tuple(
        SchemaDriftSummary(
            table=table,
            kind=kind,
            count=count,
            columns=_listed_names(
                names.get((table, kind), ()), sink_names.get((table, kind), ())
            ),
            codes=sorted(codes.get((table, kind), ())),
            sink_columns=list(sink_names.get((table, kind), ())),
        )
        for (table, kind), count in sorted(counts.items())
    )
    try:
        migration_state._cdc_drift_summary_cache = (
            log_key, total, records[-1], counts, names, codes, sink_names, result
        )
    except Exception:  # noqa: BLE001 - caching is best-effort; correctness unaffected
        pass
    return list(result)


# How many value-free names (a "<column> <type>", a column, a constraint) one group names.
_VALUE_FIT_COLUMN_LIMIT = 6


def _listed_names(names, sink_names) -> list:
    """The names a group lists: the sink's own value-fit refusals first (only a value-fit
    group has any), then the other names in first-seen order, each once, at most
    :data:`_VALUE_FIT_COLUMN_LIMIT`. ``names`` holds the first names of either source up to
    the cap, so it always holds enough of the others to fill the slots the sink's leave."""
    own = list(sink_names)
    return (own + [name for name in names if name not in own])[:_VALUE_FIT_COLUMN_LIMIT]


# How long between two logged applied-rows roll-ups. The CDC status poll runs every few
# seconds; logging per poll would bury the discrete control-plane milestones the file
# exists for (its own docstring's "do not flood the rotated file"). 10 minutes keeps a
# multi-hour stream to tens of lines while still proving, at cut-over review time, that
# rows were flowing and roughly when.
_CDC_APPLIED_ROLLUP_INTERVAL_SECONDS = 600.0

# Tables named in one roll-up line, most active first. ``log_activity`` truncates a detail
# at 500 characters, and a silent truncation in the one line that evidences the data path
# would be worse than an explicit "+N more".
_CDC_APPLIED_ROLLUP_TABLES = 6


def cdc_applied_totals(applied_ops: "Optional[Mapping[str, Mapping[str, int]]]") -> tuple:
    """Return ``(inserts, updates, deletes)`` summed across tables. Pure."""
    inserts = updates = deletes = 0
    for ops in (applied_ops or {}).values():
        inserts += int((ops or {}).get("inserts", 0) or 0)
        updates += int((ops or {}).get("updates", 0) or 0)
        deletes += int((ops or {}).get("deletes", 0) or 0)
    return (inserts, updates, deletes)


def cdc_applied_rollup_due(
    totals: tuple,
    *,
    last_totals: "Optional[tuple]",
    last_at: "Optional[float]",
    now: float,
    interval_seconds: float = _CDC_APPLIED_ROLLUP_INTERVAL_SECONDS,
) -> bool:
    """Whether an applied-rows roll-up should be written now. Pure.

    Two conditions, both required. The totals must have CHANGED -- an idle stream must not
    tick out identical lines forever -- and ``interval_seconds`` must have passed since the
    last logged roll-up. The first roll-up with any activity is always due (``last_at`` is
    ``None``), so a short stream that ends before the first interval still leaves evidence.
    """
    if totals == (0, 0, 0):
        return False
    if last_totals is not None and totals == tuple(last_totals):
        return False
    if last_at is None:
        return True
    return (now - float(last_at)) >= interval_seconds


def cdc_applied_rollup_detail(
    applied_ops: "Optional[Mapping[str, Mapping[str, int]]]",
    *,
    limit: int = _CDC_APPLIED_ROLLUP_TABLES,
) -> str:
    """One bounded, value-free line describing what CDC has applied so far. Pure.

    Cumulative per-table counts, busiest table first, capped at ``limit`` with an explicit
    "+N more table(s)" tail so the 500-char detail cap can never truncate it silently.
    """
    inserts, updates, deletes = cdc_applied_totals(applied_ops)
    ranked = sorted(
        ((name, ops or {}) for name, ops in (applied_ops or {}).items()),
        key=lambda pair: -(
            int(pair[1].get("inserts", 0) or 0)
            + int(pair[1].get("updates", 0) or 0)
            + int(pair[1].get("deletes", 0) or 0)
        ),
    )
    shown = "; ".join(
        f"{name} {int(ops.get('inserts', 0) or 0)}i/"
        f"{int(ops.get('updates', 0) or 0)}u/{int(ops.get('deletes', 0) or 0)}d"
        for name, ops in ranked[:limit]
    )
    more = len(ranked) - limit
    return (
        f"cumulative since the stream started: {inserts} insert(s), {updates} update(s), "
        f"{deletes} delete(s)"
        + (f" — {shown}" if shown else "")
        + (f" (+{more} more table(s))" if more > 0 else "")
    )


# The dead letters of one table that get an activity-log line each (see _fold_cdc_dlq_errors).
_DLQ_AUDIT_LINES_PER_TABLE = 100


def _fold_cdc_dlq_errors(migration_state, dlq_errors) -> str:
    """Fold newly-read dead letters into the error log, the audit trail and the ledger.

    The DLQ part of :func:`_apply_cdc_status`, shared with the cut-over gate's own read
    (:func:`apply_cdc_dlq_read`) so both land records the same way. Returns the CDC
    error-log key. Only records whose identity was NOT audited before reach the per-table
    ledger, so a re-surfaced record is never counted twice. Event loop only.
    """
    # CDC records under a stable key even when no Full Load job exists this session
    # (see cdc_error_log_key) -- otherwise an empty job_id would drop every DLQ event.
    job_id = cdc_error_log_key(migration_state)
    # Fold any newly-read DLQ events into the single error log so DLQ depth and the
    # per-table "Quarantined" count reflect the real pipeline. Reuse the CDC
    # orchestrator's CdcConnectorError -> DataErrorRecord conversion (credential-free).
    if dlq_errors and job_id:
        from dsql_migrator.core.cdc import CdcPipelineOrchestrator

        CdcPipelineOrchestrator(error_source=lambda: dlq_errors).surface_errors(
            job_id, migration_state.error_log
        )
        # Count the drift now, while the log still holds these records: it keeps only the
        # newest, and the cut-over gate folds reads without building the drift view.
        cdc_schema_drift_summary(migration_state, job_id)
        # Also record each NEW DLQ event in the durable activity-log file, so a
        # quarantine is auditable outside the live UI (the file persists; the UI's
        # in-memory error log does not). The controller's dlq_errors() already
        # cursor-dedups, so what reaches here is the new-since-last-poll set -- one
        # FAILURE line per quarantined record, credential-free (table + SQLSTATE +
        # reason; no row values or SQL). After a table's first _DLQ_AUDIT_LINES_PER_TABLE
        # records, one line per read, table and SQLSTATE says how many more: a flood wrote
        # every record, and the size-limited file lost all that was logged before it.
        from dsql_migrator.core.activity_log import (
            ActivityCategory,
            ActivityStatus,
            log_activity,
        )
        from dsql_migrator.core.error_log import CDC_RECORDS_KEPT

        # Belt AND braces: the cursor above is the primary dedup, but this write is
        # DURABLE and was not idempotent, so any path that re-surfaced a record (a
        # controller rebuilt before the cursor was restored, an app restart) turned N
        # quarantines into 2N/3N audit lines and the log could no longer answer "how many
        # rows did the pipeline drop?". Key on the record's own identity for the session.
        _audited = migration_state.cdc_dlq_audited_keys
        # The same identity decides what the per-table ledger counts: only a record seen
        # for the first time, so a re-surfaced one never inflates the cut-over gate.
        _fresh = []
        _ledger = getattr(migration_state, "cdc_dlq_ledger", None) or {}
        _logged = {table: entry.count for table, entry in _ledger.items()}
        _more: dict[tuple, list] = {}
        for err in dlq_errors:
            _key = (
                getattr(err, "table", None),
                getattr(err, "error_code", None),
                getattr(err, "message", None),
                str(getattr(err, "occurred_at", "") or ""),
            )
            if _key in _audited:
                continue
            _audited[_key] = None
            _fresh.append(err)
            _table = getattr(err, "table", None)
            _logged[_table] = _logged.get(_table, 0) + 1
            if _logged[_table] > _DLQ_AUDIT_LINES_PER_TABLE:
                _more.setdefault((_table, _key[1]), []).append(_key[2])
                continue
            log_activity(
                ActivityCategory.CDC,
                "quarantine record to DLQ",
                status=ActivityStatus.FAILURE,
                target=_table,
                error_code=_key[1],
                detail=_key[2],
            )
        for (_table, _code), _messages in _more.items():
            log_activity(
                ActivityCategory.CDC,
                "quarantine records to DLQ",
                status=ActivityStatus.FAILURE,
                target=_table,
                error_code=_code,
                detail=(
                    f"{len(_messages):,} more record(s) in this read, {_logged[_table]:,} for "
                    f"the table so far. The first of them: {_messages[0]}"
                ),
            )
        # The read cursor is the main guard against a record read twice; this one covers the
        # latest records, not every record of a long flood.
        while len(_audited) > CDC_RECORDS_KEPT:
            _audited.popitem(last=False)
        _fold = getattr(migration_state, "fold_cdc_dlq_ledger", None)
        if _fresh and callable(_fold):
            _fold(_fresh)
    return job_id


def _apply_cdc_status(migration_state, fetched, logs=True) -> None:
    """Build the CDC status view from a fetched ``(statuses, health)`` and store it.

    Pure/in-memory (no network): folds CloudWatch errored-task counts into the
    connector state (a connector MSK reports as RUNNING but with errored tasks is
    degraded -> FAILED, :func:`_folded_connector_state`), settles the held connector stop
    causes (:func:`_settle_cdc_connector_diagnoses`) and writes the view + throughput onto
    ``migration_state``. Safe to call on the event loop after :func:`_fetch_cdc_status`
    returns; ``logs`` as it was given there.
    """
    if fetched is None:
        return
    statuses, health, *rest = fetched
    last_states = _last_connector_states(migration_state)
    if statuses is None:  # not listed: what the last read said stands
        statuses = [
            ConnectorStatus(name=name, state=ConnectorState(state))
            for name, state in last_states.items()
        ]
    else:  # a connector that the account no longer lists does not run
        listed = {status.name for status in statuses}
        running = list(getattr(migration_state, "cdc_connector_running_names", None) or [])
        if not listed.issuperset(running):
            migration_state.set_cdc_connector_running_names(
                [name for name in running if name in listed]
            )
    dlq_errors = rest[0] if rest else []
    applied_ops = rest[1] if len(rest) > 1 else {}
    lag_points = rest[2] if len(rest) > 2 else {}
    lag_series = rest[3] if len(rest) > 3 else []
    # Store the scan-free per-table applied-ops (I/U/D) the sink reported so the
    # per-table monitor can show CDC progress without a COUNT(*). MERGE into the
    # last-known map rather than replace: the counts are cumulative (monotonic), and
    # a flaky/empty poll (CloudWatch throttle/timeout, or tables momentarily empty)
    # would otherwise blank the columns -> the "appears then disappears" flicker. So
    # only apply a NON-empty read, and keep prior per-table values for any table not
    # in this read. reset_in_place still clears the map on a genuine reset.
    setter = getattr(migration_state, "set_cdc_applied_ops_by_table", None)
    if callable(setter) and applied_ops:
        merged = dict(getattr(migration_state, "cdc_applied_ops_by_table", {}) or {})
        merged.update(applied_ops)
        setter(merged)
        # THE evidence that CDC moved rows. These counts lived only on screen, so for a
        # CDC migration the durable log had nothing between "start CDC connectors" and
        # "validation started" -- half of what a cut-over approval rests on, gone the
        # moment the tab closed. Throttled + change-gated (see cdc_applied_rollup_due) so
        # the discrete-milestone log is not flooded, and the markers live on the state so
        # Start over clears them with everything else.
        import time as _time

        # Function-local, matching the other activity-log writes in this module (the
        # dead-letter audit below does the same) -- importing at module scope here would
        # invert the dependency the UI layer deliberately keeps one-way.
        from dsql_migrator.core.activity_log import (
            ActivityCategory,
            ActivityStatus,
            log_activity,
        )

        _totals = cdc_applied_totals(merged)
        _now = _time.monotonic()
        if cdc_applied_rollup_due(
            _totals,
            last_totals=getattr(migration_state, "cdc_applied_logged_totals", None),
            last_at=getattr(migration_state, "cdc_applied_logged_at", None),
            now=_now,
        ):
            migration_state.cdc_applied_logged_totals = _totals
            migration_state.cdc_applied_logged_at = _now
            log_activity(
                ActivityCategory.CDC,
                "CDC applied rows",
                status=ActivityStatus.INFO,
                detail=cdc_applied_rollup_detail(merged),
            )
    # Record the per-table lag read behind the time-based "Stream lag" column.
    now = datetime.now(timezone.utc)
    lag_recorder = getattr(migration_state, "record_cdc_lag_read", None)
    if callable(lag_recorder):
        lag_recorder(lag_points, now=now)
    # Append one live sample to the rolling lag series behind the live chart (hybrid:
    # seeded from the CloudWatch 1-min history, then extended each poll). The sample is the
    # current worst-across-tables lag. With no current reading there is NO sample: a 0 here
    # drew a stopped sink, and a failed read, as "caught up".
    recorder = getattr(migration_state, "record_cdc_lag_sample", None)
    if callable(recorder):
        current = getattr(migration_state, "cdc_replication_lag_by_table", None) or {}
        recorder(
            current_ms=max(current.values(), default=None),
            now_epoch=int(now.timestamp()),
            seed_series=lag_series or [],
        )
    adjusted = []
    for status in statuses:
        h = health.get(status.name)
        state = _folded_connector_state(status.state, h, last_states.get(status.name))
        tasks_failed = 0
        if h is not None and h.errored_tasks:
            tasks_failed = h.errored_tasks
        adjusted.append(
            ConnectorStatus(
                name=status.name,
                state=state,
                tasks_total=(h.running_tasks or 0) + tasks_failed if h else 0,
                tasks_failed=tasks_failed,
            )
        )
    # Why a stopped connector stopped (read by the fetch): end the episode on recovery, log
    # each new cause once, and flag a missing schema history the way Start CDC does.
    _settle_cdc_connector_diagnoses(migration_state, adjusted, health)
    # CDC records under a stable key even when no Full Load job exists this session
    # (see cdc_error_log_key) -- otherwise an empty job_id would drop every DLQ event.
    job_id = _fold_cdc_dlq_errors(migration_state, dlq_errors)
    # The read's outcome becomes visible only NOW, after its records are folded: a render
    # in between would otherwise see an "ok" read whose dead letters are not counted yet.
    # A poll without the logs leaves it: it is then the outcome of another page's poll, which
    # still reads and has not folded its records.
    _pending = getattr(migration_state, "cdc_dlq_pending_read", None)
    if _pending is not None and logs:
        _promote = getattr(migration_state, "promote_cdc_dlq_read", None)
        if callable(_promote):
            _promote(_pending)
        migration_state.cdc_dlq_pending_read = None
    # The quarantine count's own coverage, written ONCE to the durable log. A cut-over
    # reviewer reading only the activity log would otherwise take the recorded count as a
    # total when the read was bounded -- the single number that decision turns on.
    _bound = getattr(migration_state, "cdc_dlq_coverage_bound", None)
    if _bound and not getattr(migration_state, "cdc_dlq_bound_audited", False):
        # Function-local, as with the other activity-log writes in this module.
        from dsql_migrator.core.activity_log import (
            ActivityCategory,
            ActivityStatus,
            log_activity,
        )

        migration_state.cdc_dlq_bound_audited = True
        log_activity(
            ActivityCategory.CDC,
            "dead-letter count is a LOWER BOUND",
            status=ActivityStatus.WARNING,
            detail=(
                f"the quarantined-record count below may be incomplete: {_bound}. "
                "Treat it as a minimum when deciding to cut over."
            ),
        )
    # Value-conversion failures (a column the SOURCE connector delivered as NULL) get ONE
    # durable line each, the first time that column is seen. NOT written as a quarantine
    # and never counted in the DLQ depth: the row was applied. WARNING, not FAILURE --
    # nothing broke and the stream keeps running; the blocking verdict is Validation's
    # (step 4) checksum, which is the only thing that can see this.
    _conversions = getattr(migration_state, "cdc_value_conversion_failures", None) or []
    if _conversions:
        # Function-local, matching the other activity-log writes in this module.
        from dsql_migrator.core.activity_log import (
            ActivityCategory,
            ActivityStatus,
            log_activity,
        )

        _conv_audited = migration_state.cdc_value_conversion_audited_keys
        for _failure in _conversions:
            _ckey = (_failure.table, _failure.column, _failure.type_name)
            if _ckey in _conv_audited:
                continue
            _conv_audited.add(_ckey)
            log_activity(
                ActivityCategory.CDC,
                "column value arrived NULL (source connector could not convert it)",
                status=ActivityStatus.WARNING,
                target=_failure.table,
                detail=(
                    f"{_failure.qualified_column} (type {_failure.type_name}): the source "
                    "connector could not convert the value and delivered the column as "
                    "NULL. The row WAS applied, so this is not a quarantined record and "
                    "no row count can see it -- Validation's checksum is what reports it."
                ),
            )
    # CDC-sourced records ONLY. The key is shared with the Full Load (it IS the Full
    # Load job id whenever one ran), so an unfiltered summary put batch-loader
    # quarantines into the DLQ card -- see is_cdc_error_record.
    error_summary = cdc_dlq_summary(migration_state, job_id)
    # DLQ depth: MSK Connect publishes no DLQ-topic depth metric, so we use the
    # quarantined-record count from the single error log (the rows the sink set
    # aside as poison) as the depth signal. That is exactly the "what did not reach
    # the target" the DLQ panel reports, and it is data we already have -- so the
    # panel populates without a separate Kafka consumer-lag read. It is 0 (not None)
    # on a clean stream, so the panel always renders once streaming ("0 quarantined")
    # rather than silently disappearing.
    dlq_depth = error_summary.total_errors if error_summary is not None else 0
    # Classify the CDC DLQ into source-schema-drift groups (empty when none), so the
    # monitor can flag "the source ran DDL the target hasn't caught up to" instead of
    # an opaque quarantine count. Same records as the depth badge (cdc_dlq_records).
    schema_drift = cdc_schema_drift_summary(migration_state, job_id)
    view = build_cdc_status_view(
        adjusted, error_summary, dlq_depth=dlq_depth, schema_drift=schema_drift
    )
    migration_state.set_cdc_status_view(view)
    note_tasks = getattr(migration_state, "note_cdc_tasks_read", None)
    if callable(note_tasks):
        note_tasks(
            name
            for name, h in health.items()
            if h.errored_tasks is not None or h.running_tasks
        )
    # Aggregate throughput so the UI can show "no changes flowing" (cutover
    # signal) without re-deriving it on every render. The prior summary is passed in
    # so the start of the divergence behind sink_stall_confirmed carries over.
    previous = getattr(migration_state, "cdc_activity", None)
    activity = cdc_activity_summary(
        health,
        previous=previous,
        last_applied_at=max(
            (point.at for point in (lag_points or {}).values()), default=None
        ),
        now=now,
    )
    migration_state.set_cdc_activity(activity)
    _log_sink_stall_transition(previous, activity)


def _log_sink_stall_transition(previous, current) -> None:
    """Record a sink stall, and how it ended, in the durable activity log.

    Only on a TRANSITION: the CDC poll runs every few seconds, so logging the state
    itself would write hundreds of identical lines. The event matters because the
    stall is otherwise invisible outside the live screen -- the connector stays
    RUNNING with no errored task, so nothing else in the log would show that
    replication stopped, and the activity-log file survives the task that produced it.

    Keys off the stall EPISODE (``sink_stalled_at``), not the raw per-poll
    ``sink_stalled``: a short divergence is a normal post-burst artefact of the
    per-minute rates, and logging it would put a FAILURE line in the durable log for a
    healthy pipeline (which is exactly what happened before the confirm threshold
    existed). Each episode writes at most three lines: the stall, once that it is no longer
    measured without a sign of recovery, and the recovery -- never a SUCCESS because the
    source went quiet or a rate could not be read.

    Best-effort: a logging failure must never break the status poll.
    """
    was = getattr(previous, "sink_stalled_at", None)
    now = getattr(current, "sink_stalled_at", None)
    went_quiet = (
        now is not None
        and getattr(previous, "sink_stall_quiet_at", None) is None
        and getattr(current, "sink_stall_quiet_at", None) is not None
    )
    if (was is None) == (now is None) and not went_quiet:
        return
    from dsql_migrator.core.activity_log import (
        ActivityCategory,
        ActivityStatus,
        log_activity,
    )

    source_rate = getattr(current, "source_poll_rate", None)
    sink_rate = getattr(current, "sink_send_rate", None)
    rates = (
        f"source {source_rate:.2f} rec/s, sink {sink_rate:.2f} rec/s"
        if source_rate is not None and sink_rate is not None
        else "rates unavailable"
    )
    try:
        if went_quiet:
            log_activity(
                ActivityCategory.CDC,
                "sink stall unresolved",
                status=ActivityStatus.WARNING,
                detail=(
                    "The source went quiet or a rate could not be read "
                    f"({rates}), but nothing shows that the sink applies changes again. "
                    "Changes may still be waiting. Validate with Row count + checksum "
                    "before you cut over."
                ),
            )
        elif now is not None:
            log_activity(
                ActivityCategory.CDC,
                "sink stalled",
                status=ActivityStatus.FAILURE,
                detail=(
                    "The source is producing changes but the sink has applied none "
                    f"({rates}), so changes are not reaching DSQL. The connector can "
                    "still report Running with no errored task while this happens. Do "
                    "not cut over until the sink send rate recovers."
                ),
            )
        else:
            log_activity(
                ActivityCategory.CDC,
                "sink recovered",
                status=ActivityStatus.SUCCESS,
                detail=(
                    f"The sink is applying changes again ({rates})."
                    if sink_rate is not None and sink_rate > _CDC_IDLE_RATE_THRESHOLD
                    # A few changes, too slow for the send rate to show them.
                    else "The sink applied changes after the stall."
                ),
            )
    except Exception:  # pragma: no cover - monitoring must never break the poll
        pass


def _refresh_cdc_status(migration_state) -> None:
    """Synchronous fetch + apply of the CDC status view (read-only, best-effort).

    A thin wrapper over :func:`_fetch_cdc_status` + :func:`_apply_cdc_status`. The
    live UI poller calls those two separately (fetch on a worker thread, apply on
    the loop); this combined form is kept for non-UI/test callers.
    """
    _apply_cdc_status(migration_state, _fetch_cdc_status(migration_state))


def read_cdc_dlq_once(migration_state, session) -> tuple:
    """ONE bounded dead-letter read for the cut-over gate (BLOCKING; never raises).

    Returns ``(errors, record, cursor_state)`` for :func:`apply_cdc_dlq_read` to land on
    the event loop. Reuses the session's controller when it was built for the current
    identity (so its cursor and seen ids carry on); otherwise builds one seeded from the
    session's cursor and keeps it only in ``cdc_dlq_gate_reader`` -- never as the
    session's ``cdc_controller``, so this read has no discovery side effects -- and a
    page-capped read is CONTINUED by the next one rather than restarted.
    One ``dlq_errors`` call, bounded by its page cap. A failure becomes a record with
    ``ok=False`` and a value-free code, never an exception: the gate must tell "could not
    read" from "nothing there".
    """
    from dsql_migrator.core.cdc_dlq import CdcDlqReadRecord

    stack = getattr(migration_state, "cdc_stack_name", None) or CDC_DEFAULT_STACK_NAME
    group = cdc_dlq_log_group(stack)
    started = datetime.now(timezone.utc)

    def _failed(code: str) -> "CdcDlqReadRecord":
        return CdcDlqReadRecord(
            log_group=group, started_at=started, ok=False, complete=False,
            error_code=code[:64],
        )

    target = getattr(session, "target_config", None)
    if target is None:
        return [], _failed("NoTargetConnection"), None
    try:
        identity = (getattr(target, "region", None), getattr(session, "aws_profile", None))
        controller = getattr(migration_state, "cdc_controller", None)
        known = getattr(migration_state, "cdc_controller_identity", None)
        if controller is None or (known is not None and known != identity):
            cached = getattr(migration_state, "cdc_dlq_gate_reader", None)
            if cached is not None and cached[0] == identity:
                controller = cached[1]
            else:
                from dsql_migrator.core.msk_connect_controller import (
                    build_msk_connect_controller,
                )

                controller = build_msk_connect_controller(
                    identity[0], aws_profile=identity[1]
                )
                _seed_dlq_cursor_from_state(controller, migration_state)
                try:
                    migration_state.cdc_dlq_gate_reader = (identity, controller)
                except Exception:  # noqa: BLE001 - a read-only double: just not kept
                    pass
        started = datetime.now(timezone.utc)  # just before the read itself
        # The SAME instant drives the controller's clock, so a continuation's recorded first
        # call (ms) can never land after this record's start: two clocks a millisecond apart
        # made a continued read's start differ from the read it continued.
        errors = list(
            controller.dlq_errors(group, now=started, **_dlq_read_kwargs(migration_state))
            or []
        )
        record = _dlq_read_record(controller, group, started) or _failed(
            "ReadStateUnavailable"
        )
        try:
            cursor_state = controller.dlq_cursor_state()
        except Exception:  # noqa: BLE001 - bookkeeping only
            cursor_state = None
        return errors, record, cursor_state
    except Exception as exc:  # noqa: BLE001 - a failed read is a state, not a crash
        return [], _failed(type(exc).__name__), None


def apply_cdc_dlq_read(migration_state, fetched) -> None:
    """Land a :func:`read_cdc_dlq_once` result on the event loop, in the safe order.

    Fold the records first (error log, audit, ledger), then store the read position, and
    only then publish the read's outcome -- so no render can see an "ok" read whose dead
    letters are not counted yet.
    """
    if not fetched:
        return
    errors, record, cursor_state = fetched
    _fold_cdc_dlq_errors(migration_state, list(errors or []))
    if cursor_state:
        try:
            cursor_ms, seen = cursor_state
            migration_state.cdc_dlq_cursor_ms = cursor_ms
            migration_state.cdc_dlq_seen_ids = seen
        except Exception:  # noqa: BLE001 - bookkeeping only
            pass
    promote = getattr(migration_state, "promote_cdc_dlq_read", None)
    if callable(promote):
        promote(record)


# Landing tasks in flight. asyncio keeps only a weak reference to a task, so one whose caller
# was cancelled would otherwise be garbage-collected mid-read.
_LANDING_TASKS: set = set()


def _retrieve(task) -> None:
    # A landing whose caller was cancelled has nobody awaiting it: retrieve its outcome so a
    # failure is not reported as "exception was never retrieved".
    if not task.cancelled():
        task.exception()


def spawn_detached(work):
    """Run ``work()`` as its own task on the running loop and return the task, kept alive
    (strong reference) until it finishes and its outcome retrieved -- nobody has to await it.
    The building block of :func:`land_detached`; also used by the CDC poll to start a source
    read it must never wait for (the runtime REPLICA IDENTITY and source-schema re-checks)."""
    import asyncio

    task = asyncio.get_running_loop().create_task(work())
    _LANDING_TASKS.add(task)
    task.add_done_callback(_LANDING_TASKS.discard)
    task.add_done_callback(_retrieve)
    return task


async def land_detached(work) -> None:
    """Await ``work()`` -- a read on a worker thread plus the loop-side landing of its result
    -- so that cancelling the CALLER can never drop a result the read already consumed.

    A NiceGUI timer's callback is cancelled when its element is deleted, and every
    ``refresh()`` deletes the timers it drew (a 0.5 s re-check poll, a DEFAULT-status fill, a
    step change). ``run.io_bound`` then returns ``None`` while its worker thread keeps going,
    and a dead-letter read has by then moved the shared controller's cursor and seen ids
    past the records it returned: they never reached the ledger, and no later read could
    see them again -- the cut-over gate failed open. The work runs as its own task, which
    the caller only awaits through ``asyncio.shield``: a cancelled caller stops waiting, the
    read still lands.
    """
    import asyncio

    await asyncio.shield(spawn_detached(work))


# The runtime REPLICA IDENTITY read's statement_timeout (seconds): one catalog statement, so
# 10 s is generous; with the dialect's bounded connect_timeout a stalled source can never pin
# a worker thread for long.
_REPLICA_IDENTITY_READ_TIMEOUT_SECONDS = 10


def read_cdc_replica_identity_once(session, scope) -> object:
    """ONE bounded read of the re-keyed tables' REPLICA IDENTITY (BLOCKING; never raises).

    Returns a :class:`~dsql_migrator.ui.cdc_replica_identity_gate.CdcReplicaIdentityProbe`.
    Read-only: the engine comes from ``make_source_engine_factory`` (the read-only guard,
    plus ``statement_timeout`` and the dialect's bounded ``connect_timeout``) and is disposed
    after ONE catalog statement -- never the cdc_pg_slot write engine. Without a source
    connection (no config, or no password: it is kept in memory only, so a restored session
    has none) it reports ``no-source-connection`` without connecting. A failure keeps only
    the exception's CLASS name: the message can carry a host or a value (Property 7).
    """
    from dsql_migrator.core.cdc_pg_slot import read_rekeyed_replica_identity
    from dsql_migrator.ui.cdc_replica_identity_gate import (
        PROBE_NO_SOURCE,
        PROBE_READ_FAILED,
        CdcReplicaIdentityProbe,
    )

    frozen = {str(t): tuple(k) for t, k in dict(scope or {}).items()}
    started = datetime.now(timezone.utc)
    source_config = getattr(session, "source_config", None)
    password = getattr(session, "source_password", None)
    if source_config is None or password is None:
        return CdcReplicaIdentityProbe(
            started_at=started, finished_at=datetime.now(timezone.utc), ok=False,
            problem=PROBE_NO_SOURCE, scope=frozen,
        )
    try:
        engine = make_source_engine_factory(
            password, read_timeout_seconds=_REPLICA_IDENTITY_READ_TIMEOUT_SECONDS
        )(source_config)
        try:
            with engine.connect() as connection:
                reads = read_rekeyed_replica_identity(connection, sorted(frozen))
        finally:
            engine.dispose()
    except Exception as exc:  # noqa: BLE001 - unreadable is a state, not a crash
        return CdcReplicaIdentityProbe(
            started_at=started, finished_at=datetime.now(timezone.utc), ok=False,
            problem=PROBE_READ_FAILED, error_class=type(exc).__name__[:64], scope=frozen,
        )
    return CdcReplicaIdentityProbe(
        started_at=started, finished_at=datetime.now(timezone.utc), ok=True,
        scope=frozen, reads=dict(reads),
    )


# The bound (seconds) of the CDC step's one-shot source catalog reads: the runtime
# source-schema read (one catalog statement for every captured table), the start-point and
# GTID reads, and Fetch current position / Fix target schema. On PostgreSQL it is the
# statement_timeout; on MySQL the PyMySQL socket timeout, with the source-schema statement's
# own MAX_EXECUTION_TIME(8000) hint stopping the server first.
_SOURCE_CATALOG_READ_TIMEOUT_SECONDS = 10
# The name it had when only the source-schema read used it; kept for anything importing it.
_CATALOG_DRIFT_READ_TIMEOUT_SECONDS = _SOURCE_CATALOG_READ_TIMEOUT_SECONDS


def read_cdc_catalog_drift_once(session, request) -> object:
    """ONE bounded read of the captured tables' source definitions, diffed (BLOCKING; never
    raises).

    Returns a :class:`~dsql_migrator.ui.cdc_catalog_drift_gate.CdcCatalogDriftProbe`.
    Read-only: the engine comes from ``make_source_engine_factory`` (the read-only guard,
    the read timeout and the dialect's bounded ``connect_timeout``) and is disposed after ONE
    catalog statement. Without a source connection (no config, or no password: it is kept in
    memory only) it reports ``no-source-connection`` without connecting; with no table to
    read it does not connect either (a table that left the inventory is still folded). The
    diff runs here, on the worker, and the live rows are dropped with it. A failure keeps
    only the exception's CLASS name: the message can carry a host or a value (Property 7).
    """
    from dsql_migrator.core.cdc_catalog_drift import read_live_catalog
    from dsql_migrator.ui.cdc_catalog_drift_gate import (
        PROBE_NO_SOURCE,
        PROBE_READ_FAILED,
        CdcCatalogDriftProbe,
        build_catalog_drift_probe,
    )

    started = datetime.now(timezone.utc)
    names = tuple(sorted(t.name for t in (getattr(request, "tables", None) or ())))

    def _failed(problem: str, error_class: Optional[str] = None) -> object:
        return CdcCatalogDriftProbe(
            started_at=started, finished_at=datetime.now(timezone.utc), ok=False,
            problem=problem, error_class=error_class, scope=names,
            not_in_baseline=tuple(getattr(request, "not_in_baseline", None) or ()),
            token=tuple(getattr(request, "token", None) or ()),
            inventory=getattr(request, "inventory", None),
        )

    source_config = getattr(session, "source_config", None)
    password = getattr(session, "source_password", None)
    if source_config is None or password is None:
        return _failed(PROBE_NO_SOURCE)
    try:
        if not names:
            return build_catalog_drift_probe(
                request, {}, started=started, finished=datetime.now(timezone.utc)
            )
        engine = make_source_engine_factory(
            password, read_timeout_seconds=_SOURCE_CATALOG_READ_TIMEOUT_SECONDS
        )(source_config)
        try:
            with engine.connect() as connection:
                live = read_live_catalog(
                    connection, names, source_type=getattr(request, "source_type", None)
                )
        finally:
            engine.dispose()
        return build_catalog_drift_probe(
            request, live, started=started, finished=datetime.now(timezone.utc)
        )
    except Exception as exc:  # noqa: BLE001 - unreadable is a state, not a crash
        return _failed(PROBE_READ_FAILED, type(exc).__name__[:64])


def read_cdc_start_point_once(session, names, recorded) -> object:
    """ONE bounded read of the captured tables' source definitions, checked against their
    CDC start-point fingerprints ``recorded`` (BLOCKING; never raises; MySQL).

    Returns a :class:`~dsql_migrator.ui.cdc_start_point_gate.StartPointVerdict`. Nothing is
    read without fingerprints (``unverified`` / ``no-baseline``) or without a table
    (``ok``); without a source connection (no config, or no password: it is kept in memory
    only) it reports ``unreadable`` / ``no-source-connection`` without connecting. The read
    is the catalog-drift statement (``read_live_catalog``) through the read-only source
    engine with the same 10 s bound, disposed after it; the comparison runs here and the
    live rows are dropped with it. A failure keeps only the exception's CLASS name
    (Property 7).
    """
    from dsql_migrator.core.cdc_catalog_drift import (
        check_start_point,
        read_live_catalog,
        start_point_comparable,
    )
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.cdc_start_point_gate import (
        PROBLEM_NO_BASELINE,
        PROBLEM_NO_SOURCE,
        PROBLEM_READ_FAILED,
        StartPointVerdict,
        verdict_from_check,
    )

    recorded = dict(recorded or {})
    wanted = sorted({str(n) for n in (names or ()) if n})
    if not wanted:
        return StartPointVerdict(kind="ok")
    if not recorded:
        return StartPointVerdict(
            kind="unverified", unverified=tuple(wanted), problem=PROBLEM_NO_BASELINE
        )
    if not any(start_point_comparable(recorded.get(name)) for name in wanted):
        # Nothing to compare (none recorded for the captured tables, or only values of
        # another fingerprint version): no read, and never a refusal for a check that
        # cannot run.
        return StartPointVerdict(kind="unverified", unverified=tuple(wanted))
    source_config = getattr(session, "source_config", None)
    password = getattr(session, "source_password", None)
    if source_config is None or password is None:
        return StartPointVerdict(kind="unreadable", problem=PROBLEM_NO_SOURCE)
    try:
        engine = make_source_engine_factory(
            password, read_timeout_seconds=_SOURCE_CATALOG_READ_TIMEOUT_SECONDS
        )(source_config)
        try:
            with engine.connect() as connection:
                live = read_live_catalog(connection, wanted, source_type=SourceType.MYSQL)
        finally:
            engine.dispose()
    except Exception as exc:  # noqa: BLE001 - unreadable is a state, not a crash
        return StartPointVerdict(
            kind="unreadable", problem=PROBLEM_READ_FAILED,
            error_class=type(exc).__name__[:64],
        )
    return verdict_from_check(check_start_point(recorded, live, wanted))


# The GTID start check's statements (G19): reads only, so the read-only guard passes them.
_GTID_MODE_SQL = "SELECT @@GLOBAL.gtid_mode"
_GTID_SUBSET_SQL = (
    "SELECT GTID_SUBSET(:g, @@GLOBAL.gtid_executed) AS within_executed, "
    "GTID_SUBSET(@@GLOBAL.gtid_purged, :g) AS covers_purged"
)


def _subset_flag(value: object) -> Optional[bool]:
    """``GTID_SUBSET``'s 0/1 as a bool, ``None`` when it is NULL or not a number."""
    if value is None or isinstance(value, bool):
        return value
    try:
        return bool(int(value))
    except (TypeError, ValueError):
        return None


def read_source_gtid_state_once(session, gtid_set: Optional[str]) -> object:
    """ONE bounded read of the source's ``gtid_mode`` and, when it is ON and ``gtid_set`` is
    given, of whether that set can be streamed from (BLOCKING; never raises; MySQL).

    Returns a :class:`~dsql_migrator.ui.cdc_gtid_gate.GtidSourceState`. Without a source
    connection (no config, or no password: it is kept in memory only) it reports
    ``no-source-connection`` without connecting. Otherwise one read-only engine with the
    10 s read bound, disposed after it: ``SELECT @@GLOBAL.gtid_mode`` (a failure or an empty
    value is ``read-failed``), then -- only on ``ON`` with a set -- ``GTID_SUBSET(set,
    @@GLOBAL.gtid_executed)`` and ``GTID_SUBSET(@@GLOBAL.gtid_purged, set)`` with the set
    bound as a parameter (a failure there is ``check-failed``). Keeps only the mode, two
    booleans and an exception's CLASS name (Property 7).
    """
    from sqlalchemy import text

    from dsql_migrator.core.cdc_coords import gtid_mode_is_on
    from dsql_migrator.ui.cdc_gtid_gate import (
        PROBLEM_CHECK_FAILED,
        PROBLEM_NO_SOURCE,
        PROBLEM_READ_FAILED,
        GtidSourceState,
    )

    source_config = getattr(session, "source_config", None)
    password = getattr(session, "source_password", None)
    if source_config is None or password is None:
        return GtidSourceState(problem=PROBLEM_NO_SOURCE)

    def _class(exc: BaseException) -> str:
        return type(exc).__name__[:64]

    try:
        engine = make_source_engine_factory(
            password, read_timeout_seconds=_SOURCE_CATALOG_READ_TIMEOUT_SECONDS
        )(source_config)
    except Exception as exc:  # noqa: BLE001 - unreadable is a state, not a crash
        return GtidSourceState(problem=PROBLEM_READ_FAILED, error_class=_class(exc))
    try:
        with engine.connect() as connection:
            try:
                raw = connection.execute(text(_GTID_MODE_SQL)).scalar()
            except Exception as exc:  # noqa: BLE001 - unreadable is a state
                return GtidSourceState(problem=PROBLEM_READ_FAILED, error_class=_class(exc))
            mode = str(raw).strip() if raw is not None else ""
            if not mode:
                return GtidSourceState(problem=PROBLEM_READ_FAILED)
            if gtid_set is None or not gtid_mode_is_on(mode):
                return GtidSourceState(mode=mode)
            try:
                row = connection.execute(
                    text(_GTID_SUBSET_SQL), {"g": gtid_set}
                ).mappings().first()
            except Exception as exc:  # noqa: BLE001 - e.g. a malformed GTID set
                return GtidSourceState(
                    mode=mode, problem=PROBLEM_CHECK_FAILED, error_class=_class(exc)
                )
            if not row:
                return GtidSourceState(mode=mode, problem=PROBLEM_CHECK_FAILED)
            return GtidSourceState(
                mode=mode,
                within_executed=_subset_flag(row.get("within_executed")),
                covers_purged=_subset_flag(row.get("covers_purged")),
            )
    except Exception as exc:  # noqa: BLE001 - e.g. the connection itself failed
        return GtidSourceState(problem=PROBLEM_READ_FAILED, error_class=_class(exc))
    finally:
        engine.dispose()


def read_source_version_once(session) -> Optional[str]:
    """The MySQL source's ``VERSION()``, or ``None`` when it cannot be read. BLOCKING; ONE
    bounded read on an engine of its own, as :func:`read_source_gtid_state_once`."""
    from sqlalchemy import text

    source_config = getattr(session, "source_config", None)
    password = getattr(session, "source_password", None)
    if source_config is None or password is None:
        return None
    engine = None
    try:
        engine = make_source_engine_factory(
            password, read_timeout_seconds=_SOURCE_CATALOG_READ_TIMEOUT_SECONDS
        )(source_config)
        with engine.connect() as connection:
            return str(connection.execute(text("SELECT VERSION()")).scalar() or "") or None
    except Exception:  # noqa: BLE001 - unreadable is a state, not a crash
        return None
    finally:
        if engine is not None:
            engine.dispose()


def cdc_discovery_fingerprint(migration_state) -> tuple:
    """Snapshot the state CDC discovery can change, for change detection.

    Discovery runs ~0.05s after the Data Migration screen renders, reads AWS on a
    worker thread, and used to call the screen's full ``refresh()`` unconditionally
    when it finished. That rebuilds every widget -- including Start Full Load -- so a
    click landing in the window between render and refresh went to an element that no
    longer existed and was silently dropped. The operator saw a button that "only
    works on the second press", on every revisit, even though discovery had found
    nothing new (the common case: the same stack, the same connectors).

    Comparing this fingerprint before and after lets the caller skip the rebuild when
    nothing actually changed, while still refreshing when it did -- so the duplicate-MSK
    guard (adopt an existing pipeline instead of deploying a second, billable cluster)
    still appears as soon as discovery reports it.

    Covers every field ``_ensure_cdc_controller`` / ``_probe_cdc_stack_phase`` write:
    controller presence, connector names, running-connector names, stack phase, the
    other-stacks list, whether the phase probe has reported, the offered start offset it
    may read from a rolled-back Start's events, the source each stack reads and the cluster it
    was deployed for, and which other stacks write to this target. Presence (not identity) for
    the controller: it is rebuilt on each probe, so comparing the object would always look
    changed.
    """
    return (
        getattr(migration_state, "cdc_controller", None) is not None,
        tuple(getattr(migration_state, "cdc_connector_names", ()) or ()),
        tuple(getattr(migration_state, "cdc_connector_running_names", ()) or ()),
        getattr(migration_state, "cdc_stack_phase", None),
        tuple(
            tuple(entry) if isinstance(entry, (list, tuple)) else entry
            for entry in (getattr(migration_state, "cdc_other_stacks", ()) or ())
        ),
        bool(getattr(migration_state, "cdc_stack_phase_checked", False)),
        # A newly-recorded probe FAILURE must trigger a refresh too, so the "state not
        # determined" notice updates to name the real cause instead of staying on the
        # generic restored-session message.
        getattr(migration_state, "cdc_probe_error", None),
        # A rolled-back Start's offer, read from the stack's events (G26): once known, a
        # retry from it is no longer refused, so the cards must re-render.
        getattr(migration_state, "cdc_offered_seed", None),
        # ...or that no Start came as far as an offer, which lifts the refusal too.
        bool(getattr(migration_state, "cdc_rolled_back_before_connectors", False)),
        # The source each stack reads: a stack redeployed for another source must show or lift
        # the Start CDC / Attach hold.
        getattr(migration_state, "cdc_deployed_source", None),
        tuple(sorted((getattr(migration_state, "cdc_other_stack_sources", None) or {}).items())),
        # Another stack that starts or stops writing to this target shows or drops the
        # banner's warning.
        tuple(sorted(getattr(migration_state, "cdc_other_stack_writers", None) or ())),
        # Whose each stack is: another migration's shows a notice, or withholds its Attach.
        tuple(sorted((getattr(migration_state, "cdc_stack_cluster_arns", None) or {}).items())),
    )
