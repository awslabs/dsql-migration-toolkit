# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""NiceGUI application entrypoint.

Run with::

    uv run python -m dsql_migrator.ui.app

This module wires up the UI layer as a sidebar layout: a header, a left
navigation drawer (the preliminary Connect screen plus the four workflow steps —
Evaluation, Schema Conversion, Data Migration, Validation — with their status),
and a main content area that renders the selected screen.

Session credentials entered in the Connect screen are held only in process
memory, scoped per browser session (a stable, cookie-backed browser id), so a
page refresh continues the same session instead of starting over. Credentials
are never persisted to disk, logs, reports, or job state, and are discarded when
the process ends (Property 7 / Requirement 9.2).
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import logging
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

from dsql_migrator import __version__
from dsql_migrator.config import (
    AppConfig,
    ConnectDefaults,
    load_config,
    load_connect_defaults,
    read_env_file,
)
# Module scope, unlike the activity-log calls below: it only reads the environment, and the
# Activity log tab's tests swap it here to render each destination.
from dsql_migrator.core.activity_log import activity_stdout_destination
from dsql_migrator.core.assessment_strategist import (
    AssessmentStrategist,
    build_general_chat_system,
    source_engine_word,
)
from dsql_migrator.core.job_manager import JobManager, job_is_live
from dsql_migrator.core.models import MigrationContext, SourceType
from dsql_migrator.core.update_check import newer_version, start_update_check
from dsql_migrator.ui.ai_assist import ai_is_usable
from dsql_migrator.ui.connect import build_connect_page
from dsql_migrator.ui.conversion_memo import (
    CONVERSION_PREPARING_REASON,
    conversion_pending,
)
from dsql_migrator.ui.ai_tools import (
    AI_TOOL_SCHEMAS as _AI_TOOL_SCHEMAS,
    AI_TOOLS_SYSTEM_HINT as _AI_TOOLS_SYSTEM_HINT,
    build_ai_tool_executor,
)
from dsql_migrator.ui.data_migration import (
    DataMigrationStore,
    build_data_migration_screen,
    cdc_evidence_unverified,
    cdc_plugin_tier,
    cdc_streaming_started,
    data_migration_exclusion_block,
    full_load_run_guard_reason,
    prereq_mode_for_type,
    session_source_type,
)
from dsql_migrator.ui.data_migration._cdc_teardown import build_cdc_teardown_hooks
from dsql_migrator.ui.data_migration._live_loads import running_load_text
from dsql_migrator.ui.data_migration._step_view import data_migration_step_view
from dsql_migrator.ui.evaluation import (
    EvaluationStore,
    build_evaluation_screen,
    evaluation_run_guard_reason,
)
from dsql_migrator.ui.schema_conversion import (
    SchemaConversionStore,
    build_schema_conversion_screen,
)
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.query_playground import (
    PlaygroundStore,
    build_query_playground_screen,
)
from dsql_migrator.ui.validation import (
    ValidationStore,
    build_validation_screen,
    validation_run_guard_reason,
    validation_step_view,
)
from dsql_migrator.ui.cutover import build_cutover_screen
from dsql_migrator.ui.workflow import (
    OptionalTool,
    WorkflowStep,
    build_workflow_sidebar,
    resume_title,
)

if TYPE_CHECKING:
    from dsql_migrator.core.session_state_store import SessionSnapshot

# Stable view key for the Query Playground optional tool (persisted active_view).
_QUERY_PLAYGROUND_VIEW = "query_playground"
_QUERY_PLAYGROUND_LABEL = "Query Converter"

# In-memory, per-session connection state. A plain process-memory store keeps
# credentials out of any persisted storage (Property 7).
SESSION_STORE = SessionStore()

# Per-session evaluation inputs/outputs (process memory only).
EVALUATION_STORE = EvaluationStore()

# Per-session schema-conversion inputs/outputs (process memory only).
SCHEMA_CONVERSION_STORE = SchemaConversionStore()

# Per-session data-migration job id / error (process memory only).
DATA_MIGRATION_STORE = DataMigrationStore()

# Per-session validation options / report (process memory only).
VALIDATION_STORE = ValidationStore()


def _forget_applied_foreign_keys(
    session_id: str, tables: Sequence[str] = ()
) -> Callable[[Iterable[str]], None] | None:
    """Drop every "foreign keys applied" verdict for ``session_id``, and note that
    ``tables`` are being recreated, so Cut over waits until they are validated again.
    Returns what takes that note back (``ValidationState.note_tables_recreated``).

    Called when a confirmed Schema Conversion REPLACE is about to recreate target TABLES:
    DSQL drops a table's foreign keys with the table, so the verdicts held by Data Migration
    ("N applied -- referential integrity is in place on the target", with its Apply button
    withdrawn) and by cut over (a green "Applied N foreign key(s)", plus a finish gate that
    stops blocking) become false at that moment. Nothing else cleared them.

    Clearing is the fail-closed direction: the worst case is a prompt to re-apply constraints
    that are in fact still present, and re-applying one is a no-op (42710). Best-effort per
    store so one failure cannot stop the apply.
    """
    try:
        _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
        _dm.set_fk_apply_result(None)
        _dm.set_fk_apply_progress(0, 0)
        # ...and Aurora DSQL's validation of them (G142): the keys go with the tables.
        _dm.clear_fk_validation()
    except Exception:  # noqa: BLE001 - advisory; the apply must still run
        logging.getLogger(__name__).warning(
            "Could not clear the Full Load foreign-key result", exc_info=True
        )
    take_back = None
    try:
        _validation = VALIDATION_STORE.get_or_create(session_id)
        take_back = _validation.note_tables_recreated(tables)
        _validation.clear_cutover_outcomes()
    except Exception:  # noqa: BLE001 - advisory
        logging.getLogger(__name__).warning(
            "Could not clear the cut-over foreign-key result", exc_info=True
        )
    return take_back

# Per-session Query Playground inputs/outputs (process memory only).
PLAYGROUND_STORE = PlaygroundStore()

# Runs long-running steps (e.g. introspection) off the UI event loop (Req 9.3).
JOB_MANAGER = JobManager()


def _log_stalled_job(job_id: str, unfinished: int, total: int, timeout_s: float) -> None:
    """Audit a job the stall watchdog reaped.

    The watchdog flips a RUNNING job to FAILED after ``timeout_s`` of silence, and did so
    with NO audit event -- so a run reaped for an unresponsive source/target left a
    "run started" line and nothing else, with no operator present to know why. The reaper
    reports through an injected listener because ``core`` must not import the activity log.
    SYSTEM, not FULL_LOAD: the watchdog reaps validation jobs too.
    """
    # Imported here, like every other activity-log call in this module but the read-only
    # activity_stdout_destination (module scope keeps the app importable without touching
    # the log config).
    from dsql_migrator.core.activity_log import (
        ActivityCategory,
        ActivityStatus,
        log_activity,
    )

    log_activity(
        ActivityCategory.SYSTEM,
        "job stalled",
        status=ActivityStatus.FAILURE,
        detail=(
            f"no progress for {int(timeout_s)}s, so job {job_id} was marked FAILED "
            f"({unfinished} of {total} unit(s) unfinished). Usually an unresponsive "
            "source or target connection. Work already completed is kept -- retry to "
            "resume the rest."
        ),
    )


JOB_MANAGER.set_stall_listener(_log_stalled_job)

# Durable per-session workbench state (attached in main()); None until then so
# tests/imports do not touch disk. Holds the latest persisted snapshot signature
# per session to skip redundant writes (large inventories are not re-serialized
# on every poll).
SESSION_STATE_STORE: object | None = None
_LAST_SESSION_SIGNATURE: dict[str, tuple] = {}
# The column-exclusion overlay ledger (core.overlay_ledger), keyed by TARGET: which
# DEFAULTs the overlay dropped, restored at cut over. Attached in main() beside the
# session store (same bucket / file); it deliberately outlives Start over.
OVERLAY_LEDGER: object | None = None

# Retention caps to bound durable-store growth across many migrations: keep the
# most recent N completed jobs and N session snapshots; resumable/active jobs are
# never pruned. Pruning runs once at startup.
_KEEP_DONE_JOBS = 100
_KEEP_SESSIONS = 200
# How long a browser may stay away and still come back to its session. Every page load
# renews the cookie, so this bounds the gap between two visits, not the migration.
_SESSION_COOKIE_MAX_AGE = 90 * 24 * 3600


def _state_bucket_refusals() -> tuple[str | None, str | None]:
    """The job and the session state store's S3 bucket refusals (their ``bucket_refusal``),
    read on every render of the page's main area, which shows them above every view
    (``state_bucket_notice``). ``None`` for a store that uses its bucket or keeps its state
    in SQLite."""

    def _refusal(store: object) -> str | None:
        value = getattr(store, "bucket_refusal", None)
        return value if isinstance(value, str) and value else None

    return _refusal(getattr(JOB_MANAGER, "store", None)), _refusal(SESSION_STATE_STORE)


def _flush_state_stores(timeout: float) -> None:
    """At exit: wait, for at most ``timeout`` seconds in all, until the S3 stores have written
    the job and the session state handed to their writers (both write meanwhile). A store in
    SQLite has nothing to flush."""
    deadline = time.monotonic() + timeout
    for store in (JOB_MANAGER.store, SESSION_STATE_STORE):
        flush = getattr(store, "flush", None)
        if flush is not None:
            flush(max(0.0, deadline - time.monotonic()))


async def build_when_connected(
    client: object, build: "Callable[[], Awaitable[None] | None]"
) -> bool:
    """Run ``build`` once ``client``'s websocket is connected; ``False`` if it never was.

    A request that never opens the websocket -- the load balancer's health check, a GET
    of ``/`` every 15 s from each node, with no cookie -- came with a new browser id each
    time, so building the page made a new session: its state in every per-session store,
    kept there for resume. The task grew ~225 MB a day with no user (300 checks: 300 of
    every state object), and a 1 GiB task was OOM-killed every few days. NiceGUI sends
    the page shell while this waits, so the check still gets its 200; a client NiceGUI
    prunes without a connection ends the wait deleted, and nothing is built for it.

    A build that raises is logged and shown in the page (``False``): it runs after the
    response, where NiceGUI's 500 page can no longer be sent, so it was a blank page.
    """
    await client.connected()  # type: ignore[attr-defined]
    if client.is_deleted:  # type: ignore[attr-defined]
        return False
    try:
        building = build()
        if building is not None:
            await building
    except Exception:  # noqa: BLE001 - a blank page says nothing; show what happened
        logging.getLogger(__name__).exception("The page could not be built")
        _show_build_failure(client)
        return False
    return True


def _show_build_failure(client: object) -> None:
    """Replace a page that failed to build with an error notice (see build_when_connected)."""
    from nicegui import ui

    from dsql_migrator.ui.design import render_notice

    # What the build drew before it raised: the header and drawers sit beside the page
    # container in the layout, the screens inside its content. Deleting the sidebar deletes
    # its dialog too, which is a child of the layout as well.
    for child in list(client.layout):  # type: ignore[attr-defined]
        if child is not client.page_container and not child.is_deleted:  # type: ignore[attr-defined]
            child.delete()
    client.content.clear()  # type: ignore[attr-defined]
    with client.content:  # type: ignore[attr-defined]
        render_notice(
            ui,
            tone="error",
            header="The page could not be built",
            body=(
                "Reload the page. If it fails again, the app's log has the error "
                "(search for 'The page could not be built')."
            ),
        )


def _session_is_fresh(session_id: str) -> bool:
    """Whether the live session holds nothing yet, so a saved one may be restored into it."""
    from dsql_migrator.ui.session_persistence import session_is_fresh

    return session_is_fresh(
        SESSION_STORE.get_or_create(session_id),
        EVALUATION_STORE.get_or_create(session_id),
        DATA_MIGRATION_STORE.get_or_create(session_id),
    )


async def read_saved_session(session_id: str) -> "SessionSnapshot | None":
    """The saved session that :func:`build_page` restores, read off the event loop: an S3
    that does not answer held every page of the app for as long as the read waited."""
    if SESSION_STATE_STORE is None or not _session_is_fresh(session_id):
        return None
    from nicegui import run

    return await run.io_bound(SESSION_STATE_STORE.load, session_id)


def build_page(
    config: AppConfig,
    session_id: str,
    connect_defaults: ConnectDefaults | None = None,
    saved_session: "SessionSnapshot | None" = None,
) -> None:
    """Build the page content for one session.

    Renders the app as a sidebar layout: a top header, a left navigation drawer
    (the preliminary Connect screen plus the four workflow steps with their
    status), and a main content area that shows the selected screen. Only
    non-secret configuration is surfaced; credential values are never displayed
    in the UI. ``connect_defaults`` optionally prefills the Connect form for
    local development; when ``None`` the form starts blank. ``saved_session`` is what
    :func:`read_saved_session` read; it is restored only into a session that holds nothing.
    """
    # The persistent AI panel is built by the shell (build_workflow_sidebar) and its
    # handle handed back here; screens deep-link into it via _open_ai_scope. The
    # holder decouples build order: the screen builders below capture the holder now,
    # and the shell populates it before the first render, so an AI button clicked at
    # render time finds the live handle.
    _ai_panel_holder: dict = {}

    def _open_ai_scope(**kwargs: object) -> object:
        handle = _ai_panel_holder.get("handle")
        return handle.open_scope(**kwargs) if handle is not None else None

    def _ai_post_event(**kwargs: object) -> None:
        # Mirror a MAJOR migration action into the AI panel's activity feed (a
        # deterministic timeline entry the assistant is also made aware of). No-op
        # until the panel is wired or when AI is off (post_event self-gates).
        handle = _ai_panel_holder.get("handle")
        if handle is not None:
            handle.post_event(**kwargs)

    def _full_load_rate_eta(job, prog, *, running):
        # Run-level throughput (rows/sec) + ETA/elapsed for the monitor card, derived
        # from the chunks' start/finish timestamps. Defensive: any missing/odd timing
        # just yields (None, "") so the card simply omits the line. Never raises.
        from datetime import datetime

        from dsql_migrator.ui.data_migration._models import format_duration

        try:
            starts = [
                c.started_at for c in job.chunks
                if getattr(c, "started_at", None) is not None
            ]
            if not starts:
                return None, ""
            start = min(starts)
            now = datetime.now(start.tzinfo) if start.tzinfo else datetime.now()
            elapsed = (now - start).total_seconds()
            rate = (
                prog.rows_loaded / elapsed
                if running and elapsed > 0 and prog.rows_loaded > 0
                else None
            )
            pct = prog.progress_pct
            if running and pct and pct > 0 and elapsed > 0:
                remaining = max(0.0, elapsed / (pct / 100.0) - elapsed)
                return rate, f"~{format_duration(remaining)} left"
            if not running:
                finishes = [
                    c.finished_at for c in job.chunks
                    if getattr(c, "finished_at", None) is not None
                ]
                if finishes:
                    total = (max(finishes) - start).total_seconds()
                    return None, f"{format_duration(total)} elapsed"
            return rate, ""
        except Exception:  # noqa: BLE001 - timing is best-effort, never break the card
            return None, ""

    def _full_load_progress_provider():
        # Live Full Load snapshot for the AI panel's monitor card, polled by a
        # persistent panel timer so it keeps updating across navigation. Credential- and
        # row-free: table counts + failed table NAMES + rows loaded only (Property 7).
        # Returns None when there is no Full Load job (nothing to monitor yet).
        from dsql_migrator.ui.data_migration import _current_job, summarize_progress

        _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
        _job = _current_job(JOB_MANAGER, _dm.job_id)
        if _job is None or not hasattr(_job, "chunks"):
            return None
        _prog = summarize_progress(_job)
        _failed = [
            c.chunk_id for c in _job.chunks if getattr(c, "status", "") == "FAILED"
        ]
        _running = (_prog.in_progress_tables + _prog.pending_tables) > 0
        _rate, _eta = _full_load_rate_eta(_job, _prog, running=_running)
        return {
            "label": "Full Load",
            "running": _running,
            "total": _prog.total_tables,
            "done": _prog.done_tables,
            "failed": _prog.failed_tables,
            "rows": _prog.rows_loaded,
            "failed_objects": _failed,
            "rows_per_sec": _rate,
            "eta": _eta,
        }

    def _ai_context() -> MigrationContext:
        # Credential-free "where you are" for the panel's baseline chip AND the general
        # chat's grounding. We inject as much DETERMINISTIC, non-secret state as the tool
        # has ACTUALLY produced as the operator worked through the steps -- connection
        # coordinates, the assessment verdict, the schema-apply outcome, Full Load /CDC
        # progress, the validation verdict -- so the assistant answers about THIS
        # migration's real state, not generically. Every read is best-effort (a missing
        # or empty store simply omits its line, never raises) and touches only counts /
        # statuses / verdicts / non-secret coordinates -- no row values, PKs, checksums,
        # credentials, or object names (Property 7).
        st = SESSION_STORE.get_or_create(session_id)
        view = st.active_view
        step = "Connect"
        if isinstance(view, str) and view and view.lower() != "connect":
            step = view.replace("_", " ").title()
        mtype = ""
        if st.migration_type_chosen():
            mtype = str(getattr(st.migration_type, "value", "")).replace("_", " ")
        facts: list[str] = []
        # --- The assistant's own Bedrock model (so "which model are you?" is answerable
        # from context, not guessed). Model id + region are non-secret. ---
        _ai = getattr(st, "ai_assist", None)
        if _ai is not None and getattr(_ai, "model_id", ""):
            _m = f"AI DBA: this chat runs on Amazon Bedrock model {_ai.model_id}"
            if getattr(_ai, "region", None):
                _m += f" (region {_ai.region})"
            facts.append(_m)
        # --- Connect: source/target coordinates (session state) ---
        sc = getattr(st, "source_config", None)
        if sc is not None:
            ver = getattr(st, "source_server_version", None)
            _eng = (
                "PostgreSQL"
                if getattr(sc, "source_type", None) is SourceType.POSTGRES
                else "MySQL"
            )
            src = f"Source: {_eng} at {sc.host}"
            if getattr(sc, "database", None):
                src += f" (db {sc.database})"
            if ver:
                src += f", {ver}"
            src += "; verified" if st.source_verified else "; not yet verified"
            facts.append(src)
        tc = getattr(st, "target_config", None)
        if tc is not None:
            tgt = (
                f"Target: Aurora DSQL {tc.cluster_endpoint} in {tc.region} "
                f"(db {tc.database}, role {tc.username})"
            )
            tgt += "; verified" if st.target_verified else "; not yet verified"
            facts.append(tgt)
        # --- Evaluation: assessment verdict (counts only) ---
        try:
            _ev = EVALUATION_STORE.get(session_id)
            _res = _ev.result if _ev is not None else None
            if _res is not None:
                _c = {k.value: n for k, n in _res.assessment.summary.items()}
                _total = sum(_c.values())
                _line = (
                    f"Assessment: {_total} objects — {_c.get('AUTO', 0)} auto, "
                    f"{_c.get('MANUAL', 0)} review, {_c.get('UNSUPPORTED', 0)} unsupported"
                )
                _conf = len(_res.target_conflicts or [])
                if _conf:
                    _line += f", {_conf} target conflict(s)"
                from dsql_migrator.core.models import SourceType as _SourceType
                from dsql_migrator.ui.evaluation import _find_target_blockers

                _held = len(
                    _find_target_blockers(
                        _res.inventory,
                        _res.target_inventory,
                        is_postgres=_res.source_type is _SourceType.POSTGRES,
                    )
                )
                if _held:
                    _line += f", {_held} name(s) held on the target by another object"
                facts.append(_line)
        except Exception:  # noqa: BLE001 - context is best-effort; never break the panel
            pass
        # --- Schema Conversion: bulk-apply outcome (counts only) ---
        try:
            from dsql_migrator.ui.schema_conversion import _summarize_apply
            from dsql_migrator.ui.schema_conversion_apply import ObjectApplyStatus

            _ar = SCHEMA_CONVERSION_STORE.get_or_create(session_id).apply_results
            if _ar is not None:
                _s = _summarize_apply(_ar)
                facts.append(
                    f"Schema apply: {_s[ObjectApplyStatus.CREATED]} created, "
                    f"{_s[ObjectApplyStatus.SKIPPED]} skipped, "
                    f"{_s[ObjectApplyStatus.FAILED]} failed"
                )
        except Exception:  # noqa: BLE001
            pass
        # --- Data Migration: Full Load progress + CDC state (counts/booleans only) ---
        try:
            from dsql_migrator.ui.data_migration import (
                _current_job,
                summarize_progress,
            )

            _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
            _fl_job = _current_job(JOB_MANAGER, _dm.job_id)
            if _fl_job is not None:
                _fl = summarize_progress(_fl_job)
                _line = f"Full Load: {_fl.done_tables}/{_fl.total_tables} tables done"
                if _fl.failed_tables:
                    _line += f", {_fl.failed_tables} failed"
                _line += f", {_fl.rows_loaded:,} rows ({_fl.progress_pct:.0f}%)"
                facts.append(_line)
            if cdc_streaming_started(_dm, JOB_MANAGER):
                _n = len(getattr(_dm, "cdc_connector_names", []) or [])
                facts.append(
                    f"CDC: streaming ({_n} connector{'' if _n == 1 else 's'})"
                )
        except Exception:  # noqa: BLE001
            pass
        # --- Validation: latest verdict (counts only) ---
        try:
            from dsql_migrator.ui.validation import (
                identity_sync_sentence,
                summarize_validation,
            )

            _vstate = VALIDATION_STORE.get_or_create(session_id)
            _vr = _vstate.result
            if _vr is not None:
                _vs = summarize_validation(_vr)
                _line = (
                    f"Validation: {'MATCH' if _vs.is_match else 'MISMATCH'} "
                    f"{_vs.matched_tables}/{_vs.total_tables} ({_vs.mode})"
                )
                if not _vs.is_match and (_vs.missing_on_target or _vs.extra_on_target):
                    _line += (
                        f" [missing {_vs.missing_on_target}, extra {_vs.extra_on_target}]"
                    )
                _open = identity_sync_sentence(_vstate)
                facts.append(f"{_line}. {_open}" if _open else _line)
        except Exception:  # noqa: BLE001
            pass
        return MigrationContext(
            current_step=step, migration_type=mtype, summary="\n".join(facts)
        )

    # Read-only AI-DBA tools live in ui/ai_tools.py; wire them to THIS page's stores
    # + Full Load rate/ETA helper via a factory (avoids a circular import with app).
    _ai_tool_execute = build_ai_tool_executor(
        session_id=session_id,
        session_store=SESSION_STORE,
        evaluation_store=EVALUATION_STORE,
        schema_conversion_store=SCHEMA_CONVERSION_STORE,
        data_migration_store=DATA_MIGRATION_STORE,
        validation_store=VALIDATION_STORE,
        job_manager=JOB_MANAGER,
        full_load_rate_eta=_full_load_rate_eta,
    )

    def _general_ai_streamer() -> object:
        # The panel's "ask anything about this migration" streamer, used when it is
        # opened from the header with no specific object scope. Grounded on the current
        # MigrationContext + given READ-ONLY tools (function calling) so it can look up
        # this migration's real data (converted DDL, assessment, validation, load
        # status) on demand and answer with actual values, not generically. Carries the
        # same migration-only guardrail. None when AI is off (the panel stays inert).
        #
        # The grounding (engine word, current step, migration type, the fact summary,
        # and the Bedrock config behind the strategist) is resolved per SEND, inside the
        # returned callable -- deliberately NOT here. The panel caches the streamer it
        # gets for the whole scope (``ai_panel``'s ``_ensure_general_scope`` returns
        # early while ``conv["streamer"]`` is set), and the panel is app-wide, so a user
        # who opens it on the Connect screen created this streamer BEFORE connecting:
        # everything baked in at creation time then stayed frozen for the session. The
        # chat gave MySQL-flavoured advice (binlog, AUTO_INCREMENT) for a PostgreSQL
        # migration, claimed to be at the Connect step with no migration facts while the
        # chip above it read e.g. "Validation", and kept answering from the previous
        # Bedrock model after the user switched models. ``_refresh_model_line`` already
        # re-reads the model for DISPLAY on open for exactly this reason; the streamer
        # has to do the same for the ANSWER.
        if not ai_is_usable(SESSION_STORE.get_or_create(session_id)):
            return None

        def _stream(messages, on_delta):
            st = SESSION_STORE.get_or_create(session_id)
            # session_source_type: a session restored from a host-less snapshot has no
            # source_config but still knows its engine.
            engine = source_engine_word(session_source_type(st))
            strategist = AssessmentStrategist(
                st.ai_assist, aws_profile=st.aws_profile, source_engine=engine
            )
            ctx = _ai_context()
            system = (
                build_general_chat_system(
                    current_step=ctx.current_step,
                    migration_type=ctx.migration_type,
                    summary=ctx.summary,
                    source_engine=engine,
                )
                + _AI_TOOLS_SYSTEM_HINT
            )
            return strategist.tool_chat(
                system, messages, on_delta,
                tools=_AI_TOOL_SCHEMAS, execute=_ai_tool_execute,
            )

        return _stream

    # Build each step's (content_builder, runner). These only prepare closures;
    # nothing renders until the sidebar selects and invokes a screen.
    # Step 1 (Evaluation) is the first workflow step after Connect. The migration
    # TYPE (and the CDC-infrastructure deploy) belong to Data Migration, so there is
    # no separate up-front plan screen.
    evaluation_content, evaluation_runner = build_evaluation_screen(
        SESSION_STORE,
        session_id,
        job_manager=JOB_MANAGER,
        eval_store=EVALUATION_STORE,
        open_ai_scope=_open_ai_scope,
        ai_post_event=_ai_post_event,
        # Give the per-object/finding guidance chat the same read-only tools the
        # general chat has, so it can answer wider-migration questions too.
        ai_tool_execute=_ai_tool_execute,
        ai_tools=_AI_TOOL_SCHEMAS,
    )
    # Step 2 (Schema Conversion): object browsing, DDL preview, query conversion,
    # and target apply.
    # Late-bound navigation: build_workflow_sidebar hands back its ``select``
    # function (below) so the Schema Conversion screen can jump straight to Data
    # Migration when the user clicks "Skip conversion & continue".
    _nav: dict[str, Callable[[object], None]] = {}

    schema_content, schema_runner = build_schema_conversion_screen(
        SESSION_STORE,
        session_id,
        job_manager=JOB_MANAGER,
        eval_store=EVALUATION_STORE,
        conv_store=SCHEMA_CONVERSION_STORE,
        on_continue_to_data_migration=lambda: _nav["select"](
            WorkflowStep.FULL_LOAD
        ),
        # Block applying schema while CDC is live: the sink is writing the target
        # tables and a REPLACE would drop them (DDL is not replicated). Probes the
        # same data-migration state that drives the CDC lock.
        cdc_active_check=lambda: cdc_streaming_started(
            DATA_MIGRATION_STORE.get_or_create(session_id), JOB_MANAGER
        ),
        # The block above reads cdc_controller / cdc_stack_phase, and NEITHER survives a
        # session restore -- only cdc_connector_names does, and all three are written only
        # by a render of the CDC sub-step. So after a UI restart an operator who comes
        # straight here is told nothing while the stream is still running on AWS. This
        # reports that unchecked-but-recorded state so the step can WARN (not block: names
        # left behind by an out-of-band teardown must not trap anyone).
        cdc_unverified_check=lambda: cdc_evidence_unverified(
            DATA_MIGRATION_STORE.get_or_create(session_id)
        ),
        # A confirmed REPLACE recreates target tables, and DSQL drops a table's foreign keys
        # with it -- so both later steps' "N foreign keys applied" verdicts stop describing
        # the target. Nothing else clears them, so Data Migration kept showing a green
        # "referential integrity is in place" with its Apply button withdrawn, and cut over's
        # finish gate stayed un-blocked with nothing enforced. Both setters are lock-guarded,
        # so calling them from the apply worker thread is safe.
        on_target_tables_replaced=lambda tables: _forget_applied_foreign_keys(
            session_id, tables
        ),
        open_ai_scope=_open_ai_scope,
        ai_post_event=_ai_post_event,
        # Give the per-object conversion chat the same read-only tools as Evaluation,
        # so it can name the exact offending column/key and answer wider-migration
        # questions (e.g. "which triggers are not migrated?") on demand.
        ai_tool_execute=_ai_tool_execute,
        ai_tools=_AI_TOOL_SCHEMAS,
        # The conversion report lists the Data Migration column exclusions as of the
        # export; resolved on the UI thread at click time (get_or_create is not locked).
        data_migration_state=lambda: DATA_MIGRATION_STORE.get_or_create(session_id),
    )
    # Data Migration is a single step with an inner migration-type selector
    # (Full load only / CDC only / Full load + CDC). One builder serves it; the
    # Full Load phase drives the snapshot run, and in the combined type CDC
    # continues from the Full Load watermark.
    data_migration_content, data_migration_runner = build_data_migration_screen(
        SESSION_STORE,
        session_id,
        job_manager=JOB_MANAGER,
        eval_store=EVALUATION_STORE,
        migration_store=DATA_MIGRATION_STORE,
        conv_store=SCHEMA_CONVERSION_STORE,
        cdc_deploy_role_arn=config.cdc_deploy_role_arn,
        cdc_secret_kms_key_id=config.cdc_secret_kms_key_id,
        validation_store=VALIDATION_STORE,
        overlay_ledger=OVERLAY_LEDGER,
        open_ai_scope=_open_ai_scope,
        ai_post_event=_ai_post_event,
        # The per-failed-table diagnosis chat can look up the real converted DDL /
        # target schema / source structure to root-cause a schema/DDL failure by name.
        ai_tool_execute=_ai_tool_execute,
        ai_tools=_AI_TOOL_SCHEMAS,
    )
    # Step 4 (Validation): compares the migrated target against the source as-of
    # the Step 3 watermark and reports consistency and drift.
    validation_content, validation_runner = build_validation_screen(
        SESSION_STORE,
        session_id,
        job_manager=JOB_MANAGER,
        eval_store=EVALUATION_STORE,
        migration_store=DATA_MIGRATION_STORE,
        validation_store=VALIDATION_STORE,
        # Lets a CHECKSUM run resolve the APPLIED target types (Schema-Conversion remaps).
        conversion_store=SCHEMA_CONVERSION_STORE,
        open_ai_scope=_open_ai_scope,
        ai_post_event=_ai_post_event,
        open_step=lambda step: _nav["select"](step),
        # The mismatch chat can root-cause a divergence against the real converted
        # DDL / target schema / live row counts via the shared read-only tools.
        ai_tool_execute=_ai_tool_execute,
        ai_tools=_AI_TOOL_SCHEMAS,
    )
    # Step 6 (Cut over): guidance for switching the application from the source
    # database to DSQL. The tool cannot perform/verify the cut-over, so this step has no job —
    # the runner marks it DONE on the user's acknowledgement; the content reflects
    # the last validation verdict (clean MATCH -> runbook, else "validate first").
    cutover_content, cutover_runner = build_cutover_screen(
        SESSION_STORE,
        session_id,
        validation_store=VALIDATION_STORE,
        job_manager=JOB_MANAGER,
        # For a CDC migration, foreign keys are applied at cut over (deferred during the
        # stream). The runbook's "Apply foreign keys" action rebuilds the applied
        # conversions from the source inventory + schema-conversion edits/toggle.
        eval_store=EVALUATION_STORE,
        conversion_store=SCHEMA_CONVERSION_STORE,
        # Activity feed only. The "Ask AI DBA about cut over" chat was removed: its advice
        # did not read as grounded in the actual migration, and the one fact that decides
        # GO/HOLD here -- the foreign-key state -- was never in its grounding.
        ai_post_event=_ai_post_event,
        # The column-exclusion DEFAULT restore reads the Data Migration state and the
        # overlay ledger (the record of the DEFAULTs the overlay dropped).
        migration_store=DATA_MIGRATION_STORE,
        overlay_ledger=OVERLAY_LEDGER,
        open_step=lambda step: _nav["select"](step),
    )
    # Optional tool (not a workflow step): the Query Playground — convert a MySQL
    # statement to DSQL and non-destructively test whether it runs on the target.
    query_playground_content = build_query_playground_screen(
        SESSION_STORE,
        session_id,
        playground_store=PLAYGROUND_STORE,
        eval_store=EVALUATION_STORE,
        # A TINYINT(1) changed to another type in Schema Conversion is read as that type.
        conversion_store=SCHEMA_CONVERSION_STORE,
        open_ai_scope=_open_ai_scope,
        ai_post_event=_ai_post_event,
        # The query chat can check its statement against the real converted/target
        # schema (does this table/column exist on the target yet?) via the tools.
        ai_tool_execute=_ai_tool_execute,
        ai_tools=_AI_TOOL_SCHEMAS,
    )

    def _conversion_wait_reason(edits: "Mapping[str, str] | None" = None) -> str | None:
        # The step's own screen shows the preparation and is drawn again after it: a Run
        # meanwhile (and the exclusion gate below) would convert on the event loop.
        result = EVALUATION_STORE.get_or_create(session_id).result
        pending = conversion_pending(
            SCHEMA_CONVERSION_STORE.get_or_create(session_id),
            result.inventory if result is not None else None,
            session_source_type(SESSION_STORE.get_or_create(session_id)),
            edits=edits,
        )
        return CONVERSION_PREPARING_REASON if pending else None

    def schema_run_guard() -> str | None:
        # Disable the bulk Run until the user has selected (ticked) at least one
        # object in the Schema Conversion object browser.
        conv_state = SCHEMA_CONVERSION_STORE.get_or_create(session_id)
        chosen = conv_state.chosen_node_ids
        if chosen is not None and not chosen:
            return "Select one or more objects in the Object browser first."
        waiting = _conversion_wait_reason(conv_state.edited_target_ddls)
        if waiting is None and chosen is None:
            # The step below this header selects everything when it is drawn: without this,
            # opening the page would be enough to apply DDL to the target that the user
            # neither chose nor saw.
            return (
                "Select the objects in the Object browser and choose "
                '"Generate DDL for selected" first.'
            )
        return waiting

    def validation_run_guard() -> str | None:
        # Disable "Re-run validation" while a per-table re-check owns the single
        # validation job slot (a full run would orphan it and clear the report it
        # is about to merge into).
        return validation_run_guard_reason(
            JOB_MANAGER, VALIDATION_STORE.get_or_create(session_id)
        )

    def data_migration_run_guard() -> str | None:
        # Disable the Full Load Run until the prerequisite checks have been run and
        # all required checks pass (Property 14). The mode is derived from the
        # selected migration type -- exactly as the in-content guard does -- so the
        # two never disagree: hardcoding FULL_LOAD here let the sidebar Run appear
        # enabled for a CDC type whose (superset) checks had not run.
        waiting = _conversion_wait_reason()
        if waiting:
            return waiting
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        eval_state = EVALUATION_STORE.get_or_create(session_id)
        result = eval_state.result
        inventory = result.inventory if result is not None else None
        return full_load_run_guard_reason(
            migration_state,
            inventory,
            prereq_mode=prereq_mode_for_type(migration_state.migration_type),
            # The same column-exclusion gate the in-content Start carries, so the header
            # Run cannot start a load the Data Migration screen holds.
            exclusion_block=data_migration_exclusion_block(
                migration_state,
                JOB_MANAGER,
                SESSION_STORE.get_or_create(session_id),
                inventory,
            ),
            plugin_tier=cdc_plugin_tier(migration_state, JOB_MANAGER),
        )

    # Resume support (Property 4): restore this session's persisted snapshot once
    # per process when the in-memory session is still fresh, and persist a
    # snapshot on each state change. The save is dirty-checked by a cheap
    # signature so a large inventory is never re-serialized on every UI poll.
    def _persist_session() -> None:
        if SESSION_STATE_STORE is None:
            return
        from dsql_migrator.ui.session_persistence import (
            capture_session_snapshot,
            session_signature,
        )

        session = SESSION_STORE.get_or_create(session_id)
        eval_state = EVALUATION_STORE.get_or_create(session_id)
        conv_state = SCHEMA_CONVERSION_STORE.get_or_create(session_id)
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        validation_state = VALIDATION_STORE.get_or_create(session_id)
        signature = session_signature(
            session, eval_state, conv_state, migration_state, validation_state
        )
        if _LAST_SESSION_SIGNATURE.get(session_id) == signature:
            return
        _LAST_SESSION_SIGNATURE[session_id] = signature
        SESSION_STATE_STORE.save(
            capture_session_snapshot(
                session_id, session, eval_state, conv_state, migration_state,
                validation_state,
            )
        )

    # Restore whenever the in-memory session is still FRESH (uninitialized), not
    # just once per process. A reopened browser tab can hand back a brand-new,
    # empty session object for the same (cookie-stable) session_id; gating on
    # freshness re-hydrates it from the snapshot, while a populated/in-progress
    # session is never clobbered (session_is_fresh is False for it; another tab may have
    # filled it since the read). This is what
    # makes "close the tab, reopen" resume instead of showing a blank workflow.
    if saved_session is not None and _session_is_fresh(session_id):
        from dsql_migrator.ui.session_persistence import apply_session_snapshot

        _session = SESSION_STORE.get_or_create(session_id)
        apply_session_snapshot(
            saved_session,
            _session,
            EVALUATION_STORE.get_or_create(session_id),
            SCHEMA_CONVERSION_STORE.get_or_create(session_id),
            DATA_MIGRATION_STORE.get_or_create(session_id),
            VALIDATION_STORE.get_or_create(session_id),
            # The restored exclusions' semantics are judged against the job
            # evidence (a pre-overlay session's rows may already have moved).
            job_manager=JOB_MANAGER,
        )
        # Back-compat: CDC was folded into the unified Data Migration nav
        # step (WorkflowStep.FULL_LOAD). A session saved while viewing the
        # old standalone "cdc" nav step would restore an active_view that
        # no longer maps to a step_content entry; redirect it so the page
        # opens the Data Migration step instead of a blank view.
        if _session.active_view == WorkflowStep.CDC.value:
            _session.set_active_view(WorkflowStep.FULL_LOAD.value)
        # Back-compat: the Migration plan step was retired (its CDC decision
        # is the Data Migration type selector, and its infra deploy moved to
        # that step's Prerequisites sub-step). A session parked on it would
        # restore an active_view with no step_content entry, and _restore_view
        # silently falls back to Connect -- losing the user's place. Send them
        # to Evaluation, which is now the first workflow step.
        if _session.active_view == WorkflowStep.MIGRATION_PLAN.value:
            _session.set_active_view(WorkflowStep.EVALUATION.value)

    def _reset_session() -> None:
        # "Start over": wipe ALL per-session in-memory state + the durable
        # snapshot for this session. Clears only the tool's workbench -- never any
        # AWS resource. Use reset_in_place (not clear/pop): the workflow screen and
        # its content builders captured these state objects in closures at build
        # time, and Start over does NOT rebuild the page (it just refreshes). A
        # pop+recreate would orphan those captured references -- e.g. re-verifying
        # the connections would update a NEW session object while the nav guard
        # still reads the old (locked) one, so steps never unlock. Resetting the
        # SAME objects in place keeps every closure pointing at the live, wiped
        # state.
        # Stop the running evaluation, Full Load and Validation, their ids read before the
        # resets below drop them: a Full Load no page shows any more would keep writing to
        # Aurora DSQL with nothing left to stop it. An evaluation's or a Validation's late
        # result finds its run gone and lands nowhere.
        for _store in (EVALUATION_STORE, DATA_MIGRATION_STORE, VALIDATION_STORE):
            try:
                _job_id = getattr(_store.get(session_id), "job_id", None)
                if not _job_id or not JOB_MANAGER.request_cancel(_job_id):
                    continue
                if _store is DATA_MIGRATION_STORE:
                    _log_full_load_stopped_by_reset()
            except Exception:  # noqa: BLE001 - reset is best-effort
                pass
        SESSION_STORE.reset_in_place(session_id)
        EVALUATION_STORE.reset_in_place(session_id)
        SCHEMA_CONVERSION_STORE.reset_in_place(session_id)
        DATA_MIGRATION_STORE.reset_in_place(session_id)
        if VALIDATION_STORE is not None:
            try:
                VALIDATION_STORE.reset_in_place(session_id)
            except Exception:  # noqa: BLE001 - reset is best-effort
                pass
        try:
            PLAYGROUND_STORE.reset_in_place(session_id)
        except Exception:  # noqa: BLE001 - reset is best-effort
            pass
        if SESSION_STATE_STORE is not None:
            SESSION_STATE_STORE.delete(session_id)
        _LAST_SESSION_SIGNATURE.pop(session_id, None)
        # Wipe the persistent AI DBA panel's RENDERED transcript too. The conversation
        # STATE was just cleared in place by SESSION_STORE.reset_in_place (clear()), but
        # the panel is app-wide and NOT rebuilt by Start over, so its already-rendered
        # bubbles would otherwise linger. Best-effort (the panel may not be wired).
        handle = _ai_panel_holder.get("handle")
        if handle is not None:
            try:
                handle.reset()
            except Exception:  # noqa: BLE001 - UI wipe is best-effort; must not fail reset
                pass
        # Record the reset in the durable audit trail. "Start over" is a destructive
        # action (it wipes the session and can trigger a CDC teardown, logged
        # separately), so the audit log -- which is process-wide and deliberately NOT
        # cleared by a reset -- must still show WHEN the workbench was reset.
        from dsql_migrator.core.activity_log import (
            ActivityCategory,
            ActivityStatus,
            log_activity,
        )

        log_activity(
            ActivityCategory.SYSTEM,
            "session reset",
            status=ActivityStatus.SUCCESS,
            detail="Start over — session workbench and saved snapshot cleared",
        )

    def _running_jobs() -> "tuple[str, ...]":
        """This session's jobs the Start over dialog names, while they run."""
        return tuple(
            kind
            for kind, _store in (
                ("full_load", DATA_MIGRATION_STORE),
                ("schema_apply", SCHEMA_CONVERSION_STORE),
            )
            if job_is_live(JOB_MANAGER, getattr(_store.get(session_id), "job_id", None))
        )

    # Start over's CDC teardown and the cross-view teardown banner: the sidebar's teardown
    # hooks below, built in ui/data_migration/_cdc_teardown.py. Each one reads this
    # session's state when it is called.
    (
        _cdc_deployed,
        _cdc_stacks,
        _cdc_stack_name,
        _cdc_teardown_in_flight,
        _cdc_teardown_banner,
        _cdc_teardown_done,
        _cdc_teardown_done_dismiss,
        _cdc_op_in_flight,
        _cdc_probe,
        _cdc_teardown_on_reset,
        _cdc_teardown_retry,
        _cdc_teardown_dismiss,
        _cdc_leftover_slot,
        _cdc_slot_on_reset,
    ) = build_cdc_teardown_hooks(
        session_id=session_id,
        session_store=SESSION_STORE,
        data_migration_store=DATA_MIGRATION_STORE,
        job_manager=JOB_MANAGER,
    )

    build_workflow_sidebar(
        SESSION_STORE,
        session_id,
        app_title="Aurora DSQL Migration Toolkit",
        version=__version__,
        new_version_getter=lambda: newer_version(__version__),
        connect_builder=lambda go_to_first_step, on_connection_change: (
            build_connect_page(
                SESSION_STORE,
                session_id,
                on_next=go_to_first_step,
                back_to=lambda: resume_title(
                    SESSION_STORE.get_or_create(session_id),
                    {_QUERY_PLAYGROUND_VIEW: _QUERY_PLAYGROUND_LABEL},
                ),
                on_connection_change=on_connection_change,
                defaults=connect_defaults,
                open_ai_scope=_open_ai_scope,
                ai_post_event=_ai_post_event,
                # So a Connect-only change (notably toggling AI Assist off) is saved
                # immediately instead of waiting for the next navigation.
                on_state_change=_persist_session,
                running_load=lambda: (
                    running_load_text(JOB_MANAGER, SESSION_STORE.get_or_create(session_id))
                    if DATA_MIGRATION_STORE.get_or_create(session_id).job_id is None
                    else None
                ),
            )
        ),
        step_content={
            WorkflowStep.EVALUATION: evaluation_content,
            WorkflowStep.SCHEMA_CONVERSION: schema_content,
            WorkflowStep.FULL_LOAD: data_migration_content,
            WorkflowStep.VALIDATION: validation_content,
            WorkflowStep.CUT_OVER: cutover_content,
        },
        runners={
            WorkflowStep.EVALUATION: evaluation_runner,
            WorkflowStep.SCHEMA_CONVERSION: schema_runner,
            WorkflowStep.FULL_LOAD: data_migration_runner,
            WorkflowStep.VALIDATION: validation_runner,
            WorkflowStep.CUT_OVER: cutover_runner,
        },
        run_guards={
            # After a restart only the shell's Re-run is shown, and it ran over untested
            # connections into a red 'Evaluation failed' that stayed after they passed.
            WorkflowStep.EVALUATION: lambda: evaluation_run_guard_reason(
                SESSION_STORE.get_or_create(session_id)
            ),
            WorkflowStep.SCHEMA_CONVERSION: schema_run_guard,
            WorkflowStep.FULL_LOAD: data_migration_run_guard,
            WorkflowStep.VALIDATION: validation_run_guard,
        },
        step_views={
            WorkflowStep.FULL_LOAD: lambda: data_migration_step_view(
                SESSION_STORE.get_or_create(session_id),
                DATA_MIGRATION_STORE.get_or_create(session_id),
                JOB_MANAGER,
            ),
            WorkflowStep.VALIDATION: lambda: validation_step_view(
                SESSION_STORE.get_or_create(session_id),
                VALIDATION_STORE.get_or_create(session_id),
                DATA_MIGRATION_STORE.get_or_create(session_id),
                JOB_MANAGER,
                getattr(EVALUATION_STORE.get_or_create(session_id).result, "inventory", None),
            ),
        },
        on_state_change=_persist_session,
        nav_export=lambda select_fn: _nav.__setitem__("select", select_fn),
        footer_extra=lambda: _render_footer_tools(config.activity_log_path),
        on_reset=_reset_session,
        on_reset_cdc=_cdc_teardown_on_reset,
        cdc_deployed_getter=_cdc_deployed,
        cdc_stack_name_getter=_cdc_stack_name,
        cdc_stacks_getter=_cdc_stacks,
        cdc_teardown_in_flight_getter=_cdc_teardown_in_flight,
        cdc_teardown_banner_getter=_cdc_teardown_banner,
        cdc_teardown_retry=_cdc_teardown_retry,
        cdc_teardown_dismiss=_cdc_teardown_dismiss,
        cdc_teardown_done_getter=_cdc_teardown_done,
        cdc_teardown_done_dismiss=_cdc_teardown_done_dismiss,
        cdc_op_in_flight_getter=_cdc_op_in_flight,
        running_jobs_getter=_running_jobs,
        cdc_probe=_cdc_probe,
        cdc_leftover_slot_getter=_cdc_leftover_slot,
        on_reset_slot=_cdc_slot_on_reset,
        state_bucket_refusals_getter=_state_bucket_refusals,
        on_ai_panel_ready=lambda handle: _ai_panel_holder.__setitem__("handle", handle),
        ai_context_getter=_ai_context,
        ai_general_streamer_factory=_general_ai_streamer,
        ai_progress_provider=_full_load_progress_provider,
        optional_tools={
            _QUERY_PLAYGROUND_VIEW: OptionalTool(
                view_key=_QUERY_PLAYGROUND_VIEW,
                # "Query Converter", NOT "Query validation": Validation is Step 4's
                # own name for a completely different job (COUNT(*)/checksum/PK
                # reconciliation of migrated DATA), so reusing the word here read as
                # "am I doing Step 4 again?". This screen's always-available core
                # action is CONVERSION -- the target test, AI review and AI DBA tuning
                # are optional extras on top -- and it pairs with Step 2's "Schema
                # Conversion" (schemas there, queries here). The caption still names
                # the test, so nothing is hidden by the narrower title.
                label=_QUERY_PLAYGROUND_LABEL,
                caption="Optional · Convert & test app queries",
                icon="science",
                content=query_playground_content,
            ),
        },
    )


def _log_full_load_stopped_by_reset() -> None:
    """The durable log's line for a Full Load that Start over stops, as Stop Full Load's."""
    from dsql_migrator.core.activity_log import (
        ActivityCategory,
        ActivityStatus,
        log_activity,
    )

    log_activity(
        ActivityCategory.FULL_LOAD,
        "stop requested",
        status=ActivityStatus.INFO,
        detail=(
            "Start over stopped the running Full Load -- in-flight batches finish first, "
            "and every row already written stays in Aurora DSQL"
        ),
    )


def _render_footer_tools(activity_log_path: str) -> None:
    """Render the sidebar footer as ONE "Settings" row that opens a modal.

    These three utilities (performance tuning, diagnostics, activity-log download) used
    to sit in the sidebar as two inline ``ui.expansion`` panels plus a button. That put
    a nine-field form into a ~16rem column, and opening one panel shoved the others
    around. They are also all the same KIND of thing -- app-wide runtime settings, none
    of them part of the migration flow -- so they belong behind one entry point rather
    than three competing rows.

    The sidebar now shows a single gear + "Settings"; the modal groups the details into
    labelled categories. The body is built ONCE (not per click), so anything the user
    typed survives closing and reopening.

    One tab per TUNING GROUP (Full Load / Validation / CDC), not a single "Performance"
    tab holding all of them. "Performance" was a category the operator does not think in:
    they arrive wanting to change the Full Load or the CDC sink, and a combined panel made
    them read past the other groups -- while each group's timing caption ("applies to the
    next run" vs "the next Start CDC") sat mid-list where it read as a note on whichever
    field was next. The tabs come from ``tunable_groups()``, so adding a knob in a new
    group grows the tab strip with no change here.
    """
    from nicegui import ui

    from dsql_migrator.config import tunable_groups
    from dsql_migrator.ui.design import render_notice, section_header

    # Material icon per tuning group. A group with no entry falls back to the generic
    # tune glyph, so a newly added group still renders (just without a bespoke icon).
    group_icons = {
        "Full Load": "cloud_upload",
        "Validation": "fact_check",
        "CDC": "stream",
    }

    dialog = ui.dialog().props("persistent")
    with dialog, ui.card().classes("gap-0").style("width: 44rem; max-width: 94vw"):
        with ui.row().classes("items-center gap-2 w-full no-wrap"):
            section_header(ui, icon="settings", title="Settings")
            ui.button(icon="close", on_click=dialog.close).props(
                "flat dense round size=sm color=grey-7 aria-label=Close"
            ).tooltip("Close")
        # Tabs, not stacked sections: the categories are unrelated -- you come here to
        # change ONE of them -- so stacking made the reader scroll past the others, and
        # the modal grew with every added knob. Same ui.tabs/tab_panels shape the Schema
        # Conversion screen uses.
        groups = [name for name, _knobs in tunable_groups()]
        with ui.tabs().props("dense align=left").classes("w-full") as tabs:
            group_tabs = [
                ui.tab(name, icon=group_icons.get(name, "tune")) for name in groups
            ]
            # ONE "Activity log" tab, not a separate "Diagnostics" tab beside it. The
            # log LEVEL, the stdout mirror, and the download are all the same
            # subject -- the one activity/audit log (how much is recorded, where it is
            # streamed, how to pull it) -- so they belong on one destination, not split
            # across "Diagnostics" (level + mirror) and "Activity log" (download).
            activity_tab = ui.tab("Activity log", icon="receipt_long")
        first_tab = group_tabs[0] if group_tabs else activity_tab
        with ui.tab_panels(tabs, value=first_tab).classes("w-full").style(
            # FIXED height, not a min/max range: with a range the dialog resized on every
            # tab switch (Full Load has three knobs, Validation one), so the card grew and
            # shrank and -- because a centred dialog is positioned from its middle -- the
            # tab strip itself moved under the pointer. Clicking through the tabs made the
            # whole panel jump. A single height keeps the strip anchored so only the
            # content changes. Sized to the tallest panel (Full Load: notice + 4 fields)
            # so nothing scrolls in the normal case; the vh cap keeps a small viewport
            # from pushing the dialog off-screen, and overflow-y auto means a panel that
            # does exceed it scrolls inside instead of resizing the card.
            "height: 26rem; max-height: 68vh; overflow-y: auto"
        ):
            for name, tab in zip(groups, group_tabs):
                with ui.tab_panel(tab).classes("p-0 pt-3"):
                    _render_tuning_group_controls(name)
            with ui.tab_panel(activity_tab).classes("p-0 pt-3"):
                _render_activity_log_controls(activity_log_path)

        # Footer, BELOW the tabs: this persistence caveat reads as a closing note on the
        # whole panel rather than a banner competing with the title. It prevents a real
        # mistake -- an operator who tunes here and walks away would assume the value
        # persists, but on a restart / Fargate task replacement it silently reverts to
        # the deploy-time default. It's an info notice (the app's standard treatment for a
        # fact the user must register). NOT "changes apply to the next run" -- that's only
        # true of the Full Load / Validation groups; each panel states its own timing.
        render_notice(
            ui,
            tone="info",
            header="These settings are not permanent",
            body=(
                "They apply app-wide, take effect without a redeploy, and revert to the "
                "deploy-time defaults whenever the app restarts. To make a value stick, "
                "set its DSQL_MIGRATOR_* environment variable in the deployment."
            ),
        )

    with ui.item(on_click=dialog.open).props("clickable").classes("rounded-borders"):
        with ui.item_section().props("avatar"):
            ui.icon("settings", color="grey-7")
        with ui.item_section():
            ui.item_label("Settings").classes("text-sm")
            # Short enough to stay on ONE line in the ~16rem sidebar: the full list
            # ("Tuning · diagnostics · activity log") wrapped to two lines and made the
            # row taller than every nav item above it.
            ui.item_label("Tuning · logging").props("caption")


def _render_tuning_group_controls(group: str) -> None:
    """Render ONE tuning group's knobs as an AWS-style (Cloudscape) form section.

    Called once per Settings tab, so each knob category (Full Load / Validation / CDC)
    gets its own tab rather than being stacked under a single "Performance" panel. The
    groups differ in what they affect AND in when a change lands, so they are separate
    destinations, not sections of one list -- you come here to change one category.

    The two timings must not be blurred:

    * **Full Load / Validation** -- the loader and validator call ``load_config()`` on
      every run, so a change lands on the NEXT run of that step.
    * **CDC** -- the value is a cdc-stack CloudFormation PARAMETER, read when Start CDC
      creates/updates the connectors. So it lands at the next Start CDC, and for a
      pipeline already streaming, only after re-running it. "Applies to the next run"
      would promise something that never happens: nothing re-reads it, and a running
      sink keeps its capacity until the connector is updated.

    Each panel therefore leads with its own timing (``group_applies``). Every knob is a
    Cloudscape ``FormField``: visible label, description, and constraint text listing the
    accepted values -- previously the description was hover-only, so the form could not
    be read without hovering each field in turn (and not at all on touch). A knob whose
    legal values are an enum rather than a range (``allowed``, e.g. the template's
    ``AllowedValues: [1,2,4,8]`` for SinkMcuCount) renders as a dropdown; a spinner would
    happily offer 3, which CloudFormation rejects minutes into a billable deploy.
    """
    from nicegui import ui

    from dsql_migrator.config import (
        TuningValueError,
        current_tuning_values,
        group_applies,
        tunable_groups,
        set_tuning_value,
    )
    from dsql_migrator.ui.design import form_field, render_notice

    current = current_tuning_values()
    knobs = dict(tunable_groups()).get(group, ())

    # Lead with WHEN a change takes effect -- the first thing an operator needs in order
    # to trust the field, and the one fact that differs per group.
    ui.label(f"Changes apply to {group_applies(group)}.").classes(
        "text-xs text-gray-500 mb-2"
    )

    # Full Load's parallelism knobs decide how many INSERT batches are in flight, each on
    # its own Aurora DSQL connection, and the tool caps them (P3) -- the numbers a reader of
    # the two knobs would otherwise multiply. Scoped to that group: it is meaningless beside
    # a single Validation or CDC field.
    if group == "Full Load":
        from dsql_migrator.ui.data_migration._full_load_engine import (
            _UNIT_IN_FLIGHT_FLOOR,
            _range_in_flight,
            _run_in_flight_budget,
        )

        render_notice(
            ui,
            tone="info",
            header=(
                f"Batches in flight are capped at {_range_in_flight()} per key range "
                f"(never fewer than {_UNIT_IN_FLIGHT_FLOOR} per table or part unless "
                f"Batches per table is lower) and {_run_in_flight_budget()} per run"
            ),
            body=(
                "Each batch in flight holds one Aurora DSQL connection; a table also never "
                "exceeds its Batches per table setting. A key range of an Aurora DSQL "
                "table takes about 20,000 rows a second whatever the batches in flight "
                "(measured in October 2026, before Aurora DSQL's November 2026 storage "
                "upgrade, which AWS says raises write throughput), so more batches only add "
                "commit latency and Aurora DSQL compute cost there; the tool caps them. "
                "Tables in parallel is how many tables, or parts of a large table, load at "
                "once."
            ),
        )

    def _on_change(event: object, k) -> None:
        raw = getattr(event, "value", None)
        try:
            applied = set_tuning_value(k.field, raw)
        except TuningValueError as exc:
            ui.notify(str(exc), type="warning", position="top")
            return
        # Name the knob's OWN timing: a CDC knob that reported "the next run" read as
        # though a streaming pipeline would pick it up on its own.
        ui.notify(
            f"{k.label} = {applied} (applies to {k.applies}).",
            type="info",
        )

    with ui.column().classes("gap-3 w-full pt-1"):
        for knob in knobs:
            slot = form_field(
                ui,
                label=knob.short_label,
                description=knob.description,
                constraint=(
                    " / ".join(str(v) for v in knob.allowed)
                    if knob.allowed
                    else f"{knob.minimum}–{knob.maximum}"
                ),
                # Optional info tooltip for a knob whose full guidance (when to raise it,
                # what it costs, when it lands) would not fit the visible description.
                help_text=knob.help_text,
            )
            with slot:
                if knob.allowed:
                    # Enum-valued: offer ONLY the legal values.
                    ui.select(
                        list(knob.allowed),
                        value=current[knob.field],
                        on_change=lambda e, k=knob: _on_change(e, k),
                    ).props(
                        f'dense outlined options-dense aria-label="{knob.short_label}"'
                    ).classes("w-24 text-sm")
                else:
                    ui.number(
                        value=current[knob.field],
                        min=knob.minimum,
                        max=knob.maximum,
                        step=1,
                        format="%d",
                        on_change=lambda e, k=knob: _on_change(e, k),
                    ).props(
                        f'dense outlined aria-label="{knob.short_label}"'
                    ).classes("w-24 text-sm")


class _MirrorText(NamedTuple):
    """What the Activity log tab says about the stdout mirror, for one destination.

    The mirror always writes JSON lines to the app's stdout; what becomes of stdout is the
    deployment's doing (``activity_stdout_destination``), so the tab names the mirror for
    it. On the EC2 host "Mirror to CloudWatch Logs" sent the operator to a log group that
    does not exist: systemd hands the service's stdout to journald there.
    """

    label: str
    description: str
    on_notice: str
    on_detail: str
    off_detail: str
    off_notice: str
    trace_log: str  # where the DEBUG data-path trace goes (the Log level description)


_MIRROR_TEXTS: dict[str, _MirrorText] = {
    "cloudwatch": _MirrorText(
        label="Mirror to CloudWatch Logs",
        description=(
            "Also streams the activity log to the container's stdout, which the ECS "
            "awslogs driver forwards to CloudWatch Logs — a durable copy that "
            "survives task replacement. The log file itself lives on ephemeral task "
            "storage."
        ),
        on_notice="Mirroring the activity log to CloudWatch Logs (via stdout on ECS).",
        on_detail="CloudWatch Logs mirroring turned ON",
        off_detail=(
            "CloudWatch Logs mirroring turned OFF -- the activity log now survives "
            "only in the container's file sink, which a task replacement discards"
        ),
        off_notice="Stopped mirroring the activity log to CloudWatch Logs.",
        trace_log="the container log",
    ),
    "journald": _MirrorText(
        label="Mirror to the system journal",
        description=(
            "Also writes each event as a JSON line to the service's stdout, which "
            "journald keeps on this host (journalctl -u dsql-migrator). The log file "
            "itself stays on this host."
        ),
        on_notice=(
            "Mirroring the activity log to the system journal (journalctl -u dsql-migrator)."
        ),
        on_detail="system journal mirroring turned ON",
        off_detail=(
            "system journal mirroring turned OFF -- the activity log file is unaffected"
        ),
        off_notice="Stopped mirroring the activity log to the system journal.",
        trace_log="the service's journal (journalctl -u dsql-migrator)",
    ),
    "console": _MirrorText(
        label="Mirror to the console",
        description=(
            "Also prints each event as a JSON line to the app's stdout (the terminal "
            "that started it, or wherever its output is redirected). The log file "
            "itself stays on this machine."
        ),
        on_notice="Mirroring the activity log to the console.",
        on_detail="console mirroring turned ON",
        off_detail="console mirroring turned OFF -- the activity log file is unaffected",
        off_notice="Stopped mirroring the activity log to the console.",
        trace_log="the console",
    ),
}


def _render_activity_log_controls(activity_log_path: str) -> None:
    """Render the merged "Activity log" tab: recording controls + download.

    Everything here concerns the ONE activity/audit log, so it lives on one tab
    instead of being split across a "Diagnostics" tab (level + mirror)
    and a separate "Activity log" tab (download). The three controls are the same
    subject seen three ways:

    * **Log level** -- HOW MUCH is recorded (DEBUG adds failure stacktraces).
    * **The mirror** -- WHERE it is also streamed: the app's stdout, named for where
      that goes (``_MIRROR_TEXTS``). *Mirror to CloudWatch Logs* on ECS, whose awslogs
      driver forwards it -- a durable copy that survives task replacement; *Mirror to
      the system journal* on the EC2 host (journald); *Mirror to the console* when run
      locally.
    * **Download** -- pull the human-readable timeline as it stands right now.

    The level + mirror are runtime knobs (not deploy-time inputs), so an operator can
    flip INFO<->DEBUG and start/stop the mirror while troubleshooting with
    no redeploy. Both apply app-wide (single-task app) and reset to the startup
    defaults on restart; Download is a point-in-time snapshot.
    """
    import logging

    from nicegui import ui

    from dsql_migrator.core.activity_log import (
        ActivityCategory,
        ActivityStatus,
        activity_stdout_enabled,
        configure_activity_stdout_log,
        current_activity_log_level,
        disable_activity_stdout_log,
        log_activity,
        read_activity_log,
        set_activity_log_level,
    )

    from dsql_migrator.ui.design import form_field

    # DEBUG/INFO only. Every non-failure audit event is INFO (and a waiver/stop is
    # WARNING), so selecting WARNING or ERROR could not filter noise -- it could only
    # DISCARD the audit trail, which is never what an operator wants from this tab.
    levels = ["DEBUG", "INFO"]
    current = logging.getLevelName(current_activity_log_level())
    if current not in levels:
        current = "INFO"

    # Read once: where this process's stdout goes is fixed for its life.
    destination = activity_stdout_destination()
    mirror = _MIRROR_TEXTS[destination]

    # Same "when does this take effect" lead-in as the tuning panels, so every Settings
    # tab opens with the same fact in the same place. Scoped to the runtime knobs (the
    # level + mirror); the download's own timing is stated on its section below.
    ui.label("Level and mirroring changes apply immediately.").classes(
        "text-xs text-gray-500 mb-2"
    )

    def _on_level(event: object) -> None:
        value = str(getattr(event, "value", "INFO"))
        _before = logging.getLevelName(current_activity_log_level())
        set_activity_log_level(getattr(logging, value, logging.INFO))
        # The audit trail should record changes to its OWN verbosity: a reader comparing two
        # runs needs to know the quieter one was configured that way, not idle.
        log_activity(
            ActivityCategory.SYSTEM,
            "activity log level changed",
            status=ActivityStatus.INFO,
            detail=f"level {_before} -> {value}",
        )
        ui.notify(f"Log level set to {value}.", type="info")

    def _on_toggle(event: object) -> None:
        if bool(getattr(event, "value", False)):
            configure_activity_stdout_log(level=current_activity_log_level())
            log_activity(
                ActivityCategory.SYSTEM,
                "activity log mirror changed",
                status=ActivityStatus.INFO,
                detail=mirror.on_detail,
            )
            ui.notify(mirror.on_notice, type="info")
        else:
            # BEFORE removing the handler: logged after, the "mirror off" event would be the
            # one event the sink it just removed never carried -- so the mirrored copy
            # would end with no explanation of why it ends. WARNING on ECS only: there the
            # mirror is what makes the trail survive a task replacement, so turning it off
            # is a real (if deliberate) loss of durability. Elsewhere the file stays where it
            # was (the EC2 host's retained state volume, a local disk), so INFO.
            log_activity(
                ActivityCategory.SYSTEM,
                "activity log mirror changed",
                status=(
                    ActivityStatus.WARNING
                    if destination == "cloudwatch"
                    else ActivityStatus.INFO
                ),
                detail=mirror.off_detail,
            )
            disable_activity_stdout_log()
            ui.notify(mirror.off_notice, type="info")

    def _download() -> None:
        data = read_activity_log(activity_log_path, "text")
        if not data:
            ui.notify("No activity has been logged yet.", type="info")
            return
        ui.download(data, "migration_activity.log")

    # Same Cloudscape FormField rows as the tuning tabs (label + description + control),
    # rather than a floating-label select beside a bare switch: two controls of different
    # shapes in one short panel read as unrelated widgets instead of one form.
    with ui.column().classes("gap-3 w-full pt-1"):
        with form_field(
            ui,
            label="Log level",
            description=(
                "DEBUG adds failure stacktraces to the activity log AND turns on the "
                "Full Load export/import trace — one line per keyset page and per "
                "import batch (table, the PK range in flight, rows attempted / "
                f"inserted / skipped, OCC retries) in {mirror.trace_log}, so you can see "
                "WHICH data was moving when a problem hit. The audit trail itself is "
                "always recorded."
            ),
        ):
            ui.select(levels, value=current, on_change=_on_level).props(
                'dense outlined options-dense aria-label="Log level"'
            ).classes("w-24 text-sm")
        # Destination-first name: "Mirror to stdout" told the operator the mechanism,
        # not what it is FOR. The label names where this process's stdout actually goes
        # (CloudWatch Logs on ECS, the system journal on the EC2 host, the console when
        # run locally); the description keeps the stdout and where-the-file-lives detail.
        with form_field(ui, label=mirror.label, description=mirror.description):
            ui.switch(
                value=activity_stdout_enabled(), on_change=_on_toggle
            ).props(f'dense aria-label="{mirror.label}"')

        # Download is an ACTION, not a form field -- so it does NOT use form_field (that
        # would wedge the button into the right-hand control slot, sized for a number
        # input and right-aligned to line up a COLUMN of inputs, stranding a small button
        # far from its text). A thin separator sets it apart from the two runtime knobs
        # above, then a described section with the action beneath it at full button size.
        ui.separator().classes("my-1")
        with ui.row().classes("items-center gap-1 no-wrap"):
            ui.label("Download").classes("text-sm font-medium text-gray-900")
            ui.icon("info_outline").classes(
                "text-gray-400 text-sm cursor-help shrink-0"
            ).tooltip(
                "The human-readable rendering of the audit trail. The raw NDJSON file "
                "stays on disk for tooling."
                # Only ECS loses the file with the task: the EC2 host keeps it on the
                # retained state volume, and a local run on its own disk.
                + (
                    "\n\nOn ECS the file lives on ephemeral task storage, so it is lost "
                    "when the task is replaced — turn on 'Mirror to CloudWatch Logs' above "
                    "for a durable copy."
                    if destination == "cloudwatch"
                    else ""
                )
            )
        ui.label(
            "One UTC line per event across the whole session — connections, assessment, "
            "schema apply, Full Load, CDC — independent of which step is open. Downloads "
            "the log as it stands right now."
        ).classes("text-xs text-gray-500 leading-snug")
        # The tab's one action: primary-coloured and unstyled-down (no `dense`/`size=sm`),
        # since nothing here competes with it. Names the artifact rather than a bare verb,
        # matching the Full Load error-log button.
        ui.button("Download activity log", on_click=_download, icon="download").props(
            "no-caps color=primary"
        )



def _build_overlay_ledger(config, s3_cls, sqlite_cls):
    """The overlay ledger for this deployment: S3 with a session-state bucket (durable
    across a task replacement; the same setting and Region as the session store, so it
    resolves to the same managed bucket), else the local SQLite session-state file."""
    if config.session_state_bucket:
        return s3_cls(
            config.session_state_bucket,
            region=config.aws_region,
            aws_profile=config.aws_profile,
        )
    return sqlite_cls(config.session_state_path)

def _is_loopback(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def restrict_allowed_hosts(app: object, config: AppConfig) -> None:
    """Refuse a request for another host name while the tool listens on this machine only.

    A web page can re-point its own DNS name to 127.0.0.1 (DNS rebinding): the browser then
    treats the tool as part of that page, which can read the prefilled Connect form and use
    the tool. Its requests still name that page's host. Only for a loopback address: behind a
    load balancer the health check names the task's IP address, which is not known here.
    """
    if not _is_loopback(config.app_host):
        return
    from starlette.middleware.trustedhost import TrustedHostMiddleware

    # Starlette cuts the Host header at its first colon, so "[::1]:8080" is compared as "[".
    # That is always an address, which no page can re-point.
    own = "[" if ":" in config.app_host else config.app_host
    app.add_middleware(  # type: ignore[attr-defined]
        TrustedHostMiddleware,
        allowed_hosts=["localhost", "127.0.0.1", own, *config.allowed_hosts],
    )


_SESSION_COOKIE = "session"  # Starlette's default, which every version before 0.1.623 used


def session_cookie_name(config: AppConfig, configured_secret: str) -> str:
    """The name of the cookie that holds the browser's session ID.

    A browser sends its cookies to every port of a host name. Apps that are opened on
    ``localhost``, each through its own port forward or the one that runs there, would replace
    each other's cookie, and with it the way back to the saved session. So each has a name of
    its own there, from the secret that signs the cookie. A tool without a configured secret
    forgets its sessions at every start, so it keeps the plain name.
    """
    if not (configured_secret and _is_loopback(config.app_host)):
        return _SESSION_COOKIE
    own = hmac.new(configured_secret.encode(), b"session cookie name", hashlib.sha256)
    return f"{_SESSION_COOKIE}_{own.hexdigest()[:8]}"


class EarlierSessionCookieMiddleware:
    """Keep the session of a browser that has only the cookie of an earlier version.

    Its name is changed as the request comes in. The signature is checked after that, so the
    cookie of another app counts for nothing, as before.
    """

    def __init__(self, app: object, name: str) -> None:
        self.app, self.name = app, name

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] in ("http", "websocket") and self.name != _SESSION_COOKIE:
            headers = [(k, self._renamed(v) if k == b"cookie" else v) for k, v in scope["headers"]]
            scope = {**scope, "headers": headers}
        await self.app(scope, receive, send)  # type: ignore[operator]

    def _renamed(self, header: bytes) -> bytes:
        own, earlier = f"{self.name}=".encode(), f"{_SESSION_COOKIE}=".encode()
        cookies = [cookie.strip() for cookie in header.split(b";")]
        if any(cookie.startswith(own) for cookie in cookies):
            return header
        return b"; ".join(
            own + c.removeprefix(earlier) if c.startswith(earlier) else c for c in cookies
        )


# What a page of the tool may load and submit to: nothing outside the tool, so markup in a
# text that a database, a log or the AI supplied cannot send data out as it renders. NiceGUI
# starts each page with inline scripts and evaluates handlers, so a script-src would have to
# allow what it is there to refuse. connect-src is left out too: 'self' does not cover the
# websocket in every browser, or behind every proxy.
CONTENT_SECURITY_POLICY = (
    "img-src 'self' data: blob:; media-src 'self'; font-src 'self' data:; "
    "style-src 'self' 'unsafe-inline'; form-action 'self'"
)


class ContentSecurityPolicyMiddleware:
    """Send :data:`CONTENT_SECURITY_POLICY` with every HTTP response."""

    def __init__(self, app: object) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        async def send_with_policy(message) -> None:
            if message["type"] == "http.response.start":
                header = (b"content-security-policy", CONTENT_SECURITY_POLICY.encode())
                message = {**message, "headers": [*message.get("headers", ()), header]}
            await send(message)

        await self.app(  # type: ignore[operator]
            scope, receive, send_with_policy if scope["type"] == "http" else send
        )


def main() -> None:
    """Configure and launch the NiceGUI application."""
    import secrets as _secrets

    from nicegui import Client, app, ui

    # AWS Console / Cloudscape uses sentence-case button labels, but Quasar (the
    # NiceGUI button backend) defaults to ALL-CAPS. Set the default once here so
    # every button in the app reads "Run" / "Deploy" rather than a mix of
    # "RUN" and "Run" -- a single source of truth instead of per-button no-caps.
    ui.button.default_props("no-caps")
    from dsql_migrator.ui.design import install_theme

    install_theme(app, ui)

    config = load_config()

    # On Fargate the task has credentials (container provider) but no region, so
    # any region-less boto3 client (e.g. the AI-assist Bedrock client when
    # BEDROCK_REGION is blank) would raise NoRegionError. Seed AWS_DEFAULT_REGION
    # from DSQL_MIGRATOR_AWS_REGION (= ${AWS::Region}) when nothing else set it, so
    # every region-less client has a floor. Clients that parse a region from their
    # endpoint (DSQL/Secrets/CDC) are unaffected.
    from dsql_migrator.core.aws_session import app_stack_name, ensure_default_region

    ensure_default_region(config.aws_region)

    # Configure the tool's logger with timestamps and the configured level so
    # the tool's messages (e.g. per-table Full Load failures) are timestamped
    # and filterable in the terminal. Done explicitly on the package logger so
    # it applies regardless of how the web server configures the root logger.
    # Honors DSQL_MIGRATOR_LOG_LEVEL.
    _level = getattr(logging, str(config.log_level).upper(), logging.INFO)
    _pkg_logger = logging.getLogger("dsql_migrator")
    _pkg_logger.setLevel(_level)
    if not _pkg_logger.handlers:
        _handler = logging.StreamHandler()
        _handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s: %(message)s",
                datefmt="%Y-%m-%dT%H:%M:%S%z",
            )
        )
        _pkg_logger.addHandler(_handler)
        _pkg_logger.propagate = False

    # Structured activity log (UTC, one JSON line per event), downloadable from
    # the UI: connection tests, assessment, per-object schema apply, per-table
    # Full Load outcomes, and CDC control-plane actions are appended here so the
    # operator has an auditable, time-sortable record of the whole migration.
    from dsql_migrator.core.activity_log import (
        ActivityCategory,
        ActivityStatus,
        configure_activity_file_log,
        configure_activity_stdout_log,
        log_activity,
    )

    # The activity log is an audit convenience, NOT a startup prerequisite: if its
    # path is unwritable (e.g. a non-root container whose WORKDIR /app is read-only
    # and ACTIVITY_LOG_PATH was left at the relative default), opening the rotating
    # file raises PermissionError/OSError. That must NOT crash the app on boot --
    # previously it sent the container into a restart loop and ECS rolled the
    # deploy back as NotStabilized. Fall back to stdout-only logging and continue.
    activity_to_stdout = config.activity_log_to_stdout
    try:
        configure_activity_file_log(config.activity_log_path, level=_level)
    except OSError as exc:
        activity_to_stdout = True  # ensure the audit trail still goes somewhere
        _pkg_logger.warning(
            "activity log file %s is not writable (%s); falling back to stdout-only "
            "activity logging. Set DSQL_MIGRATOR_ACTIVITY_LOG_PATH to a writable "
            "path (e.g. /tmp/migration_activity.log) to keep the rotating file.",
            config.activity_log_path, exc,
        )
    # Optional: also stream activity events to stdout, which the container's awslogs
    # driver forwards to CloudWatch Logs on ECS (durable, survives task replacement) and
    # journald keeps on the EC2 host. Off by default; the rotating file remains the
    # local copy.
    if activity_to_stdout:
        configure_activity_stdout_log(level=_level)
    log_activity(
        ActivityCategory.SYSTEM, "app started", status=ActivityStatus.INFO
    )

    # Durable job state (resumability, Property 4): persist Full Load job
    # snapshots to the configured SQLite file and reload any interrupted jobs so
    # an app restart does not lose progress. Interrupted in-flight jobs are
    # reconciled to FAILED on load so the "retry failed tables" path resumes the
    # unfinished work.
    from dsql_migrator.core.job_store import S3JobStore, SqliteJobStore

    # A DURABLE S3 store (when a bucket is configured -- the container deploy points
    # DSQL_MIGRATOR_JOB_STATE_BUCKET at the tool's managed plugin bucket, by its earlier
    # name, which the store reads as "the managed bucket": core.s3_provision.state_bucket
    # resolves it on first use, as CDC does) survives a
    # Fargate task replacement, so an interrupted Full Load AND the per-table
    # migration monitor resume across a redeploy instead of being lost with the
    # task's EPHEMERAL /tmp SQLite file. Local dev (no bucket) keeps the on-disk
    # SQLite store. Both satisfy the JobStore protocol, so JobManager is unchanged.
    if config.job_state_bucket:
        JOB_MANAGER.attach_store(
            S3JobStore(
                config.job_state_bucket,
                region=config.aws_region,
                aws_profile=config.aws_profile,
                # Jobs are saved under the lock of every status read: the PUT runs beside it.
                background=True,
                app_stack=app_stack_name(),
            )
        )
    else:
        JOB_MANAGER.attach_store(SqliteJobStore(config.job_state_path))
    # Bound growth: drop all but the most recent completed jobs (resumable/active
    # jobs are never pruned).
    JOB_MANAGER.prune_terminal(_KEEP_DONE_JOBS)

    # Durable per-session state (resumability, Property 4): persist each
    # session's non-secret workbench state so a reconnecting browser resumes
    # where it left off after a restart.
    global SESSION_STATE_STORE, OVERLAY_LEDGER
    from dsql_migrator.core.overlay_ledger import S3OverlayLedger, SqliteOverlayLedger
    from dsql_migrator.core.session_state_store import (
        S3SessionStateStore,
        SqliteSessionStateStore,
    )

    # A DURABLE S3 store (when a bucket is configured -- the container deploy points
    # DSQL_MIGRATOR_SESSION_STATE_BUCKET at the tool's managed plugin bucket)
    # survives a Fargate task replacement, so a reconnecting browser resumes its
    # workbench across a redeploy instead of re-running Evaluation. Local dev (no
    # bucket) keeps the on-disk SQLite store. Both satisfy the SessionStateStore
    # protocol, so the save/load/delete/prune call sites are unchanged.
    if config.session_state_bucket:
        SESSION_STATE_STORE = S3SessionStateStore(
            config.session_state_bucket,
            region=config.aws_region,
            aws_profile=config.aws_profile,
            # Saves run off the event loop (every navigation and AI turn saved, and
            # waited for the PUT, on it); the last ones are flushed at exit.
            background=True,
        )
    else:
        SESSION_STATE_STORE = SqliteSessionStateStore(config.session_state_path)
    if config.job_state_bucket or config.session_state_bucket:
        import atexit

        # On NiceGUI's shutdown (uvicorn's lifespan, before a signal is re-raised -- so
        # also when the process is not PID 1), and at exit as the backstop. Together within
        # the 30 s that ECS gives a task to stop.
        app.on_shutdown(lambda: _flush_state_stores(10.0))
        atexit.register(_flush_state_stores, 10.0)
    SESSION_STATE_STORE.prune(_KEEP_SESSIONS)
    # The overlay ledger lives beside the session state (its own S3 prefix / SQLite
    # table, outside both stores' prunes). No I/O until a run reads it.
    OVERLAY_LEDGER = _build_overlay_ledger(config, S3OverlayLedger, SqliteOverlayLedger)

    # Dev convenience: prefill the Connect form from the local .env / environment
    # (gitignored). os.environ takes precedence over the .env file. Source fields
    # reuse DB_*; target fields use TARGET_*.
    project_root = Path(__file__).resolve().parents[3]
    merged_env = {**read_env_file(str(project_root / ".env")), **os.environ}
    connect_defaults = load_connect_defaults(merged_env)

    # Secret used to sign the browser session cookie that backs
    # ``app.storage.browser``. A configured value (DSQL_MIGRATOR_STORAGE_SECRET)
    # keeps the SAME browser id across process restarts AND across closing/
    # reopening the browser, so the persisted session snapshot is found and the
    # user resumes where they left off (e.g. a CDC deploy in flight) instead of
    # landing on a fresh session. Without it a per-process random secret is used,
    # which only survives page refreshes within one running process. Read from the
    # merged env (.env + os.environ, os.environ wins) like the other dev settings;
    # it is a secret, so it is intentionally NOT placed on the log-safe AppConfig.
    configured_secret = merged_env.get("DSQL_MIGRATOR_STORAGE_SECRET") or ""
    storage_secret = configured_secret or _secrets.token_urlsafe(32)
    session_cookie = session_cookie_name(config, configured_secret)

    @ui.page("/")
    async def _index(client: Client) -> None:
        # Identify the session by the stable, cookie-backed browser id rather
        # than the per-connection client id, so reloading the page continues the
        # same session (workflow progress, verified connections, results) instead
        # of starting over.
        session_id = app.storage.browser["id"]
        # The cookie is sent only when the session changed, so a repeat visit never renewed
        # it. Before the wait: once the shell is sent, this storage is read-only.
        app.storage.browser["id"] = session_id

        async def _build() -> None:
            saved = await read_saved_session(session_id)
            if not client.is_deleted:  # closed while the read waited
                build_page(config, session_id, connect_defaults, saved)

        await build_when_connected(client, _build)

    if config.update_check:
        start_update_check()

    restrict_allowed_hosts(app, config)
    # Around the whole app, not with add_middleware: the 500 page is sent outside every
    # middleware that is added.
    build_middleware_stack = app.build_middleware_stack
    app.build_middleware_stack = (  # type: ignore[method-assign]
        lambda: ContentSecurityPolicyMiddleware(
            EarlierSessionCookieMiddleware(build_middleware_stack(), session_cookie)
        )
    )
    ui.run(
        host=config.app_host,
        port=config.app_port,
        title="Aurora DSQL Migration Toolkit",
        # The page's lang attribute, for screen readers and the browser's translation offer.
        # NiceGUI leaves it out by default.
        language="en-US",
        reload=False,
        show=False,
        storage_secret=storage_secret,
        # The default is 14 days, shorter than a CDC migration waiting for its cut over.
        session_middleware_kwargs={
            "max_age": _SESSION_COOKIE_MAX_AGE, "session_cookie": session_cookie,
        },
        # Behind an ALB on Fargate the UI WebSocket can briefly drop (load-balancer
        # connection recycling, brief network blips). NiceGUI's default 3s
        # reconnect window is too short to ride those out, so the page would give
        # up and reload -- losing the workbench view mid-deploy even though the
        # job runs server-side. A longer window reconnects to the same task and
        # keeps the long-running CDC/Full-Load session visible.
        reconnect_timeout=60.0,
        # Without a WebSocket the page polls, and at a stop the server would wait up to 46 s
        # for the open poll: past the 30 s that ECS gives, so before the state is flushed.
        timeout_graceful_shutdown=5,
    )


if __name__ in {"__main__", "__mp_main__"}:
    main()
