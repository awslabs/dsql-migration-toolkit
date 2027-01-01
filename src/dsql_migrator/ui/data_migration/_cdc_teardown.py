# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start over's CDC teardown and the cross-view teardown banner: the page's teardown hooks.

:func:`build_cdc_teardown_hooks` builds them for one browser session, and ``build_page``
(``ui/app.py``) hands them to ``build_workflow_sidebar``. Start over refreshes the session's
CDC state with a read-only probe, asks them whether any CDC infrastructure exists, which
cdc-stacks there are and which of them write to the connected cluster, and whether a teardown
or a deploy is still running, and submits the stop or delete of exactly the stacks the
operator chose (``on_reset_cdc``). The banner that follows a
teardown on every view, and the notice it leaves once the teardown finishes, read it from them;
their Retry cleanup and dismiss buttons call them.

They were closures inside ``build_page``, which a test could reach only through the whole page
or by parsing app.py. The factory takes what they read there -- the session id, the session
and Data Migration stores and the job manager (app.py's ``SESSION_STORE``,
``DATA_MIGRATION_STORE`` and ``JOB_MANAGER``) -- and binds them to those names, so each hook
body is the code that ran in ``build_page``. A hook still looks its session's state up in the
store when it is called, not when the page is built.

Every import a hook makes is inside it, as in ``build_page``, so a patch on the module a hook
imports a name from reaches the hook. That is not always the module that defines the name:
``build_cdc_stack_deployer`` comes from ``core.cdc_deployer``, which re-exports it from
``core.cdc_stack_deployer``, so a patch on ``core.cdc_stack_deployer`` does not reach the
hook. The hooks read one name this module imports at its top, ``cdc_teardown_estimate``:
patch it here, not on ``core.cdc``.
"""

from __future__ import annotations

from typing import Callable, Mapping, NamedTuple, Optional

from dsql_migrator.core.cdc import cdc_teardown_estimate


class CdcTeardownHooks(NamedTuple):
    """The hooks :func:`build_cdc_teardown_hooks` builds, in the order it defines them.

    Field ``x`` holds the hook ``_x``; ``build_page`` unpacks them under those names.
    """

    cdc_deployed: Callable[[], bool]
    cdc_stacks: Callable[[], list]
    cdc_stack_name: Callable[[], Optional[str]]
    cdc_teardown_in_flight: Callable[[], bool]
    cdc_teardown_banner: Callable[[], Optional[dict]]
    cdc_teardown_done: Callable[[], Optional[dict]]
    cdc_teardown_done_dismiss: Callable[[], None]
    cdc_op_in_flight: Callable[[], Optional[str]]
    cdc_probe: Callable[[], None]
    cdc_teardown_on_reset: Callable[[Mapping[str, str]], None]
    cdc_teardown_retry: Callable[[], None]
    cdc_teardown_dismiss: Callable[[], None]
    cdc_leftover_slot: Callable[[], Optional[dict]]
    cdc_slot_on_reset: Callable[[bool], None]


def build_cdc_teardown_hooks(
    *,
    session_id: str,
    session_store: object,
    data_migration_store: object,
    job_manager: object,
) -> CdcTeardownHooks:
    """Return the CDC teardown hooks for the page of ``session_id``.

    ``session_store``, ``data_migration_store`` and ``job_manager`` are the app's
    ``SESSION_STORE``, ``DATA_MIGRATION_STORE`` and ``JOB_MANAGER``.
    """
    # The names the hook bodies read: app.py's module globals while the hooks were
    # build_page's closures. Bound once, so each body below is a verbatim move.
    SESSION_STORE = session_store
    DATA_MIGRATION_STORE = data_migration_store
    JOB_MANAGER = job_manager
    # What the last ``_cdc_probe`` found out about a PostgreSQL slot with no cdc-stack.
    leftover_slot: dict = {"found": None}

    def _cdc_deployed() -> bool:
        """True when ANY CDC AWS resource exists, so Start over can offer to tear it
        down. Existence -- not health -- is what matters: a connector or stack that
        is FAILED / mid-rollback / half-deployed still bills for MSK / NAT and must
        be offered for teardown just like a running one.

        So this is truthy when either (a) any of MY connectors exist in ANY state
        (``cdc_connector_names`` is populated existence-based by ``_filter_mine``,
        regardless of RUNNING), or (b) the cdc-stack phase is anything other than
        ``absent`` -- i.e. ``running`` / ``infra`` / ``unstable`` (a stuck/rolled-
        back stack is still deployed). Only ``absent`` (no stack at all) is safe.
        This matches the CDC step, which already offers Delete for the ``unstable``
        phase.

        (c) covers the case the first two MISS: a cdc-stack under a name this session
        does not target (``cdc_other_stacks``). Both signals above are scoped to
        ``cdc_stack_name``, so a stack deployed by an earlier session -- or with a
        custom suffix -- left Start over reporting no CDC at all while the Data
        Migration screen simultaneously offered to ATTACH to that very stack. The two
        prompts contradicted each other about the same resource, and the one that
        stayed silent is the one that would have offered to stop the MSK / NAT
        billing. Existence in the account is what matters for a teardown offer, not
        whether this session happens to own the name."""
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        if getattr(migration_state, "cdc_connector_names", None):
            return True
        phase = _own_stack_phase(migration_state)
        if phase is not None and phase != "absent":
            return True
        return bool(getattr(migration_state, "cdc_other_stacks", None))

    def _own_stack_phase(migration_state) -> Optional[str]:
        """The phase of the stack with this session's name. Another migration's stack is
        "absent" for this session, but it exists, and Start over lists every stack."""
        phase = getattr(migration_state, "cdc_stack_phase", None)
        if phase == "absent" and migration_state.cdc_stack_name in getattr(
            migration_state, "cdc_stack_cluster_arns", {}
        ):
            return "another migration's"
        return phase

    def _cdc_teardown_stack_names() -> list:
        """EVERY cdc-stack Start over lists, in teardown order (the pure
        :func:`cdc_teardown_stack_names`)."""
        from dsql_migrator.ui.data_migration._cdc_status import cdc_teardown_stack_names

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        return cdc_teardown_stack_names(
            own_stack_name=getattr(migration_state, "cdc_stack_name", None),
            stack_phase=_own_stack_phase(migration_state),
            connector_names=getattr(migration_state, "cdc_connector_names", None) or [],
            other_stacks=getattr(migration_state, "cdc_other_stacks", None) or [],
        )

    def _cdc_stacks() -> list:
        """Every cdc-stack Start over lists: what each replicates, and whether it writes to
        the Aurora DSQL cluster this session is connected to (:func:`listed_cdc_stacks`).
        Only a tested connection counts. Cached reads; the probe refreshes them."""
        from dsql_migrator.core.dsql_metadata import parse_dsql_cluster_id
        from dsql_migrator.ui.data_migration._cdc_status import listed_cdc_stacks

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        session = SESSION_STORE.get_or_create(session_id)
        target = session.target_config if session.target_verified else None
        return listed_cdc_stacks(
            _cdc_teardown_stack_names(),
            clusters=migration_state.cdc_stack_clusters,
            sources={
                **migration_state.cdc_other_stack_sources,
                migration_state.cdc_stack_name: migration_state.cdc_deployed_source,
            },
            cluster_id=parse_dsql_cluster_id(getattr(target, "cluster_endpoint", "")),
        )

    def _cdc_teardown_stack_name() -> Optional[str]:
        """The FIRST cdc-stack a teardown would act on (or the session's own name).

        Kept for the single-stack callers (the orphan-billing caution's custom-name
        wording). Prefer :func:`_cdc_stacks` anywhere the full set matters.
        """
        names = _cdc_teardown_stack_names()
        if names:
            return names[0]
        return getattr(
            DATA_MIGRATION_STORE.get_or_create(session_id), "cdc_stack_name", None
        )

    def _cdc_stack_name() -> Optional[str]:
        """Back-compat alias for :func:`_cdc_teardown_stack_name` (same resolution)."""
        return _cdc_teardown_stack_name()

    def _cdc_teardown_in_flight() -> bool:
        """True when a CDC stop/delete is CURRENTLY running, so Start over must not
        race it (a second teardown + a session wipe that hides the running delete,
        unre-discoverable for a custom stack name). Thin session-bound wrapper over
        the pure :func:`cdc_teardown_in_flight` predicate: passes the durable teardown
        marker (which survives the reset and closes the post-Start-over race window),
        the local lifecycle job + kind, and the freshly-probed raw stack status. The
        job/stack signals are refreshed by ``_cdc_probe`` just before the dialog opens.
        """
        from dsql_migrator.ui.data_migration._cdc_status import cdc_teardown_in_flight

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        return cdc_teardown_in_flight(
            JOB_MANAGER,
            teardown_job_id=getattr(migration_state, "cdc_teardown_job_id", None),
            deploy_job_id=getattr(migration_state, "cdc_deploy_job_id", None),
            action_kind=getattr(migration_state, "cdc_action_kind", None),
            stack_status=getattr(migration_state, "cdc_stack_phase_status", None),
        )

    def _cdc_teardown_banner() -> Optional[dict]:
        """Info for the persistent 'CDC teardown in progress' banner, or ``None``.

        Reads the durable teardown marker (which survives Start-over's session reset)
        and the JobManager status -- cheap, no AWS call. Returns ``{"kind", "stack"}``
        while the stop/delete job is PENDING/RUNNING so the banner shows on EVERY view
        (including the Connect screen a Start-over → delete lands on); once the job
        while running it returns ``{"state":"running",...}``; when the teardown
        FAILED it returns ``{"state":"failed",...}`` (an actionable banner, marker
        kept so the user can retry/dismiss); when it settled OK (or the job was lost)
        it clears the marker and returns ``None`` so the banner disappears and the
        Start-over guard releases. A stack that is gone while its slot or secret is not
        cleaned up, or that left a resource behind, returns ``{"state":"unfinished",...}``
        instead (:func:`_cdc_cleanup_open`): "deleted" would not be true of those.
        """
        from dsql_migrator.ui.data_migration._cdc_status import (
            cdc_teardown_banner_state,
            settled_teardown_banner_state as _settled_teardown_banner_state,
            stack_status_needs_cleanup as _stack_status_needs_cleanup,
        )
        from dsql_migrator.ui.data_migration._models import cdc_stack_has_lambda

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        job_id = getattr(migration_state, "cdc_teardown_job_id", None)
        if not job_id:
            # No teardown -- but an in-flight INFRASTRUCTURE create also needs the
            # cross-view banner: it runs ~15-20 min and is meant to overlap the Full
            # Load, so once the user leaves the Data Migration screen there would
            # otherwise be no sign it is still going (and they might wait on it).
            # Reuses _cdc_op_in_flight, which already reads the deploy job + kind.
            if _cdc_op_in_flight() == "infra":
                return {
                    "state": "running",
                    "kind": "infra",
                    "stack": getattr(migration_state, "cdc_stack_name", None),
                }
            return _cdc_cleanup_open(migration_state)
        state = cdc_teardown_banner_state(JOB_MANAGER, job_id)
        # Self-heal a stale FAILED banner: a DELETE_FAILED freezes both the job record
        # (state=="failed") and the cached stack status, so an out-of-band cleanup
        # (operator finished the delete via the console/CLI) would leave the banner up
        # forever. When we WOULD show failed, do one best-effort read-only live check;
        # only if CloudFormation DEFINITIVELY reports the stack gone do we neutralize
        # BOTH failed sources -- the job-derived state here and the cached status below
        # -- and fall through to the existing clean-completion path (which records the
        # dismissable "deleted" notice, unless a clean-up record says that the slot or the
        # secret is still there, and clears the marker). A still-present or
        # ambiguous/errored read leaves the failed banner untouched (never hides a
        # real, still-billing failure). This is the only self-poll-less banner, so the
        # extra read fires only while a failure would be shown.
        would_show_failed = state == "failed" or _stack_status_needs_cleanup(
            _tracked_stack_status(migration_state)
        )
        if would_show_failed and _cdc_teardown_stack_confirmed_gone(migration_state):
            _note_stack_gone(migration_state)
            if state == "failed":
                state = None
        # Self-heal a stuck RUNNING banner: if the delete job hangs AFTER the stack is
        # already gone (its post-stack cleanup thread wedged, or a long-lived tab whose
        # self-poll chain broke), the "deleting…" banner would pin over a stack that no
        # longer exists. Keying purely on job status missed this (the failed-path
        # self-heal above did not cover a still-"running" job). Do a THROTTLED best-effort
        # live check (not on every 10s poll): on a definitive does-not-exist, treat the
        # teardown as complete and fall through to the clean-completion path below (record
        # the dismissable "deleted" notice + clear the marker).
        if state == "running":
            import time as _t

            _now = _t.monotonic()
            _last = getattr(migration_state, "_cdc_teardown_gone_check_monotonic", 0.0)
            if (_now - _last) >= 30.0:
                migration_state._cdc_teardown_gone_check_monotonic = _now
                if _cdc_teardown_stack_confirmed_gone(migration_state):
                    _note_stack_gone(migration_state)
                    # Not while the job still has the slot or the secret to clean up. If
                    # it hangs there, the stall watchdog fails it.
                    if not _tracked_cleanup_open(migration_state):
                        state = None
        if state in ("running", "failed"):
            return _teardown_info(migration_state, state)

        # The tracked stack settled -- but with several stacks the others may still be
        # deleting. Re-point the marker at the next unfinished one instead of clearing,
        # which is what made the banner vanish while MSK / NAT kept billing.
        queue = list(getattr(migration_state, "cdc_teardown_queue", None) or [])
        if len(queue) > 1:
            from dsql_migrator.ui.data_migration._cdc_status import (
                next_unfinished_teardown,
            )

            following = next_unfinished_teardown(JOB_MANAGER, queue)
            if following is not None:
                migration_state.advance_cdc_teardown(*following[:2])
                return _teardown_info(migration_state, "running")
            # One that failed meanwhile gets its failed banner before anything is reported
            # as deleted.
            failed = _failed_in_queue(migration_state, queue)
            if failed is not None:
                failed_job, failed_stack, observed = failed
                migration_state.advance_cdc_teardown(failed_job, failed_stack)
                return _teardown_info(migration_state, **observed)
        # The job settled OK (DONE) or is unknown (lost across a restart) -- but the
        # JOB finishing is not the same as the STACK being gone. A delete that ended in
        # DELETE_FAILED, or a job whose record vanished with the process, previously
        # cleared the marker here and the banner went silent: the leftover MSK / NAT
        # kept billing with nothing in the UI saying so. So before clearing, check the
        # last probed stack status (cached -- no AWS call on this render path) and keep
        # an actionable failed banner when the stack is still in a failed/rolled-back
        # state.
        _last_status = _tracked_stack_status(migration_state)
        _settled_state = _settled_teardown_banner_state(_last_status)
        if _settled_state is not None:
            # needs_cleanup is True for the *_IN_PROGRESS statuses too, so a stack still
            # being deleted was reported as "CDC teardown failed — action needed". The
            # helper routes an in-flight status to the RUNNING banner instead; the observed
            # status rides along so the failed copy can name what CloudFormation actually
            # said rather than asserting a DELETE_FAILED it never read.
            return {
                "state": _settled_state,
                "kind": getattr(migration_state, "cdc_teardown_kind", None),
                "stack": getattr(migration_state, "cdc_teardown_stack", None),
                "has_lambda": cdc_stack_has_lambda(
                    migration_state, getattr(migration_state, "cdc_teardown_stack", None)
                ),
                "status": _last_status,
            }
        # Everything finished cleanly. Record it as a DISMISSABLE completion notice before
        # clearing the marker: a 15-45 min teardown is meant to be left unattended, and
        # the only completion signal was a toast that a refresh throws away -- so the
        # operator came back to an empty screen with no way to tell whether it finished or
        # never ran. Names every stack, since a multi-stack teardown showed only one.
        from dsql_migrator.ui.data_migration._cdc_status import finished_teardown_stacks

        _finished = finished_teardown_stacks(
            getattr(migration_state, "cdc_teardown_queue", None) or [],
            getattr(migration_state, "cdc_teardown_stack", None),
        )
        _clean = [s for s in _finished if not _stack_cleanup_open(migration_state, s)]
        if _clean or not _finished:
            _stopped = [
                s for s in _clean if _teardown_kind_of(migration_state, s) != "delete"
            ]
            _deleted = [s for s in _clean if s not in _stopped]
            migration_state.set_cdc_teardown_done(
                kind="delete"
                if _deleted
                else getattr(migration_state, "cdc_teardown_kind", None),
                stacks=_deleted or _stopped,
                stopped=_stopped if _deleted else (),
            )
        migration_state.clear_cdc_teardown()
        return _cdc_cleanup_open(migration_state)

    def _teardown_info(migration_state, state: str, **extra) -> dict:
        """The banner info of the teardown the marker tracks."""
        from dsql_migrator.core.cdc_deployer import another_migrations_stack
        from dsql_migrator.ui.data_migration._cdc_status import (
            _current_job,
            teardown_queue_progress,
        )
        from dsql_migrator.ui.data_migration._models import cdc_stack_has_lambda

        info = {
            "state": state,
            "kind": getattr(migration_state, "cdc_teardown_kind", None),
            "stack": getattr(migration_state, "cdc_teardown_stack", None),
            "has_lambda": cdc_stack_has_lambda(
                migration_state, getattr(migration_state, "cdc_teardown_stack", None)
            ),
            **extra,
        }
        if state == "failed":
            job = _current_job(JOB_MANAGER, migration_state.cdc_teardown_job_id)
            refused = another_migrations_stack(
                JOB_MANAGER.get_error(job.job_id) if job is not None else None
            )
            if refused:
                info["refused"] = refused
            elif _tracked_cleanup_open(migration_state):
                info["cleanup_open"] = True
        # With several stacks, say WHICH one of how many is being torn down -- the
        # banner names a single stack, so without this it looked like the only one.
        progress = teardown_queue_progress(
            getattr(migration_state, "cdc_teardown_queue", None) or [],
            migration_state.cdc_teardown_job_id,
        )
        if progress is not None:
            info["index"], info["total"] = progress
        return info

    def _failed_in_queue(migration_state, queue) -> Optional[tuple]:
        """``(job_id, stack, banner state)`` of the first settled teardown in ``queue`` that
        did not finish, else ``None``. A stack that is gone counts as deleted.

        Reads CloudFormation only for a job that is not DONE. A lost job record counts as
        finished, unless the stack it had to delete is read as still there."""
        from dsql_migrator.ui.data_migration._cdc_status import (
            _current_job,
            settled_teardown_banner_state,
        )

        for job_id, stack in queue:
            job_status = getattr(_current_job(JOB_MANAGER, job_id), "status", None)
            if job_status == "DONE":
                continue
            status = None  # the stack could not be read
            try:
                found = _teardown_deployer(migration_state).describe_stack_or_none(stack)
                if found is None:
                    _note_delete_submitted(migration_state, stack)
                    continue
                status = found.stack_status
            except Exception:  # noqa: BLE001 - not read is not "gone"
                pass
            if job_status is not None:
                return job_id, stack, {"state": "failed"}
            if status and _teardown_kind_of(migration_state, stack) == "delete":
                state = settled_teardown_banner_state(status) or "failed"
                return job_id, stack, {"state": state, "status": status}
        return None

    def _teardown_kind_of(migration_state, stack: Optional[str]) -> Optional[str]:
        """What the tracked teardown does to ``stack``: ``"stop"`` or ``"delete"``."""
        return migration_state.cdc_teardown_kinds.get(
            stack, migration_state.cdc_teardown_kind
        )

    def _tracks_own_stack(migration_state) -> bool:
        """Whether the marker tracks the stack that this session's cached state describes."""
        return migration_state.cdc_teardown_stack == migration_state.cdc_stack_name

    def _tracked_stack_status(migration_state) -> Optional[str]:
        """The last read CloudFormation status of the tracked stack, when it was read: the
        cached one is of this session's own stack and says nothing about another."""
        if not _tracks_own_stack(migration_state):
            return None
        return getattr(migration_state, "cdc_stack_phase_status", None)

    def _note_stack_gone(migration_state) -> None:
        """The tracked stack does not exist any more, whoever deleted it. This session's own
        stack can be another one, which Start over left as it is."""
        if _tracks_own_stack(migration_state):
            migration_state.set_cdc_stack_phase("absent", status=None)
        _note_delete_submitted(migration_state, migration_state.cdc_teardown_stack)

    def _note_delete_submitted(migration_state, stack: Optional[str]) -> None:
        record = migration_state.cdc_cleanup_records.get(stack)
        if record is not None:
            migration_state.note_cdc_cleanup(record, "submitted", True)

    def _stack_cleanup_open(migration_state, stack: Optional[str]) -> bool:
        """Whether a delete of ``stack`` still has something to clean up."""
        from dsql_migrator.ui.data_migration._cdc_cleanup import cleanup_is_open

        return cleanup_is_open(migration_state.cdc_cleanup_records.get(stack))

    def _tracked_cleanup_open(migration_state) -> bool:
        """:func:`_stack_cleanup_open` for the delete the marker tracks (not for a stop)."""
        return getattr(
            migration_state, "cdc_teardown_kind", None
        ) == "delete" and _stack_cleanup_open(
            migration_state, getattr(migration_state, "cdc_teardown_stack", None)
        )

    def _cdc_cleanup_open(migration_state) -> Optional[dict]:
        """The banner for clean-up records no teardown marker tracks, else ``None``.

        ``unfinished`` for the first stack with something left and no job on it, else
        ``running`` while a job works on one. A record with nothing left goes away here,
        and one that Finish cleanup completed is reported as done. No AWS call."""
        from dsql_migrator.core.cdc_deployer import another_migrations_stack
        from dsql_migrator.ui.data_migration._cdc_cleanup import (
            cleanup_can_finish,
            cleanup_is_open,
            cleanup_left,
            cleanup_slot_names,
            cleanup_source,
            slot_is_left,
        )
        from dsql_migrator.ui.data_migration._cdc_status import (
            _current_job,
            cdc_teardown_banner_state,
        )

        running = None
        for stack, record in list(migration_state.cdc_cleanup_records.items()):
            job_id = record.get("job_id")
            finishing = bool(record.get("finishing"))
            if cdc_teardown_banner_state(JOB_MANAGER, job_id) == "running":
                running = running or {
                    "state": "running",
                    "kind": "cleanup" if finishing else "delete",
                    "stack": stack,
                }
                continue
            error = None
            if finishing and getattr(
                _current_job(JOB_MANAGER, job_id), "status", None
            ) == "FAILED":
                error = JOB_MANAGER.get_error(job_id)
            if cleanup_is_open(record):
                return {
                    "state": "unfinished",
                    "stack": stack,
                    "slot_only": bool(record.get("slot_only")),
                    "submitted": record.get("submitted"),
                    "left": cleanup_left(record),
                    "can_finish": cleanup_can_finish(record),
                    "connect_first": slot_is_left(record)
                    and not _session_holds(record),
                    "source_host": getattr(cleanup_source(record), "host", ""),
                    "error": error,
                }
            migration_state.forget_cdc_cleanup(stack)
            if finishing:
                migration_state.set_cdc_teardown_done(
                    kind="taken"
                    if another_migrations_stack(error)
                    else "in_use"
                    if record.get("in_use")
                    else "cleanup",
                    stacks=[
                        f"replication slot {cleanup_slot_names(record)[0]}"
                        if record.get("slot_only")
                        else stack
                    ],
                )
        return running

    def _session_holds(record: dict) -> bool:
        """Whether this session has a password that was entered for the slot's host and port,
        and is connected as when the record was made, or to the database that the stack read.

        No AWS call: the page is drawn with this. The job decides where a password may go."""
        from dsql_migrator.core.secrets import same_server
        from dsql_migrator.ui.data_migration._cdc_cleanup import cleanup_source
        from dsql_migrator.ui.data_migration._cdc_ui import (
            _session_source_credentials,
            _session_source_identity,
        )

        session = SESSION_STORE.get_or_create(session_id)
        identity = _session_source_identity(session)
        if identity is None or _session_source_credentials(session) is None:
            return False
        stack = cleanup_source(record)
        if stack is None or not same_server(identity, (stack.host, stack.port)):
            return False
        if record.get("source") is not None and identity == tuple(record["source"]):
            return True
        return stack.database == (identity[2] or "")

    def _cdc_teardown_done() -> Optional[dict]:
        """A finished-but-undismissed teardown for the completion banner, else ``None``."""
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        done = dict(getattr(migration_state, "cdc_teardown_done", None) or {})
        return done or None

    def _cdc_teardown_done_dismiss() -> None:
        """Close the completion banner (the operator acknowledged the result)."""
        DATA_MIGRATION_STORE.get_or_create(session_id).dismiss_cdc_teardown_done()

    def _cdc_op_in_flight() -> Optional[str]:
        """Kind (``"infra"``/``"start"``) of a NON-teardown CDC lifecycle job still
        running, else ``None``.

        Lets Start over WARN (not hard-block) that a deploy/start will keep running in
        the background after the reset, so an orphaned job is never a silent surprise.
        Teardowns (stop/delete) are the destructive/billing-relevant case and stay
        hard-blocked by :func:`_cdc_teardown_in_flight`; a deploy/start is
        re-discoverable and must not trap a user trying to escape a stuck run.
        """
        from dsql_migrator.ui.data_migration._cdc_status import _current_job

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        job = _current_job(
            JOB_MANAGER, getattr(migration_state, "cdc_deploy_job_id", None)
        )
        kind = getattr(migration_state, "cdc_action_kind", None)
        if (
            job is not None
            and getattr(job, "status", None) in ("PENDING", "RUNNING")
            and kind in ("infra", "start")
        ):
            return kind
        return None

    def _cdc_probe() -> None:
        """Refresh the cached CDC deployment state from a live, read-only AWS probe.

        Called (off the event loop) when the user opens Start over, so the dialog
        reflects the ACTUAL deployed CDC -- and offers the stop/delete tiles --
        regardless of which step the user was on. ``_ensure_cdc_controller`` is
        throttled per session; clear the throttle timestamp first so this explicit
        user action always gets a fresh read. Best-effort and read-only."""
        from dsql_migrator.ui.data_migration._cdc_status import _ensure_cdc_controller

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        session = SESSION_STORE.get_or_create(session_id)
        migration_state._cdc_discovery_monotonic = None  # bypass the render throttle
        # Which stack writes to which cluster decides what Start over may tear down: only
        # what this probe reads counts, never an earlier answer.
        migration_state.set_cdc_stack_clusters({})
        try:
            _ensure_cdc_controller(migration_state, session)
        except Exception:  # noqa: BLE001 - leave cached state; dialog opens regardless
            pass
        leftover_slot["found"] = None
        try:
            leftover_slot["found"] = _find_leftover_slot(migration_state, session)
        except Exception:  # noqa: BLE001 - the dialog opens regardless
            pass

    def _target_region(session) -> Optional[str]:
        """The session's target region, from the endpoint when it is not set."""
        target = getattr(session, "target_config", None)
        region = getattr(target, "region", None) if target else None
        if not region and target is not None:
            endpoint = getattr(target, "cluster_endpoint", "") or ""
            if ".dsql." in endpoint and ".on.aws" in endpoint:
                region = endpoint.split(".dsql.")[1].split(".on.aws")[0]
        return region

    def _find_leftover_slot(migration_state, session) -> Optional[dict]:
        """The slot this session's Full Load created for CDC, when no cdc-stack uses it.

        ``None`` when there is none to speak of: a MySQL source, a Full Load without CDC (no
        AWS or source read for either), a cdc-stack that exists (deleting it drops the slot)
        or a slot that is gone. Else the names, the statements and ``refusal``: why the app
        does not drop it, ``None`` when it can. A check that failed is a refusal, never
        "absent". Read-only."""
        from dsql_migrator.core import cdc_pg_slot
        from dsql_migrator.core.models import SourceType
        from dsql_migrator.ui.data_migration._cdc_cleanup import (
            cleanup_slot_names,
            cleanup_source,
            slot_is_left,
        )
        from dsql_migrator.ui.data_migration._cdc_source_check import (
            is_same_source,
            session_cdc_source,
        )
        from dsql_migrator.ui.data_migration._cdc_status import _current_job
        from dsql_migrator.ui.data_migration._models import session_source_type

        if session_source_type(session) is not SourceType.POSTGRES:
            return None
        job = _current_job(JOB_MANAGER, getattr(migration_state, "job_id", None))
        watermark = getattr(job, "watermark", None)
        slot = getattr(watermark, "slot_name", None)
        if not slot:
            return None
        stack = migration_state.cdc_stack_name
        source = session_cdc_source(session.source_config)
        if any(
            slot_is_left(record)
            and cleanup_slot_names(record)[0] == slot
            and is_same_source(cleanup_source(record), source)
            for record in list(migration_state.cdc_cleanup_records.values())
        ):
            return None  # the teardown banner has it, and Start over keeps that banner
        if (
            migration_state.cdc_deployed_slot_name == slot
            and migration_state.cdc_stack_phase not in (None, "absent")
            and not migration_state.cdc_probe_error
        ):
            # The probe has just read it off this session's cdc-stack, whatever its name:
            # deleting that stack drops the slot.
            return None
        publication = getattr(
            watermark, "publication_name", None
        ) or cdc_pg_slot.pg_publication_name(stack)
        region = _target_region(session)
        found = {
            "stack": stack,
            "region": region,
            "slot": slot,
            "publication": publication,
            "lsn": getattr(watermark, "wal_lsn", None),
            "sql": cdc_pg_slot.manual_drop_sql(slot, publication),
        }
        if cdc_pg_slot.pg_slot_name(stack) != slot:
            # Named for another stack name, which cannot be read back from it.
            return {
                **found,
                "refusal": "the CDC stack name was changed after the Full Load, so it cannot "
                "check whether a cdc-stack uses the slot",
            }
        try:
            from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

            if not region:
                raise RuntimeError("no target region")
            if (
                build_cdc_stack_deployer(
                    region,
                    aws_profile=getattr(session, "aws_profile", None),
                    assume_role_arn=getattr(migration_state, "cdc_deploy_role_arn", None),
                ).describe_stack_or_none(stack)
                is not None
            ):
                return None
        except Exception:  # noqa: BLE001 - not read is not "absent"
            return {
                **found,
                "refusal": f"it could not check whether the cdc-stack '{stack}' exists",
            }
        config = getattr(session, "source_config", None)
        password = getattr(session, "source_password", None)
        if config is None or password is None:
            return {**found, "refusal": "this session does not hold the source password"}
        from dsql_migrator.core.introspector import build_source_engine

        try:
            engine = build_source_engine(config, password, read_timeout_seconds=15)
            try:
                with engine.connect() as connection:
                    exists, refusal = cdc_pg_slot.leftover_slot_refusal(
                        connection, slot_name=slot, created_at_lsn=found["lsn"]
                    )
            finally:
                engine.dispose()
        except Exception:  # noqa: BLE001 - not read is not "gone"
            return {**found, "refusal": "it could not read the slot on the source"}
        if not exists:
            return None
        return {**found, "refusal": f"the slot {refusal}" if refusal else None}

    def _cdc_leftover_slot() -> Optional[dict]:
        """What the last probe found about a slot with no cdc-stack, for Start over."""
        return leftover_slot["found"]

    def _cdc_slot_on_reset(drop: bool) -> None:
        """Start over's answer for that slot, taken BEFORE the reset: drop it in the
        background, or keep it and say so in the activity log.

        The job checks the stack and the slot again before it drops anything."""
        found, leftover_slot["found"] = leftover_slot["found"], None
        if not found:
            return
        from dsql_migrator.core.activity_log import ActivityStatus
        from dsql_migrator.ui.data_migration._cdc_cleanup import new_cleanup_record
        from dsql_migrator.ui.data_migration._cdc_log import _log_cdc_event
        from dsql_migrator.ui.data_migration._cdc_ui import (
            _session_source_credentials,
            _session_source_identity,
            _session_source_require_tls,
        )

        if not drop or found["refusal"]:
            _log_cdc_event(
                "PostgreSQL replication slot left on the source",
                status=ActivityStatus.WARNING,
                detail=(
                    f"slot '{found['slot']}' keeps holding WAL until it is dropped. If no "
                    f"other migration uses it, run on the source: {found['sql']}"
                ),
            )
            return
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        session = SESSION_STORE.get_or_create(session_id)
        source = session.source_config
        earlier = migration_state.cdc_cleanup_records.get(found["stack"]) or {}
        record = new_cleanup_record(
            found["stack"],
            region=found["region"],
            role_arn=getattr(migration_state, "cdc_deploy_role_arn", None),
            profile=getattr(session, "aws_profile", None),
            source=_session_source_identity(session),
            require_tls=_session_source_require_tls(session),
            secret=bool(earlier.get("secret")),
            captured={
                "EngineType": "postgres",
                "SourceDbHostname": source.host,
                "SourceDbPort": str(source.port),
                "PgDatabaseName": source.database,
                "PgSlotName": found["slot"],
                "PgPublicationName": found["publication"],
            },
            submitted_at=earlier.get("submitted_at"),
        )
        record.update(slot_only=True, submitted=True, created_at_lsn=found["lsn"])
        _submit_cleanup(
            migration_state, record, _session_source_credentials(session)
        )

    def _submit_cleanup(migration_state, record: dict, source_credentials) -> None:
        """Finish a clean-up record as a background job (``submit_cdc_teardown``)."""
        from dsql_migrator.ui.data_migration._cdc_ui import submit_cdc_teardown

        record["finishing"] = True
        source = record.get("source")
        submit_cdc_teardown(
            migration_state,
            JOB_MANAGER,
            mode="delete",
            stack_name=record["stack"],
            region=record["region"],
            role_arn=record.get("role_arn"),
            aws_profile=record.get("profile"),
            cleanup_secret=bool(record.get("secret")),
            source_credentials=source_credentials,
            source_identity=tuple(source) if source is not None else None,
            source_require_tls=record.get("require_tls"),
            on_log=lambda _ts, _msg: None,
            own_stack=True,
            resume=record,
            clusters={record["stack"]: record.get("cluster")},
        )

    def _launch_cdc_teardown(
        migration_state,
        *,
        mode,
        stack_name,
        region,
        role_arn,
        aws_profile,
        cleanup_secret,
        source_credentials,
        source_identity,
        source_require_tls: Optional[bool] = None,
        track_in_queue: Optional[list] = None,
        own_stack: bool = False,
        slot_reused: bool = False,
        clusters: Optional[Mapping[str, str]] = None,
    ) -> Optional[str]:
        """Submit a CDC teardown (stop/delete) for Start over or the banner's one-click
        "Retry cleanup", through the CDC step's own ``submit_cdc_teardown`` -- the one
        submission Stop / Delete use too, so the lifecycle outcome line, the residue
        report, the source-write audit and the session's ``source_credentials`` (for
        the session's own stack only) reach these two paths as well. It records the
        durable marker + the retry context ({region, role_arn, profile, cleanup_secret,
        source, clusters}: ``source`` is the non-secret ``source_identity``; never the
        credentials). The deploy-log lines are dropped: that log belongs to the CDC
        card's own lifecycle job, which these paths do not set. Returns the submitted
        job id, or ``None`` when the ownership guard declined to overwrite a different,
        still-running teardown.
        """
        from dsql_migrator.ui.data_migration._cdc_ui import submit_cdc_teardown

        job_id, claimed = submit_cdc_teardown(
            migration_state,
            JOB_MANAGER,
            mode=mode,
            stack_name=stack_name,
            region=region,
            role_arn=role_arn,
            aws_profile=aws_profile,
            cleanup_secret=cleanup_secret,
            source_credentials=source_credentials,
            source_identity=source_identity,
            source_require_tls=source_require_tls,
            on_log=lambda _ts, _msg: None,
            track_in_queue=track_in_queue,
            own_stack=own_stack,
            slot_reused=slot_reused,
            clusters=clusters,
        )
        return job_id if claimed else None

    def _cdc_teardown_on_reset(
        choices: Mapping[str, str], clusters: Optional[Mapping[str, str]] = None
    ) -> None:
        """Submit the CDC teardowns chosen in Start over (called BEFORE the reset).

        ``choices``: by stack name, ``"stop"`` (delete only the 2 MSK connectors, keep
        MSK/VPC/IAM for a fast restart) or ``"delete"`` (tear down the whole cdc-stack).
        Exactly those stacks are touched: another one that exists may be another
        migration's. ``clusters``: by stack name, the cluster that the dialog showed.
        All config is captured now (into the durable marker's retry ctx and the job
        closure; the session's source credentials into the job closure only), so the
        imminent session reset cannot race it; the teardown runs in the background and
        stays visible/retryable via the persistent banner.
        """
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        session = SESSION_STORE.get_or_create(session_id)
        region = _target_region(session)
        if not choices:
            return
        if not region:
            # The dialog says so: returning would let the operator believe it runs.
            raise RuntimeError("the target's Region is not known")
        ours = {stack.name for stack in _cdc_stacks() if stack.ours}
        aws_profile = getattr(session, "aws_profile", None)
        role_arn = getattr(migration_state, "cdc_deploy_role_arn", None)
        # The session's source username/password, read ONCE and NOW: the Start-over reset
        # runs right after this returns and wipes them, so a read when the job runs gets
        # None -- and on Fargate the app's identity cannot read the CDC secret instead, so
        # a PostgreSQL teardown could not drop the replication slot (it keeps pinning
        # source WAL). Held only by the job closures until they finish (Property 7), and
        # handed only to this session's own stack: one that writes to another cluster gets
        # None here, also under this session's stack name, and submit_cdc_teardown gives a
        # stack with another name None, so it reads its own secret (it may capture a
        # different source).
        # The source they were entered for is read with them (the reset wipes it too) and
        # recorded, non-secret, in the marker: a Retry cleanup after the operator has
        # connected another source must not hand that source's password to this stack.
        from dsql_migrator.ui.data_migration._cdc_ui import (
            _session_source_credentials,
            _session_source_identity,
            _session_source_require_tls,
        )

        source_credentials = _session_source_credentials(session)
        source_identity = _session_source_identity(session)
        source_require_tls = _session_source_require_tls(session)
        # The durable marker tracks ONE teardown, so the banner follows the first stack
        # and the rest are launched behind it. Only the first claims the marker (the
        # ownership guard declines the others while it is still running); each still runs
        # to completion as its own background job. The per-stack plan (including which source
        # secrets to clean up) comes from the pure cdc_teardown_plan.
        from dsql_migrator.ui.data_migration._cdc_status import cdc_teardown_plan

        job_id = None
        launched_queue: list[tuple[str, str]] = []
        for stack_name, stack_cleanup_secret in cdc_teardown_plan(
            list(choices),
            cleanup_secret=True,
            without_secret=(
                migration_state.cdc_stack_name
                if getattr(session, "source_secret_id", None)
                and migration_state.cdc_stack_name in ours
                else None
            ),
        ):
            mode = choices[stack_name]
            own = stack_name in ours
            launched = _launch_cdc_teardown(
                migration_state,
                mode=mode,
                stack_name=stack_name,
                region=region,
                role_arn=role_arn,
                aws_profile=aws_profile,
                cleanup_secret=stack_cleanup_secret and mode == "delete",
                source_credentials=source_credentials if own else None,
                source_identity=source_identity if own else None,
                source_require_tls=source_require_tls if own else None,
                # Only the first claims the single durable marker; the queue below is
                # what keeps the rest visible.
                track_in_queue=launched_queue,
                clusters=clusters,
            )
            if job_id is None:
                job_id = launched
        # Record EVERY launched teardown so the banner can advance to the next unfinished
        # stack when the tracked one settles. Without this the banner followed only the
        # first stack and went silent while the others were still deleting -- MSK / NAT
        # billing on, nothing on screen.
        if launched_queue:
            migration_state.set_cdc_teardown_queue(launched_queue, kinds=choices)
        # The teardown runs in the background after the session resets; surface a
        # completion toast (the persistent banner also tracks it). If the marker was
        # not claimed (another teardown already running), poll whatever is tracked.
        from nicegui import ui

        # The stack whose job the toast below follows.
        polled = next(iter(choices))
        if job_id is None:
            job_id = getattr(migration_state, "cdc_teardown_job_id", None)
            polled = migration_state.cdc_teardown_stack
        started = []
        if "stop" in choices.values():
            started.append("Removing the CDC connectors in the background…")
        deleted = [name for name, kind in choices.items() if kind == "delete"]
        if deleted:
            from dsql_migrator.ui.data_migration._models import cdc_stack_has_lambda

            has_lambda = any(
                cdc_stack_has_lambda(migration_state, name) for name in deleted
            )
            started.append(
                "Deleting CDC infrastructure in the background "
                f"({cdc_teardown_estimate(has_seeder_lambda=has_lambda)})…"
            )
        done = (
            "CDC infrastructure deleted — MSK/NAT billing stopped."
            if _teardown_kind_of(migration_state, polled) == "delete"
            else "CDC connectors removed — you can start a new migration."
        )
        ui.notify(" ".join(started), type="info", position="top", timeout=6000)  # type: ignore[attr-defined]

        timer_ref: dict = {"t": None}

        def _poll() -> None:
            try:
                status = JOB_MANAGER.get_status(job_id).status
            except Exception:  # noqa: BLE001 - treat an unreadable job as failed
                status = "FAILED"
            if status not in ("DONE", "FAILED", "CANCELLED"):
                return
            if timer_ref["t"] is not None:
                timer_ref["t"].active = False
            if status == "DONE" and polled in deleted and _stack_cleanup_open(
                migration_state, polled
            ):
                ui.notify(  # type: ignore[attr-defined]
                    "The cdc-stack is deleted, but something is left to clean up — see "
                    "the banner.",
                    type="warning",
                    position="top",
                    timeout=8000,
                )
            elif status == "DONE":
                ui.notify(done, type="positive", position="top", timeout=8000)  # type: ignore[attr-defined]
            else:
                ui.notify(  # type: ignore[attr-defined]
                    "CDC teardown did not finish — see the banner at the top of the page.",
                    type="warning",
                    position="top",
                    timeout=8000,
                )

        timer_ref["t"] = ui.timer(10.0, _poll)  # type: ignore[attr-defined]

    def _cdc_teardown_retry() -> None:
        """Re-launch the tracked teardown from the durable marker's retry context.

        Backs the failed-teardown banner's one-click "Retry cleanup": rebuilds the
        deployer from the saved region/role/profile (the session may have been wiped
        by Start over) and re-submits the teardown, which deletes the stack again and
        retains only what fails to delete a second time. Sets the marker back to
        running so the banner returns to the in-progress state. With no marker it backs
        the "unfinished" banner's Finish cleanup.
        """
        from nicegui import ui

        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        if getattr(migration_state, "cdc_teardown_job_id", None) is None:
            record = _unfinished_cleanup(migration_state)
            if record is not None:
                from dsql_migrator.ui.data_migration._cdc_ui import (
                    _session_source_credentials,
                    _session_source_identity,
                )

                session = SESSION_STORE.get_or_create(session_id)
                credentials = None
                if _session_holds(record):
                    credentials = _session_source_credentials(session)
                    record["source"] = _session_source_identity(session)
                _submit_cleanup(migration_state, record, credentials)
                ui.notify("Finishing the CDC cleanup…", type="info", position="top")  # type: ignore[attr-defined]
                return
        stack_name = getattr(migration_state, "cdc_teardown_stack", None)
        kind = getattr(migration_state, "cdc_teardown_kind", None) or "delete"
        ctx = dict(getattr(migration_state, "cdc_teardown_ctx", {}) or {})
        region = ctx.get("region")
        if not stack_name or not region:
            ui.notify(  # type: ignore[attr-defined]
                "Can't retry automatically here — open the Data Migration → CDC step "
                "and use Delete CDC infrastructure.",
                type="warning",
                position="top",
            )
            return
        record = migration_state.cdc_cleanup_records.get(stack_name) or {}
        # Clear first so the ownership guard sees a fresh claim (the old FAILED job is
        # a different, settled one, so it would allow the write anyway).
        failed_job = migration_state.cdc_teardown_job_id
        queue = list(migration_state.cdc_teardown_queue)
        kinds = dict(migration_state.cdc_teardown_kinds)
        migration_state.clear_cdc_teardown()
        from dsql_migrator.ui.data_migration._cdc_ui import (
            _session_source_credentials,
            _session_source_identity,
            _session_source_require_tls,
        )

        # The live session's credentials, but ONLY while it still targets the source the
        # teardown was submitted for (the marker's non-secret ctx["source"]): a failed
        # CDC-step Delete keeps its session, so the retry can drop the slot without the
        # secret, and so can a retry after Start over once the operator has reconnected
        # to that same source -- for a renamed stack too. Anything else gets None and the
        # delete reads the secrets, as before: a session wiped by Start over, one
        # connected to ANOTHER source since, or a marker with no recorded source (a
        # discovered stack's, or one the banner moved on to). The stack-name check in
        # submit_cdc_teardown does not cover the other-source case -- Start over resets
        # cdc_stack_name to the default name, and a reconnect without Start over keeps
        # the name -- and the slot drop tries the credentials it is handed first, against
        # the stack's own source host, with no fallback to the secret: the other
        # source's password would reach this one and the slot stay.
        session = SESSION_STORE.get_or_create(session_id)
        recorded_source = ctx.get("source")
        same_source = (
            recorded_source is not None
            and _session_source_identity(session) == recorded_source
        )
        retried = _launch_cdc_teardown(
            migration_state,
            mode=kind,
            stack_name=stack_name,
            region=region,
            role_arn=ctx.get("role_arn"),
            aws_profile=ctx.get("profile"),
            # The record's, not the marker's: the marker may have moved on from another stack.
            cleanup_secret=bool(record.get("secret", ctx.get("cleanup_secret"))),
            source_credentials=(
                _session_source_credentials(session) if same_source else None
            ),
            # Carried forward, so a retry made while the session was empty does not stop
            # the next one (after a reconnect to the same source) from using its password.
            source_identity=recorded_source,
            # The live setting for that same source, else the one recorded when it was on.
            source_require_tls=(
                _session_source_require_tls(session)
                if same_source
                else (ctx.get("require_tls") if recorded_source is not None else None)
            ),
            # A recorded source is recorded only for the session's own stack (and dropped
            # when the marker moves to another), so it proves this is that stack: skip the
            # stack-name check, which Start over's reset to the default name would fail
            # for a stack the operator had renamed.
            own_stack=recorded_source is not None,
            slot_reused=bool(record.get("slot_reused")),
            clusters=ctx.get("clusters"),
        )
        # The other stacks of this Start over stay tracked behind the retried one.
        migration_state.requeue_cdc_teardown(
            [(retried if job == failed_job else job, stack) for job, stack in queue],
            kinds=kinds,
        )
        ui.notify("Retrying CDC cleanup…", type="info", position="top")  # type: ignore[attr-defined]

    def _unfinished_cleanup(migration_state) -> Optional[dict]:
        """The record the "unfinished" banner is about, or ``None``."""
        info = _cdc_cleanup_open(migration_state) or {}
        if info.get("state") != "unfinished":
            return None
        return migration_state.cdc_cleanup_records.get(info["stack"])

    def _cdc_teardown_dismiss() -> None:
        """Dismiss a FAILED or unfinished teardown banner (stop tracking only). The AWS
        resources and the source are NOT touched -- the user chooses to finish cleanup
        themselves. What is left then goes to the activity log: nothing on screen names
        it any more."""
        migration_state = DATA_MIGRATION_STORE.get_or_create(session_id)
        if getattr(migration_state, "cdc_teardown_job_id", None) is not None:
            record = (
                migration_state.cdc_cleanup_records.get(migration_state.cdc_teardown_stack)
                if migration_state.cdc_teardown_kind == "delete"
                else None
            )
        else:
            record = _unfinished_cleanup(migration_state)
        rest = [
            entry
            for entry in migration_state.cdc_teardown_queue
            if entry[0] != migration_state.cdc_teardown_job_id
        ]
        if rest:  # the other stacks of this Start over: the banner goes on with them
            from dsql_migrator.ui.data_migration._cdc_status import (
                next_unfinished_teardown,
            )

            following = next_unfinished_teardown(JOB_MANAGER, rest) or rest[0]
            migration_state.advance_cdc_teardown(*following[:2])
            migration_state.requeue_cdc_teardown(
                rest, kinds=migration_state.cdc_teardown_kinds
            )
        else:
            migration_state.clear_cdc_teardown()
        if record is None:
            return
        from dsql_migrator.core.activity_log import ActivityStatus
        from dsql_migrator.ui.data_migration._cdc_cleanup import cleanup_left
        from dsql_migrator.ui.data_migration._cdc_log import _log_cdc_event

        left = cleanup_left(record)
        if record.get("submitted") is False:
            left.insert(0, "its delete did not start, so nothing was deleted.")
        elif record.get("submitted") is None and left:
            left.insert(0, "how its delete ended is not known; if the stack is gone:")
        if left:
            _log_cdc_event(
                "CDC cleanup dismissed",
                status=ActivityStatus.WARNING,
                detail=f"stack {record['stack']}: {' '.join(left)}",
            )
        migration_state.forget_cdc_cleanup(record["stack"])

    def _cdc_teardown_stack_confirmed_gone(migration_state) -> bool:
        """Best-effort live check: is the tracked teardown stack DEFINITIVELY gone?

        Self-heals the stale "CDC teardown failed" banner. A DELETE_FAILED freezes the
        job record + cached status at failed, so if the operator finishes cleanup out
        of band (e.g. terminates the ENI-pinning bastion, re-runs delete-stack) the
        banner would otherwise linger forever. Rebuilds a deployer from the durable
        marker's retry ctx (region/role/profile -- the session may have been wiped by
        Start over, exactly as ``_cdc_teardown_retry`` does) and delegates to
        ``teardown_stack_confirmed_gone``, which returns True ONLY on a definitive
        does-not-exist. No ctx/region, or ANY error -> False (keep the banner).
        """
        try:
            from dsql_migrator.ui.data_migration._cdc_status import (
                teardown_stack_confirmed_gone,
            )

            return teardown_stack_confirmed_gone(
                _teardown_deployer(migration_state),
                getattr(migration_state, "cdc_teardown_stack", None),
            )
        except Exception:  # noqa: BLE001 - never let the self-heal break the render
            return False

    def _teardown_deployer(migration_state):
        """A deployer from the durable marker's ctx, ``None`` without a region in it."""
        ctx = dict(getattr(migration_state, "cdc_teardown_ctx", {}) or {})
        if not ctx.get("region"):
            return None
        from dsql_migrator.core.cdc_deployer import build_cdc_stack_deployer

        return build_cdc_stack_deployer(
            ctx["region"],
            aws_profile=ctx.get("profile"),
            assume_role_arn=ctx.get("role_arn"),
        )

    return CdcTeardownHooks(
        cdc_deployed=_cdc_deployed,
        cdc_stacks=_cdc_stacks,
        cdc_stack_name=_cdc_stack_name,
        cdc_teardown_in_flight=_cdc_teardown_in_flight,
        cdc_teardown_banner=_cdc_teardown_banner,
        cdc_teardown_done=_cdc_teardown_done,
        cdc_teardown_done_dismiss=_cdc_teardown_done_dismiss,
        cdc_op_in_flight=_cdc_op_in_flight,
        cdc_probe=_cdc_probe,
        cdc_teardown_on_reset=_cdc_teardown_on_reset,
        cdc_teardown_retry=_cdc_teardown_retry,
        cdc_teardown_dismiss=_cdc_teardown_dismiss,
        cdc_leftover_slot=_cdc_leftover_slot,
        cdc_slot_on_reset=_cdc_slot_on_reset,
    )
