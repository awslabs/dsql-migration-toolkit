# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pure CDC state / phase predicates (extracted from ``_cdc_ui.py``).

Side-effect-free duck-typed predicates over the migration state + job manager that
gate the CDC UI: whether the pipeline is live / streaming-started, whether an infra
deploy or a teardown is in flight, whether the monitoring surfaces should render, and
the shared poll-interval constant; and :func:`cdc_shown_state`, the state of CDC that every
screen shows. Pure (only ``getattr`` + ``_current_job``), so they are unit-tested directly
and importable by ``_cdc_ui``, ``_cdc_monitoring`` and the later steps' screens without a
cycle. One-directional: never imports ``_cdc_ui``.
"""

from __future__ import annotations

from enum import Enum
from typing import NamedTuple, Optional

from dsql_migrator.core.cdc import CDC_DEFAULT_STACK_NAME, cdc_expected_connector_names
from dsql_migrator.ui.data_migration._cdc_auto_start import auto_start_of, held_of
from dsql_migrator.ui.data_migration._cdc_source_check import (
    cdc_stack_unread,
    stack_of_another_cluster,
    stack_writes_elsewhere,
)
from dsql_migrator.ui.data_migration._cdc_status import (
    _CDC_UPDATE_IN_PROGRESS,
    _cdc_status_view,
    _current_job,
    _is_inflight_stack_status,
    cdc_has_committed_offset,
    is_infra_create_stack_status,
    is_stack_teardown_status,
)

# How often the CDC step polls MSK Connect + the DSQL target for live status.
# Slower than the Full Load poll: these are network round-trips to AWS/DSQL, and
# connector state / replication lag change on the order of seconds, not 0.5s.
_CDC_POLL_INTERVAL_SECONDS = 5.0


def _cdc_is_streaming(migration_state) -> bool:
    """True when a CDC controller + connector names are wired (pipeline is live).

    The single gate for arming the ~5 s CDC poll timers: both the live-status
    region and the per-table net-rows table re-render on this cadence only while
    streaming, and stay static (manual refresh only) otherwise. Duck-typed so the
    UI double and a bare state object both work.
    """
    return getattr(migration_state, "cdc_controller", None) is not None and bool(
        getattr(migration_state, "cdc_connector_names", []) or []
    )


def _pipeline_found(migration_state) -> bool:
    """Whether connectors were detected (a live controller with connector names), or the
    cdc-stack phase is ``running``, on a stack that is shown as this session's."""
    if stack_of_another_cluster(migration_state) is not None:
        return False  # it streams for another migration
    return (
        _cdc_is_streaming(migration_state)
        or getattr(migration_state, "cdc_stack_phase", None) == "running"
    )


def cdc_pipeline_live(migration_state) -> bool:
    """True only when CDC connectors actually exist and stream to this session's target.

    The narrow, no-false-positive signal: connectors have been detected (a live
    controller with connector names), or the cdc-stack phase is ``running``. Unlike
    :func:`cdc_streaming_started`, an *in-flight start job* does NOT count here --
    the connectors are still coming up (~10-20 min on MSK Connect) and no row has
    reached the target yet.

    Use this for anything that asserts CDC is DONE / data has flowed (e.g. promoting
    the Data Migration step, which drives the "Success" badge and unlocks
    Validation). That is kept, so a stack that writes to another cluster than this session's
    endpoint does not count, also while the target is not tested. Nor do connectors that were
    found by the stack's name alone, while the stack itself could not be read: they can be
    another migration's. Use :func:`cdc_streaming_started` instead for "the start point is
    committed, stop editing inputs", which must latch the moment Start is pressed.
    """
    read = getattr(migration_state, "cdc_stack_cluster_arns", None) or {}
    if (
        getattr(migration_state, "cdc_probe_error", None)
        and getattr(migration_state, "cdc_stack_name", None) not in read
    ):
        return False
    return _pipeline_found(migration_state) and stack_writes_elsewhere(migration_state) is None


def cdc_evidence_unverified(migration_state) -> bool:
    """True when CDC connectors are RECORDED for this migration but unchecked this session.

    ``cdc_pipeline_live`` is deliberately a no-false-positive signal built from
    ``cdc_controller`` / ``cdc_stack_phase``, and NEITHER survives a session restore --
    only ``cdc_connector_names`` does. Both are written solely by a render of the Data
    Migration CDC sub-step, so after a UI restart an operator who goes straight to Schema
    Conversion gets ``False``: no "CDC is streaming" notice, and a destructive REPLACE
    proceeds behind only the generic confirm. The stream is still running on AWS.

    This is the honest middle state -- "there WAS a pipeline, and nothing has looked since
    this session began" -- kept separate from ``cdc_pipeline_live`` for two reasons. It
    must not promote the Data Migration step or unlock Validation (that is what the
    no-false-positive rule protects), and it must not HARD-block Apply either: a stack
    torn down out of band would leave these names behind forever, which is the stale
    "CDC is streaming" that was observed live on a stack deleted twelve hours earlier.
    So the caller warns and lets the operator decide, rather than trapping them.

    Pure: no AWS I/O (this screen re-renders on every refresh).
    """
    # A wired controller or a probed stack phase both mean THIS session looked, so
    # ``cdc_pipeline_live`` is authoritative either way and this predicate stands down.
    # (Those two cover every case ``cdc_pipeline_live`` is True -- controller+names and
    # phase == "running" -- so checking it again here would be dead code.)
    if getattr(migration_state, "cdc_controller", None) is not None:
        return False
    if getattr(migration_state, "cdc_stack_phase", None) is not None:
        return False
    return bool(getattr(migration_state, "cdc_connector_names", []) or [])


def cdc_infra_deploy_in_flight(migration_state, job_manager) -> bool:
    """True while this session's cdc-stack CREATE job is PENDING/RUNNING.

    Deliberately DISTINCT from :func:`cdc_streaming_started`, which excludes an ``infra``
    job: that predicate answers "are CDC's inputs committed / is anything streaming?"
    (it gates promoting the step to DONE, which an infra create must never do). This one
    answers "is a long, billable provisioning run under way?" -- the question the
    migration-type lock and the oversized-LOB exclusion lock both need, since
    ``ColumnExcludeList`` is baked into the stack at create time and the create's only
    progress/teardown controls live on the CDC sub-step.

    Pure apart from reading the job's status through ``job_manager``; no AWS I/O.
    """
    if getattr(migration_state, "cdc_action_kind", None) != "infra":
        return False
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    return job is not None and job.status in ("PENDING", "RUNNING")


def cdc_delete_in_flight(migration_state, job_manager) -> bool:
    """True while this session's cdc-stack DELETE job is PENDING/RUNNING.

    ``cdc_streaming_started`` excludes only ``kind == "infra"``, so a delete job
    (``kind="delete"``) makes it answer True -- and every gate keyed on it then reports
    "CDC is running" about the operation that is removing CDC. This names the teardown
    so a gate can exclude it without widening ``cdc_streaming_started`` itself, whose
    no-false-positive contract other callers (the Full Load start gate, the step
    promotion) depend on.

    Pure apart from reading the job's status through ``job_manager``; no AWS I/O.
    """
    if getattr(migration_state, "cdc_action_kind", None) != "delete":
        return False
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    return job is not None and job.status in ("PENDING", "RUNNING")


def cdc_streaming_started(migration_state, job_manager) -> bool:
    """True once CDC has been started, so its inputs must no longer change.

    "Started" means the pipeline is there (:func:`_pipeline_found` -- detected
    connectors or cdc-stack phase ``running``), or a **connector-level** CDC
    lifecycle job (start/stop/delete) is in flight. After this point the
    connector has its start position and the table set is fixed by the running source
    connector, so editing the CDC start point or the
    table selection would have no effect on the live pipeline and only mislead the
    operator. Mirrors the "running" detection in :func:`_render_cdc_start_action`.
    Read-only/best-effort.

    This latches earlier than :func:`cdc_pipeline_live` on purpose: an in-flight
    connector start job counts, because the inputs are already committed even though
    the connectors have not reached RUNNING yet. It is therefore the wrong signal
    for "data has arrived" -- use :func:`cdc_pipeline_live` for that (promoting the
    Data Migration step / the "Success" badge).

    An in-flight ``kind="infra"`` job is deliberately EXCLUDED: the infrastructure
    create (``create_stack``: MSK Serverless, networking, plugins, IAM) makes no
    connectors -- the template gates both on ``HasBootstrapServers``, which the
    infra pass leaves blank -- so nothing is streaming and no offset is seeded for
    the ~15-20 min it runs. Treating it as "streaming" made an infra deploy
    masquerade as a live pipeline: it promoted the Data Migration step to DONE
    (unlocking Validation with zero rows loaded, and never downgrading), disabled
    Start Full Load, froze the table picker, and silently turned a "Drop & reload"
    re-run into an append. Excluding it is also what lets the ~15-20 min MSK create
    overlap the Full Load instead of serializing after it.
    """
    if _pipeline_found(migration_state):
        return True
    # Only a connector-level lifecycle job counts (start/stop/delete); an "infra"
    # create touches no connector, so it must not read as streaming.
    if getattr(migration_state, "cdc_action_kind", None) == "infra":
        return False
    deploy_job = _current_job(
        job_manager, getattr(migration_state, "cdc_deploy_job_id", None)
    )
    return deploy_job is not None and deploy_job.status in ("PENDING", "RUNNING")


def cdc_teardown_badge(migration_state, job_manager) -> Optional[tuple[str, str]]:
    """``(text, tone)`` while a teardown is in flight, else ``None``.

    The CDC pipeline card derives its state from the live connector phase, and a
    teardown does not remove the connectors instantly: CloudFormation is still
    deleting them, so discovery keeps reporting both as RUNNING and
    :func:`classify_cdc_card_phase` keeps returning ``"running"``. Because that chain
    tested ``phase == "running"`` FIRST, pressing "Delete CDC infrastructure"
    left a green **"Streaming"** pinned next to a card whose body already said
    "Deleting infrastructure" -- two contradictory verdicts, and the reassuring one
    was the wrong one (nothing will be streaming shortly).

    A teardown is therefore checked BEFORE the phase: the operator's own committed
    action outranks a connector state that is only true for another minute or two.
    Names which teardown it is, since Stop CDC (connectors only, MSK kept) and Delete
    infrastructure (everything) leave very different systems behind.

    Pure apart from reading the job's status through ``job_manager``; no AWS I/O.
    """
    kind = getattr(migration_state, "cdc_action_kind", None)
    if kind not in ("delete", "stop"):
        return None
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    if job is None or job.status not in ("PENDING", "RUNNING"):
        return None
    # A teardown the operator asked for is a normal in-progress operation, not a fault.
    return ("Deleting…", "active") if kind == "delete" else ("Stopping…", "active")


def cdc_monitoring_visible(migration_state, job_manager) -> bool:
    """Whether the CDC monitoring surfaces should render at all.

    One predicate for the three views that only make sense against a live pipeline --
    **Live status** (connector health + stream-lag chart), the **dead-letter queue**
    panel nested inside it, and the **per-table migration status** table. They read the
    same signals, so a divergent gate would leave the screen self-contradictory.

    Two conditions, both required:

    * CDC has STARTED (:func:`cdc_streaming_started`) -- true from the moment Start CDC
      is pressed, so the views are present through the connectors' ~10-20 min ramp,
      which is exactly when the operator wants to watch them come up.
    * No teardown is in flight (:func:`cdc_teardown_badge`). This is the gap: a Delete
      (or Stop) does not remove the connectors instantly, so discovery keeps reporting
      them and ``cdc_streaming_started`` stays true for the whole ~20 min teardown --
      leaving a live stream-lag chart, connector health, and per-table replication
      figures on screen for a pipeline being dismantled. Those numbers are about to
      become meaningless, and the delete progress is what the operator needs instead.

    Pure apart from reading the job's status through ``job_manager``; no AWS I/O.
    """
    if not cdc_streaming_started(migration_state, job_manager):
        return False
    return cdc_teardown_badge(migration_state, job_manager) is None


def classify_cdc_card_phase(
    detected_names,
    stack_name: str,
    probed_phase: Optional[str],
    running_names=None,
    failed_names=None,
) -> Optional[str]:
    """Resolve the CDC lifecycle card's phase from detected connectors + probe.

    Connector detection is authoritative when it finds connectors; otherwise the
    probed CloudFormation phase (``absent`` / ``infra`` / ``unstable``) is used.

    Both expected connectors (source AND sink) present:

    - any of them ``FAILED`` (per ``failed_names`` -- task stopped/errored, needs a
      restart) -> ``"partial"`` (NOT streaming, recovery required) -- this is
      checked first so a dead task is never mistaken for "still provisioning";
    - else all ``RUNNING`` (per ``running_names``) -> ``"running"`` (streaming);
    - else some still coming up (``CREATING``/``UPDATING``) -> ``"provisioning"`` --
      MSK takes ~10-20 min to bring a connector up, so this avoids the misleading
      "Streaming" label while a sink is still being created.

    A non-empty but incomplete set is ``"partial"`` -- the post-failed-Start /
    post-rollback state where (typically) only the source survived: changes are
    captured into Kafka but never written to DSQL, so it is NOT streaming.

    ``running_names`` (optional) is the subset of detected connectors that are
    genuinely RUNNING; ``failed_names`` (optional) is the subset the live status
    view reports FAILED (task dead). When both are omitted the legacy behavior
    holds -- both present is treated as ``"running"``. NiceGUI-agnostic so the
    classification is unit-testable. Pure.
    """
    names = set(detected_names or [])
    if not names:
        return probed_phase
    expected = set(cdc_expected_connector_names(stack_name))
    if not expected.issubset(names):
        return "partial"
    # Both expected connectors exist. A FAILED connector (task stopped/errored)
    # needs a restart, NOT more waiting -- treat it as partial (recovery), never
    # provisioning. Checked before the running/provisioning split below.
    if failed_names and (set(failed_names) & expected):
        return "partial"
    # If we know which are RUNNING, require ALL of them to be RUNNING for
    # "streaming"; otherwise it is still provisioning (coming up).
    if running_names is not None and not expected.issubset(set(running_names)):
        return "provisioning"
    return "running"


def cdc_live_running_names(discovery_running, connector_states) -> list:
    """Narrow the discovery "running" set to connectors LIVE-reported RUNNING.

    ``discovery_running`` is the set of connectors whose MSK ``connectorState`` was
    RUNNING at the last stack/connector discovery -- but a connector can report
    ``connectorState=RUNNING`` while its TASK has stopped/errored (not actually
    streaming). The live status view (``connector_states``, built from CloudWatch
    task health) flips such a connector to a non-RUNNING state. Intersecting the
    two yields the connectors that are genuinely streaming, so the lifecycle card's
    phase matches the Pipeline-health rows (a task-dead source → "Incomplete", not
    a misleading "Streaming").

    A connector without a live state (no poll has asked for it yet) counts as the discovery
    read it: a poll that finds one gone takes it out of that set itself
    (``_apply_cdc_status``). Pure.
    """
    states = connector_states or {}
    return [
        n for n in discovery_running or []
        if str(states.get(n, "RUNNING")).upper() == "RUNNING"
    ]


def cdc_running_connectors(migration_state) -> list:
    """The connectors that stream, by the last read of their tasks. Pure."""
    return cdc_live_running_names(
        getattr(migration_state, "cdc_connector_running_names", None),
        getattr(_cdc_status_view(migration_state, None), "connector_states", None),
    )


def cdc_unread_tasks(migration_state) -> list:
    """The connectors MSK reports as running whose task health was not read. Pure."""
    read = getattr(migration_state, "cdc_tasks_read", None) or ()
    return [n for n in cdc_running_connectors(migration_state) if n not in read]


class CdcCardState(NamedTuple):
    """What the CDC pipeline card shows: its phase, and the connectors that decide it."""

    phase: Optional[str]
    running: list
    failed: list


def cdc_card_state(migration_state) -> CdcCardState:
    """The state of the CDC pipeline card. Pure.

    The monitoring poll compares it with the one the card was drawn with. A connector MSK
    reports as running can have a stopped task: the poll's own read of it wins over the
    connector list, so that the card says the same as the Pipeline health rows.

    While CloudFormation stops, deletes, rolls back or has not finished a start, the connectors
    that are still listed do not say what the pipeline is: the phase is then the stack's.
    """
    running, failed, names = [], [], []
    if getattr(migration_state, "cdc_controller", None) is not None:
        names = getattr(migration_state, "cdc_connector_names", None) or []
        running = cdc_running_connectors(migration_state)
        states = getattr(_cdc_status_view(migration_state, None), "connector_states", None)
        # A stopped connector needs a restart, not more waiting: never "provisioning".
        failed = [n for n, s in (states or {}).items() if str(s).upper() == "FAILED"]
    phase = classify_cdc_card_phase(
        names,
        getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME),
        getattr(migration_state, "cdc_stack_phase", None),
        running_names=running,
        failed_names=failed,
    )
    operation = _stack_operation(migration_state)
    if operation is not None and not (
        operation is CdcShown.STARTING and phase in ("running", "provisioning")
    ):
        phase = "unstable"
    return CdcCardState(phase, running, failed)


class CdcShown(Enum):
    """The state of CDC as the screens name it: ``(label, tone)``.

    One source for the Data Migration header, its status box, the sidebar, and the pages
    that come after it. Display only: the gates of the later steps do not read it.
    """

    NOT_STARTED = ("CDC not started", "neutral")
    # The stack with this session's name is another migration's.
    NAME_IN_USE = ("CDC needs another stack name", "warning")
    STARTS_BY_ITSELF = ("CDC starts by itself", "active")
    DID_NOT_START_BY_ITSELF = ("CDC did not start by itself", "warning")
    STARTING = ("CDC is starting", "active")
    START_FAILED = ("CDC did not start - action needed", "bad")
    STREAMING = ("CDC is streaming", "ok")
    BROKEN = ("CDC stopped - action needed", "bad")
    STOPPING = ("CDC is stopping", "active")
    STOPPED = ("CDC is stopped", "neutral")
    DELETING = ("CDC infrastructure is being deleted", "active")
    DELETED = ("CDC infrastructure deleted", "neutral")
    STACK_BUSY = ("CDC infrastructure is changing", "active")
    STACK_FAILED = ("CDC infrastructure failed - action needed", "bad")
    UNREAD = ("CDC state not read yet", "neutral")

    @property
    def label(self) -> str:
        return self.value[0]

    @property
    def tone(self) -> str:
        return self.value[1]

    @property
    def before_start(self) -> bool:
        """CDC was never started, and nothing else happened to it."""
        return self in (
            CdcShown.NOT_STARTED,
            CdcShown.NAME_IN_USE,
            CdcShown.STARTS_BY_ITSELF,
            CdcShown.DID_NOT_START_BY_ITSELF,
        )


def _stack_operation(migration_state) -> Optional[CdcShown]:
    """What CloudFormation is doing to this session's cdc-stack, by the last read of the stack.

    ``None``: nothing, or its first deploy, which starts no CDC. A job of this process does not
    decide it: the app can have been restarted, or Start over can have launched the operation.
    Which way an update goes is in the stack's new parameters: a Start's carries the MSK
    brokers, a Stop's blanks them on a stack that was started. Pure.
    """
    status = getattr(migration_state, "cdc_stack_phase_status", None)
    if is_stack_teardown_status(status):
        return CdcShown.DELETING
    if not _is_inflight_stack_status(status) or is_infra_create_stack_status(status):
        return None
    if str(status).upper() in _CDC_UPDATE_IN_PROGRESS:
        parameters = getattr(migration_state, "cdc_deployed_parameters", None) or {}
        if parameters.get("MskBootstrapServers"):
            return CdcShown.STARTING
        if cdc_has_committed_offset(parameters):
            return CdcShown.STOPPING
    return CdcShown.STACK_BUSY


def _running_job_kind(migration_state, job_manager) -> Optional[str]:
    """``"start"`` / ``"stop"`` / ``"delete"``: what a running job does to this session's CDC.

    The CDC step's own job, or a teardown that Start over launched before it reset the session:
    that one still works on the stack when the operator has connected to it again. Pure.
    """

    def _runs(job_id) -> bool:
        job = _current_job(job_manager, job_id)
        return getattr(job, "status", None) in ("PENDING", "RUNNING")

    kind = getattr(migration_state, "cdc_action_kind", None)
    if kind in ("start", "stop", "delete") and _runs(
        getattr(migration_state, "cdc_deploy_job_id", None)
    ):
        return kind
    mine = getattr(migration_state, "cdc_stack_name", CDC_DEFAULT_STACK_NAME)
    tracked = (
        getattr(migration_state, "cdc_teardown_job_id", None),
        getattr(migration_state, "cdc_teardown_stack", None),
    )
    for job_id, stack in (tracked, *(getattr(migration_state, "cdc_teardown_queue", None) or [])):
        if stack == mine and _runs(job_id):
            kinds = getattr(migration_state, "cdc_teardown_kinds", None) or {}
            return kinds.get(stack, getattr(migration_state, "cdc_teardown_kind", None))
    return None


def _ended_by_the_operator(migration_state, job_manager) -> Optional[CdcShown]:
    """How the operator ended this migration's own CDC, or ``None``: it was never started, or
    it should still run, also because the Stop or Delete failed. For a finished migration
    whose stack name was used again since: it needs no CDC and no other name. Pure.

    A restored session does not know any more whether its CDC was stopped or deleted, only
    that it ran; it does know a last Start (session_persistence). Stopped is true of both, and
    "deleted" would hide a stack that is still there and bills."""
    kind = getattr(migration_state, "cdc_action_kind", None)
    if kind is None:
        ran = getattr(migration_state, "cdc_ops_window_start", None) is not None
        return CdcShown.STOPPED if ran else None
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    if getattr(job, "status", None) in ("FAILED", "CANCELLED"):
        return None
    return {"stop": CdcShown.STOPPED, "delete": CdcShown.DELETED}.get(kind)


def cdc_shown_state(migration_state, job_manager) -> CdcShown:
    """What to say about CDC now, from what this process has read. Pure: no AWS call.

    A restored session knows that CDC ran, not that it still does: until the connectors and
    their tasks are read again that is :attr:`CdcShown.UNREAD`, never a healthy state.
    """
    by_job = {
        "start": CdcShown.STARTING,
        "stop": CdcShown.STOPPING,
        "delete": CdcShown.DELETING,
    }.get(_running_job_kind(migration_state, job_manager))
    if by_job is not None:
        return by_job
    if stack_of_another_cluster(migration_state) is not None:
        return _ended_by_the_operator(migration_state, job_manager) or CdcShown.NAME_IN_USE
    operation = _stack_operation(migration_state)
    if operation not in (None, CdcShown.STARTING):
        return operation
    if cdc_stack_unread(migration_state):
        return CdcShown.UNREAD

    phase = cdc_card_state(migration_state).phase
    read = getattr(migration_state, "cdc_connectors_read", False)
    names = getattr(migration_state, "cdc_connector_names", None) or []
    if names:
        if not read or getattr(migration_state, "cdc_controller", None) is None:
            return CdcShown.UNREAD
        if phase == "running" and not cdc_unread_tasks(migration_state):
            return CdcShown.STREAMING
        if operation is not None or phase == "provisioning":
            return CdcShown.STARTING
        return CdcShown.UNREAD if phase == "running" else CdcShown.BROKEN
    if operation is not None:
        return operation
    if phase == "running":  # the stack has connectors, and the account shows none
        return CdcShown.BROKEN if read else CdcShown.UNREAD
    if phase == "unstable" and not is_infra_create_stack_status(
        getattr(migration_state, "cdc_stack_phase_status", None)
    ):
        return CdcShown.STACK_FAILED

    # Without infrastructure, there or on its way, the operator still has to deploy it.
    if auto_start_of(migration_state).armed and (
        phase != "absent" or cdc_infra_deploy_in_flight(migration_state, job_manager)
    ):
        return CdcShown.STARTS_BY_ITSELF
    if held_of(migration_state) is not None:
        return CdcShown.DID_NOT_START_BY_ITSELF
    kind = getattr(migration_state, "cdc_action_kind", None)
    started = (
        getattr(migration_state, "cdc_ops_window_start", None) is not None
        or getattr(migration_state, "cdc_has_committed_offset", False)
        or kind == "stop"
    )
    if not started:
        return CdcShown.NOT_STARTED
    if phase is None or not read:
        return CdcShown.UNREAD
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    if kind == "start" and getattr(job, "status", None) in ("FAILED", "CANCELLED"):
        return CdcShown.START_FAILED
    return CdcShown.DELETED if phase == "absent" else CdcShown.STOPPED
