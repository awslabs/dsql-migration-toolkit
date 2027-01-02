"""What the Data Migration step shows next to its title, in the sidebar and in the step bar.

The step's STATUS gates Validation and Cut over, so it is DONE as soon as the rows are on the
target. What the operator needs to read there is more: a load with unfinished tables, a
replication that was never started, one that stopped. Display only (workflow.StepView); reads
nothing but the session's own state, because the page calls it each time it is drawn.
"""

from __future__ import annotations

import time
from dataclasses import replace
from typing import Optional

from dsql_migrator.core.models import StepStatus
from dsql_migrator.ui.data_migration._cdc_state import CdcShown, cdc_shown_state
from dsql_migrator.ui.data_migration._cdc_status import _current_job
from dsql_migrator.ui.data_migration._full_load_engine import full_load_phase_status
from dsql_migrator.ui.data_migration._full_load_ui import (
    CHECKING_TARGET,
    _incomplete_is_quarantine_only,
    _quarantined_row_count,
    _view_tables,
)
from dsql_migrator.ui.data_migration._models import (
    MigrationType,
    index_pending_tables,
    scoped_full_load_view,
    unsettled_table_names,
)
from dsql_migrator.ui.workflow import (
    FINISHED_UNSEEN,
    StepAction,
    StepView,
    WorkflowStep,
    get_status,
    status_view,
)

# A dialog asked for by the header opens within seconds. When its browser closed first, nothing
# says so; after this time the header shows its button again.
_DIALOG_OPENING_SECONDS = 60.0


def data_migration_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The view of the Data Migration step, or ``None`` to show its status."""
    view = cdc_step_view(session, migration_state, job_manager) or load_step_view(
        session, migration_state, job_manager
    )
    status = get_status(session.workflow, WorkflowStep.FULL_LOAD)
    if migration_state.migration_type is not MigrationType.CDC_ONLY:
        # The step is also DONE when only CDC ran before the type was changed.
        phase = full_load_phase_status(status, full_load_ran=migration_state.job_id is not None)
        return view or (None if phase is status else status_view(phase))
    # CDC only has no Full Load, and a run from the header would be one.
    return replace(view or status_view(status), can_run=False)


def cdc_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The part that CDC decides; ``None`` when the Full Load is the news."""
    cdc_only = migration_state.migration_type is MigrationType.CDC_ONLY
    if not cdc_only and migration_state.migration_type is not MigrationType.FULL_LOAD_AND_CDC:
        return None
    full_load_ran = migration_state.job_id is not None
    status = get_status(session.workflow, WorkflowStep.FULL_LOAD)
    loaded = full_load_phase_status(status, full_load_ran=full_load_ran) is StepStatus.DONE
    shown = cdc_shown_state(migration_state, job_manager)
    action = (
        None
        if not shown.before_start
        or shown is CdcShown.STARTS_BY_ITSELF
        or (cdc_only and not migration_state.prereqs_passed)
        else _continue_to_cdc(migration_state)
    )
    if full_load_ran and not loaded:
        if not cdc_only or status is not StepStatus.FAILED:
            return None
        # A load from before the type was changed. CDC can run without it, so say both; its
        # Start dialog names the tables that are not loaded.
        load = load_step_view(session, migration_state, job_manager) or StepView(
            "Full Load failed", "bad"
        )
        return StepView(
            f"{load.label} - {shown.label}",
            "bad" if shown.tone == "bad" else load.tone,
            action,
        )
    if not shown.before_start:
        return StepView(shown.label, shown.tone)
    if not loaded and not cdc_only:
        return None
    if not loaded:
        return StepView(shown.label, shown.tone, action)
    # What the load left open stands where "Full Load done" would until CDC starts: dropped
    # rows are still missing on the target.
    load = load_step_view(session, migration_state, job_manager)
    if load is None or load.tone not in ("warning", "bad"):
        return StepView(f"Full Load done - {shown.label}", shown.tone, action)
    return StepView(f"{load.label} - {shown.label}", load.tone, load.action or action)


def _continue_to_cdc(migration_state) -> StepAction:
    """The page's own "Continue to CDC" -- below the finished Full Load, in CDC only below the
    prerequisites -- as the step's main button."""

    def _open() -> None:
        migration_state.close_prereq_review()
        migration_state.set_active_substep("cdc")

    return StepAction(
        "Continue to CDC",
        _open,
        disabled_reason=(
            "The CDC step is open below."
            if migration_state.active_substep == "cdc"
            else None
        ),
    )


def load_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The part that the Full Load decides; ``None`` to show the step's status."""
    status = get_status(session.workflow, WorkflowStep.FULL_LOAD)
    view = _finished_load_view(status, migration_state, job_manager)
    since = migration_state.load_dialog_opening_since
    if since is not None and time.monotonic() - since < _DIALOG_OPENING_SECONDS:
        # The button the operator clicked, until its dialog is open.
        view = replace(
            view or status_view(status),
            action=StepAction(
                CHECKING_TARGET, lambda: None, "The dialog opens as soon as the check is done."
            ),
        )
    return view


def _finished_load_view(
    status: StepStatus, migration_state, job_manager
) -> Optional[StepView]:
    """What a finished Full Load left open; ``None`` when its status says it all."""
    if migration_state.job_id is None:
        return None
    job = _current_job(job_manager, migration_state.job_id)
    if job is None:
        # The job record did not survive a restart: which tables it loaded, and how many rows
        # it dropped, is not known here.
        if status is StepStatus.DONE:
            return StepView("Load result not available", "neutral")
        return None
    if job.status in ("PENDING", "RUNNING"):
        return None
    shown = scoped_full_load_view(
        migration_state, job_manager, migration_state.drawn_selection(), job=job
    )
    missing, no_indexes = unsettled_table_names(shown), index_pending_tables(shown)
    stopped = job.status == "CANCELLED"
    if missing or no_indexes:
        label = (
            f"{_count(len(missing), 'table')} not loaded"
            if missing
            else f"{_count(len(no_indexes), 'table')} without secondary indexes"
        )
        return StepView(
            f"Stopped - {label}" if stopped else label,
            # A stop was the operator's own choice, and missing indexes hold no data back.
            "bad" if missing and not stopped else "warning",
            _retry_action(migration_state),
        )
    dropped = _quarantined_row_count(shown, migration_state.error_log, _view_tables(job, shown))
    if dropped:
        return StepView(
            f"{'Stopped' if stopped else 'Loaded'} - {_count(dropped, 'row')} dropped", "warning"
        )
    if stopped and status is not StepStatus.DONE:
        return StepView("Stopped", "warning")
    return FINISHED_UNSEEN if status is StepStatus.IN_PROGRESS else None


def rows_dropped_by_a_complete_load(migration_state, job_manager) -> int:
    """The rows a finished Full Load dropped when it left nothing else open, otherwise 0."""
    job = _current_job(job_manager, migration_state.job_id)
    if job is None or job.status != "FAILED":
        return 0
    shown = scoped_full_load_view(
        migration_state, job_manager, migration_state.drawn_selection(), job=job
    )
    log, tables = migration_state.error_log, _view_tables(job, shown)
    if not _incomplete_is_quarantine_only(shown, log, tables):
        return 0
    return _quarantined_row_count(shown, log, tables)


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def _retry_action(migration_state) -> Optional[StepAction]:
    """Retry unfinished tables as the Full Load section offers it, or ``None`` when the page
    does not show that section."""
    offer = migration_state.retry_offer
    if offer is None or offer.job_id != migration_state.job_id:
        return None

    def ask() -> None:
        migration_state.set_active_substep("full_load")
        migration_state.pending_retry_confirm = True

    return StepAction(f"Retry unfinished tables ({offer.tables})", ask, offer.refusal)
