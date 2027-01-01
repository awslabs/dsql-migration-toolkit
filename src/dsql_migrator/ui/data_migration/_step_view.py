"""What the Data Migration step shows next to its title, in the sidebar and in the step bar.

The step's STATUS gates Validation and Cut over, so it is DONE as soon as the rows are on the
target. What the operator needs to read there is more: a load with unfinished tables, a
replication that was never started, one that stopped. Display only (workflow.StepView); reads
nothing but the session's own state, because the page calls it each time it is drawn.
"""

from __future__ import annotations

from typing import Optional

from dsql_migrator.ui.data_migration._cdc_state import CdcShown, cdc_shown_state
from dsql_migrator.ui.data_migration._full_load_engine import full_load_phase_status
from dsql_migrator.ui.data_migration._models import MigrationType
from dsql_migrator.ui.workflow import (
    StepAction,
    StepStatus,
    StepView,
    WorkflowStep,
    get_status,
)


def data_migration_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The view of the Data Migration step, or ``None`` to show its status."""
    return cdc_step_view(session, migration_state, job_manager) or load_step_view(
        session, migration_state, job_manager
    )


def cdc_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The part that CDC decides; ``None`` when the Full Load is the news."""
    migration_type = migration_state.migration_type
    if migration_type is MigrationType.CDC_ONLY:
        shown = cdc_shown_state(migration_state, job_manager)
        return StepView(shown.label, shown.tone)
    if migration_type is not MigrationType.FULL_LOAD_AND_CDC:
        return None
    full_load_ran = migration_state.job_id is not None
    loaded = (
        full_load_phase_status(
            get_status(session.workflow, WorkflowStep.FULL_LOAD), full_load_ran=full_load_ran
        )
        is StepStatus.DONE
    )
    if full_load_ran and not loaded:
        return None
    shown = cdc_shown_state(migration_state, job_manager)
    if not shown.before_start:
        return StepView(shown.label, shown.tone)
    if not loaded:
        return None
    return StepView(
        f"Full Load done - {shown.label}",
        shown.tone,
        None if shown is CdcShown.STARTS_BY_ITSELF else _continue_to_cdc(migration_state),
    )


def _continue_to_cdc(migration_state) -> StepAction:
    """The "Continue to CDC" below the finished Full Load, as the step's main button."""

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
    return None
