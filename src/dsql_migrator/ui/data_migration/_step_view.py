"""What the Data Migration step shows next to its title, in the sidebar and in the step bar.

The step's STATUS gates Validation and Cut over, so it is DONE as soon as the rows are on the
target. What the operator needs to read there is more: a load with unfinished tables, a
replication that was never started, one that stopped. Display only (workflow.StepView); reads
nothing but the session's own state, because the page calls it each time it is drawn.
"""

from __future__ import annotations

from typing import Optional

from dsql_migrator.ui.workflow import StepView


def data_migration_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The view of the Data Migration step, or ``None`` to show its status."""
    return cdc_step_view(session, migration_state, job_manager) or load_step_view(
        session, migration_state, job_manager
    )


def cdc_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The part that CDC decides; ``None`` when the Full Load is the news."""
    return None


def load_step_view(session, migration_state, job_manager) -> Optional[StepView]:
    """The part that the Full Load decides; ``None`` to show the step's status."""
    return None
