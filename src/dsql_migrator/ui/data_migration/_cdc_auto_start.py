# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start CDC by itself once the Full Load and the CDC infrastructure are both ready.

The operator asks for it when they start the load, or when they deploy the infrastructure.
Both are background jobs: whichever ends last starts CDC, with or without an open browser.
Update CDC plugins uses it too: it stops CDC, and the end of that job starts CDC again.
The start is the one that Start CDC and Retry CDC make (``_start_cdc_deploy``), after the
checks that the Start CDC dialog makes. Where the dialog would stop the operator or warn
them, CDC does not start, and the page and the activity log say why.

The choice is in memory only, like the source password that the start needs: after an app
restart the operator starts CDC themselves.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from functools import partial
from typing import Any, Optional

from dsql_migrator.core.activity_log import ActivityStatus
from dsql_migrator.ui.design import notice_container, render_notice

_LOGGER = logging.getLogger(__name__)

#: The waits before CDC that was stopped to be started again is read again after a failed read.
_READ_AGAIN_SECONDS = (5.0, 15.0, 30.0)
#: How often a page looks again while the automatic start is on.
_POLL_SECONDS = 2.0

CHOICE_LABEL = "Start CDC when the load is done"
DEPLOY_CHOICE_LABEL = "Start CDC when the infrastructure is ready"
LOAD_AND_DEPLOY_CHOICE_LABEL = "Start CDC when the infrastructure and the load are ready"
HELD_HEADER = "CDC did not start by itself"

#: Why CDC did not start: a header and a body, as a notice shows them.
Hold = tuple[str, str]

_NOT_READY_HEADER = "The CDC infrastructure is not ready"
_NOT_DEPLOYED: Hold = (
    "The CDC infrastructure was not deployed",
    "The activity log has the reason. Deploy it on the CDC step.",
)


class CdcAutoStart:
    """Whether CDC starts by itself in this migration, or what stopped it (never both)."""

    def __init__(self) -> None:
        self.armed = False
        #: CDC ran and is being stopped to be started again: it waits for no Full Load.
        self.restarts = False
        self.held: Optional[Hold] = None
        #: The checks run now; a call that comes meanwhile makes them run again.
        self.checking = False
        self.again = False

    def arm(self, on: bool = True, *, restarts: bool = False) -> None:
        self.armed, self.restarts, self.held = on, restarts, None

    def disarm(self) -> None:
        self.arm(False)

    def hold(self, why: Hold) -> None:
        """CDC did not start: say ``why``, and leave the start to the operator from here on."""
        self.armed, self.held = False, why


def auto_start_of(migration_state) -> CdcAutoStart:
    """The migration's :class:`CdcAutoStart` (an unarmed one for a state without it)."""
    return getattr(migration_state, "cdc_auto_start", None) or CdcAutoStart()


def held_of(migration_state) -> Optional[Hold]:
    """Why CDC did not start by itself, while that still is the news."""
    held = auto_start_of(migration_state).held
    if (
        held is not None
        and held[0] == _NOT_READY_HEADER
        and getattr(migration_state, "cdc_stack_phase", None) == "absent"
    ):
        return None  # that infrastructure was deleted since
    return held


# ---------------------------------------------------------------------------
# When: a job ends
# ---------------------------------------------------------------------------


def follow_job(
    migration_state, job_manager, job_id: Optional[str], *, session, inventory
) -> None:
    """Try the automatic start when ``job_id`` (a Full Load, a deploy of the infrastructure or
    a Stop CDC) ends.

    It redraws no page: another step may be open then, with a form half filled in. An open
    page sees the change itself (:func:`render_auto_start`)."""
    when_done = getattr(job_manager, "when_done", None)
    if job_id is None or when_done is None:
        return
    start = partial(
        try_start, migration_state, job_manager, session=session, inventory=inventory
    )
    when_done(job_id, partial(_run_on_main_loop, start))


def _run_on_main_loop(start: Callable[[], Any]) -> None:
    """Run ``start`` on the app's event loop, where the state is read and written."""
    from nicegui import background_tasks, core

    loop = core.loop
    if loop is not None and not loop.is_closed():
        loop.call_soon_threadsafe(
            lambda: background_tasks.create(start(), name="start CDC by itself")
        )


async def try_start(migration_state, job_manager, *, session, inventory) -> None:
    """Start CDC if the operator asked for it and everything is ready; else say why not.

    Does nothing while the load or the deploy still runs: that job's end calls it again.
    Must run in a task of its own (:func:`_run_on_main_loop`): in a page's timer, leaving the
    page would cancel a check halfway, and a check without an answer reads as "nothing found".
    """
    auto = auto_start_of(migration_state)
    if not auto.armed:
        return
    if auto.checking:
        auto.again = True
        return
    auto.checking, auto.held = True, None
    try:
        while auto.armed:
            auto.again = False
            held = await _start_or_hold(
                migration_state, job_manager, auto, session=session, inventory=inventory
            )
            if not auto.again:
                break
    except Exception:  # noqa: BLE001 - nobody awaits this: say it on the page
        _LOGGER.exception("The automatic start of CDC failed")
        held = ("The checks before Start CDC failed", "The app's log has the error.")
    finally:
        auto.checking = False
    if auto.armed and held is not None:
        auto.hold(held)
        _log(HELD_HEADER, ActivityStatus.WARNING, ". ".join(filter(None, held)))


async def _start_or_hold(
    migration_state, job_manager, auto: CdcAutoStart, *, session, inventory
) -> Optional[Hold]:
    """Start CDC, or return why it must not start. ``None`` also when it has to wait."""
    from nicegui import run

    from dsql_migrator.ui.data_migration import _cdc_status, _cdc_ui
    from dsql_migrator.ui.data_migration._cdc_source_check import stack_click_block

    waits = waits_for(migration_state, job_manager, session, probed=False)
    failed = infra_failed(migration_state, job_manager)
    if waits is not None and not failed:
        return None
    for pause in (0.0, *(_READ_AGAIN_SECONDS if auto.restarts else ())):
        await asyncio.sleep(pause)
        migration_state._cdc_discovery_monotonic = None  # read it now, not from the cache
        await run.io_bound(_cdc_status._ensure_cdc_controller, migration_state, session)
        error = getattr(migration_state, "cdc_probe_error", None)
        if not error:
            break
    another = stack_click_block(migration_state, session)
    if another is not None:
        return another[0], ""  # the CDC step has the rest, with the field for another name
    phase = getattr(migration_state, "cdc_stack_phase", None)
    # After a Stop, MSK Connect may still list the connectors that the stack has just removed,
    # and a failed read leaves those of before it: only the stack says that CDC runs.
    if getattr(migration_state, "cdc_connector_names", None) and (
        not auto.restarts or (phase == "running" and not error)
    ):
        auto.disarm()  # CDC runs, or was started meanwhile
        return None
    if error:
        return "The CDC infrastructure could not be read", str(error)
    if phase == "absent":
        return _NOT_DEPLOYED if failed else None
    if phase != "infra":
        status = getattr(migration_state, "cdc_stack_phase_status", None) or "unknown"
        return (
            _NOT_READY_HEADER,
            f"Its CloudFormation status is {status}. The CDC step says how to continue.",
        )
    if waits is not None:
        return None  # the infrastructure is there after all; the load still runs
    hold = await _cdc_ui.cdc_start_hold(
        migration_state, job_manager, session=session, inventory=inventory
    )
    if hold is not None:
        return hold
    if not auto.armed or auto_start_of(migration_state) is not auto:
        return None  # turned off, or started over, while the checks ran
    refusals: list[Hold] = []
    restarts = auto.restarts  # a start turns this off
    started = _cdc_ui._start_cdc_deploy(
        None, migration_state, job_manager, lambda: None, inventory=inventory, session=session,
        on_refused=lambda header, body: refusals.append((header, body)),
    )
    if started:
        _log(
            "CDC started by itself", ActivityStatus.INFO,
            "to run the CDC plugins of this version"
            if restarts
            else "the Full Load and the CDC infrastructure are ready"
            if _loads(migration_state)
            else "the CDC infrastructure is ready",
        )
        return None
    return refusals[0] if refusals else ("Start CDC was not possible", "")


def _log(action: str, status: ActivityStatus, detail: str) -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import _log_cdc_event

    _log_cdc_event(action, status=status, detail=detail)


# ---------------------------------------------------------------------------
# What it still waits for
# ---------------------------------------------------------------------------


def _loads(migration_state) -> bool:
    from dsql_migrator.ui.data_migration._models import MigrationType

    return (
        getattr(migration_state, "migration_type", None) is MigrationType.FULL_LOAD_AND_CDC
    )


def waits_for(migration_state, job_manager, session, *, probed: bool = True) -> Optional[str]:
    """What must end before CDC can start by itself, as the page says it; ``None``: nothing.

    ``probed``: also count infrastructure that the last read of the account did not find.
    """
    from dsql_migrator.ui.data_migration._cdc_state import cdc_infra_deploy_in_flight
    from dsql_migrator.ui.data_migration._table_set_lock import cdc_stop_in_flight
    from dsql_migrator.ui.data_migration._cdc_ui import cdc_infra_prep_state
    from dsql_migrator.ui.data_migration._models import MigrationType

    if cdc_stop_in_flight(migration_state, job_manager):
        return "its connectors are removed"
    migration_type = getattr(migration_state, "migration_type", None)
    waits = []
    if auto_start_of(migration_state).restarts:
        pass  # CDC ran before: the load is done, whatever this session still knows of it
    elif migration_type is MigrationType.FULL_LOAD_AND_CDC:
        if not _load_is_done(migration_state, job_manager, session):
            waits.append("every table is loaded")
    elif migration_type is not MigrationType.CDC_ONLY:
        return "the migration type has CDC"
    if cdc_infra_deploy_in_flight(migration_state, job_manager):
        waits.append("the CDC infrastructure is ready")
    elif probed and cdc_infra_prep_state(migration_state, job_manager) != "ready":
        waits.append("you have deployed the CDC infrastructure")
    return " and ".join(waits) or None


def infra_failed(migration_state, job_manager) -> bool:
    """Whether the deploy of the infrastructure failed, by its job or its CloudFormation
    status as last read. Waiting for the load's end would only hide that. Pure."""
    from dsql_migrator.ui.data_migration._cdc_state import cdc_infra_deploy_in_flight
    from dsql_migrator.ui.data_migration._cdc_status import _current_job

    if cdc_infra_deploy_in_flight(migration_state, job_manager):
        return False  # deployed again
    phase = getattr(migration_state, "cdc_stack_phase", None)
    if phase == "unstable":
        status = getattr(migration_state, "cdc_stack_phase_status", None) or ""
        return "ROLLBACK" in status or "FAILED" in status
    if phase in ("infra", "running"):
        return False
    if getattr(migration_state, "cdc_action_kind", None) != "infra":
        return False
    job = _current_job(job_manager, getattr(migration_state, "cdc_deploy_job_id", None))
    return getattr(job, "status", None) in ("FAILED", "CANCELLED")


def _load_is_done(migration_state, job_manager, session) -> bool:
    """Whether the Full Load is complete. Its job says so; the step too, once a page has seen
    that the operator accepted the skipped rows or unticked the tables that failed."""
    from dsql_migrator.ui.data_migration._cdc_status import _current_job
    from dsql_migrator.ui.workflow import StepStatus, WorkflowStep, get_status

    job = _current_job(job_manager, getattr(migration_state, "job_id", None))
    status = getattr(job, "status", None)
    if status in (None, "PENDING", "RUNNING"):
        return False
    return status == "DONE" or (
        get_status(session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.DONE
    )


# ---------------------------------------------------------------------------
# On the page
# ---------------------------------------------------------------------------


def render_load_choice(ui, migration_state, job_manager, *, opens_deploy: bool):
    """The checkbox in the Full Load dialog. Ticked: the operator chose "Full load + CDC"."""
    from dsql_migrator.ui.data_migration._cdc_ui import cdc_infra_prep_state

    infra = cdc_infra_prep_state(migration_state, job_manager)
    choice = ui.checkbox(CHOICE_LABEL, value=True)
    ui.label(
        "The tool first makes the checks of Start CDC. If one of them fails or warns, CDC "
        "does not start, and the CDC step says why."
        + (
            ""
            if infra in ("ready", "deploying")
            else " The CDC infrastructure is not deployed yet: its dialog opens when the load "
            "has started."
            if opens_deploy
            else " Deploy the CDC infrastructure on the CDC step while the load runs."
        )
    ).classes("text-xs text-gray-600 pl-8 -mt-3")
    return choice


def render_auto_start(
    ui, migration_state, job_manager, refresh, *, session, inventory
) -> None:
    """What the automatic start waits for, or why it did not start CDC."""
    auto = auto_start_of(migration_state)
    held = held_of(migration_state)
    if held is not None:
        header, body = held
        render_notice(
            ui, tone="warning", header=HELD_HEADER,
            body=" ".join(
                filter(None, (f"{header}.", body, "When this is solved, choose Start CDC on "
                              "the CDC step."))
            ),
        )
        return
    if not auto.armed:
        return
    waits = waits_for(migration_state, job_manager, session)

    def _turn_off() -> None:
        auto.disarm()
        refresh()

    with notice_container(
        ui, tone="info", icon="hourglass_top" if waits is None else "",
        header=(
            "CDC is about to start" if waits is None else f"CDC starts by itself when {waits}"
        ),
        body="You can close the browser. The tool makes the checks of Start CDC first.",
    ):
        ui.button("Turn off", on_click=_turn_off).props("flat dense no-caps")

    def _look_again() -> None:
        if auto.checking:
            return
        if not auto.armed or waits_for(migration_state, job_manager, session) != waits:
            refresh()
        elif waits is None or infra_failed(migration_state, job_manager):
            # The end of a job starts the checks. This is for the case that nothing did, such as
            # infrastructure that this session attached to after the load.
            _run_on_main_loop(partial(
                try_start, migration_state, job_manager, session=session, inventory=inventory,
            ))

    ui.timer(_POLL_SECONDS, _look_again)
