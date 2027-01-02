# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What CDC does now, on the steps after Data Migration.

Validation reads a difference by it, and on Cut over the operator waits for it: neither should
send them back to the CDC step to find out. The state comes from ``cdc_shown_state`` and the
numbers from the poll that the CDC step uses.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.ui.data_migration import _cdc_auto_start, _cdc_status
from dsql_migrator.ui.data_migration._cdc_monitoring import (
    lag_age_text,
    lag_span_text,
    read_cdc_status,
)
from dsql_migrator.ui.data_migration._cdc_state import (
    _CDC_POLL_INTERVAL_SECONDS,
    CdcShown,
    cdc_shown_state,
    cdc_unread_tasks,
)
from dsql_migrator.ui.data_migration._models import (
    MigrationType,
    connector_health_rows,
    connector_role_label,
)
from dsql_migrator.ui.design import render_notice, render_state, section_header
from dsql_migrator.ui.workflow import WorkflowStep

#: After the page's own dead-letter check has taken its turn, so that the two do not read the
#: same stack at once.
_FIRST_READ_SECONDS = 0.3
#: An older reading is not shown as the state of now: the page was not open to refresh it, or
#: the readings since then failed.
_READING_IS_OLD = timedelta(minutes=1)

_ROW_TONES = {"ok": "ok", "warn": "warning", "bad": "bad"}


def cdc_ran_before(migration_state) -> bool:
    """Whether CDC ran here and was stopped since: its changes until then are on the target.
    Pure."""
    return _cdc_auto_start.auto_start_of(migration_state).restarts or bool(
        getattr(migration_state, "cdc_has_committed_offset", False)
    )


def cdc_state_note(
    migration_type: Optional[MigrationType], shown: CdcShown, *, ran_before: bool = False
) -> "Optional[tuple[str, str, str]]":
    """``(tone, header, body)``: what the state of CDC means for a comparison, or ``None``.
    ``ran_before``: :func:`cdc_ran_before`.

    In a migration type without CDC only a stream that runs is told of: the other states are
    about changes that CDC should have copied."""
    if shown is CdcShown.STREAMING:
        return (
            "info",
            "CDC is still streaming — differences may be lag, not loss",
            "A small source/target difference is likely replication lag. For a final cut-over "
            "check, stop source writes (let CDC drain) so a clean match confirms zero data "
            "loss.",
        )
    if migration_type not in (MigrationType.CDC_ONLY, MigrationType.FULL_LOAD_AND_CDC):
        return None
    not_copied = (
        "Changes made since CDC stopped are not copied."
        if ran_before
        else "Changes made in the source database are not copied."
        if migration_type is MigrationType.CDC_ONLY
        else "Changes made after the Full Load started are not copied."
    )
    if shown in (
        CdcShown.NOT_STARTED, CdcShown.DID_NOT_START_BY_ITSELF, CdcShown.START_FAILED
    ):
        return (
            "warning",
            "CDC is not running",
            f"{not_copied} Start CDC on the Data Migration step, let it catch up, then run "
            "validation.",
        )
    if shown is CdcShown.NAME_IN_USE:
        return (
            "warning",
            "CDC is not running",
            # CDC can have run before, for another target: no word on since when.
            "Changes made in the source database are not copied to this target. The CDC stack "
            "with this session's name belongs to another migration. The CDC section on the Data "
            "Migration step says how to run CDC here. Let it catch up, then run validation.",
        )
    if shown is CdcShown.STACK_FAILED:
        # CDC can have run before it, or never: no word on since when nothing is copied.
        return (
            "warning",
            "CDC infrastructure failed",
            "Changes made in the source database are not copied. Repair or delete the "
            "infrastructure on the Data Migration step, start CDC and let it catch up, then run "
            "validation.",
        )
    if shown is CdcShown.BROKEN:
        return (
            "warning",
            "CDC is stopped",
            "Changes made since it stopped are not copied. Look at Pipeline health on the Data "
            "Migration step, repair CDC and let it catch up, then run validation.",
        )
    if shown is CdcShown.STOPPED:
        return (
            "info",
            "CDC is stopped",
            "Changes made since you stopped it are not copied until you start it again on the "
            "Data Migration step.",
        )
    if shown in (CdcShown.STARTS_BY_ITSELF, CdcShown.STARTING):
        return (
            "info",
            "CDC is not copying changes yet",
            f"{not_copied} Wait until CDC streams and has caught up, then run validation.",
        )
    if shown is CdcShown.UNREAD:
        return (
            "info",
            "The state of CDC is not read yet",
            "Open the Data Migration step to read it. Until CDC streams and has caught up, a "
            "difference can be a change that is not copied yet.",
        )
    return (
        "info",
        shown.label,
        "Changes made in the source database are not copied."
        if shown is CdcShown.DELETED
        else "Changes made in the source database are not copied while this runs.",
    )


def render_cdc_now(
    ui,
    session,
    migration_state,
    job_manager,
    *,
    open_step: "Optional[Callable[[WorkflowStep], None]]" = None,
) -> None:
    """The box at the top of Cut over: the connectors, the lag, the last change applied.

    It never says that CDC has drained: an idle sink reports no lag, so nothing here can tell
    that every change arrived. Only the lines are drawn again after a reading: the button is
    outside them, and so is the rest of the page, so no click is lost.

    AWS throttles a reading now and then, and the next one a few seconds later works. So a
    reading that failed leaves the lines as they are, with the time of the last good one. Only
    when that is a minute ago, or there was none, two that failed in a row are told of. They
    are counted on the session: a job of this page redraws it, and this box with it, every
    second or two.
    """
    polled = False
    drawn: Optional[CdcShown] = None  # by the last good reading, while it is on the page

    async def _poll() -> None:
        nonlocal polled
        # The stack and the list of its connectors are read until CDC is known to stream:
        # after a restart nothing of them is known. Not while the page's dead-letter check
        # runs: its position in the log is not stored yet, and the new reader starts from it.
        stack_read_at = migration_state._cdc_discovery_monotonic
        if (
            cdc_shown_state(migration_state, job_manager) is not CdcShown.STREAMING
            and not migration_state.cdc_dlq_check_running
        ):
            # Detached, so that a poll ends here when its box is gone: a cancelled io_bound
            # returns as if it had finished, and the poll would go on in a page that was left.
            await _cdc_status.land_detached(
                lambda: _read_stack(migration_state, session, job_manager)
            )
        if (
            migration_state.cdc_controller is None
            and migration_state._cdc_discovery_monotonic == stack_read_at
        ):
            # Nothing read the stack here: that check runs, or the read of a box that was
            # drawn before this one does. That is not a reading that failed: ask again soon.
            with lines:
                ui.timer(_FIRST_READ_SECONDS, _poll, once=True)
            return
        # Without the logs: the page's own dead-letter check reads and counts those.
        await read_cdc_status(
            migration_state,
            _cdc_status._migration_status_tables(migration_state, job_manager),
            logs=False,
        )
        polled = True
        _draw()

    card = ui.card().classes("w-full")
    with card:
        section_header(ui, icon="sync", title="CDC status")
        lines = ui.column().classes("w-full gap-2")

    def _draw() -> None:
        nonlocal drawn
        now = datetime.now(timezone.utc)
        shown = cdc_shown_state(migration_state, job_manager)
        expects_reading = bool(migration_state.cdc_connector_names) or (
            shown is CdcShown.UNREAD
        )
        read_at = migration_state.cdc_status_read_at
        age = now - read_at if read_at is not None else None
        current = age is not None and age < _READING_IS_OLD
        problem = migration_state.cdc_status_read_error if expects_reading else None
        failures = migration_state.cdc_status_read_failures if problem is not None else 0
        if not (failures and current and shown is drawn):
            drawn = None
            lines.clear()
            with lines:
                if current or not expects_reading:
                    _render_shown(ui, session, migration_state, shown, now)
                    drawn = shown
                elif failures < 2:
                    render_state(ui, "Reading the state of CDC", tone="active")
                else:
                    render_notice(
                        ui,
                        tone="warning",
                        header="The state of CDC could not be read",
                        body=(
                            f"{problem.rstrip('.')}. "
                            + (f"Last read at {read_at:%H:%M:%S} UTC. " if read_at else "")
                            + "The tool tries again every few seconds."
                        ),
                    )
                # Only these two need that reading: a stopped or starting CDC is still said.
                if drawn is None and failures and shown not in (
                    CdcShown.STREAMING, CdcShown.UNREAD
                ):
                    _render_note(ui, session, migration_state, shown)
        if expects_reading or shown.tone == "active":
            delay = _CDC_POLL_INTERVAL_SECONDS
            if not polled:
                passed = age.total_seconds() if age is not None else delay
                delay = max(_FIRST_READ_SECONDS, delay - passed)
            with lines:
                ui.timer(delay, _poll, once=True)

    _draw()
    if open_step is not None:

        def _open_cdc() -> None:
            migration_state.close_prereq_review()
            migration_state.set_active_substep("cdc")
            open_step(WorkflowStep.FULL_LOAD)

        with card, ui.row().classes("w-full justify-end"):
            ui.button("Open the CDC step", on_click=_open_cdc).props("no-caps outline")


async def _read_stack(migration_state, session, job_manager) -> None:
    """Read the stack and the list of its connectors, on a worker thread.

    When that leaves no connector to ask, this was the whole reading: its failure is recorded
    here, as the reading of the connectors records its own. Not when the stack was read just
    before: that failure is counted already.
    """
    from nicegui import run

    stack_read_at = migration_state._cdc_discovery_monotonic
    await run.io_bound(_cdc_status._ensure_cdc_controller, migration_state, session)
    controller = migration_state.cdc_controller
    if (
        migration_state._cdc_discovery_monotonic != stack_read_at
        and not (controller is not None and migration_state.cdc_connector_names)
        and cdc_shown_state(migration_state, job_manager) is CdcShown.UNREAD
    ):
        migration_state.note_cdc_status_read(
            datetime.now(timezone.utc),
            migration_state.cdc_probe_error
            or getattr(controller, "list_error", None)
            or "The connectors could not be read.",
        )


def _render_note(ui, session, migration_state, shown: CdcShown) -> None:
    note = (
        None
        if shown in (CdcShown.STREAMING, CdcShown.UNREAD)
        else cdc_state_note(
            session.migration_type, shown, ran_before=cdc_ran_before(migration_state)
        )
    )
    if note is None:
        render_state(ui, shown.label, tone=shown.tone)
    else:
        tone, header, body = note
        render_notice(ui, tone=tone, header=header, body=body)


def _render_shown(ui, session, migration_state, shown: CdcShown, now: datetime) -> None:
    _render_note(ui, session, migration_state, shown)
    if not migration_state.cdc_connector_names:
        return
    _render_connectors(ui, migration_state)
    _render_lag(ui, migration_state, shown, now)
    ui.label(f"Read at {migration_state.cdc_status_read_at:%H:%M:%S} UTC").classes(
        "text-xs text-gray-500"
    )


def _render_connectors(ui, migration_state) -> None:
    view = migration_state.cdc_status_view
    states = dict(getattr(view, "connector_states", None) or {})
    rows = {
        row.name: row
        for row in connector_health_rows(states, unread=cdc_unread_tasks(migration_state))
    }
    for name in cdc_expected_connector_names(migration_state.cdc_stack_name):
        row = rows.get(name)
        if row is None:
            text, tone = "Not found", "bad"
        elif row.tone == "neutral":
            text, tone = "Not read yet", "neutral"
        else:
            text, tone = row.state.title(), _ROW_TONES[row.tone]
        with ui.row().classes("items-center gap-2"):
            ui.label(connector_role_label(name)).classes("text-sm text-gray-700")
            render_state(ui, text, tone=tone)


def _render_lag(ui, migration_state, shown: CdcShown, now: datetime) -> None:
    lags = migration_state.cdc_replication_lag_by_table
    if _cdc_status.sink_not_applying(migration_state):
        render_state(
            ui,
            "The sink applies no changes although the source has some. See Pipeline health on "
            "the CDC step.",
            tone="bad",
        )
    elif migration_state.cdc_lag_read_failed:
        render_state(ui, "Stream lag could not be read", tone="warning")
    elif shown is not CdcShown.STREAMING:
        pass  # the last lag of a sink that stopped still counts as fresh for a few minutes
    elif lags:
        ui.label(f"Stream lag now: {lag_span_text(max(lags.values()))}").classes("text-sm")
    else:
        ui.label(
            "Stream lag now: none reported. The sink reports it only while it applies changes, "
            "so this does not show that every change arrived."
        ).classes("text-sm")
    last = max((point.at for point in migration_state.cdc_lag_last.values()), default=None)
    ui.label(
        "Last change applied: "
        + (f"{lag_age_text(last, now)} ago" if last is not None else "none seen yet")
    ).classes("text-sm")
