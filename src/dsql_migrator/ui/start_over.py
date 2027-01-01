# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start-over confirmation dialog + CDC-teardown banner UI (extracted from ``workflow.py``).

These render the destructive "Start over" confirmation dialog (with its CDC-infra
warning) and the CDC-teardown / lifecycle banner shown while a teardown is in flight.
They are a self-contained teardown-safety UI concern: every function takes the NiceGUI
``ui`` module (and its callbacks) as an explicit parameter, so this module has no NiceGUI
import and no back-dependency on ``workflow.py`` -- it is imported one-directionally by
``build_workflow_sidebar``. ``_start_over_cdc_warning`` and ``_cdc_teardown_banner_copy``
are pure (side-effect free) so they stay unit-testable in isolation.
"""

from __future__ import annotations

import re
from typing import Callable, Mapping, Optional, Sequence

from dsql_migrator.core.activity_log import ActivityCategory, ActivityStatus, log_activity
from dsql_migrator.core.cdc import CDC_DEPLOY_TIME, cdc_teardown_estimate
from dsql_migrator.ui.design import radio_card, radio_group_props, render_notice

def _start_over_cdc_warning(
    state: "object",
    cdc_stack_name: "Optional[str]" = None,
    *,
    cdc_confirmed_absent: bool = False,
) -> Optional[str]:
    """Return a caution when resetting would orphan deployed CDC infrastructure.

    Resetting clears only the tool's session/workbench, NOT any AWS resources. If
    the session shows signs of a deployed cdc-stack (entered infra inputs, or a
    non-default stack name), warn the operator to tear it down FIRST via the CDC
    step's Delete action -- otherwise MSK/NAT keep billing with no session pointing at
    them. Returns ``None`` when there is nothing at risk.

    ``cdc_confirmed_absent`` short-circuits to ``None``: when a fresh live probe has
    just confirmed that NO CDC resource exists (the caller's ``cdc_deployed`` is
    False after a successful probe -- e.g. the user just finished deleting the
    stack), there is nothing to orphan, so the "MSK/NAT keep billing" caution would
    be misleading. Only the session's stale CDC-plan/infra-inputs remain, and those
    are cleared by the reset itself.

    ``cdc_stack_name`` is the session's current cdc-stack name (from the migration
    state). A fresh session re-discovers a still-deployed stack ONLY at the default
    name, so when a non-default (custom) name was used -- e.g. a second/parallel
    migration via the CDC step's "Advanced — CDC stack name" field -- the reset
    would leave it orphaned with no in-tool pointer. In that case name the exact
    stack in the warning so the operator knows precisely what to delete (here or in
    the AWS console). ``None`` / the default name keeps the generic guidance.
    """
    if cdc_confirmed_absent:
        return None
    # Entered infra inputs are the real signal that infrastructure may exist, so they
    # alone are enough. Previously this ALSO required the migration type to still name
    # a CDC mode -- but the type is freely switchable, so a user who deployed MSK and
    # then flipped back to Full-load-only got NO warning and could silently orphan a
    # billing cluster. A known non-default stack name is likewise sufficient: a fresh
    # session only re-discovers the DEFAULT name, so that is the case most at risk.
    from dsql_migrator.core.cdc import CDC_DEFAULT_STACK_NAME

    infra_getter = getattr(state, "cdc_infra_inputs", None)
    has_infra = bool(infra_getter()) if callable(infra_getter) else False
    custom_stack = bool(cdc_stack_name) and cdc_stack_name != CDC_DEFAULT_STACK_NAME
    if not (has_infra or custom_stack):
        return None

    if custom_stack:
        return (
            "Heads up: if you deployed CDC infrastructure, resetting does NOT delete "
            f"it — MSK/NAT keep billing. This session uses a custom cdc-stack named "
            f"'{cdc_stack_name}', which a fresh session will NOT re-discover, so "
            "delete it FIRST with 'Delete CDC infrastructure' on the CDC step (or, if "
            f"you already reset, delete the '{cdc_stack_name}' stack in the AWS "
            "console), then start over."
        )
    return (
        "Heads up: if you deployed CDC infrastructure, resetting does NOT delete "
        "it — MSK/NAT keep billing. Tear it down first with 'Delete CDC "
        "infrastructure' on the CDC step, then start over."
    )


def _render_leftover_slot(ui: object, found: Optional[dict]) -> dict:
    """The Start over dialog's part about a replication slot no cdc-stack uses.

    Returns ``{"drop": bool}``, which the checkbox keeps current: ``False`` when there is
    no slot or the app cannot drop it."""
    choice = {"drop": False}
    if not found:
        return choice
    created = (
        f"Your Full Load created the replication slot '{found['slot']}' on the PostgreSQL "
        "source for CDC"
    )
    cost = (
        "The slot keeps holding WAL until it is dropped, which can fill the source's disk."
    )
    if found.get("refusal"):
        render_notice(
            ui,
            tone="warning",
            header="A replication slot may be left on the source",
            body=(
                f"{created}. {cost} The tool does not drop it: {found['refusal']}. If no "
                f"other migration uses it, run on the source: {found['sql']}"
            ),
        )
        return choice
    choice["drop"] = True
    render_notice(
        ui,
        tone="warning",
        header="A replication slot is left on the source",
        body=f"{created}, and no CDC infrastructure is there to use it. {cost}",
    )
    ui.checkbox(  # type: ignore[attr-defined]
        f"Drop the replication slot '{found['slot']}' and the publication "
        f"'{found['publication']}' on the source",
        value=True,
        on_change=lambda e: choice.__setitem__("drop", bool(e.value)),
    )
    return choice


def _render_other_cdc_stacks(
    ui: object, stacks: Sequence[object], *, ours: bool
) -> "set[str]":
    """The cdc-stacks that are not known to write to the connected cluster, each with its own
    check box (off). Returns the names of the ticked ones, which the boxes keep current.

    Another migration may be streaming through one, so none is ever part of the choice for
    this session's CDC. A box deletes the stack: the one reason to touch it from here is that
    nobody uses it any more and it still bills.
    """
    render_notice(
        ui,
        tone="info",
        header="Other CDC stacks in this Region"
        if ours
        else "Leave CDC untouched: no CDC stack is known to write to this cluster",
        body=(
            "Start over does not change the stacks below. Another migration may be using "
            "them. Tick one only if you know that nobody needs it: the tool then deletes the "
            "whole stack, and its MSK / NAT billing stops."
        ),
    )
    ticked: set[str] = set()
    with ui.column().classes("w-full gap-1"):  # type: ignore[attr-defined]
        for stack in stacks:
            ui.checkbox(  # type: ignore[attr-defined]
                f"Also delete {stack.name}",
                value=False,
                on_change=lambda e, name=stack.name: (
                    ticked.add(name) if e.value else ticked.discard(name)
                ),
            )
            ui.label(  # type: ignore[attr-defined]
                f"From {stack.source or 'an unknown source'} to Aurora DSQL cluster "
                f"{stack.cluster}"
                if stack.cluster
                else "Could not be read, so it is not known what this stack replicates."
            ).classes("text-xs text-gray-600 pl-8")
    return ticked


def _report_not_started(ui: object, action: str, exc: Exception, text: str) -> None:
    """Say that a clean-up the operator chose did not start: the reset goes on, and then
    nothing else on screen names what is left. Kept open until it is read."""
    cause = (str(exc).splitlines() or [""])[0].rstrip(".") or type(exc).__name__
    log_activity(
        ActivityCategory.CDC,
        action,
        status=ActivityStatus.FAILURE,
        detail=f"Start over could not start it: {cause}. {text}",
        exc=exc,
    )
    ui.notify(  # type: ignore[attr-defined]
        f"Start over could not {action}: {cause}. {text}",
        type="negative",
        position="top",
        multi_line=True,
        timeout=0,
        close_button="Close",
    )


def _open_start_over_dialog(
    ui: object,
    state: "object",
    on_reset: Callable[[], None],
    select: Callable[[object], None],
    refresh_all: Callable[[], None],
    connect_view: object,
    *,
    cdc_deployed: bool = False,
    on_reset_cdc: Optional[Callable[[Mapping[str, str], Mapping[str, str]], None]] = None,
    cdc_stack_name: Optional[str] = None,
    cdc_stacks: Sequence[object] = (),
    cdc_teardown_in_flight: bool = False,
    cdc_op_in_flight: Optional[str] = None,
    running_jobs: Sequence[str] = (),
    leftover_slot: Optional[dict] = None,
    on_reset_slot: Optional[Callable[[bool], None]] = None,
) -> None:
    """Type-to-confirm dialog that clears the session and returns to Connect.

    Clears only the tool's per-session workbench (connections, workflow progress,
    selections, the chosen plan, CDC inputs) and the persisted snapshot -- never
    any AWS resource. Shows the CDC-orphan caution when relevant. ``cdc_stack_name``
    (the session's current stack name) lets the warning name a custom stack a fresh
    session would not re-discover.

    ``cdc_stacks`` are the cdc-stacks of the Region (``ListedCdcStack``). Stop / delete /
    leave is asked for those that write to the connected cluster (``ours``) only; every other
    one has its own check box, off, because it can be another migration's. ``on_reset_cdc``
    receives exactly the chosen stacks, ``{stack name: "stop" | "delete"}``, and the cluster of
    each listed stack as shown here: a stack can change hands while the dialog is open.

    ``cdc_teardown_in_flight`` BLOCKS the reset: when a CDC stop/delete is currently
    running (freshly probed), resetting would fire a second background teardown and
    then wipe the session, hiding the in-flight delete. In that case the dialog only
    explains this and offers Close -- no RESET input, no enabled confirm button.

    ``cdc_op_in_flight`` (``"infra"``/``"start"``) instead only WARNS: a deploy/start
    is re-discoverable and shorter, so resetting stays allowed but the dialog notes
    the job keeps running in the background (no silent orphaning, no trapping).

    ``running_jobs`` names the session's running ``"full_load"`` (the reset stops it) and
    ``"schema_apply"`` (it cannot be stopped, so it finishes in the background).

    ``leftover_slot`` is the replication slot this session's Full Load created on a
    PostgreSQL source while no cdc-stack exists to drop it (``cdc_leftover_slot``). The
    dialog offers to drop it, or gives the statements when the app cannot
    (``leftover_slot["refusal"]``); ``on_reset_slot`` receives the answer.
    """
    with ui.dialog() as dialog, ui.card().classes("gap-2").style("min-width: 520px"):  # type: ignore[attr-defined]
        ui.label("Start over — reset this session").classes(  # type: ignore[attr-defined]
            "text-lg font-semibold text-red-700"
        )

        # Hard block: a CDC teardown (stop/delete) is mid-flight. Do NOT let the
        # user start over and race it (a second teardown + a session wipe that would
        # make the running delete invisible, and unre-discoverable for a custom
        # stack name). Explain and offer only Close.
        if cdc_teardown_in_flight:
            render_notice(
                ui,
                tone="warning",
                header="A CDC teardown is already running",
                body=(
                    "Your previous CDC stop/delete is still in progress. "
                    "Starting over now would launch "
                    "a second teardown and then clear this session, hiding the "
                    "one already running. Wait for it to finish (watch the Data "
                    "Migration step), then Start over."
                ),
            )
            with ui.row().classes("justify-end gap-2 w-full"):  # type: ignore[attr-defined]
                ui.button("Close", on_click=dialog.close).props("flat")  # type: ignore[attr-defined]
            dialog.open()
            return

        # Suppress the orphan-billing caution when the fresh probe confirmed no CDC
        # is deployed (cdc_deployed is False here -- the tiles branch above handled
        # the deployed case). Otherwise a user who just deleted the stack would see
        # a misleading "MSK/NAT keep billing" warning about infra that is gone.
        warning = _start_over_cdc_warning(
            state, cdc_stack_name, cdc_confirmed_absent=not cdc_deployed
        )
        ui.label(  # type: ignore[attr-defined]
            "This clears your connections, migration plan, workflow progress, table "
            "selections and saved session state, returning you to a fresh Connect "
            "screen, and stops a running evaluation, Full Load or validation. "
            + (
                "It changes AWS resources only as you choose below"
                if cdc_stacks or leftover_slot
                else "It does not delete any AWS resource"
            )
            + ", and the data already in Aurora DSQL stays."
        ).classes("text-sm text-gray-700")
        if "full_load" in running_jobs:
            render_notice(
                ui,
                tone="warning",
                header="A Full Load is still running",
                body=(
                    "Start over stops it. The batches it is writing now finish first, and "
                    "the rows already written stay in Aurora DSQL. To load those tables "
                    "again from the beginning, choose 'Drop & reload' in the Start Full "
                    "Load dialog."
                ),
            )
        if "schema_apply" in running_jobs:
            render_notice(
                ui,
                tone="warning",
                header="A schema apply is still running",
                body=(
                    "It cannot be stopped: it goes on creating the remaining objects on "
                    "Aurora DSQL in the background after the reset. Wait for it to finish "
                    "before you start over if you want to see its result."
                ),
            )
        # A non-teardown CDC job (Deploy infra / Start CDC) is still running. Unlike a
        # stop/delete (hard-blocked above), a deploy/start is re-discoverable and must
        # not trap a user escaping a stuck run -- so warn, don't block: reset is still
        # allowed, but the operator is told the job keeps running in the background.
        if cdc_op_in_flight in ("infra", "start"):
            op_label = (
                "CDC infrastructure deploy"
                if cdc_op_in_flight == "infra"
                else "Start CDC"
            )
            render_notice(
                ui,
                tone="warning",
                header=f"A {op_label} is still running",
                body=(
                    "Resetting is allowed, but that operation keeps running in the "
                    "background after the reset — the Data Migration step will pick it "
                    "up again once you reconnect. Consider waiting for it to finish "
                    "before starting over."
                ),
            )
        cdc_choice = {"mode": "none"}
        ours = [stack for stack in cdc_stacks if stack.ours]
        others = [stack for stack in cdc_stacks if not stack.ours]
        also_delete: set[str] = set()  # the ticked stacks that are not this session's
        if cdc_stacks and on_reset_cdc is not None:
            if ours:
                cdc_choice["mode"] = "stop"
                # Named in the notice and in the tiles: what the operator needs in order to
                # answer safely is which pipeline is about to be torn down.
                listed = ", ".join(stack.name for stack in ours)
                plural = len(ours) > 1
                render_notice(
                    ui,
                    tone="warning",
                    header="There is CDC for this Aurora DSQL cluster — what should happen to it?",
                    body=(
                        "Start over only clears this tool's session. "
                        + (
                            f"The cdc-stacks {listed} stay on AWS and keep billing until you "
                            "remove them."
                            if plural
                            else f"The cdc-stack {listed} stays on AWS and keeps billing until "
                            "you remove it."
                        )
                    ),
                )
                cdc_tiles_def = {
                    # Not "Recommended" (G25): these connectors streamed, so a fresh Full load +
                    # CDC run on the kept stack -- the usual next step after Start over -- needs
                    # new CDC topics (the Full Load step refuses a new start point there).
                    "stop": (
                        "Remove connectors, keep infrastructure",
                        f"Deletes only the MSK connectors on {listed}; "
                        "MSK / VPC / IAM stay so Start CDC can continue this stream from where "
                        "it stopped (idle billing continues). A fresh Full load + CDC run needs "
                        "new CDC topics: choose Delete instead.",
                    ),
                    "delete": (
                        f"Delete all CDC infrastructure ({listed})",
                        f"Tears down {listed} — stops MSK / NAT billing. Deploying CDC again "
                        f"later takes {CDC_DEPLOY_TIME}, plus Start CDC.",
                    ),
                    "none": (
                        "Leave CDC untouched",
                        f"No change to {listed}. Choose this when another window uses it. "
                        "Billing continues, and the migration type stays locked until the "
                        "connectors are removed.",
                    ),
                }

                @ui.refreshable  # type: ignore[misc]
                def _cdc_tiles() -> None:
                    for value, (title, desc) in cdc_tiles_def.items():
                        selected = cdc_choice["mode"] == value
                        border = (
                            "border-blue-500 bg-blue-50"
                            if selected
                            else "border-gray-300 bg-white"
                        )
                        card = ui.card().classes(  # type: ignore[attr-defined]
                            f"w-full p-3 rounded-lg border {border} cursor-pointer "
                            "hover:border-blue-400 transition-colors gap-1"
                        )
                        radio_card(
                            card,
                            group=_CDC_CHOICE_LABEL,
                            checked=selected,
                            on_pick=lambda v=value: (
                                cdc_choice.__setitem__("mode", v),
                                _cdc_tiles.refresh(),
                            ),
                        )
                        with card:
                            with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                                ui.icon(  # type: ignore[attr-defined]
                                    "radio_button_checked"
                                    if selected
                                    else "radio_button_unchecked",
                                    color="primary" if selected else "grey-6",
                                ).classes("text-lg")
                                ui.label(title).classes(  # type: ignore[attr-defined]
                                    "text-sm font-semibold"
                                )
                            ui.label(desc).classes(  # type: ignore[attr-defined]
                                "text-xs text-gray-600 leading-snug"
                            )

                with ui.column().classes("w-full gap-2 mt-1").props(  # type: ignore[attr-defined]
                    radio_group_props(_CDC_CHOICE_LABEL)
                ):
                    _cdc_tiles()
            if others:
                also_delete = _render_other_cdc_stacks(ui, others, ours=bool(ours))
        elif warning:
            render_notice(
                ui,
                tone="warning",
                header="Resetting does not delete CDC infrastructure",
                body=warning,
            )
        slot_choice = _render_leftover_slot(ui, leftover_slot)
        ui.label("Type RESET to confirm:").classes("text-sm text-gray-700")  # type: ignore[attr-defined]
        def _check(_e=None) -> None:
            """Enable the reset button once the typed text is RESET."""
            if _typed(_e) == "RESET":
                reset_btn.props(remove="disable")
            else:
                reset_btn.props("disable")

        # Gated on the MODEL-SYNC event (``on_change``), not on the raw DOM
        # ``input``/``keyup``. Those fire BEFORE Quasar's value round-trip completes, so
        # the server still saw the previous text -- typing RESET left the server holding
        # "RESE" and the button stayed disabled with no way out. ``debounce=0`` keeps the
        # sync immediate so the enable lands on the last character.
        confirm_input = (
            ui.input(placeholder="RESET", on_change=_check)  # type: ignore[attr-defined]
            .classes("w-full")
            .props("debounce=0")
        )
        reset_btn = ui.button("Start over", icon="restart_alt").props("color=negative")  # type: ignore[attr-defined]
        reset_btn.props("disable")

        def _typed(_e=None) -> str:
            # ``on_change`` carries the synced value on ``.value``; ``.args`` covers a raw
            # DOM handler, and the element's own value is the last resort.
            for candidate in (
                getattr(_e, "value", None) if _e is not None else None,
                getattr(_e, "args", None) if _e is not None else None,
                getattr(confirm_input, "value", None),
            ):
                if isinstance(candidate, str):
                    return candidate.strip().upper()
            return ""

        confirmed = {"value": False}

        def _go() -> None:
            # A double click sends two clicks. The second one would act on the session that
            # the first has reset, and report that CDC could not be stopped.
            if confirmed["value"]:
                return
            # Re-validate at CLICK time. The click is its own round-trip, so the value is
            # certainly synced by now -- and a button that was enabled and then edited back
            # to something else must not reset the session.
            if _typed() != "RESET":
                ui.notify(  # type: ignore[attr-defined]
                    "Type RESET in the box to confirm, then press Start over.",
                    type="warning",
                )
                return
            confirmed["value"] = True
            dialog.close()
            # Tear down CDC per the user's choice BEFORE wiping the session, so the
            # teardown captures the (about-to-be-reset) stack/region config. "stop"
            # removes only the 2 connectors (keeps infra, fast restart); "delete"
            # tears the whole stack; "none" leaves CDC running.
            choices = {}
            if cdc_choice["mode"] != "none":
                choices = {stack.name: cdc_choice["mode"] for stack in ours}
            choices.update({stack.name: "delete" for stack in others if stack.name in also_delete})
            if choices and on_reset_cdc is not None:
                try:
                    on_reset_cdc(choices, {stack.name: stack.cluster for stack in cdc_stacks})
                except Exception as exc:  # noqa: BLE001 - never block the reset
                    _report_not_started(
                        ui,
                        "delete CDC infrastructure"
                        if "delete" in choices.values()
                        else "stop CDC connectors",
                        exc,
                        f"{', '.join(choices)} may still be running and "
                        "billing. After you reconnect, choose Start over again, or delete "
                        "the stack in the AWS CloudFormation console.",
                    )
            if leftover_slot and on_reset_slot is not None:
                try:
                    on_reset_slot(bool(slot_choice["drop"]))
                except Exception as exc:  # noqa: BLE001 - never block the reset
                    _report_not_started(
                        ui,
                        "drop the replication slot",
                        exc,
                        f"The slot '{leftover_slot['slot']}' keeps holding WAL until it is "
                        "dropped. If no other migration uses it, run on the source: "
                        f"{leftover_slot['sql']}",
                    )
            on_reset()
            select(connect_view)
            refresh_all()
            ui.notify(  # type: ignore[attr-defined]
                "Session reset — starting fresh.", type="positive", position="top"
            )

        reset_btn.on("click", _go)
        with ui.row().classes("justify-end gap-2 w-full"):  # type: ignore[attr-defined]
            ui.button("Cancel", on_click=dialog.close).props("flat")  # type: ignore[attr-defined]
    dialog.open()


_TEARDOWN_BANNER_POLL_SECONDS = 10.0

_CDC_CHOICE_LABEL = "What should happen to CDC"

_DELETE_IT = (
    "To delete it, choose Delete CDC infrastructure on the CDC step again, or use Start over "
    "(at the bottom of the sidebar)."
)


def _cdc_teardown_banner_copy(
    info: "Optional[dict]",
) -> "Optional[tuple[str, str, str]]":
    """Map CDC-lifecycle banner info to ``(tone, header, body)``, or ``None`` when
    nothing is in flight. Pure/side-effect-free so the copy is unit-testable
    independent of the render+poll wrapper. ``info`` is ``{"state":
    "running"|"failed"|"unfinished"|"done", "kind": "stop"|"delete"|"infra"|"cleanup"|
    "in_use"|"taken", "stack": <name>}``; ``unfinished`` adds ``left`` (one text per thing
    left) and ``submitted`` (False: the delete never started, so nothing is left; None: not
    known).
    ``failed`` adds ``refused`` (the job's message) when the stack is another migration's.
    """
    if not info:
        return None
    state = info.get("state", "running")
    kind = info.get("kind")
    stack = info.get("stack") or "the cdc-stack"
    # A FINISHED teardown, held until the operator closes it. Completion used to be a
    # ui.notify toast, which dies with the page -- so after a refresh there was nothing
    # separating "the 45-minute teardown finished" from "it never ran", for an operation
    # explicitly designed to be walked away from.
    if state == "done":
        stacks = [s for s in (info.get("stacks") or []) if s] or [stack]
        listed = ", ".join(stacks)
        if kind == "taken":
            return (
                "info",
                "There is no CDC cleanup to finish",
                f"The cdc-stack {listed} belongs to another migration now, so nothing was "
                "changed.",
            )
        if kind == "in_use":
            return (
                "info",
                "There is no CDC cleanup to finish",
                f"The cdc-stack {listed} exists and uses its replication slot and its secret, "
                f"so nothing was changed. {_DELETE_IT}",
            )
        if kind == "cleanup":
            return (
                "success",
                "CDC cleanup finished",
                f"Nothing is left to clean up for {listed}.",
            )
        if kind == "delete":
            noun = "stack" if len(stacks) == 1 else "stacks"
            return (
                "success",
                "CDC infrastructure deleted",
                f"Teardown of the cdc-{noun} ({listed}) finished — MSK / NAT billing has "
                f"stopped. Deploying CDC again later takes {CDC_DEPLOY_TIME}, plus Start CDC."
                + (
                    f" The CDC connectors on {', '.join(info['stopped'])} are removed, and "
                    "its infrastructure was kept."
                    if info.get("stopped")
                    else ""
                ),
            )
        return (
            "success",
            "CDC connectors removed",
            f"The CDC connectors on {listed} are gone and streaming has stopped. MSK, "
            "the VPC wiring and the plugins were kept, so Start CDC can continue this "
            "stream from where streaming left off (gapless only while the CDC topics still "
            "retain what the sink had not applied); a new Full Load start point on it needs "
            "Delete CDC infrastructure and deploy it again first.",
        )
    submitted = info.get("submitted", True)
    # By that name: the session can be connected to the same database by another one.
    host = f" with the host '{info['source_host']}'" if info.get("source_host") else ""
    if state == "unfinished" and submitted is False:
        lines = [
            f"The delete of '{stack}' did not start, so the stack is as it was and MSK / NAT "
            f"keep billing. {_DELETE_IT}"
        ]
        if info.get("can_finish"):
            lines.append(
                "If you have deleted the stack in the AWS console since, "
                + (
                    f"connect to its source again on the Connect screen{host}, then "
                    if info.get("connect_first")
                    else ""
                )
                + "choose Finish cleanup: it cleans up what the stack did not own."
            )
        return (
            "warning",
            "The CDC infrastructure was not deleted — action needed",
            "\n".join([" ".join(lines), *(f"- {item}" for item in info.get("left") or [])]),
        )
    if state == "unfinished":
        lines = [
            "The Full Load created a replication slot for CDC, and it is not dropped yet."
            if info.get("slot_only")
            else f"The app restarted, so how the delete of '{stack}' ended is not known. MSK / "
            "NAT keep billing while the stack exists."
            if submitted is None
            else f"The delete of '{stack}' left something that is not cleaned up."
        ]
        if info.get("error"):
            lines.append(f"The last attempt failed: {str(info['error']).rstrip('.')}.")
        if submitted is None:
            # The stack may be whole, and then it uses what is listed.
            if not info.get("can_finish"):
                lines.append("If the stack still exists, delete it again.")
            else:
                lines.append(
                    f"Connect to its source again on the Connect screen{host}, then choose "
                    "Finish cleanup."
                    if info.get("connect_first")
                    else "Choose Finish cleanup."
                )
                lines.append(
                    "It finishes a delete that has begun, and changes nothing if the stack is "
                    "in use."
                )
            lines.append("If the stack is gone, you can remove what it left yourself:")
        elif not info.get("can_finish"):
            lines.append("Remove it yourself:")
        elif info.get("connect_first"):
            lines.append(
                f"Connect to that source again on the Connect screen{host}, then choose "
                "Finish cleanup. Or remove it yourself:"
            )
        else:
            lines.append("Choose Finish cleanup, or remove it yourself:")
        return (
            "warning",
            "CDC cleanup is not finished — action needed",
            "\n".join([" ".join(lines), *(f"- {item}" for item in info.get("left") or [])]),
        )
    if kind == "infra" and state != "failed":
        # An infrastructure create is the one CDC operation the user is meant to walk
        # AWAY from: it takes minutes and is supposed to overlap the Full Load. So
        # it needs a cross-view banner too -- otherwise, having left the Data
        # Migration screen, the user has no way to tell it is still running and waits
        # on it instead of starting the snapshot.
        return (
            "info",
            "CDC infrastructure is deploying in the background",
            f"Provisioning '{stack}' (Amazon MSK, usually {CDC_DEPLOY_TIME}). Nothing is streaming "
            "yet, so this does not block the Full Load — start it now and let the two "
            "run together. This banner clears itself when the deploy finishes.",
        )
    if state == "failed" and info.get("refused"):
        # No retry and no console: both would act on the other migration's stack.
        return (
            "warning",
            f"The CDC {'connectors were' if kind == 'stop' else 'infrastructure was'} not "
            f"{'removed' if kind == 'stop' else 'deleted'}",
            info["refused"],
        )
    if state == "failed":
        # Report what was actually OBSERVED. This asserted "CloudFormation reported
        # DELETE_FAILED" for every failed teardown, including a job that timed out or was
        # reconciled after a restart with the stack in ROLLBACK_COMPLETE or still
        # deleting -- sending the operator to hunt a status the console never showed.
        _observed = info.get("status")
        _reported = (
            f"CloudFormation last reported {_observed}"
            if _observed
            else "its last reported state is not a completed delete"
        )
        return (
            "error",
            "CDC teardown failed — action needed",
            f"Tearing down '{stack}' did not complete ({_reported}). MSK / NAT may "
            "still be billing. Retry the cleanup, or "
            + (
                # The console deletes the stack only: the slot and the secret stay.
                "delete the stack in the AWS console and leave this open: once the stack is "
                "gone, it helps you clean up what the stack does not own."
                if info.get("cleanup_open")
                else "dismiss this to finish in the AWS console."
            ),
        )
    # Several stacks in one teardown: say which of how many, or the banner names a single
    # stack and reads as if it were the only one (it then appeared to finish early while
    # the rest were still deleting and still billing).
    index, total = info.get("index"), info.get("total")
    if index and total and total > 1:
        # "the rest follow" only while some actually do -- on the last stack it would be
        # wrong, and it is the one point where the operator is deciding whether to wait.
        progress = f" ({index} of {total}"
        progress += "; the rest follow)" if index < total else ", the last one)"
    else:
        progress = ""
    if kind == "cleanup":
        return (
            "info",
            "Finishing the CDC cleanup",
            f"Cleaning up what '{stack}' left, in the background. This banner reports the "
            "result when it finishes.",
        )
    if kind == "delete":
        estimate = cdc_teardown_estimate(has_seeder_lambda=bool(info.get("has_lambda")))
        return (
            "info",
            "CDC infrastructure teardown in progress",
            f"Deleting '{stack}'{progress} in the background ({estimate}). MSK / NAT "
            "keep billing until it completes. You can keep working — this banner "
            "reports the result when the teardown finishes.",
        )
    return (
        "info",
        "Removing CDC connectors",
        f"Removing the CDC connectors from '{stack}'{progress} in the background. This "
        "banner reports the result when it finishes.",
    )


def _render_cdc_teardown_banner(
    ui: object,
    banner_getter: "Optional[Callable[[], Optional[dict]]]",
    *,
    on_retry: "Optional[Callable[[], None]]" = None,
    on_dismiss: "Optional[Callable[[], None]]" = None,
    done_getter: "Optional[Callable[[], Optional[dict]]]" = None,
    on_done_dismiss: "Optional[Callable[[], None]]" = None,
    on_change: "Optional[Callable[[], None]]" = None,
) -> None:
    """Persistent, cross-view banner for a CDC teardown (stop/delete).

    Shown on EVERY view -- including the Connect screen a Start-over → delete lands
    on -- so the operator always knows a teardown is still in flight (and that MSK /
    NAT keep billing until it finishes). Without it, a Start-over-triggered delete
    runs invisibly and the user cannot tell whether the infrastructure is gone yet.

    Three states from ``banner_getter``:
    * ``running`` -- an info notice that self-polls via a one-shot timer chain (the
      app-wide idiom that avoids the "parent slot deleted" crash a repeating timer
      causes when the region is torn down) and removes itself once the getter reports
      the teardown settled.
    * ``failed`` -- an error notice with a one-click **Retry cleanup** (``on_retry``,
      which re-runs the teardown; not when the stack is another migration's) and
      **Dismiss** (``on_dismiss``, stop tracking here).
      No self-poll -- it is terminal until the user acts, then a refresh re-reads the
      state.
    * ``unfinished`` -- the stack is gone but its slot, its secret or a resource is not
      cleaned up: a warning with the same two buttons, **Finish cleanup** (``on_retry``)
      only when the app can do something about it.

    ``on_change`` saves the session (dirty-checked) after each poll and each button: the
    delete reports its steps on a job thread, and after a restart only what was saved says
    what it left.
    """
    if banner_getter is None and done_getter is None:
        return

    def _refresh() -> None:
        _banner.refresh()  # type: ignore[attr-defined]
        if on_change is not None:
            on_change()

    @ui.refreshable  # type: ignore[attr-defined,misc]
    def _banner() -> None:
        try:
            info = banner_getter() if banner_getter is not None else None
        except Exception:  # noqa: BLE001 - a banner must never break the page render
            info = None
        # An in-flight teardown wins: while one is running the completion notice from an
        # earlier one is stale. Only when nothing is in flight does the finished-but-
        # undismissed result show.
        if not info and done_getter is not None:
            try:
                done = done_getter()
            except Exception:  # noqa: BLE001 - never break the page render
                done = None
            if done:
                info = {**done, "state": "done"}
        copy = _cdc_teardown_banner_copy(info)
        if copy is None:
            return  # nothing in flight (or just settled) → render nothing, stop polling
        tone, header, body = copy
        state = (info or {}).get("state", "running")
        # A finished teardown is reported until the operator closes it -- never auto-hidden
        # and never self-polled. Auto-hiding is what left "finished" indistinguishable
        # from "never ran" after a refresh.
        if state == "done":
            with ui.row().classes("items-start gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                with ui.column().classes("flex-1 min-w-0"):  # type: ignore[attr-defined]
                    render_notice(ui, tone=tone, header=header, body=body)
                if on_done_dismiss is not None:

                    def _close(_e=None) -> None:
                        on_done_dismiss()
                        _refresh()

                    ui.button(icon="close", on_click=_close).props(  # type: ignore[attr-defined]
                        "flat dense round size=sm color=grey-7 aria-label=Dismiss"
                    ).tooltip("Dismiss")
            return
        # A running teardown/deploy is a LIVE operation that takes ~15-45 min, so mark
        # the notice busy: an animated spinner + "In progress" badge make it obvious the
        # work is still moving. With only a static icon the banner read as an inert
        # message, and the user could not tell whether it had stalled.
        _header, body_label = render_notice(
            ui,
            tone=tone,
            header=header,
            body=body,
            busy=state not in ("failed", "unfinished"),
        )
        if state == "unfinished":
            body_label.classes("whitespace-pre-line")  # one line per thing left
        if state in ("failed", "unfinished"):
            # Actionable, terminal-until-acted: retry re-launches the teardown (the
            # getter then reports "running" again); dismiss clears the marker. No poll.
            with ui.row().classes("gap-2 mt-1"):  # type: ignore[attr-defined]
                if on_retry is not None and (
                    (state == "failed" and not info.get("refused"))
                    or info.get("can_finish")
                ):

                    def _retry(_e=None) -> None:
                        on_retry()
                        _refresh()

                    ui.button(  # type: ignore[attr-defined]
                        "Retry cleanup" if state == "failed" else "Finish cleanup",
                        icon="restart_alt",
                        on_click=_retry,
                    ).props("color=primary")
                if on_dismiss is not None:

                    def _dismiss(_e=None) -> None:
                        on_dismiss()
                        _refresh()

                    ui.button("Dismiss", on_click=_dismiss).props(  # type: ignore[attr-defined]
                        "flat color=grey"
                    )
            return
        # running → re-arm a single-shot poll so the banner disappears (or flips to
        # the failed state) once the job settles.
        ui.timer(_TEARDOWN_BANNER_POLL_SECONDS, _refresh, once=True)  # type: ignore[attr-defined]

    _banner()


