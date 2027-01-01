# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The persistent, app-wide AI assistant panel (Cloudscape-styled right drawer).

Unlike the per-screen chat drawer it replaced (a modal dialog that reset its
transcript on every open), this is ONE panel wired at the app shell
(:func:`~dsql_migrator.ui.workflow.build_workflow_sidebar`) that
persists across the whole migration journey. It can be opened/closed at any time
from the header toggle, and the conversation is preserved: the transcript, active
scope, and open/closed state live on the session (``SessionConnectionState.
ai_conversation``, the SOURCE OF TRUTH the panel renders FROM), so they survive
closing/reopening the panel, navigating between steps, and a browser refresh (the
session id is cookie-stable). Nothing here is durably persisted and it holds no
credentials or row data (Property 7).

Each screen deep-links into the panel with :meth:`AiPanelHandle.open_scope`
(instead of building its own drawer): it sets the active subject (labels + a
context chip), the streamer that answers, and an optional seed question / footer
action. Switching scope inserts a visible divider and starts a fresh grounding
window -- the streamer is only ever given the CURRENT scope's turns (so a reply is
grounded on the object at hand), while the full transcript stays visible as
scrollback. Deterministic-first: replies are advisory and grounded by the
caller-supplied system prompt (the core strategist).

Screens also mirror MAJOR migration actions into the panel via
:meth:`AiPanelHandle.post_event` (Start Full Load, Apply schema, Run validation,
Cut over, ...), so the AI window reflects what you do in the UI as a live activity
feed. These events are deterministic (no model call), rendered as distinct timeline
strips, and the most recent ones are folded into the next chat turn as grounding
context -- so the assistant is aware of what the operator just did. Credential-free
and row-data-free (Property 7).
"""

from __future__ import annotations

import inspect
import logging
import threading
import time
from collections import deque
from typing import Callable, Optional

from dsql_migrator.core.assessment_strategist import ObjectGuidanceOutcome
from dsql_migrator.core.models import AiScope, MigrationContext
from dsql_migrator.ui.ai_assist import (
    AI_LATCHING_REASONS,
    AI_UNAVAILABLE,
    ai_availability,
    ai_settings_key,
    ai_unavailable_hint,
)
from dsql_migrator.ui.ai_chat_drawer import (
    MAX_CHAT_INPUT_CHARS,
    ChatStreamer,
    markdown_has_code_block,
    safe_markdown,
    split_markdown_segments,
)
from dsql_migrator.ui.design import (
    AI_ACCENT_BG,
    AI_ACCENT_BORDER,
    AI_ACCENT_BUBBLE_BG,
    AI_ACCENT_COLOR,
    AI_ACCENT_TEXT,
    render_activity_event,
    render_code,
    render_notice,
    render_segmented_bar,
)

_LOGGER = logging.getLogger(__name__)

# Width of the persistent side panel.
#   * AUTO width = viewport × _PANEL_DEFAULT_FRAC, clamped to [_PANEL_MIN_PX,
#     _PANEL_MAX_PX]. Wide enough that an AI conversation -- prose, tables, and
#     multi-line code blocks -- reads comfortably without wrapping every few words,
#     but it does push the main content left, so it's a fraction of the viewport.
#   * The user can override AUTO by DRAGGING the drawer's left edge (see the
#     ``.ai-dba-resizer`` handle). A dragged width is remembered and only re-clamped
#     to the window (leaving at least _PANEL_EDGE_GAP_PX for the Tool UI), so a later
#     window resize never clobbers the width they chose.
_PANEL_MIN_PX = 360  # never crush below this (readability floor)
_PANEL_MAX_PX = 660  # AUTO cap: don't get absurdly wide on a big monitor
_PANEL_DEFAULT_FRAC = 0.3  # AUTO width as a fraction of the viewport
_PANEL_EDGE_GAP_PX = 200  # min space kept for the Tool UI when dragged wide

# Activity-event styling lives in the design system (ACTIVITY_EVENT_STYLE /
# render_activity_event) so the feed shares the app's one Cloudscape palette; the
# ``status`` a caller passes to post_event IS the design-system tone key
# (started / running / success / info / warning / error).

# How many of the most RECENT activity events (session-wide) are folded into a chat
# turn as grounding context, so the assistant is aware of what the operator just did
# in the tool. Kept deliberately SMALL: only the last few actions are relevant to the
# current question, and the point is to bound the text SENT to the model (only useful
# info, nothing excessive). Events are short one-liners; the transcript is trimmed
# separately in the strategist.
_MAX_GROUNDED_EVENTS = 6


class AiPanelHandle:
    """The shell's handle to the persistent AI panel.

    Screens use :meth:`open_scope` to deep-link (a chat scope) and
    :meth:`post_event` to mirror a major action into the activity feed; the header
    toggle uses :meth:`set_visible` / :meth:`toggle`; gating uses :meth:`is_enabled`.
    """

    def __init__(
        self,
        *,
        open_scope: Callable[..., Callable[[str], None]],
        post_event: Callable[..., None],
        set_visible: Callable[[bool], None],
        toggle: Callable[[], None],
        is_enabled: Callable[[], bool],
        is_visible: Callable[[], bool],
        refresh_context: Callable[[], None],
        reset: Callable[[], None],
    ) -> None:
        self.open_scope = open_scope
        self.post_event = post_event
        self.set_visible = set_visible
        self.toggle = toggle
        self.is_enabled = is_enabled
        self.is_visible = is_visible
        # Re-read the "where you are" step context and update the baseline chip (used by
        # the shell when the user navigates, so the step label follows the nav).
        self.refresh_context = refresh_context
        # Wipe the rendered transcript + bookkeeping on Start over (the conversation
        # state itself is cleared in place by SessionConnectionState.clear).
        self.reset = reset


def _panel_css(ui: object) -> None:
    """Register the chat bubble styling once (same tokens as the old drawer)."""
    ui.add_css(  # type: ignore[attr-defined]
        ".dsql-chat-md, .dsql-chat-md * { overflow-wrap: anywhere; "
        "word-break: break-word; max-width: 100%; }"
        ".dsql-chat-md pre, .dsql-chat-md code { white-space: pre-wrap; }"
        ".dsql-chat-md h1, .dsql-chat-md h2, .dsql-chat-md h3, "
        ".dsql-chat-md h4, .dsql-chat-md h5, .dsql-chat-md h6 { "
        "font-weight: 600; line-height: 1.3; margin: 0.5rem 0 0.25rem; }"
        ".dsql-chat-md h1 { font-size: 1.05rem; }"
        ".dsql-chat-md h2 { font-size: 1rem; }"
        ".dsql-chat-md h3, .dsql-chat-md h4, .dsql-chat-md h5, "
        ".dsql-chat-md h6 { font-size: 0.9rem; }"
        ".dsql-chat-user code { background: rgba(255,255,255,0.95); "
        "color: #1e293b; border-radius: 6px; padding: 1px 4px; }"
        ".dsql-chat-md pre { background: #f8fafc; border: 1px solid #e2e8f0; "
        "color: #1e293b; border-radius: 8px; padding: 8px 10px; margin: 4px 0; }"
        # Drag-to-resize handle on the drawer's left edge. A persistent centered grip
        # bar makes the edge discoverable as draggable even before hover; on hover the
        # handle tints and the grip grows + turns the AI accent color (indigo), with an
        # ew-resize cursor throughout.
        ".ai-dba-resizer { position: absolute; left: 0; top: 0; height: 100%; "
        "width: 8px; cursor: ew-resize; z-index: 10; background: transparent; "
        "display: flex; align-items: center; justify-content: center; }"
        ".ai-dba-resizer::before { content: ''; width: 3px; height: 34px; "
        "border-radius: 9999px; background: #cbd5e1; "
        "transition: background 0.15s ease, height 0.15s ease; }"
        ".ai-dba-resizer:hover { background: rgba(99,102,241,0.08); }"
        ".ai-dba-resizer:hover::before { background: #6366f1; height: 48px; }"
    )


def build_ai_panel(
    ui: object,
    *,
    state: object,
    get_context: Optional[Callable[[], MigrationContext]] = None,
    general_streamer_factory: Optional[Callable[[], Optional[ChatStreamer]]] = None,
    on_change: Optional[Callable[[], None]] = None,
    get_progress: Optional[Callable[[], Optional[dict]]] = None,
) -> AiPanelHandle:
    """Build the persistent AI panel once and return its :class:`AiPanelHandle`.

    ``state`` is the session's :class:`~dsql_migrator.ui.session.
    SessionConnectionState`; the panel reads/writes ``state.ai_conversation`` as its
    source of truth (so the transcript + open/closed state survive close/reopen,
    navigation, and refresh) and gates itself on ``state.ai_assist.enabled``. The panel
    deliberately opens on the PREFERENCE alone (not on ``ai_is_usable``) so a user whose
    Bedrock access is denied can still open it and READ why; an authorization-failure
    reply (``AI_LATCHING_REASONS``: ACCESS_DENIED, or MODEL_AGREEMENT_REQUIRED when the
    model's AWS Marketplace agreement is missing) is recorded via
    ``state.set_ai_verified(False, ...)`` so the journey header and the per-step
    affordances stop claiming AI works.
    ``get_context`` (optional) returns the current :class:`MigrationContext` for the
    baseline context chip shown when no object scope is active.
    """
    conversation = state.ai_conversation  # type: ignore[attr-defined]

    # Live (in-memory, NOT persisted) state for the ACTIVE turn machinery: the
    # streamer + footer action are callables that cannot be serialized, so after a
    # browser refresh they are gone (the transcript still restores from the session,
    # and the composer stays disabled until a screen re-activates a scope). The
    # grounding window (`scope_start`) is the index in the transcript where the
    # current scope began -- the streamer is only given messages from there on.
    conv: dict[str, object] = {
        "busy": False,
        "streamer": None,
        "footer_label": None,
        "footer_action": None,
        "footer_visible": None,
        "scope_start": len(conversation.messages),
        # The first message of the current scope, by IDENTITY: its window starts there.
        # An index alone was shifted by a late reply landing before it (another tab of
        # the same session, or a turn still streaming when a new scope opened).
        "scope_first": None,
        # This tab's scope, and the turns it asked and answered there (by identity): its
        # window is those, so another tab's exchange in the shared transcript is not
        # sent with this tab's follow-up.
        "scope_id": None,
        "own": {},
        # The scope THIS tab has open, as an instance: a fresh one each time a scope opens
        # (the same id reopened later included), re-homes to general, or a journey starts
        # over. A send a scope handed out asks only while its instance is still open.
        "scope_token": None,
        # Count of activity events posted while the panel was closed -- shown as a
        # badge on the right-edge reopen tab so an action is noticed even with the
        # panel hidden. Reset to 0 when the panel is opened.
        "unseen": 0,
        # Set by the Stop button to end the in-flight streaming turn early (the
        # streaming tick reads it, keeps the partial reply, and re-enables the composer).
        "stop_requested": False,
        # What the composer was last drawn for (see _sync_ai_enabled); None: not yet.
        "ai_state": None,
        # How many more times the loop timer scrolls to the end (see _settle_scroll).
        "settle": 0,
        # Thread-safe queue of activity events awaiting render. post_event may be
        # called from a BACKGROUND job thread (e.g. an assessment/schema/validation
        # run finishing), and NiceGUI can only build elements safely on the event
        # loop -- so post_event only appends here (+ to the session), and a loop timer
        # (_drain_events) renders them. Mirrors how the streaming tick renders.
        "pending": deque(),
    }
    # Whether the transcript follows new content; the last position the browser reported; and
    # until when (monotonic) a reported end does not count, after the user turned the wheel up.
    _scroll_state: dict[str, float] = {"at_bottom": True, "position": 0.0, "up_until": 0.0}
    # Live progress card (e.g. Full Load) rendered ONCE and updated in place by the
    # progress poller, so the panel is a live monitor without flooding the feed. Holds
    # the element refs + a signature to skip no-op re-renders. Not persisted -- a live
    # UI element; it is re-created from get_progress() after a rebuild if a job is live.
    _live_progress: dict[str, object] = {}

    def _on_scroll(event: object) -> None:
        # Only moving UP leaves the end: a reply that grows moves the end away from a
        # position that did not change, and the transcript has to follow it. At the very end a
        # lower position means that the content shrank.
        position = float(event.vertical_position or 0)  # type: ignore[attr-defined]
        percentage = event.vertical_percentage or 0  # type: ignore[attr-defined]
        moved_up = position < _scroll_state["position"] and percentage < 0.999
        if moved_up:
            _scroll_state["at_bottom"] = False
        elif percentage >= 0.95 and time.monotonic() >= _scroll_state["up_until"]:
            _scroll_state["at_bottom"] = True
        _scroll_state["position"] = position

    def _on_wheel(event: object) -> None:
        # The position alone cannot tell: a scroll to the end that was under way when the user
        # turned the wheel up arrives after it.
        delta = (event.args or {}).get("deltaY") or 0  # type: ignore[attr-defined]
        if delta > 0:
            _scroll_state["up_until"] = 0.0
        elif delta < 0 and _scroll_state["position"] > 0:
            _scroll_state.update(at_bottom=False, up_until=time.monotonic() + 1.0)

    _panel_css(ui)
    drawer = ui.right_drawer(  # type: ignore[attr-defined]
        value=bool(conversation.visible), bordered=True, elevated=False
    ).classes("bg-gray-50 q-pa-none").props(f"width={_PANEL_MAX_PX} :breakpoint=0")

    # Drawer width is driven by Quasar's `width` prop (px-only), which ALSO drives the
    # content push -- so a CSS-only override would desync the drawer from the push.
    # Both the responsive AUTO width and the user's drag therefore go through the prop:
    # the client emits a number, the server clamps it and updates the prop, and Quasar
    # re-sizes the drawer AND the push together.
    #   * ``viewport`` -- last innerWidth the client reported (drives AUTO width).
    #   * ``manual``   -- a width the user dragged to (0 = still AUTO). Once set, it
    #                     wins over AUTO so a window resize won't clobber their choice.
    _width_state: dict[str, float] = {"viewport": 0.0, "manual": 0.0}

    def _apply_width() -> None:
        vp = _width_state["viewport"]
        manual = _width_state["manual"]
        if manual > 0:
            # Honor the dragged width, clamped only to the window so it can't cover the
            # whole app (keep at least _PANEL_EDGE_GAP_PX for the Tool UI).
            hi = (vp - _PANEL_EDGE_GAP_PX) if vp > 0 else manual
            target = manual
        else:
            # AUTO: a fraction of the viewport, capped at the readable default max.
            hi = _PANEL_MAX_PX
            target = (vp * _PANEL_DEFAULT_FRAC) if vp > 0 else _PANEL_MAX_PX
        hi = max(hi, _PANEL_MIN_PX)
        width = int(max(_PANEL_MIN_PX, min(hi, round(target))))
        drawer.props(f"width={width}")  # type: ignore[attr-defined]

    def _on_viewport(event: object) -> None:
        try:
            inner = float(getattr(event, "args", 0) or 0)
        except (TypeError, ValueError):
            return
        if inner > 0:
            _width_state["viewport"] = inner
            _apply_width()

    def _on_drag_resize(event: object) -> None:
        try:
            px = float(getattr(event, "args", 0) or 0)
        except (TypeError, ValueError):
            return
        if px > 0:
            _width_state["manual"] = px
            _apply_width()

    ui.on("ai_dba_drawer_width", _on_viewport, throttle=0.2)  # type: ignore[attr-defined]
    ui.on("ai_dba_drawer_resize", _on_drag_resize, throttle=0.05)  # type: ignore[attr-defined]
    # Run, not injected as a <script> element: the page is built once the browser is
    # connected (G145), when add_body_html inserts the element with insertAdjacentHTML,
    # which a browser never executes -- the drawer kept its build-time width and the drag
    # strip did nothing. ('load' has fired by then; the setTimeout sends the first width.)
    ui.run_javascript(  # type: ignore[attr-defined]
        "(function(){"
        # Report the viewport width (drives the AUTO drawer width) on load + resize.
        "var vp=function(){if(window.emitEvent){"
        "emitEvent('ai_dba_drawer_width', window.innerWidth);}};"
        "window.addEventListener('resize', vp);"
        "window.addEventListener('load', vp);setTimeout(vp, 300);"
        # Drag the drawer's left edge (.ai-dba-resizer) to resize it. Track the drag on
        # `document` (not the 6px strip) so a fast pointer that leaves the strip keeps
        # dragging; throttle emits to ~25fps client-side (+ a final emit on release).
        "var dragging=false,last=0;"
        "var send=function(x){if(window.emitEvent){"
        "emitEvent('ai_dba_drawer_resize', x);}};"
        "document.addEventListener('mousedown', function(e){"
        "if(!(e.target.closest&&e.target.closest('.ai-dba-resizer')))return;"
        "dragging=true;document.body.style.userSelect='none';"
        "document.body.style.cursor='ew-resize';e.preventDefault();});"
        "document.addEventListener('mousemove', function(e){"
        "if(!dragging)return;var now=Date.now();"
        "if(now-last>=40){last=now;send(window.innerWidth-e.clientX);}});"
        "document.addEventListener('mouseup', function(e){"
        "if(!dragging)return;dragging=false;send(window.innerWidth-e.clientX);"
        "document.body.style.userSelect='';document.body.style.cursor='';});"
        "})();"
    )

    with drawer:  # type: ignore[attr-defined]
        # Drag handle pinned to the drawer's left edge (styled in _panel_css). Absolute
        # inside the fixed .q-drawer, so it hugs the left border full-height.
        ui.element("div").classes("ai-dba-resizer")  # type: ignore[attr-defined]
        with ui.column().classes("full-height column no-wrap w-full"):  # type: ignore[attr-defined]
            with ui.row().classes(  # type: ignore[attr-defined]
                "items-center gap-2 no-wrap w-full q-px-md q-py-sm bg-white "
                "border-b border-gray-200"
            ):
                ui.icon("auto_awesome", color=AI_ACCENT_COLOR).classes("text-2xl")  # type: ignore[attr-defined]
                with ui.column().classes("col gap-0 min-w-0"):  # type: ignore[attr-defined]
                    title_label = ui.label("AI DBA").classes(  # type: ignore[attr-defined]
                        "text-base font-semibold leading-tight"
                    )
                    subtitle_label = ui.label("").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-500 ellipsis"
                    )
                # A right-collapsing chevron (not an X): the panel is only HIDDEN, not
                # closed/discarded -- the conversation stays and the right-edge tab (and
                # header button) bring it back. An X read as "end/discard this".
                ui.button(
                    icon="chevron_right", on_click=lambda: _set_visible(False)
                ).props(
                    'flat dense round aria-label="Hide AI DBA"'
                ).tooltip("Hide AI DBA")  # type: ignore[attr-defined]
            # Context chip: what the assistant is grounded on right now.
            chip_label = ui.label("").classes(  # type: ignore[attr-defined]
                f"text-xs {AI_ACCENT_TEXT} {AI_ACCENT_BG} border-b border-{AI_ACCENT_BORDER} "
                "q-px-md q-py-xs w-full ellipsis"
            )
            # PINNED live-monitor slot: a live progress card (e.g. Full Load) renders
            # HERE, above the scroll, so chatting / new events never push it out of view
            # -- it is a monitor, not part of the immutable transcript. Hidden until a
            # job reports progress.
            progress_slot = ui.column().classes(  # type: ignore[attr-defined]
                "w-full q-px-md q-py-sm bg-white border-b border-gray-200 gap-0"
            )
            progress_slot.set_visibility(False)  # type: ignore[attr-defined]
            scroll = ui.scroll_area(on_scroll=_on_scroll).classes(  # type: ignore[attr-defined]
                "col"
            ).style("width: 100%").on("wheel", _on_wheel, args=["deltaY"], throttle=0.1)
            with scroll:  # type: ignore[attr-defined]
                convo = ui.column().classes("w-full gap-3 q-pa-md")  # type: ignore[attr-defined]
            with ui.column().classes(  # type: ignore[attr-defined]
                "w-full q-px-md q-py-sm bg-white border-t border-gray-200 gap-1"
            ):
                # A roomy, multi-line composer (like a real chat window), not a
                # single-line field: a follow-up here is often a pasted DDL/SQL
                # snippet or a few sentences. `autogrow` starts it a few lines tall
                # (min-height -- Quasar forces rows=1 under autogrow, so the starting
                # height has to come from CSS) and GROWS it with what you type, capped
                # at max-height so a long paste scrolls inside the box (Quasar switches
                # the textarea to overflow:auto once content exceeds max-height) rather
                # than pushing the send button off-screen. `items-end` keeps the round
                # send button pinned to the bottom-right corner as the box grows.
                with ui.row().classes("items-end gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                    chat_input = (  # type: ignore[attr-defined]
                        ui.textarea(placeholder="Ask about this migration…")
                        .props(
                            f"outlined autogrow maxlength={MAX_CHAT_INPUT_CHARS} "
                            'input-style="min-height: 4.5rem; max-height: 35vh; '
                            'font-size: 0.875rem"'
                        )
                        .classes("col")
                    )
                    send_btn = ui.button(icon="send").props(  # type: ignore[attr-defined]
                        f"round dense color={AI_ACCENT_COLOR} aria-label=Send"
                    ).tooltip("Send  (Shift+Enter for a new line)")
                    # Shown only WHILE a reply is streaming (see _apply_composer_state):
                    # stops the turn, keeping whatever text arrived so far.
                    stop_btn = ui.button(icon="stop").props(  # type: ignore[attr-defined]
                        'round dense color=grey-7 aria-label="Stop generating"'
                    ).tooltip("Stop generating")
                    stop_btn.set_visibility(False)  # type: ignore[attr-defined]
                with ui.row().classes(  # type: ignore[attr-defined]
                    "items-center justify-between no-wrap w-full gap-2"
                ):
                    composer_hint = ui.label("").classes("text-xs text-gray-400 col")  # type: ignore[attr-defined]
                    # A live character counter that appears only as you near the cap
                    # (Cloudscape style), turning red at the limit. Hidden otherwise so
                    # it does not clutter the composer.
                    char_counter = ui.label("").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-400 no-wrap"
                    )
                    char_counter.set_visibility(False)  # type: ignore[attr-defined]
                # The Bedrock model currently answering, shown persistently under the
                # composer as a labeled indigo CHIP (not faint gray text) so it is easy
                # to spot. The per-reply "Generated by model X" is retrospective; this
                # tells you up front which model you are talking to. Reads the live
                # AI-assist config on build and on every open.
                model_row = ui.row().classes(  # type: ignore[attr-defined]
                    "items-center gap-1.5 no-wrap self-start rounded "
                    f"{AI_ACCENT_BG} border border-{AI_ACCENT_BORDER} "
                    "q-px-sm q-py-xs max-w-full"
                )
                with model_row:  # type: ignore[attr-defined]
                    ui.icon("smart_toy", color=AI_ACCENT_COLOR).classes("text-sm")  # type: ignore[attr-defined]
                    ui.label("Model").classes(  # type: ignore[attr-defined]
                        f"text-xs font-semibold {AI_ACCENT_TEXT} no-wrap"
                    )
                    model_value = ui.label("").classes(  # type: ignore[attr-defined]
                        f"text-xs {AI_ACCENT_TEXT} ellipsis"
                    )

    # Collapsed-state affordance: a small tab pinned to the RIGHT EDGE so that, when
    # the panel is closed, there is a VISIBLE way to reopen it (not only the header
    # button). Shown only while the panel is closed AND AI is enabled; hidden when the
    # panel is open (the drawer would cover it) or AI is off.
    reopen_tab = (
        ui.button("AI DBA", icon="auto_awesome", on_click=lambda: _set_visible(True))  # type: ignore[attr-defined]
        .props(f"dense color={AI_ACCENT_COLOR} no-caps")
        .style(
            "position: fixed; right: 0; top: 50%; transform: translateY(-50%); "
            "z-index: 2000; border-top-right-radius: 0; border-bottom-right-radius: 0; "
            "min-width: 0; padding: 12px 6px; box-shadow: -2px 0 8px rgba(0,0,0,0.15);"
        )
        .tooltip("Open AI DBA")
    )
    # Unseen-activity badge on the reopen tab: when the panel is closed and a major
    # action posts an event, this shows the count so the action is noticed.
    with reopen_tab:  # type: ignore[attr-defined]
        unseen_badge = ui.badge("").props("floating color=red rounded")  # type: ignore[attr-defined]
    unseen_badge.set_visibility(False)  # type: ignore[attr-defined]

    def _sync_reopen_tab() -> None:
        enabled = bool(getattr(state.ai_assist, "enabled", False))  # type: ignore[attr-defined]
        collapsed = (not conversation.visible) and enabled
        try:
            reopen_tab.set_visibility(collapsed)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        unseen = int(conv.get("unseen", 0) or 0)
        try:
            if collapsed and unseen > 0:
                unseen_badge.set_text(str(unseen) if unseen < 100 else "99+")  # type: ignore[attr-defined]
                unseen_badge.set_visibility(True)  # type: ignore[attr-defined]
            else:
                unseen_badge.set_visibility(False)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    # --- helpers ----------------------------------------------------------------

    def _baseline_chip() -> str:
        """The context chip when no object scope is active (where you are)."""
        if get_context is None:
            return ""
        try:
            ctx = get_context()
        except Exception:  # noqa: BLE001 - a bad context must never break the panel
            return ""
        bits = [b for b in (ctx.current_step, ctx.migration_type) if b]
        return "  ·  ".join(bits)

    def _ensure_general_scope() -> None:
        """Guarantee the composer has a usable streamer, activating the GENERAL
        (whole-migration) "ask anything" scope when nothing live is set.

        The general streamer is grounded on the current MigrationContext and carries
        the same domain guardrail as the per-object chats (migration-only, declines
        off-topic).

        A LIVE scope of any kind (general or a screen deep-link) is left untouched. But
        when there is NO live streamer -- which is the state after a fresh build /
        browser refresh / app restart, because ``conv`` is re-created with
        ``streamer=None`` even though the session restored an active scope -- we
        activate the general streamer so the panel is usable. A restored SCREEN scope's
        streamer is a closure that cannot be reconstructed here, so rather than leave
        the composer permanently dead (the panel would replay the transcript and render
        new activity events, e.g. "Moved to the Data Migration step", but the input
        would stay disabled), we re-home a stale screen scope to the general scope. The
        user can re-deep-link the object from its screen to re-ground on it.
        """
        if general_streamer_factory is None:
            return
        if conv["streamer"] is not None:
            return  # a scope (general or a screen deep-link) is already live -- keep it
        streamer = general_streamer_factory()
        if streamer is None:
            return
        conv["streamer"] = streamer
        active = conversation.active_scope
        if active is None or active.scope_id != "general" or conv.get("scope_id") != "general":
            # No scope, or a stale (non-reconstructable) screen scope -> (re)home general:
            # a new instance, so a send the old scope handed out never asks here.
            conv["scope_token"] = object()
        if active is None or active.scope_id != "general":
            # No scope, or a stale (non-reconstructable) screen scope -> (re)home general.
            conversation.active_scope = AiScope(
                scope_id="general", title="AI DBA", chip=_baseline_chip()
            )
            conv["scope_start"] = len(conversation.messages)
            conv["scope_first"] = None
        conv["scope_id"] = "general"
        try:
            title_label.set_text("AI DBA")  # type: ignore[attr-defined]
            subtitle_label.set_text("")  # type: ignore[attr-defined]
            chip_label.set_text(_baseline_chip())  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    def _apply_composer_state() -> None:
        # No per-conversation turn CAP: the guardrail is domain-scoping (the system
        # prompt keeps replies to this migration and declines off-topic) + a bounded
        # CONTEXT (the strategist trims the transcript to a char budget per call, so
        # cost stays bounded no matter how long the chat runs) -- not an arbitrary
        # "10 questions" wall. The composer is enabled whenever a streamer is active
        # and no turn is in flight.
        # AI Assist can be turned OFF on Connect mid-session; the composer must go dead
        # immediately so no further Bedrock turn (and no cost) is possible, regardless
        # of whether a streamer is still set from when it was on.
        ai_on = is_enabled()
        enabled = ai_on and (not conv["busy"]) and conv["streamer"] is not None
        for el in (chat_input, send_btn):
            try:
                el.set_enabled(enabled)  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
        # The Stop button replaces Send while a reply is streaming.
        try:
            stop_btn.set_visibility(bool(conv["busy"]))  # type: ignore[attr-defined]
            send_btn.set_visibility(not bool(conv["busy"]))  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        try:
            if not ai_on:
                composer_hint.set_text(  # type: ignore[attr-defined]
                    "AI Assist is off — enable it on the Connect screen to use AI DBA."
                )
            elif ai_availability(state) == AI_UNAVAILABLE:
                # AI is ON but Bedrock refused: say WHY and what to do. Telling this user
                # to "enable AI Assist" (it is already on) or leaving the hint blank sent
                # them to a dead end. The composer stays usable on purpose -- retrying
                # after the fix (re-authenticating, granting the permission, or accepting
                # the model's agreement) is how the denial gets cleared.
                composer_hint.set_text(  # type: ignore[attr-defined]
                    ai_unavailable_hint(state)
                )
            elif conv["streamer"] is None:
                composer_hint.set_text(  # type: ignore[attr-defined]
                    "Open AI from a step (e.g. an object's AI Assist) to start or "
                    "continue a conversation."
                )
            else:
                composer_hint.set_text("")  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    def _set_busy(busy: bool) -> None:
        conv["busy"] = busy
        _apply_composer_state()

    def _sync_ai_enabled() -> None:
        # Reactive cost-safety: if AI Assist was turned OFF on Connect while the panel
        # still holds a live streamer (from when it was on), drop the streamer so no
        # further Bedrock turn can fire, and re-disable the composer. Cheap; called from
        # the loop timer.
        if not is_enabled() and conv["streamer"] is not None:
            conv["streamer"] = None
            conv["busy"] = False
        # ...and the other way: AI turned on, or its access verified after a denial, while the
        # panel is open. The composer and its hint follow without a reload.
        ai_state = (ai_availability(state), ai_unavailable_hint(state))
        if ai_state != conv["ai_state"]:
            conv["ai_state"] = ai_state
            if bool(conversation.visible):
                _ensure_general_scope()
            _apply_composer_state()
            _refresh_model_line()

    def _notify_change() -> None:
        # Persist the session (the callback is dirty-checked, so this is cheap) so the
        # transcript survives an unexpected app restart. ONLY call from the event loop
        # (turn completion / drain timer / visibility toggle) -- never a job thread.
        if on_change is None:
            return
        try:
            on_change()
        except Exception:  # noqa: BLE001 - persistence is best-effort, never break UI
            pass

    def _refresh_model_line() -> None:
        """Update the connected-model chip under the composer (hidden when AI is off)."""
        try:
            cfg = state.ai_assist  # type: ignore[attr-defined]
            model_id = str(getattr(cfg, "model_id", "") or "")
            if not bool(getattr(cfg, "enabled", False)) or not model_id:
                model_row.set_visibility(False)  # type: ignore[attr-defined]
                return
            region = str(getattr(cfg, "region", "") or "")
            model_value.set_text(  # type: ignore[attr-defined]
                f"{model_id}  ·  {region}" if region else model_id
            )
            model_row.set_visibility(True)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    def _update_counter() -> None:
        """Show a character counter as the composer nears the per-message cap."""
        try:
            n = len(str(getattr(chat_input, "value", "") or ""))
        except Exception:  # noqa: BLE001
            return
        try:
            if n >= int(MAX_CHAT_INPUT_CHARS * 0.8):
                char_counter.set_text(f"{n}/{MAX_CHAT_INPUT_CHARS}")  # type: ignore[attr-defined]
                char_counter.set_visibility(True)  # type: ignore[attr-defined]
                if n >= MAX_CHAT_INPUT_CHARS:
                    char_counter.classes(add="text-red-600", remove="text-gray-400")  # type: ignore[attr-defined]
                else:
                    char_counter.classes(add="text-gray-400", remove="text-red-600")  # type: ignore[attr-defined]
            else:
                char_counter.set_visibility(False)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    def _set_visible(visible: bool) -> None:
        # Opening with no object scope -> activate the general "ask anything about
        # this migration" streamer so the composer is immediately usable.
        if visible:
            _ensure_general_scope()
            conv["unseen"] = 0  # opening the panel clears the unseen-activity badge
            _refresh_model_line()  # the connected model may have changed since build
        conversation.visible = bool(visible)
        try:
            (drawer.show if visible else drawer.hide)()  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            try:
                drawer.value = bool(visible)  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
        _sync_reopen_tab()
        _apply_composer_state()
        _notify_change()  # persist open/closed state (reopens where left after restart)

    def _autoscroll(force: bool = False) -> None:
        if not force and not _scroll_state.get("at_bottom", True):
            return
        conv["settle"] = 2
        _scroll_to_end()

    def _settle_scroll() -> None:
        # The browser measures the end before it has laid out what was just added, so the
        # loop timer scrolls again after it.
        if conv["settle"]:
            conv["settle"] = int(conv["settle"]) - 1  # type: ignore[call-overload]
            if _scroll_state["at_bottom"]:
                _scroll_to_end()

    def _scroll_to_end() -> None:
        try:
            # Not animated: a reply scrolls 8 times a second, and an animation that never
            # ends takes a user who scrolls up back to the end.
            scroll.scroll_to(percent=1.0)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass

    def _divider(text: str) -> None:
        with convo:  # type: ignore[attr-defined]
            with ui.row().classes("items-center gap-2 w-full q-my-xs"):  # type: ignore[attr-defined]
                ui.element("div").classes("col border-t border-gray-200")  # type: ignore[attr-defined]
                ui.label(text).classes(  # type: ignore[attr-defined]
                    "text-xs text-gray-400 no-wrap"
                )
                ui.element("div").classes("col border-t border-gray-200")  # type: ignore[attr-defined]

    def _render_assessment_event(text: str, data: dict) -> None:
        """A compact VISUAL for a completed assessment: a short headline + a
        proportional Automatic/Review needed/Unsupported bar + a count legend (no wall of
        text). ``text`` remains the plain grounding line the AI sees."""
        total = int(data.get("total", 0) or 0)
        conflicts = int(data.get("conflicts", 0) or 0)
        with convo:  # type: ignore[attr-defined]
            with ui.card().classes(  # type: ignore[attr-defined]
                "w-full bg-white border border-gray-200 rounded-md !shadow-none "
                "q-pa-sm gap-2"
            ):
                with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon("fact_check", color=AI_ACCENT_COLOR).classes("text-base")  # type: ignore[attr-defined]
                    ui.label(  # type: ignore[attr-defined]
                        f"Assessment complete — {total} object"
                        + ("" if total == 1 else "s")
                    ).classes("text-xs font-semibold text-gray-800")
                render_segmented_bar(
                    ui,
                    segments=[
                        ("Automatic", int(data.get("auto", 0) or 0), "ok"),
                        ("Review needed", int(data.get("manual", 0) or 0), "warning"),
                        ("Unsupported", int(data.get("unsupported", 0) or 0), "bad"),
                    ],
                )
                if conflicts:
                    ui.label(  # type: ignore[attr-defined]
                        f"{conflicts} object" + ("" if conflicts == 1 else "s")
                        + " already exist on the target"
                    ).classes("text-xs text-gray-500")

    def _render_conversion_event(text: str, data: dict) -> None:
        """A compact VISUAL for a completed Schema Conversion: a headline + a
        Converted / Re-create by hand / Not supported breakdown bar + a note naming the
        source objects this tool does not migrate. Aurora DSQL supports triggers and
        SQL / PL/pgSQL routines, so those are re-created by hand (amber), a PostgreSQL
        TRUNCATE trigger as a statement-level DELETE trigger that acts only on the deletes
        that empty the table; an event, or a PostgreSQL aggregate / window function or
        routine in another language, has no Aurora DSQL form (red). ``text`` stays the plain grounding line the AI sees. An event stored
        before ``unsupported_routines``, ``truncate_triggers`` or ``off_triggers`` existed
        reads it as 0. A trigger that is disabled or replica-only on the source is named
        as one to leave out, not counted in the bar."""
        converted = int(data.get("converted", 0) or 0)
        triggers = int(data.get("triggers", 0) or 0)
        truncate_triggers = int(data.get("truncate_triggers", 0) or 0)
        off_triggers = int(data.get("off_triggers", 0) or 0)
        routines = int(data.get("routines", 0) or 0)
        unsupported_routines = int(data.get("unsupported_routines", 0) or 0)
        events = int(data.get("events", 0) or 0)
        recreated = triggers + truncate_triggers + routines
        unsupported = unsupported_routines + events
        with convo:  # type: ignore[attr-defined]
            with ui.card().classes(  # type: ignore[attr-defined]
                "w-full bg-white border border-gray-200 rounded-md !shadow-none "
                "q-pa-sm gap-2"
            ):
                with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon("transform", color=AI_ACCENT_COLOR).classes("text-base")  # type: ignore[attr-defined]
                    ui.label(  # type: ignore[attr-defined]
                        f"Schema conversion — DDL generated for {converted} object"
                        + ("" if converted == 1 else "s")
                    ).classes("text-xs font-semibold text-gray-800")
                render_segmented_bar(
                    ui,
                    segments=[
                        ("Converted", converted, "ok"),
                        ("Re-create by hand", recreated, "warning"),
                        ("Not supported", unsupported, "bad"),
                    ],
                )
                # "Generate" only produces the target DDL to review -- nothing is written
                # to Aurora DSQL until Apply. Say so, so "generated" isn't read as "done".
                ui.label(  # type: ignore[attr-defined]
                    "Preview only — nothing is applied to Aurora DSQL until you Apply."
                ).classes("text-xs text-gray-500")
                if recreated or unsupported or off_triggers:
                    _parts = []
                    if triggers:
                        _parts.append(f"{triggers} trigger(s)")
                    if truncate_triggers:
                        _parts.append(f"{truncate_triggers} TRUNCATE trigger(s)")
                    if off_triggers:
                        _parts.append(f"{off_triggers} disabled or replica-only trigger(s)")
                    if routines:
                        _parts.append(f"{routines} routine(s)")
                    if unsupported_routines:
                        _parts.append(
                            f"{unsupported_routines} routine(s) with no Aurora DSQL form"
                        )
                    if events:
                        _parts.append(f"{events} event(s)")
                    _note = "Not migrated by this tool: " + ", ".join(_parts) + "."
                    _timing = (
                        ", a trigger only after the data load (at cut over for a CDC "
                        "migration)."
                    )
                    if triggers or routines:
                        _kinds = " and ".join(
                            noun for noun, count in (
                                ("triggers", triggers), ("routines", routines)
                            ) if count
                        )
                        _note += f" Re-create the {_kinds} on Aurora DSQL by hand" + (
                            _timing if triggers else "."
                        )
                    if truncate_triggers:
                        # The trigger timing is given once: here when no plain trigger
                        # gave it above.
                        _note += (
                            " Aurora DSQL has no TRUNCATE: put a TRUNCATE trigger's logic "
                            "in a statement-level DELETE trigger"
                            + ("." if triggers else _timing)
                            + " Make that DELETE trigger act only on the deletes that "
                            "empty the table, as it fires on every DELETE. A TRUNCATE "
                            "trigger that also fires on other events is re-created for them "
                            "without OR TRUNCATE; one that only refuses TRUNCATE needs no "
                            "replacement."
                        )
                    if off_triggers:
                        _note += (
                            " Leave out a trigger that is disabled or replica-only on the "
                            "source."
                        )
                    if unsupported_routines:
                        _note += (
                            " Aggregates, window functions and routines in other "
                            "languages have no Aurora DSQL form."
                        )
                    if events:
                        _note += " Move the events to an external scheduler."
                    ui.label(_note).classes("text-xs text-gray-500")  # type: ignore[attr-defined]

    def _render_apply_event(text: str, data: dict) -> None:
        """A compact VISUAL for a completed schema APPLY: a headline + a
        Created / Skipped / Failed breakdown bar, and (on failure) the names of the
        objects that failed. ``text`` stays the plain grounding line the AI sees."""
        created = int(data.get("created", 0) or 0)
        skipped = int(data.get("skipped", 0) or 0)
        failed = int(data.get("failed", 0) or 0)
        total = int(data.get("total", 0) or 0)
        with convo:  # type: ignore[attr-defined]
            with ui.card().classes(  # type: ignore[attr-defined]
                "w-full bg-white border border-gray-200 rounded-md !shadow-none "
                "q-pa-sm gap-2"
            ):
                with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                    ui.icon(  # type: ignore[attr-defined]
                        "error" if failed else "check_circle",
                        color="red-6" if failed else "green-6",
                    ).classes("text-base")
                    ui.label(  # type: ignore[attr-defined]
                        f"Schema apply — {created + skipped} of {total} applied"
                        + (f", {failed} failed" if failed else "")
                    ).classes("text-xs font-semibold text-gray-800")
                render_segmented_bar(
                    ui,
                    segments=[
                        ("Created", created, "ok"),
                        ("Skipped", skipped, "neutral"),
                        ("Failed", failed, "bad"),
                    ],
                )
                if failed:
                    _names = list(data.get("failed_objects") or [])
                    _listed = ", ".join(_names[:5])
                    _more = f", +{len(_names) - 5} more" if len(_names) > 5 else ""
                    ui.label(  # type: ignore[attr-defined]
                        (f"Failed: {_listed}{_more}. " if _listed else "")
                        + "Ask AI DBA about a failed object to fix it."
                    ).classes("text-xs text-gray-500")

    def _render_or_update_progress(data: dict) -> None:
        """Create (once) or update-in-place a LIVE progress card, so the panel is a
        real-time monitor (e.g. Full Load) without one feed entry per table.

        ``data``: ``label`` (str), ``running`` (bool), ``total``/``done``/``failed``
        (int), ``rows`` (int), ``failed_objects`` (list[str], bounded). Deduped by a
        signature so an unchanged poll tick is a no-op (no flicker)."""
        label = str(data.get("label", "Full Load") or "Full Load")
        running = bool(data.get("running", False))
        total = int(data.get("total", 0) or 0)
        done = int(data.get("done", 0) or 0)
        failed = int(data.get("failed", 0) or 0)
        rows = int(data.get("rows", 0) or 0)
        names = [str(n) for n in (data.get("failed_objects") or [])][:20]
        pending = max(0, total - done - failed)
        sig = (label, running, total, done, failed, rows, tuple(names))
        if _live_progress.get("sig") == sig:
            return  # nothing changed since the last poll tick

        def _headline() -> str:
            head = f"{label}{'' if running else ' complete'} — {done}/{total} tables"
            if failed:
                head += f" · {failed} failed"
            if rows:
                head += f" · {rows:,} rows"
            return head

        def _failed_text() -> str:
            if not names:
                return ""
            shown = ", ".join(names[:5])
            more = f", +{len(names) - 5} more" if len(names) > 5 else ""
            return f"Failed: {shown}{more}. Ask AI DBA about a failed table to fix it."

        if not _live_progress.get("card"):
            # Render into the PINNED slot above the scroll (not convo), so chatting /
            # new events never push the monitor out of view.
            progress_slot.set_visibility(True)  # type: ignore[attr-defined]
            with progress_slot:  # type: ignore[attr-defined]
                card = ui.card().classes(  # type: ignore[attr-defined]
                    "w-full bg-white border border-gray-200 rounded-md !shadow-none "
                    "q-pa-sm gap-2"
                )
                with card:  # type: ignore[attr-defined]
                    with ui.row().classes("items-center gap-2 no-wrap"):  # type: ignore[attr-defined]
                        spinner = ui.spinner(size="sm", color=AI_ACCENT_COLOR)  # type: ignore[attr-defined]
                        ok_icon = ui.icon("check_circle", color="green-6").classes("text-base")  # type: ignore[attr-defined]
                        err_icon = ui.icon("error", color="red-6").classes("text-base")  # type: ignore[attr-defined]
                        head = ui.label("").classes(  # type: ignore[attr-defined]
                            "text-xs font-semibold text-gray-800"
                        )
                    bar_box = ui.column().classes("w-full gap-0")  # type: ignore[attr-defined]
                    # Throughput / ETA line (rows-per-second + time remaining) while a
                    # load is in flight; hidden when there is nothing meaningful to show.
                    meta_lbl = ui.label("").classes("text-xs text-gray-500")  # type: ignore[attr-defined]
                    failed_lbl = ui.label("").classes("text-xs text-gray-500")  # type: ignore[attr-defined]
            _live_progress.update(
                card=card, spinner=spinner, ok_icon=ok_icon, err_icon=err_icon,
                head=head, bar_box=bar_box, meta_lbl=meta_lbl, failed_lbl=failed_lbl,
            )

        head = _live_progress["head"]
        head.set_text(_headline())  # type: ignore[union-attr]
        _live_progress["spinner"].set_visibility(running)  # type: ignore[union-attr]
        _live_progress["ok_icon"].set_visibility(not running and failed == 0)  # type: ignore[union-attr]
        _live_progress["err_icon"].set_visibility(not running and failed > 0)  # type: ignore[union-attr]
        bar_box = _live_progress["bar_box"]
        try:
            bar_box.clear()  # type: ignore[union-attr]
            with bar_box:  # type: ignore[attr-defined]
                render_segmented_bar(
                    ui,
                    segments=[
                        ("Done", done, "ok"),
                        ("Failed", failed, "bad"),
                        ("Pending", pending, "neutral"),
                    ],
                )
        except Exception:  # noqa: BLE001 - a bad bar must never break the panel
            pass
        # Throughput / ETA: rows-per-second + time remaining while loading; total
        # elapsed once finished. Provider supplies pre-formatted, credential-free values.
        _rate = data.get("rows_per_sec")
        _eta = str(data.get("eta", "") or "")
        _meta_bits: list[str] = []
        if running and isinstance(_rate, (int, float)) and _rate > 0:
            _meta_bits.append(f"{int(_rate):,} rows/s")
        if _eta:
            _meta_bits.append(_eta)
        _meta = "  ·  ".join(_meta_bits)
        _live_progress["meta_lbl"].set_text(_meta)  # type: ignore[union-attr]
        _live_progress["meta_lbl"].set_visibility(bool(_meta))  # type: ignore[union-attr]
        _fl = _failed_text()
        _live_progress["failed_lbl"].set_text(_fl)  # type: ignore[union-attr]
        _live_progress["failed_lbl"].set_visibility(bool(_fl))  # type: ignore[union-attr]
        _live_progress["sig"] = sig

    def _poll_progress() -> None:
        """Loop timer: pull the current progress snapshot from ``get_progress`` and
        drive the live card. No-op when no provider is wired or no job is active."""
        if get_progress is None or not is_enabled():
            return
        try:
            data = get_progress()
        except Exception:  # noqa: BLE001 - a bad provider must never break the panel
            return
        if isinstance(data, dict):
            try:
                _render_or_update_progress(data)
            except Exception:  # noqa: BLE001
                pass

    def _event_entry(
        text: str, status: str = "info", kind: str = "", data: object = None
    ) -> None:
        """Render one activity event. A known ``kind`` with structured ``data`` gets a
        custom VISUAL (e.g. the assessment / conversion breakdown bar); everything else
        renders as the design system's tinted timeline chip, distinct from the bubbles."""
        if kind == "assessment" and isinstance(data, dict):
            _render_assessment_event(text, data)
            return
        if kind == "conversion" and isinstance(data, dict):
            _render_conversion_event(text, data)
            return
        if kind == "apply" and isinstance(data, dict):
            _render_apply_event(text, data)
            return
        with convo:  # type: ignore[attr-defined]
            render_activity_event(ui, text, tone=status)

    def _user_bubble(text: str) -> None:
        with convo:  # type: ignore[attr-defined]
            with ui.row().classes("w-full justify-end"):  # type: ignore[attr-defined]
                has_code = "```" in text
                if has_code:
                    classes = (
                        f"text-sm text-gray-800 {AI_ACCENT_BG} border "
                        f"border-{AI_ACCENT_BORDER} "
                        "rounded-2xl rounded-tr-sm px-3 py-2 dsql-chat-md"
                    )
                    style = "max-width: 92%; overflow-wrap: anywhere"
                else:
                    classes = (
                        f"text-sm text-white {AI_ACCENT_BUBBLE_BG} rounded-2xl "
                        "rounded-tr-sm px-3 py-2 dsql-chat-md dsql-chat-user"
                    )
                    style = "max-width: 85%; overflow-wrap: anywhere"
                ui.markdown(safe_markdown(text)).classes(classes).style(style)  # type: ignore[attr-defined]

    def _assistant_bubble_final(markdown: str, *, model_id: str = "") -> None:
        """Render a FINISHED assistant reply (used by replay + on turn completion)."""
        with convo:  # type: ignore[attr-defined]
            # No leading avatar icon: the reply is a full-width card so the answer uses
            # the panel's whole width. The icon column only ate horizontal space and
            # narrowed every reply.
            with ui.column().classes("w-full gap-1 min-w-0"):  # type: ignore[attr-defined]
                bubble = ui.card().classes(  # type: ignore[attr-defined]
                    "w-full bg-white border border-gray-200 rounded-2xl "
                    "!shadow-none q-pa-md"
                )
                with bubble:  # type: ignore[attr-defined]
                    if markdown_has_code_block(markdown):
                        for kind, body, lang in split_markdown_segments(markdown):
                            if kind == "code":
                                render_code(
                                    ui, body.rstrip("\n"), language=lang or None
                                ).classes("w-full dsql-chat-md")
                            elif body.strip():
                                ui.markdown(safe_markdown(body)).classes(  # type: ignore[attr-defined]
                                    "text-sm w-full dsql-chat-md"
                                )
                    else:
                        ui.markdown(safe_markdown(markdown)).classes(  # type: ignore[attr-defined]
                            "text-sm w-full dsql-chat-md"
                        )
                if model_id:
                    ui.label(f"Generated by model {model_id}").classes(  # type: ignore[attr-defined]
                        "text-xs text-gray-400"
                    )

    def _replay() -> None:
        """Rebuild the transcript UI from the session (survives refresh/reconnect)."""
        for entry in conversation.messages:
            role = (entry or {}).get("role")
            text = (entry or {}).get("text", "")
            if role == "user":
                _user_bubble(text)
            elif role == "assistant":
                _assistant_bubble_final(text)
            elif role == "event":
                _event_entry(
                    text,
                    str((entry or {}).get("status", "info")),
                    kind=str((entry or {}).get("kind", "")),
                    data=(entry or {}).get("data"),
                )

    def _drain_events() -> None:
        """Render any events queued by ``post_event`` -- runs ON THE LOOP (a timer), so
        it is safe to build NiceGUI elements here even though post_event may have been
        called from a background job thread. Also bumps the unseen-badge when closed."""
        # Cheap reactivity: notice an AI-Assist toggle-OFF and inert the composer so a
        # disabled feature can never bill the user (runs every tick, before the queue).
        _sync_ai_enabled()
        _settle_scroll()
        queue = conv.get("pending")
        if not queue:
            return
        rendered = False
        while True:
            try:
                text, status, kind, data = queue.popleft()  # type: ignore[union-attr]
            except IndexError:
                break
            try:
                _event_entry(text, status, kind=kind, data=data)
            except Exception:  # noqa: BLE001 - a bad event must not break the panel
                pass
            if not conversation.visible:
                conv["unseen"] = int(conv.get("unseen", 0) or 0) + 1
            rendered = True
        if rendered:
            _sync_reopen_tab()
            _autoscroll()
            _notify_change()  # persist the newly-recorded events (crash-durable)

    def _index_of(message: object) -> "Optional[int]":
        """Where ``message`` (this very object) is in the shared transcript."""
        return next(
            (i for i, m in enumerate(conversation.messages) if m is message), None
        )

    def _window_start() -> int:
        """Where the current scope's window starts in the shared transcript."""
        first = conv.get("scope_first")
        at = _index_of(first) if first is not None else None
        if at is not None:
            return at
        return min(int(conv["scope_start"]), len(conversation.messages))  # type: ignore[arg-type]

    def _land_reply(message: dict, asked_scope: "Optional[str]", question: object) -> None:
        """Record a reply in the scope it was asked in: right after its own question when
        another scope opened while it streamed (in that scope's window it was the first
        turn, so the next question there was sent with another object's answer, an
        assistant turn first), else at the end. Placed by the question's identity, never
        by an index another tab or a late reply could have shifted."""
        active = conversation.active_scope
        at = _index_of(question)
        if at is None:
            # Its question is gone (Start over in another tab of this session): the reply
            # belongs to a journey that no longer exists, so it is not recorded.
            return
        if asked_scope is not None and (active is None or active.scope_id != asked_scope):
            conversation.messages.insert(at + 1, message)
            if at + 1 <= int(conv["scope_start"]):  # type: ignore[arg-type]
                conv["scope_start"] = int(conv["scope_start"]) + 1  # type: ignore[arg-type]
        else:
            conversation.messages.append(message)
        own = conv["own"]
        own[id(message)] = message  # type: ignore[index]

    def _not_sent(ai_off: bool = False) -> None:
        try:
            ui.notify(  # type: ignore[attr-defined]
                "Not sent to the AI DBA: AI Assist is off. Turn it on on the Connect screen, "
                "then open that chat again and repeat the request there."
                if ai_off
                else "Not sent to the AI DBA: the chat it was for is no longer open. Open "
                "that chat again and repeat the request there.",
                type="info",
            )
        except Exception:  # noqa: BLE001
            pass

    def _queue_ask(token: object, text: str) -> None:
        """Queue a question to ask when the running turn ends -- once: the same ask queued
        again for the same instance (a second 'What's next?' click while a reply streams,
        before its question shows) is one turn, never a second identical briefing."""
        queue = conv.setdefault("pending_asks", [])
        if (token, text) not in queue:  # type: ignore[operator]
            queue.append((token, text))  # type: ignore[union-attr]

    def _run_pending_seed() -> None:
        """Ask the next question queued while a turn was running (first in, first out) --
        if its scope instance is still THIS tab's; one whose chat closed meanwhile is
        dropped with a notice, never asked in another thread."""
        queue = conv.setdefault("pending_asks", [])
        while queue:
            token, text = queue.pop(0)  # type: ignore[union-attr]
            if conv.get("scope_token") is token:
                _run_turn(str(text), token=token)
                return
            _not_sent()

    def _run_turn(user_text: str, token: object = None) -> None:
        text = (user_text or "").strip()
        if not text:
            return
        if token is not None and conv.get("scope_token") is not token:
            # Asked for a scope this tab no longer has open -- a re-test that finished
            # after the operator opened another scope (or the same one again, in a new
            # window), re-homed to general, or started over: never asked in the wrong
            # thread.
            _not_sent()
            return
        if not is_enabled():
            # AI Assist was turned off (Connect) after this scope was opened. NEVER call
            # the model -- that would bill the user for a disabled feature. Inert the
            # composer instead of running the turn.
            conv["streamer"] = None
            _apply_composer_state()
        streamer = conv["streamer"]
        if streamer is None:
            if token is not None:
                # A programmatic ask (a re-test, a queued question) is never dropped silently:
                # its chat can no longer ask -- AI Assist is off, or its streamer went with it
                # -- and neither can a question queued behind it.
                conv["pending_asks"] = []
                _not_sent(ai_off=not is_enabled())
            return
        if conv["busy"]:
            # A question asked while a turn streams (the composer guards itself, so this
            # is a programmatic ask: a 'What's next?' re-run) is asked when the turn
            # ends, in the scope it was asked for -- never dropped, never run beside it.
            target = token if token is not None else conv.get("scope_token")
            if target is not None:
                _queue_ask(target, text)
            return
        conv["stop_requested"] = False  # clear any stale flag from a prior turn
        # The settings this reply is sent with, BY VALUE (G20): the switch, model, region
        # and AWS profile stay editable while it streams, so its outcome may latch -- or
        # clear -- the session's AI verdict only if they still hold when it arrives.
        sent_with = ai_settings_key(state)
        # The scope this turn is asked in -- this tab's own, not whichever another tab of
        # the session opened last: its reply belongs there, even when another object's
        # AI button opened a new scope while it streamed.
        asked_scope = conv.get("scope_id") or getattr(conversation.active_scope, "scope_id", None)
        _set_busy(True)
        question = {"role": "user", "text": text}
        conversation.messages.append(question)
        own = conv["own"]
        own[id(question)] = question  # type: ignore[index]
        if conv.get("scope_first") is None or _index_of(conv.get("scope_first")) is None:
            conv["scope_first"] = question
        # Ground the streamer on the CURRENT scope only: send the turns since this
        # scope began, not the whole cross-scope scrollback.
        scope_start = _window_start()
        # The model only ever sees user/assistant TURNS within the current scope's
        # window (the streamer maps any other role to "user", which would corrupt the
        # alternation). Activity events are folded in SEPARATELY as grounding context,
        # from the WHOLE session (not just the scope) so a reply is aware of what the
        # operator just did anywhere in the tool.
        messages_snapshot = [
            dict(m)
            for m in conversation.messages[scope_start:]
            if (m or {}).get("role") in ("user", "assistant")
            # Only this tab's turns: another tab's exchange interleaved in the shared
            # transcript is not part of this conversation (a restored transcript's turns,
            # owned by no tab, are kept).
            and (own.get(id(m)) is m or not own)  # type: ignore[union-attr]
        ]
        recent_events = [
            str((m or {}).get("text", ""))
            for m in conversation.messages
            if (m or {}).get("role") == "event"
        ][-_MAX_GROUNDED_EVENTS:]
        if recent_events and messages_snapshot:
            ctx = (
                "(Context — recent actions the operator performed in the migration "
                "tool:\n" + "\n".join(f"- {e}" for e in recent_events) + "\n)"
            )
            messages_snapshot[-1] = {
                **messages_snapshot[-1],
                "text": f"{ctx}\n\n{messages_snapshot[-1].get('text', '')}",
            }
        footer_label = conv["footer_label"]
        footer_action = conv["footer_action"]
        footer_visible = conv["footer_visible"]
        _scroll_state.update(at_bottom=True, up_until=0.0)
        _user_bubble(text)

        state_box: dict[str, object] = {"text": "", "done": False, "outcome": None}
        lock = threading.Lock()

        def on_delta(delta: str) -> None:
            with lock:
                state_box["text"] = str(state_box["text"]) + delta

        def worker() -> None:
            try:
                outcome = streamer(messages_snapshot, on_delta)  # type: ignore[misc]
            except Exception:  # noqa: BLE001 - never break the page
                _LOGGER.exception("AI panel turn failed")
                outcome = ObjectGuidanceOutcome(
                    available=False,
                    reason="UNAVAILABLE",
                    detail=(
                        "Generating a reply failed unexpectedly. Try again, or check "
                        "the Bedrock model/region on the Connect screen."
                    ),
                )
            with lock:
                state_box["outcome"] = outcome
                state_box["done"] = True

        with convo:  # type: ignore[attr-defined]
            # Full-width reply, no leading avatar icon (matches _assistant_bubble_final).
            with ui.column().classes("w-full gap-1 min-w-0"):  # type: ignore[attr-defined]
                bubble = ui.card().classes(  # type: ignore[attr-defined]
                    "w-full bg-white border border-gray-200 rounded-2xl "
                    "!shadow-none q-pa-md"
                )
                with bubble:  # type: ignore[attr-defined]
                    answer_md = ui.markdown("").classes(  # type: ignore[attr-defined]
                        "text-sm w-full dsql-chat-md"
                    )
                typing = ui.row().classes("items-center gap-2 pl-1")  # type: ignore[attr-defined]
                with typing:  # type: ignore[attr-defined]
                    ui.spinner(type="dots", size="md", color=AI_ACCENT_COLOR)  # type: ignore[attr-defined]
                    ui.label("AI is writing…").classes("text-xs text-gray-500")  # type: ignore[attr-defined]
                actions = ui.row().classes("items-center gap-1")  # type: ignore[attr-defined]
                with actions:  # type: ignore[attr-defined]
                    meta = ui.label("").classes("text-xs text-gray-400")  # type: ignore[attr-defined]

        _autoscroll(force=True)
        threading.Thread(target=worker, daemon=True).start()

        timer_box: dict[str, object] = {}

        def tick() -> None:
            with lock:
                text_now = str(state_box["text"])
                done = bool(state_box["done"])
                outcome = state_box["outcome"]
            try:
                if not answer_md.is_deleted:  # type: ignore[attr-defined]
                    answer_md.set_content(safe_markdown(text_now))  # type: ignore[attr-defined]
                _autoscroll()
            except Exception:  # noqa: BLE001 - panel may have been closed
                _stop = timer_box.get("timer")
                if _stop is not None:
                    _stop.cancel()  # type: ignore[attr-defined]
                return
            if not done:
                if not bool(conv.get("stop_requested")):
                    return
                # Stop pressed mid-stream: end the turn now, keeping whatever text
                # arrived. (The background Bedrock stream drains and is discarded --
                # boto3 cannot be interrupted mid-iteration -- but the turn ends here.)
                _t = timer_box.get("timer")
                if _t is not None:
                    _t.cancel()  # type: ignore[attr-defined]
                conv["stop_requested"] = False
                try:
                    typing.set_visibility(False)  # type: ignore[attr-defined]
                except Exception:  # noqa: BLE001
                    pass
                partial = text_now.strip()
                if not partial:
                    try:
                        answer_md.set_content("_(stopped)_")  # type: ignore[attr-defined]
                    except Exception:  # noqa: BLE001
                        pass
                # Persist the partial as the assistant turn so it survives refresh and
                # keeps the user/assistant alternation valid for the next turn.
                _land_reply(
                    {"role": "assistant", "text": partial or "_(stopped)_"}, asked_scope, question
                )
                try:
                    meta.set_text("Stopped")  # type: ignore[attr-defined]
                except Exception:  # noqa: BLE001
                    pass
                _set_busy(False)
                _autoscroll()
                _notify_change()  # persist the stopped (partial) turn
                _run_pending_seed()
                return
            _t = timer_box.get("timer")
            if _t is not None:
                _t.cancel()  # type: ignore[attr-defined]
            try:
                typing.set_visibility(False)  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
            if isinstance(outcome, ObjectGuidanceOutcome) and not outcome.available:
                # This is the ONE moment the app learns AI is actually dead. Record an
                # AUTHORIZATION failure on the session so the journey-header chip and
                # every per-step AI affordance stop asserting "AI assist: On" (they read
                # ai_availability(), not the persisted preference). Only the
                # authorization failures in AI_LATCHING_REASONS latch (ACCESS_DENIED, and
                # MODEL_AGREEMENT_REQUIRED -- the model's AWS Marketplace agreement is
                # missing, so every call fails the same way until it is accepted): a
                # throttle or network blip is transient and must not disable AI for the
                # rest of the session.
                # Only for the settings it was sent with (G20): a denial of a model switched
                # away from mid-reply says nothing about the one selected now.
                if (
                    getattr(outcome, "reason", None) in AI_LATCHING_REASONS
                    and ai_settings_key(state) == sent_with
                ):
                    setter = getattr(state, "set_ai_verified", None)
                    if callable(setter):
                        setter(False, outcome.detail)
                bubble.clear()  # type: ignore[attr-defined]
                with bubble:  # type: ignore[attr-defined]
                    render_notice(
                        ui, tone="warning", header="AI reply unavailable",
                        body=outcome.detail,
                    )
                meta.set_text("")  # type: ignore[attr-defined]
                # Roll back THIS turn's question so a retry is not blocked / mis-grounded
                # -- by identity: the last message may be another scope's question by now.
                at = _index_of(question)
                if at is not None:
                    del conversation.messages[at]
                    if conv.get("scope_first") is question:
                        conv["scope_first"] = None
            elif isinstance(outcome, ObjectGuidanceOutcome) and outcome.available:
                # Live evidence the other way: a reply just SUCCEEDED, so clear any stale
                # latch (the grant was added, expired credentials were renewed -- note the
                # denied bucket also covers ExpiredToken, which is recoverable -- or the
                # model's agreement was accepted). Without this the "unavailable" state
                # would be absorbing.
                # Only CLEAR to unverified; green stays something a preflight earns. And
                # only for the settings it was sent with (G20): a success of the previous
                # model must not clear a denial latched for the one selected now.
                if (
                    getattr(state, "ai_verified", None) is False
                    and ai_settings_key(state) == sent_with
                ):
                    setter = getattr(state, "set_ai_verified", None)
                    if callable(setter):
                        setter(None)
                if markdown_has_code_block(outcome.markdown):
                    answer_md.set_content("")  # type: ignore[attr-defined]
                    with bubble:  # type: ignore[attr-defined]
                        for kind, body, lang in split_markdown_segments(outcome.markdown):
                            if kind == "code":
                                render_code(
                                    ui, body.rstrip("\n"), language=lang or None
                                ).classes("w-full dsql-chat-md")
                            elif body.strip():
                                ui.markdown(safe_markdown(body)).classes(  # type: ignore[attr-defined]
                                    "text-sm w-full dsql-chat-md"
                                )
                else:
                    answer_md.set_content(safe_markdown(outcome.markdown))  # type: ignore[attr-defined]
                meta.set_text(  # type: ignore[attr-defined]
                    f"Generated by model {outcome.model_id}" if outcome.model_id else ""
                )
                _land_reply({"role": "assistant", "text": outcome.markdown}, asked_scope, question)
                show_footer = footer_action is not None and bool(footer_label)
                if show_footer and callable(footer_visible):
                    try:
                        show_footer = bool(footer_visible(outcome.markdown))
                    except Exception:  # noqa: BLE001
                        show_footer = False
                if show_footer:
                    answer = outcome.markdown

                    async def _do_footer(_e=None, _answer=answer) -> None:
                        maybe = footer_action(_answer)  # type: ignore[misc]
                        if inspect.isawaitable(maybe):
                            await maybe

                    with actions:  # type: ignore[attr-defined]
                        ui.button(  # type: ignore[attr-defined]
                            str(footer_label), on_click=_do_footer
                        ).props(
                            f"flat dense no-caps color={AI_ACCENT_COLOR} "
                            "icon=download_done"
                        )
            _set_busy(False)
            _autoscroll()
            _notify_change()  # persist the completed turn (crash-durable transcript)
            _run_pending_seed()

        # Anchor the streaming tick timer on the PERSISTENT panel column (`convo`, in
        # the right drawer), NOT the ambient slot _run_turn was invoked from. A step
        # screen's "AI Assist" deep-link runs inside render_main's @ui.refreshable
        # container; a timer created in that slot is deleted + cancelled by
        # render_main.refresh() on navigation, so tick() would never reach
        # _set_busy(False) and the shared composer would stay disabled forever
        # (stranded conv["busy"]=True). convo is never cleared, so the timer survives
        # nav and still finalizes the (also convo-owned) reply bubble.
        with convo:  # type: ignore[attr-defined]
            # CANCEL this on every exit path, never just `.active = False`: nicegui's
            # _run_in_loop only checks `active` to decide whether to INVOKE the callback
            # -- the loop itself keeps waking on the interval until cancel() sets
            # _is_canceled. Deactivating therefore leaked one 8 Hz asyncio task per chat
            # turn, each retaining the full reply through the tick closure, on the same
            # event loop that serves the UI.
            timer_box["timer"] = ui.timer(0.12, tick)  # type: ignore[attr-defined]

    def _send() -> None:
        text = (getattr(chat_input, "value", "") or "").strip()  # type: ignore[attr-defined]
        if not text or conv["busy"]:
            return
        try:
            chat_input.set_value("")  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        _run_turn(text)

    def _stop_generation() -> None:
        # End the in-flight streaming turn (the tick loop finalizes the partial reply).
        if conv["busy"]:
            conv["stop_requested"] = True

    send_btn.on("click", lambda _e=None: _send())  # type: ignore[attr-defined]
    stop_btn.on("click", lambda _e=None: _stop_generation())  # type: ignore[attr-defined]
    # Enter sends; Shift+Enter inserts a newline (the multi-line textarea composer).
    # NiceGUI's modifier set has no `.exact`, so the plain-vs-shift distinction is made
    # client-side: this js_handler suppresses the browser's default newline and emits to
    # the server ONLY when Shift is not held -- Shift+Enter falls through to the default
    # and adds a line. (`emit` is in scope inside the handler; see nicegui.js.)
    chat_input.on(  # type: ignore[attr-defined]
        "keydown.enter",
        lambda _e=None: _send(),
        js_handler="(e) => { if (!e.shiftKey) { e.preventDefault(); emit(); } }",
    )
    # Keep the character counter in sync as the composer's value changes.
    chat_input.on("update:model-value", lambda _e=None: _update_counter())  # type: ignore[attr-defined]

    # --- public API -------------------------------------------------------------

    def post_event(
        *,
        text: str,
        status: str = "info",
        kind: str = "",
        data: object = None,
    ) -> None:
        """Record a deterministic ACTIVITY event and mirror it into the panel feed.

        Called by screens when a MAJOR migration action starts/finishes (Start Full
        Load, Apply schema, Run validation, Cut over, ...). It appends an ``event``
        entry to the transcript (the session source of truth, so it survives a
        refresh), renders it in the feed, and -- when the panel is closed -- bumps the
        reopen-tab unseen badge. It NEVER calls the model; the ``text`` is folded into a
        later chat turn as grounding context instead (see ``_run_turn``). A no-op when
        AI is disabled (the panel is inert then). The caller must pass credential-free,
        row-data-free text (Property 7); ``status`` is one of the design tones
        (started / success / info / warning / error).

        ``kind`` + ``data`` opt into a richer VISUAL for the event (e.g.
        ``kind="assessment"`` with a counts dict renders a breakdown bar instead of a
        plain chip). ``data`` must be a credential-free, row-data-free dict of numbers/
        statuses; ``text`` stays the plain fallback the AI is grounded on.
        """
        if not bool(getattr(state.ai_assist, "enabled", False)):  # type: ignore[attr-defined]
            return
        clean = str(text or "").strip()
        if not clean:
            return
        st = str(status or "info")
        entry: dict[str, object] = {"role": "event", "text": clean, "status": st}
        if kind:
            entry["kind"] = str(kind)
        if isinstance(data, dict):
            entry["data"] = dict(data)
        # Record on the session (source of truth) and QUEUE for the loop timer to
        # render. No UI is built here -- post_event is often called from a background
        # job thread (assessment/schema/validation runs), and NiceGUI elements must be
        # built on the event loop (see _drain_events). list.append + deque.append are
        # both thread-safe.
        conversation.messages.append(entry)
        conv["pending"].append(  # type: ignore[union-attr]
            (clean, st, str(kind), dict(data) if isinstance(data, dict) else None)
        )

    def open_scope(
        *,
        scope_id: str,
        title: str,
        subtitle: str = "",
        chip: str = "",
        streamer: ChatStreamer,
        seed_question: Optional[str] = None,
        footer_label: Optional[str] = None,
        footer_action: Optional[Callable[[str], None]] = None,
        footer_visible: Optional[Callable[[str], bool]] = None,
    ) -> Callable[[str], None]:
        """Deep-link the panel to a subject: set the streamer + labels, then open.

        The transcript is NEVER reset (session/info preserved). When ``scope_id``
        differs from the active scope, a divider is inserted, the grounding window
        advances (the streamer only sees turns from here on), and -- if
        ``seed_question`` is given -- that question is asked automatically. Re-opening
        the SAME scope just re-focuses the panel without re-asking. Returns a
        ``send(text)`` callable to drive a follow-up programmatically.

        The panel keeps ``streamer`` for as long as the scope stays open (across
        navigation and the header toggle), so a screen's streamer must resolve the
        session's Bedrock config / AWS profile per SEND, never when the scope opens --
        or a follow-up after a model / profile switch answers (and latches a denial)
        with the old settings.
        """
        # Read before anything changes: a turn still streaming keeps the composer busy
        # (clearing it here let the new scope's seed run beside it).
        was_busy = bool(conv["busy"])
        conv["streamer"] = streamer
        conv["footer_label"] = footer_label
        conv["footer_action"] = footer_action
        conv["footer_visible"] = footer_visible
        active = conversation.active_scope
        is_new_scope = active is None or active.scope_id != scope_id
        # A new instance when THIS tab opens another scope (or the same one again after
        # another): another tab moving the session's scope does not close this tab's chat.
        if conv.get("scope_token") is None or conv.get("scope_id") != scope_id:
            conv["scope_token"] = object()
        token = conv["scope_token"]
        if is_new_scope:
            conversation.active_scope = AiScope(
                scope_id=scope_id, title=title, subtitle=subtitle, chip=chip
            )
            conv["scope_start"] = len(conversation.messages)
            conv["scope_first"] = None
            conv["own"] = {}
            # A question queued for an earlier instance belongs to a chat no longer open.
            queue = conv.setdefault("pending_asks", [])
            stale = [ask for ask in queue if ask[0] is not token]  # type: ignore[union-attr]
            if stale:
                conv["pending_asks"] = [ask for ask in queue if ask[0] is token]  # type: ignore[union-attr]
                _not_sent()
            if conversation.messages:
                _divider(f"Now: {title}" if title else "New topic")
        conv["scope_id"] = scope_id
        try:
            title_label.set_text(title or "AI DBA")  # type: ignore[attr-defined]
            subtitle_label.set_text(subtitle)  # type: ignore[attr-defined]
            chip_label.set_text(chip or _baseline_chip())  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        _set_visible(True)
        _apply_composer_state()
        _autoscroll(force=True)
        if is_new_scope and seed_question:
            if was_busy:
                # Another turn is still streaming: ask this one when it ends (if this scope
                # is still the open one then), never beside it.
                _queue_ask(token, seed_question)
            else:
                _run_turn(seed_question, token=token)

        # Bound to this scope instance: a later ask through it (a re-test, a re-run)
        # belongs here, and nowhere once it is gone -- is_open() tells a caller before it
        # does costly work for an ask that would be refused: another instance is open, AI
        # Assist is off, or its streamer was dropped with it (and not given back since).
        def send(text: str) -> None:
            _run_turn(text, token=token)

        send.is_open = lambda: (  # type: ignore[attr-defined]
            conv.get("scope_token") is token and conv["streamer"] is not None and is_enabled()
        )
        return send

    def set_visible(visible: bool) -> None:
        _set_visible(visible)

    def toggle() -> None:
        _set_visible(not bool(conversation.visible))

    def is_enabled() -> bool:
        return bool(getattr(state.ai_assist, "enabled", False))  # type: ignore[attr-defined]

    def is_visible() -> bool:
        return bool(conversation.visible)

    def refresh_context() -> None:
        # Update the baseline "where you are" step chip after navigation. Only when the
        # panel is NOT pinned to a specific object scope -- a per-object chat keeps its
        # own chip ("Schema conversion · orders"); the general/no scope tracks the step.
        active = conversation.active_scope
        if active is not None and active.scope_id != "general":
            return
        chip = _baseline_chip()
        try:
            chip_label.set_text(chip)  # type: ignore[attr-defined]
        except Exception:  # noqa: BLE001
            pass
        # Persist it on the general scope so a later rebuild replays the current step.
        if active is not None and active.scope_id == "general":
            conversation.active_scope = active.model_copy(update={"chip": chip})

    def reset() -> None:
        """Wipe the RENDERED transcript + per-panel bookkeeping for Start over.

        The conversation STATE is cleared in place by ``SessionConnectionState.clear``
        (so ``conversation`` here stays a valid, now-empty reference); this removes the
        rendered bubbles and resets the panel's own counters / in-flight streamer, then
        closes the drawer -- so a fresh journey opens on an empty chat instead of the
        prior transcript. Best-effort: a torn-down slot must never fail Start over.
        """
        try:
            convo.clear()  # type: ignore[attr-defined]  # remove rendered bubbles
        except Exception:  # noqa: BLE001 - slot may be gone; UI wipe is best-effort
            pass
        conv["streamer"] = None
        conv["busy"] = False
        conv["stop_requested"] = False
        conv["scope_start"] = 0
        conv["scope_first"] = None
        conv["scope_id"] = None
        conv["scope_token"] = None  # a send of the old journey never asks in the new one
        conv["own"] = {}
        conv["pending_asks"] = []  # a question of the old journey is never asked
        conv["unseen"] = 0
        pending = conv.get("pending")
        if pending is not None:
            try:
                pending.clear()  # type: ignore[union-attr]
            except Exception:  # noqa: BLE001
                pass
        try:
            _set_visible(False)
            _apply_composer_state()
            _sync_reopen_tab()
        except Exception:  # noqa: BLE001 - best-effort
            pass

    # Restore the transcript + chip from the session (open/close, nav, refresh).
    _replay()
    try:
        active = conversation.active_scope
        if active is not None:
            title_label.set_text(active.title or "AI DBA")  # type: ignore[attr-defined]
            subtitle_label.set_text(active.subtitle)  # type: ignore[attr-defined]
            chip_label.set_text(active.chip or _baseline_chip())  # type: ignore[attr-defined]
        else:
            chip_label.set_text(_baseline_chip())  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001
        pass
    # If the panel is restored OPEN (e.g. after a browser refresh / app restart) with
    # no live streamer, activate the general "ask anything" scope now so the composer
    # is usable immediately -- otherwise the drawer shows (and replays the transcript +
    # renders new activity events) but the input stays disabled with no way to start a
    # chat. The general streamer is reconstructable; a specific screen scope's is not,
    # so a restored object scope still waits for a re-open from its screen.
    if bool(conversation.visible):
        _ensure_general_scope()
    _apply_composer_state()
    _sync_reopen_tab()
    _refresh_model_line()
    _autoscroll(force=True)
    # Loop timer that renders events posted by post_event (possibly from a background
    # job thread). Low frequency -- it just checks a deque and renders any new events.
    ui.timer(0.25, _drain_events)  # type: ignore[attr-defined]
    # Persistent progress poller: drives the live monitor card (e.g. Full Load) from
    # get_progress(). Owned by the panel (not a screen), so it keeps updating even when
    # the user navigates to another step -- "monitor Full Load from the AI panel".
    if get_progress is not None:
        ui.timer(1.0, _poll_progress)  # type: ignore[attr-defined]

    return AiPanelHandle(
        open_scope=open_scope,
        post_event=post_event,
        set_visible=set_visible,
        toggle=toggle,
        is_enabled=is_enabled,
        is_visible=is_visible,
        refresh_context=refresh_context,
        reset=reset,
    )


__all__ = ["AiPanelHandle", "build_ai_panel"]
