# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""AWS Console (Cloudscape)-inspired design system for the Aurora DSQL Migration Toolkit UI.

Single source of truth for the app's visual language so every page reads like one
AWS-service experience instead of diverging per screen. The real AWS Console uses
the open-source `Cloudscape Design System <https://cloudscape.design/>`_; NiceGUI is
Quasar-based so Cloudscape cannot be used directly, but this module borrows its
*semantics* (Alert, StatusIndicator, Container header) and *tokens* (a fixed,
Tailwind-only severity palette) and maps them onto NiceGUI elements.

This module is a **leaf**: it imports nothing from the rest of the app, so any UI
module can import it without risking a circular import. The ``ui`` object (the
NiceGUI module or a test double) is always passed in explicitly rather than
imported, keeping these helpers unit-testable without a running server.

Design rules:

- **Severity = tone, never ad-hoc color.** Use :func:`render_notice` with a tone
  from :data:`NOTICE_STYLE` (``info`` / ``success`` / ``warning`` / ``error``)
  rather than loose colored text. The tinted box + border + leading status icon +
  bold header carry the severity; body text stays dark and readable so a notice
  reads as awareness, not alarm.
- **One palette.** Backgrounds use the Tailwind ``*-50`` shades, borders ``*-200``,
  icons ``*-600``. Do not mix Quasar numeric shades (``bg-blue-1``) with Tailwind
  shades, and prefer ``amber`` over ``orange`` for the warning tone.
- **Tone meanings** mirror Cloudscape: ``info`` = neutral FYI (blue/sky),
  ``success`` = completed OK (green), ``warning`` = be aware / non-blocking issue
  (amber), ``error`` = action required / blocking (red).
- **Busy buttons: never the Quasar ``loading`` prop.** Its spinner overlays the
  button border and reads as a "spinning border" artifact (worst on
  ``outline``/``flat`` buttons). Indicate an in-progress action by *disabling* the
  button (optionally with a "…"/"Stopping…" label, a separate ``ui.spinner``
  beside it, or :func:`button_spinner` after its label) -- not with
  ``button.props("loading")``.
- **Code: :func:`render_code`, never ``ui.code``.** The text comes from a database, a log
  or the AI, and ``ui.code`` lets a line of three backticks in it end the code box.
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from pathlib import Path
from typing import Optional, Tuple

# ---------------------------------------------------------------------------
# The app's theme
# ---------------------------------------------------------------------------

_STATIC_DIR = Path(__file__).parent / "static"

# The CodeMirror theme of every code pane (dark text on white).
CODE_THEME = "vscodeLight"


def install_theme(app, ui) -> None:
    """Give the whole app the AWS Console look. Called once, before the server starts.

    Quasar's brand colors (what ``color=primary`` and ``color=positive`` mean) are set here;
    everything else is in ``static/console.css``. Its two fonts are served by the app itself,
    so the look is the same in a network without internet access.
    """
    app.colors(
        primary="#006ce0",
        secondary="#424650",
        accent="#7300e5",
        positive="#00802f",
        negative="#db0000",
        warning="#855900",
        info="#006ce0",
    )
    app.add_static_files("/_static", _STATIC_DIR)
    ui.add_css(_STATIC_DIR / "console.css", shared=True)


# ---------------------------------------------------------------------------
# Alert / notice tones (Cloudscape "Alert")
# ---------------------------------------------------------------------------

# Tone -> (background, border, icon-color, default-icon). The box, border and icon
# carry the severity; body text stays dark for readability. Keep this the ONLY
# place severity colors are defined so the whole app shares one palette.
NOTICE_STYLE: dict[str, Tuple[str, str, str, str]] = {
    "info": ("bg-sky-50", "border-sky-200", "text-sky-600", "info"),
    "success": ("bg-green-50", "border-green-200", "text-green-600", "check_circle"),
    "warning": ("bg-amber-50", "border-amber-200", "text-amber-600", "warning"),
    "error": ("bg-red-50", "border-red-200", "text-red-600", "error"),
}

# AI DBA brand accent -- the single source of truth for the assistant surface's
# accent color (glyphs, buttons, chips, the user chat bubble). The panel is the app's
# most-used AI surface; per the design-system rule its accent must live HERE, not be
# re-typed inline in ~15 places where it could drift. Tailwind/Quasar "indigo".
AI_ACCENT_COLOR = "indigo-6"  # Quasar `color=` prop for AI icons / buttons / spinners
AI_ACCENT_TEXT = "text-indigo-700"  # accent text (chip label, model chip)
AI_ACCENT_BG = "bg-indigo-50"  # subtle tinted accent surface (chip, model chip, code)
AI_ACCENT_BORDER = "indigo-100"  # accent border COLOR (caller adds border / border-b)
AI_ACCENT_BUBBLE_BG = "bg-indigo-600"  # user chat-bubble fill (white text on it)

# Quasar color name per tone, for the animated spinner a ``busy`` notice shows in
# place of its static glyph. ``ui.spinner`` takes a Quasar color, not the Tailwind
# text class in NOTICE_STYLE, so the two cannot share one value.
_QUASAR_SPINNER_COLOR: dict[str, str] = {
    "info": "primary",
    "success": "positive",
    "warning": "warning",
    "error": "negative",
}


def quasar_color(tone: str) -> str:
    """The Quasar color of a notice tone, for a badge that states the same status."""
    return _QUASAR_SPINNER_COLOR.get(tone, "primary")


def _notice_frame_classes(tone: str) -> str:
    """The notice box's frame for the tone: rounded, tone border, tint, padding.

    The one definition of that geometry. :func:`notice_box_classes` (a row) and
    :func:`notice_panel` (a column) add only their own layout tokens to it, so a retune
    here moves every notice box at once -- two hand-copied class strings would drift the
    moment one is tuned.
    """
    bg, border, _icon_color, _icon = NOTICE_STYLE.get(tone, NOTICE_STYLE["info"])
    return f"rounded-md border {border} {bg} p-3"


def notice_box_classes(tone: str) -> str:
    """Tailwind classes for the notice BOX itself, for the tone's palette.

    Shared by :func:`render_notice` and :func:`notice_container` so the box geometry
    (rounded, bordered, tinted, padded) is defined exactly once -- two hand-copied
    class strings would drift the moment one is tuned. The frame is
    :func:`_notice_frame_classes`, which :func:`notice_panel` shares too; this adds the
    row's layout (glyph and text side by side, top-aligned, not wrapping).
    """
    return f"items-start gap-2 no-wrap w-full {_notice_frame_classes(tone)}"


@contextmanager
def notice_container(ui, *, tone: str, header: str, body: str = "", icon: str = ""):
    """A :func:`render_notice` box that can hold CONTENT, yielded as its body column.

    Same Cloudscape "Alert" treatment (tinted box, leading status glyph, bold header,
    optional body line), but the caller can append elements *inside* the box -- the
    Cloudscape pattern where one alert states a situation and carries the actions that
    resolve it.

    Use it when a single problem has a small set of mutually exclusive ways forward.
    Stacking one notice per option instead says the same severity three times in three
    boxes and leaves the reader to assemble "these are alternatives" themselves; worse,
    whichever option happens to carry the only button reads as the endorsed one. One box
    with the choices in it makes the structure (one situation, N routes) visible.
    """
    _bg, _border, icon_color, default_icon = NOTICE_STYLE.get(
        tone, NOTICE_STYLE["info"]
    )
    with ui.row().classes(notice_box_classes(tone)):
        ui.icon(icon or default_icon).classes(f"{icon_color} text-lg")
        with ui.column().classes("gap-2 flex-1 min-w-0") as body_column:
            ui.label(header).classes("text-sm font-semibold text-gray-900")
            if body:
                ui.label(body).classes("text-xs text-gray-700")
            yield body_column


@contextmanager
def notice_panel(ui, *, tone: str, header: str, icon: str = ""):
    """A notice whose header is a ROW that can carry controls, over full-width content.

    The Cloudscape "Alert" treatment (tinted box, tone border, status glyph, bold header)
    for a monitoring panel: the glyph and the header open a header row the caller can add
    to (a count badge, or ``ui.space()`` then a refresh or AI button), and the content
    stacks full-width below it. :func:`notice_container` cannot carry those controls: its
    header is a single label beside the glyph, with the content indented under it.

    Yields ``(header_row, body)``. Re-enter ``header_row`` (``with header_row:``) to append
    to the header; anything created directly in the ``with`` block lands in ``body``,
    below it. The box has the notice box's frame -- tint, border, rounding and padding --
    from the one definition :func:`notice_box_classes` uses (:func:`_notice_frame_classes`);
    only the column layout is its own (a column cannot take the row's ``items-start
    no-wrap``).
    """
    _bg, _border, icon_color, default_icon = NOTICE_STYLE.get(tone, NOTICE_STYLE["info"])
    body = ui.column().classes(f"w-full gap-2 {_notice_frame_classes(tone)}")
    with body:
        header_row = ui.row().classes("w-full items-center gap-2 no-wrap")
        with header_row:
            ui.icon(icon or default_icon).classes(f"{icon_color} text-lg")
            ui.label(header).classes("text-sm font-semibold text-gray-900")
        yield header_row, body


def render_notice(
    ui,
    *,
    tone: str,
    header: str,
    body: str = "",
    icon: str = "",
    busy: bool = False,
):
    """Render an AWS Console (Cloudscape "Alert")-style notice box.

    A tinted, rounded, bordered box with a leading status icon, a bold header
    label (the "box label"), and readable body text -- the calm awareness
    treatment AWS uses instead of loose red text. ``tone`` selects the palette
    from :data:`NOTICE_STYLE` (unknown tones fall back to ``info``); ``icon``
    overrides the tone's default Material icon. ``body`` is optional so the box
    can be a single bold line.

    ``busy`` marks the notice as reporting a **live, still-running** operation: the
    leading glyph becomes an animated spinner and an "In progress" badge is pinned to
    the right of the header. A static icon cannot distinguish "this is happening right
    now" from "here is a fact", so a long background operation (a CDC teardown runs
    ~15-45 min) read as an inert message the user could not tell was still moving.

    Returns ``(header_label, body_label)`` -- the body is ``None`` when ``body`` was
    empty -- so a POLLED region can update the wording in place via ``set_text``
    instead of re-rendering. That matters because re-rendering destroys any element the
    pointer is over, which closes a hovered tooltip; at a sub-second poll interval the
    tooltip flickers and cannot be read. Callers that just draw a static notice can
    keep ignoring the return value.
    """
    _bg, _border, icon_color, default_icon = NOTICE_STYLE.get(
        tone, NOTICE_STYLE["info"]
    )
    with ui.row().classes(notice_box_classes(tone)):
        if busy:
            # Quasar's spinner takes a Quasar color name, while the tone palette is a
            # Tailwind text class ("text-sky-600"); map it to the closest Quasar color
            # so the spinner still reads as part of the tone.
            ui.spinner(size="sm", color=quasar_color(tone))
        else:
            ui.icon(icon or default_icon).classes(f"{icon_color} text-lg")
        with ui.column().classes("gap-0 flex-1 min-w-0"):
            if busy:
                with ui.row().classes("items-center gap-2 no-wrap w-full"):
                    header_label = ui.label(header).classes(
                        "text-sm font-semibold text-gray-900"
                    )
                    ui.badge("In progress", color="primary").props("outline")
            else:
                header_label = ui.label(header).classes(
                    "text-sm font-semibold text-gray-900"
                )
            body_label = (
                ui.label(body).classes("text-xs text-gray-700") if body else None
            )
    return header_label, body_label


def button_spinner(ui, *, visible: bool = True):
    """The small spinner a busy button shows after its label. Call it inside
    ``with button:`` and disable the button: the label stays readable (never the Quasar
    ``loading`` prop) and a second click does nothing. Returns the spinner, so a button
    drawn idle (``visible=False``) can turn busy in place with ``set_visibility(True)``."""
    spinner = ui.spinner(size="1em", color="primary").classes("ml-2")
    spinner.set_visibility(visible)
    return spinner


# ---------------------------------------------------------------------------
# Code box
# ---------------------------------------------------------------------------


def fenced_code(text: str, language: str = "") -> str:
    """``text`` as a fenced Markdown code block that nothing in ``text`` can close.

    A run of as many backticks as the fence has ends the block, and Markdown renders what
    follows it, HTML included. The fence is one longer than the longest run in ``text``.
    """
    longest = max(map(len, re.findall("`+", text)), default=0)
    fence = "`" * max(3, longest + 1)
    return f"{fence}{language}\n{text}\n{fence}"


def render_code(ui, text: str, *, language: Optional[str] = "python"):
    """``ui.code`` for any text: use this one everywhere, as :func:`fenced_code` says why.

    ``ui.code`` always fences with three backticks. When ``text`` holds that many, the box
    keeps its look and its copy button and only its Markdown is fenced again.
    """
    block = ui.code(text, language=language)
    if "```" in text:
        from nicegui import binding

        binding.remove([block.markdown])
        block.markdown.bind_content_from(
            block, "content", lambda content: fenced_code(content, language or "")
        )
    return block


# ---------------------------------------------------------------------------
# Activity event chip (AI panel timeline / "StatusIndicator" for an action)
# ---------------------------------------------------------------------------

# One migration ACTION mirrored into the AI panel's activity feed (Start Full Load,
# Apply schema, Run validation, a connection test, ...). Lighter than a full
# :func:`render_notice` Alert (it is a compact timeline line, not a call-to-action)
# but still a COHESIVE tinted chip -- tinted background + matching border + matching
# icon + dark, readable text -- so the feed reads as a calm, legible timeline rather
# than a bare box with a loud edge. tone -> (background, border, icon-color, icon).
# ``started`` reuses the info palette's blue family so an in-flight action reads as
# neutral-active, distinct from success/warning/error.
ACTIVITY_EVENT_STYLE: dict[str, Tuple[str, str, str, str]] = {
    "started": ("bg-indigo-50", "border-indigo-200", "text-indigo-600", "play_circle"),
    "running": ("bg-indigo-50", "border-indigo-200", "text-indigo-600", "play_circle"),
    "success": ("bg-green-50", "border-green-200", "text-green-600", "check_circle"),
    "info": ("bg-sky-50", "border-sky-200", "text-sky-600", "info"),
    "warning": ("bg-amber-50", "border-amber-200", "text-amber-600", "warning"),
    "error": ("bg-red-50", "border-red-200", "text-red-600", "error"),
}


def render_activity_event(ui, text: str, *, tone: str = "info", icon: str = ""):
    """Render one activity-feed event as a compact, tinted Cloudscape-style chip.

    A rounded, tone-tinted row with a leading status icon and readable text -- the
    calm timeline treatment for a migration action mirrored into the AI panel. Lighter
    than :func:`render_notice` (smaller, single purpose) but from the SAME palette, so
    a success event is green, an error red, an in-flight action indigo, etc. ``tone``
    selects from :data:`ACTIVITY_EVENT_STYLE` (unknown tones fall back to ``info``);
    ``icon`` overrides the tone's default glyph. Returns the text label so a caller can
    update it in place. Holds no credentials or row data (the caller passes safe text).
    """
    bg, border, icon_color, default_icon = ACTIVITY_EVENT_STYLE.get(
        tone, ACTIVITY_EVENT_STYLE["info"]
    )
    with ui.row().classes(
        f"items-start gap-2 no-wrap w-full rounded-md border {border} {bg} px-2.5 py-1.5"
    ):
        ui.icon(icon or default_icon).classes(f"{icon_color} text-base shrink-0 mt-0.5")
        label = ui.label(text).classes(
            "text-xs text-gray-700 leading-snug flex-1 min-w-0"
        )
    return label


# ---------------------------------------------------------------------------
# Segmented distribution bar (Cloudscape "pie/bar chart" — compact breakdown)
# ---------------------------------------------------------------------------

# tone -> (fill background, legend text color) for a proportional breakdown bar. Uses
# the shared severity family (green/amber/red/sky/gray) so a distribution reads with
# the same color meaning as the notices and status dots.
_DISTRIBUTION_TONES: dict[str, Tuple[str, str]] = {
    "ok": ("bg-green-500", "text-green-700"),
    "warning": ("bg-amber-500", "text-amber-700"),
    "bad": ("bg-red-500", "text-red-700"),
    "info": ("bg-sky-500", "text-sky-700"),
    "neutral": ("bg-gray-400", "text-gray-600"),
}


def render_segmented_bar(ui, *, segments, show_legend: bool = True) -> None:
    """Render a proportional stacked "distribution" bar from ``segments``.

    ``segments`` is a sequence of ``(label, value, tone)``. The result is a single
    rounded horizontal bar whose colored segments are sized by each value's share of
    the total, with an optional legend beneath it (a colored dot + the count + the
    label) -- a small, text-light VISUAL for a categorical breakdown (e.g. an
    assessment's Automatic / Review / Unsupported split), instead of a sentence of
    numbers. Zero-value segments are dropped from the bar (no width) but KEPT in the
    legend (so "0 unsupported" still reads). Tones map to :data:`_DISTRIBUTION_TONES`.
    """
    allsegs = [(str(label), int(value), tone) for (label, value, tone) in segments]
    barsegs = [s for s in allsegs if s[1] > 0]
    total = sum(v for _, v, _ in barsegs) or 1
    # ``gap-0`` + inline ``gap: 0`` override NiceGUI's default row gap (~1rem) -- without
    # it the segments are spaced apart and the gray track shows through as a gap.
    with (
        ui.row()
        .classes("w-full h-2 rounded-full overflow-hidden bg-gray-100 no-wrap gap-0")
        .style("gap: 0")
    ):
        for _label, value, tone in barsegs:
            fill = _DISTRIBUTION_TONES.get(tone, _DISTRIBUTION_TONES["neutral"])[0]
            ui.element("div").classes(f"{fill} h-full").style(
                f"width: {value / total * 100:.1f}%"
            )
    if show_legend and allsegs:
        with ui.row().classes("items-center gap-3 flex-wrap"):
            for label, value, tone in allsegs:
                fill, text_c = _DISTRIBUTION_TONES.get(
                    tone, _DISTRIBUTION_TONES["neutral"]
                )
                with ui.row().classes("items-center gap-1 no-wrap"):
                    ui.element("div").classes(f"h-2 w-2 rounded-full shrink-0 {fill}")
                    ui.label(str(value)).classes(f"text-xs font-semibold {text_c}")
                    ui.label(label).classes("text-xs text-gray-500")


# ---------------------------------------------------------------------------
# Inline hints (one-line status text, too light for a full notice box)
# ---------------------------------------------------------------------------

# Tone -> Tailwind text color for a one-line inline hint (field validation, a
# disabled-button reason, a small caption). A full notice box would be too heavy
# for these, but the COLOR must still come from one place so a warning is always
# amber (never orange), an error always the same red, etc. "neutral" is the calm
# gray for non-status guidance.
INLINE_HINT_TEXT: dict[str, str] = {
    "info": "text-sky-700",
    "success": "text-green-700",
    "warning": "text-amber-700",
    "error": "text-red-700",
    "neutral": "text-gray-500",
}


def inline_hint(ui, text: str, *, tone: str = "neutral", classes: str = "text-xs"):
    """Render a one-line status hint with the palette color for ``tone``.

    The lightweight counterpart to :func:`render_notice`: for short messages that
    sit under an input or beside a button, where a bordered box would be visually
    too heavy. Routing them through here keeps the severity color consistent with
    the notices (amber warnings, one red, one sky info) instead of ad-hoc shades.
    ``classes`` tunes size/spacing (default ``text-xs``); the color is appended.
    Returns the created label so the caller can chain (e.g. ``.tooltip(...)``).
    """
    color = INLINE_HINT_TEXT.get(tone, INLINE_HINT_TEXT["neutral"])
    return ui.label(text).classes(f"{classes} {color}")


# ---------------------------------------------------------------------------
# Status chips / badges (Cloudscape "StatusIndicator")
# ---------------------------------------------------------------------------

# Small inline status chip styles, keyed by semantic tone, for the migration
# diagram nodes and similar at-a-glance indicators. Border + text color only
# (no fill) except ``reconnect``, which is tinted to draw the eye to a resumable
# session. Used by the workflow diagram.
BADGE_TONES: dict[str, str] = {
    "ok": "border-green-500 text-green-700",
    "bad": "border-red-400 text-red-600",
    "active": "border-blue-500 text-blue-700",
    "neutral": "border-gray-300 text-gray-500",
    "reconnect": "border-amber-400 text-amber-700 bg-amber-50",
}


def badge_classes(tone: str) -> str:
    """Return the Tailwind classes for a status chip of ``tone`` (info fallback)."""
    return BADGE_TONES.get(tone, BADGE_TONES["neutral"])


# ---------------------------------------------------------------------------
# A state and a tag (Cloudscape "StatusIndicator" and "Badge")
# ---------------------------------------------------------------------------

# tone -> (Material icon, Quasar color, text class). A state is told by its icon and its
# words; the color only repeats it. ``neutral`` is "nothing happened yet".
STATE_TONES: dict[str, Tuple[str, str, str]] = {
    "ok": ("check_circle", "positive", "text-green-700"),
    "warning": ("warning", "warning", "text-amber-700"),
    "bad": ("error", "negative", "text-red-600"),
    "active": ("autorenew", "primary", "text-blue-700"),
    "neutral": ("radio_button_unchecked", "grey", "text-gray-500"),
}


def render_state(ui, text: str, *, tone: str = "neutral", classes: str = ""):
    """A state of something ("Streaming", "3 tables differ"): an icon and colored text.

    Returns the text label. For a name, a count or a category use :func:`render_tag`: a
    primary key with a warning icon would read as a problem of its own.
    """
    icon, color, text_class = STATE_TONES.get(tone, STATE_TONES["neutral"])
    with ui.row().classes(f"items-center gap-1 no-wrap {classes}".rstrip()):
        ui.icon(icon, color=color).classes("text-base shrink-0")
        return ui.label(text).classes(f"text-xs {text_class}")


def render_tag(ui, text: str, *, classes: str = ""):
    """A name, a count or a category: a small grey label that never looks like a state or a
    link. Returns the label."""
    return ui.label(text).classes(
        f"text-xs text-gray-700 bg-gray-100 rounded px-2 py-0.5 {classes}".rstrip()
    )


# ---------------------------------------------------------------------------
# Status indicator dot (Cloudscape "StatusIndicator" — dot + text)
# ---------------------------------------------------------------------------

# A lightweight status treatment for tight spaces: a small filled circle + colored
# text, no border or background fill. Reads faster than a bordered chip and uses
# less visual weight. Keyed by the same semantic tones as BADGE_TONES so the two
# can coexist when migrating progressively.
STATUS_DOT_TONES: dict[str, Tuple[str, str]] = {
    "ok": ("bg-green-500", "text-green-700"),
    "bad": ("bg-red-500", "text-red-600"),
    "active": ("bg-blue-500", "text-blue-700"),
    "neutral": ("bg-gray-400", "text-gray-500"),
    "reconnect": ("bg-amber-500", "text-amber-700"),
}


def render_status_dot(ui, text: str, *, tone: str = "neutral") -> None:
    """Render a Cloudscape-style StatusIndicator: colored dot + colored text.

    Lighter than the bordered badge chips — uses only a small filled circle
    (``h-2 w-2 rounded-full``) and colored text. For tight inline contexts
    where a bordered pill would be too heavy (e.g. the migration overview
    diagram segments). ``tone`` selects from :data:`STATUS_DOT_TONES`;
    unknown tones fall back to ``neutral``.
    """
    dot_bg, text_color = STATUS_DOT_TONES.get(tone, STATUS_DOT_TONES["neutral"])
    with ui.row().classes("items-center gap-1.5 no-wrap"):
        ui.element("div").classes(f"h-2 w-2 rounded-full shrink-0 {dot_bg}")
        ui.label(text).classes(f"text-[11px] leading-tight {text_color}")


# tone -> (dot bg, text color, pill bg). Same tone family as STATUS_DOT_TONES but
# with a subtle tinted CONTAINER, so the dot+text reads as a self-contained status
# pill (the "• Connected" chip AWS pins to a Container header) rather than loose
# colored text. ``neutral`` uses a slightly stronger gray fill so an inactive pill
# still reads as a chip on a white card.
STATUS_PILL_TONES: dict[str, Tuple[str, str, str]] = {
    "ok": ("bg-green-500", "text-green-700", "bg-green-50"),
    "bad": ("bg-red-500", "text-red-600", "bg-red-50"),
    "active": ("bg-blue-500", "text-blue-700", "bg-blue-50"),
    "neutral": ("bg-gray-400", "text-gray-500", "bg-gray-100"),
    "reconnect": ("bg-amber-500", "text-amber-700", "bg-amber-50"),
}


def render_status_pill(ui, text: str, *, tone: str = "neutral") -> None:
    """Render a Cloudscape "StatusIndicator" as a self-contained tinted pill.

    A rounded, tone-tinted chip with a leading colored dot and matching text -- the
    "• Connected" / "• Provisioned" badge AWS pins to the right of a Container header.
    Heavier than :func:`render_status_dot` (which is bare dot + text for tight inline
    use), lighter than a full :func:`render_notice`. ``tone`` selects from
    :data:`STATUS_PILL_TONES`; unknown tones fall back to ``neutral``.
    """
    dot_bg, text_color, pill_bg = STATUS_PILL_TONES.get(
        tone, STATUS_PILL_TONES["neutral"]
    )
    with ui.row().classes(
        f"items-center gap-1.5 no-wrap rounded-full px-2 py-0.5 {pill_bg}"
    ):
        ui.element("div").classes(f"h-2 w-2 rounded-full shrink-0 {dot_bg}")
        ui.label(text).classes(f"text-xs {text_color}")


# ---------------------------------------------------------------------------
# Selectable object chips, colored by group (e.g. schema)
# ---------------------------------------------------------------------------

# A small categorical palette for grouping selectable object chips by a key
# (e.g. database schema). Each entry is the (border, text, light-fill) Tailwind
# trio for the SELECTED state plus an accent the unselected state borrows for its
# text, so chips from the same group read as one color family whether on or off.
# AWS/Cloudscape stays in one palette family (no Quasar numeric shades); colors
# are picked to be distinguishable and accessible on white. Assigned to a group
# by stable hashing in :func:`schema_chip_classes` so the same schema always maps
# to the same color across renders.
CHIP_GROUP_PALETTE: tuple[tuple[str, str, str], ...] = (
    ("border-sky-500", "text-sky-700", "bg-sky-50"),
    ("border-violet-500", "text-violet-700", "bg-violet-50"),
    ("border-teal-500", "text-teal-700", "bg-teal-50"),
    ("border-amber-500", "text-amber-700", "bg-amber-50"),
    ("border-rose-500", "text-rose-700", "bg-rose-50"),
    ("border-indigo-500", "text-indigo-700", "bg-indigo-50"),
    ("border-emerald-500", "text-emerald-700", "bg-emerald-50"),
    ("border-fuchsia-500", "text-fuchsia-700", "bg-fuchsia-50"),
)


def chip_group_index(group: str) -> int:
    """Return a stable palette index for ``group`` (deterministic across renders).

    Uses a simple stable string hash (Python's ``hash`` is salted per-process, so
    it is NOT used) so a given schema name always maps to the same color in a
    session and across restarts.
    """
    total = 0
    for ch in group:
        total = (total * 31 + ord(ch)) & 0xFFFFFFFF
    return total % len(CHIP_GROUP_PALETTE)


def chip_group_text_class(group: str) -> str:
    """Return just the Tailwind TEXT-color class for ``group`` (for a heading)."""
    _border, text, _fill = CHIP_GROUP_PALETTE[chip_group_index(group)]
    return text


# Quasar (q-btn) ``color`` names aligned 1:1 with CHIP_GROUP_PALETTE, in the same
# order. A Quasar button colors itself via its ``color`` prop (filled or
# ``outline``); Tailwind bg/text utility classes do NOT reliably override q-btn's
# own styling, so a CLICKABLE chip rendered as a button must take its color from
# here, not from :func:`schema_chip_classes` (which is for static label chips).
CHIP_GROUP_QUASAR_COLOR: tuple[str, ...] = (
    "light-blue-7",  # sky
    "deep-purple-6",  # violet
    "teal-7",  # teal
    "amber-8",  # amber
    "pink-6",  # rose
    "indigo-6",  # indigo
    "green-7",  # emerald
    "purple-6",  # fuchsia
)


def chip_group_quasar_color(group: str) -> str:
    """Return the Quasar ``color`` name for ``group`` (for a clickable q-btn chip)."""
    return CHIP_GROUP_QUASAR_COLOR[chip_group_index(group)]


def schema_chip_classes(group: str, *, selected: bool) -> str:
    """Tailwind classes for a selectable object chip colored by its ``group``.

    Selected chips are filled in their group's light tint with a solid border and
    colored text (a clear "on" state); unselected chips are a quiet gray outline
    that only borrows the group's text accent, so the grouping is legible without
    shouting. The chip is always clickable (the caller wires the toggle).
    """
    border, text, fill = CHIP_GROUP_PALETTE[chip_group_index(group)]
    base = "cursor-pointer select-none transition-colors"
    if selected:
        return f"{base} {border} {text} {fill} font-medium"
    return f"{base} border-gray-300 {text} bg-white hover:bg-gray-50"


# Quasar's QTable puts ``q-table--no-wrap`` on its container unless the ``wrap-cells``
# prop is set, and that class is what carries ``white-space: nowrap`` onto every
# ``th``/``td`` (verified in a real browser: the rule matching the cell is
# ``.q-table--no-wrap th, .q-table--no-wrap td``). So a table whose cells must wrap has
# TWO mechanisms available, and they are not interchangeable:
#
# * :data:`WRAP_CELLS_PROP` -- the native prop, for a column of PROSE. Wrapping at word
#   boundaries is all it needs, and no stylesheet is involved.
# * :data:`FIT_TABLE_CLASS` (below) -- for a column whose long content is a single
#   unbreakable token (``schema.very_long_table_name``). ``wrap-cells`` alone cannot help
#   there: with no space to break at, the cell still pins the table open, so that column
#   additionally needs ``word-break: break-all``.
#
# A many-column ``ui.table`` that must fit its card instead of growing a horizontal
# scrollbar. A multi-word header ("Source rows (est.)") or a long ``schema.table`` name
# pins the table wider than its container and ``.q-table__middle`` starts scrolling -- a
# bottom scrollbar inside a card the rest of the page does not have.
#
# Two rules, and BOTH are needed: letting the headers wrap reclaims most of the width,
# but ``word-break`` on the name column does nothing while ``nowrap`` is still set (a
# break opportunity cannot be taken if wrapping is forbidden) -- that single omission left
# the name column pinned at its full width and the scrollbar in place at every width
# tested. Only the FIRST column is allowed to break mid-word: the rest hold
# thousands-separated figures, which have no break opportunity anyway and read badly split.
# Applied via ``ui.add_css`` (de-duplicated by content) plus this class on the table.
#
# Measured in a real browser against the columns/rows/slots the app ACTUALLY passes to
# ``ui.table`` (captured out of ``_render_migration_table_status``, not a hand-copy --
# the first hand-written probe understated the cell widths and so understated the
# overflow). Card width -> horizontal overflow, before / after:
#   1280px -> 0 / 0    1100px -> 59px / 0    1000px -> 159px / 0
#    950px -> 209px / 0    900px -> 259px / 0    850px -> 309px / 0
#    800px -> 359px / 14px
# ZERO clipped cells at every width in both cases. So this is NOT a promise that a
# scrollbar can never appear: below roughly an 820px card the ten numeric columns hit a
# floor no wrapping can shrink, and a scrollbar there is the correct outcome rather than
# hidden data.
FIT_TABLE_CLASS = "dsql-fit-table"
FIT_TABLE_CSS = """
.dsql-fit-table thead th {
  white-space: normal;
  vertical-align: bottom;
  line-height: 1.2;
}
.dsql-fit-table thead th:first-child,
.dsql-fit-table tbody td:first-child {
  white-space: normal;
  word-break: break-all;
}
"""

# Quasar QTable prop that lets cell text WRAP instead of being held on one line and clipped
# (it is what removes ``q-table--no-wrap``; see the note above). Use it on any table with a
# prose column -- a remediation, a detail, an explanation -- because such a column is always
# the widest, so it is the first thing pushed out of view and the last thing the operator can
# read. Measured on the prerequisite results table with the real 801-character
# detail+remediation of a failed PostgreSQL replication-objects check, in a 1304px-wide card:
# without it the cell was 4656px on one line and ``.q-table__middle`` scrolled (scrollWidth
# 5082); with it the cell wraps to 1092px, scrollWidth equals the viewport (no horizontal
# scrollbar) and the row grows from 48px to 112px. Height is the correct trade: an
# operator can scroll the page, and a hidden remediation is the whole cost of not doing it.
WRAP_CELLS_PROP = "wrap-cells"


def fit_table_css(ui) -> None:
    """Install :data:`FIT_TABLE_CSS` once, so a wide table fits its card.

    Call before building a table that carries :data:`FIT_TABLE_CLASS`. ``ui.add_css``
    de-duplicates by content, so calling it per render (or per poll) is free.
    """
    ui.add_css(FIT_TABLE_CSS)  # type: ignore[attr-defined]


# Border/shape for a collapsible ``ui.expansion`` so it reads as its own panel like
# the bordered ``ui.card`` sections around it. A bare expansion draws no border, so
# collapsible items (connector config, deploy log, Delete CDC infrastructure, ...) sat
# as borderless headers that looked unstyled next to every carded section. Apply this
# (usually with ``w-full``) to keep every collapsible panel matching the cards. Kept
# here as the single source of truth so the shade cannot drift per screen.
EXPANSION_PANEL_CLASSES = "rounded-md border border-gray-200"


# ---------------------------------------------------------------------------
# Code surface + diff (Cloudscape "CodeEditor"-style)
# ---------------------------------------------------------------------------

# AWS Console renders code on a NEUTRAL surface and keeps semantic color to narrow
# accents -- a status gutter, a border, a badge -- never a wash across the whole
# reading area. A heterogeneous MySQL->DSQL conversion rewrites nearly every line, so
# tinting each changed row filled the entire panel red/green: it read as an error
# report, made the monospace text harder to read, and looked amateurish next to real
# console surfaces. These tokens are the single source of truth for that treatment.
CODE_SURFACE_CLASSES = "bg-white border border-slate-200 rounded-lg overflow-hidden"
CODE_HEADER_CLASSES = "bg-slate-50 border-b border-slate-200"
CODE_HEADER_LABEL_CLASSES = (
    "text-xs font-semibold tracking-wide text-slate-600 uppercase"
)
CODE_TEXT_CLASSES = "font-mono text-xs leading-relaxed text-slate-800"



# ---------------------------------------------------------------------------
# Radio tiles (Cloudscape "Tiles")
# ---------------------------------------------------------------------------


def radio_tiles(
    ui,
    options,
    *,
    selected,
    on_select,
    locked: bool = False,
    compact: bool = False,
) -> None:
    """Render a Cloudscape "Tiles" group: bordered radio cards, one per choice.

    AWS uses tiles (not a segmented control) when the choice is a *decision with
    consequences* and each option needs a sentence of explanation -- the segmented
    control is for switching views. This is the single source of truth for that look:
    a bordered card per option, primary border + tint on the selected one, a
    radio glyph, an optional leading icon, a bold label, and an optional description.

    ``options`` is a sequence of ``(value, icon, label, description)`` tuples;
    ``icon`` and ``description`` may be empty. ``selected`` is the currently chosen
    value (compared by equality). ``on_select`` is called with the clicked value --
    including when it is already selected, so a caller can treat re-selecting as
    confirming a default. ``locked`` mutes the group and drops the click handlers.
    ``compact`` drops the min-height and tightens padding for a small inline group.
    """
    with ui.row().classes("w-full gap-3 items-stretch no-wrap"):
        for value, icon, label, description in options:
            is_selected = value == selected
            border = "border-blue-500" if is_selected else "border-gray-300"
            bg = "bg-blue-50" if is_selected else "bg-white"
            interactivity = (
                "opacity-60 cursor-not-allowed"
                if locked
                else "cursor-pointer hover:border-blue-400"
            )
            padding = "p-2" if compact else "p-3"
            tile = ui.card().classes(
                f"flex-1 {padding} rounded-lg border {border} {bg} {interactivity} "
                "transition-colors gap-1"
            )
            if not locked:
                tile.on("click", lambda _e=None, _v=value: on_select(_v))
            with tile:
                with ui.row().classes("items-center gap-2 no-wrap"):
                    ui.icon(
                        "radio_button_checked"
                        if is_selected
                        else "radio_button_unchecked",
                        color="primary" if is_selected else "grey-6",
                    ).classes("text-lg")
                    if icon:
                        ui.icon(
                            icon, color="primary" if is_selected else "grey-7"
                        ).classes("text-lg")
                    ui.label(label).classes("text-sm font-semibold")
                if description:
                    ui.label(description).classes("text-xs text-gray-600")


# ---------------------------------------------------------------------------
# Filter dropdown (Cloudscape collection "filtering" Select)
# ---------------------------------------------------------------------------

# AWS Console list views filter a collection with compact, outlined "Select"
# dropdowns (one per property, e.g. an EC2 instance-state filter) sitting in a
# filter bar above the list -- not a segmented control (which suits 2-4 mutually
# exclusive views, not a property with several values that combine). This is the
# single source of truth for that look: a dense, outlined, white-background
# dropdown with a floating property label. Use ``filter_bar`` to wrap several.
FILTER_SELECT_PROPS = "outlined dense options-dense"
FILTER_SELECT_CLASSES = "bg-white text-sm min-w-[13rem]"


def filter_bar(ui, *, classes: str = ""):
    """Return a row container for a group of :func:`filter_select` dropdowns.

    A left-aligned, wrapping row with consistent gaps -- the Cloudscape "filtering"
    bar that sits above a filtered collection. Use as a context manager::

        with filter_bar(ui):
            filter_select(ui, label="Classification", ...)
            filter_select(ui, label="Estimated manual effort", ...)
    """
    return ui.row().classes(
        f"items-center gap-3 flex-wrap {classes}".strip()
    )


def filter_select(ui, *, label, options, value, on_change, classes: str = ""):
    """Render an AWS Console (Cloudscape filtering "Select")-style filter dropdown.

    ``options`` is a ``{value: display_label}`` mapping (as ``ui.select`` takes);
    ``label`` is the property name shown as the floating caption; ``value`` /
    ``on_change`` are forwarded unchanged. Reusing this keeps every list filter in
    the app visually identical instead of styling a ``ui.select`` ad hoc. Returns
    the created select so the caller can chain (e.g. ``.tooltip(...)``).
    """
    select = ui.select(options, value=value, label=label, on_change=on_change)
    select.props(FILTER_SELECT_PROPS)
    select.classes(f"{FILTER_SELECT_CLASSES} {classes}".strip())
    return select


# The free-text box of the same filter bar (Cloudscape "TextFilter"). Outlined, dense and
# clearable like Schema Conversion's "Filter objects by name" box, white like the
# selects beside it, and debounced: a list filtered on the server is redrawn once per
# pause in typing instead of on every keystroke.
FILTER_INPUT_PROPS = "outlined dense clearable"
FILTER_INPUT_CLASSES = "bg-white text-sm min-w-[16rem]"
FILTER_INPUT_DEBOUNCE_MS = 300


def filter_input(ui, *, placeholder, value="", on_change, classes: str = ""):
    """Render the text filter of a :func:`filter_bar` (Cloudscape filtering "TextFilter").

    ``on_change`` receives the (debounced) value change, as ``ui.input`` delivers it; a
    cleared box reports ``None``. Returns the created input so the caller can set or read
    its value.
    """
    box = ui.input(placeholder=placeholder, value=value, on_change=on_change)
    box.props(f"{FILTER_INPUT_PROPS} debounce={FILTER_INPUT_DEBOUNCE_MS}")
    box.classes(f"{FILTER_INPUT_CLASSES} {classes}".strip())
    return box


# ---------------------------------------------------------------------------
# Container header (Cloudscape "Container"/"Header")
# ---------------------------------------------------------------------------


def section_header(ui, *, icon: str, title: str, badge: Optional[Tuple[str, str]] = None):
    """Render an AWS-console-style card section header: icon + title + badge.

    A leading service glyph (in the primary color) and a bold title on the left,
    with an optional status badge pushed to the right -- the consistent header
    band Cloudscape puts atop a "Container". ``badge`` is an optional
    ``(label, quasar_color)`` tuple; when given, the created ``ui.badge`` is
    returned so the caller can update it later. Returns ``None`` when no badge.
    """
    with ui.row().classes("items-center gap-2 w-full no-wrap"):
        ui.icon(icon, color="primary").classes("text-2xl")
        ui.label(title).classes("text-lg font-semibold")
        ui.space()
        if badge is not None:
            label, color = badge
            return ui.badge(label).props(f"color={color} outline")
    return None


# ---------------------------------------------------------------------------
# Definition row (Cloudscape "key-value pairs" / definition list)
# ---------------------------------------------------------------------------


def definition_row(ui, term, description: str = "", *, term_width: str = "min-w-[10rem]"):
    """Render one AWS-style definition row: a bold term beside its description.

    A scannable alternative to a bullet list for a legend/glossary: the bold
    ``term`` (e.g. a table column name) sits on the left at a fixed min-width so
    terms align into a column, and the description flows to its right. Returns the
    **description container** so the caller can append rich content — e.g. status
    badges that match a table's cells — via ``with``::

        desc = definition_row(ui, "Consistency")
        with desc:
            ui.badge("consistent").props("color=positive outline")

    When ``description`` text is given it is rendered as a plain label inside that
    container. Reusing this keeps every in-app legend visually identical.
    """
    with ui.row().classes("items-start gap-2 w-full no-wrap"):
        ui.label(term).classes(
            f"text-xs font-semibold text-gray-900 {term_width} shrink-0"
        )
        desc = ui.row().classes("items-center gap-1.5 flex-1 flex-wrap")
        if description:
            with desc:
                ui.label(description).classes("text-xs text-gray-600")
    return desc


# ---------------------------------------------------------------------------
# Form field (Cloudscape "FormField")
# ---------------------------------------------------------------------------


def form_field(
    ui,
    *,
    label: str,
    description: str = "",
    constraint: str = "",
    help_text: str = "",
    control_width: str = "w-24",
):
    """Render one AWS Console (Cloudscape "FormField") settings row.

    Cloudscape pairs every control with a VISIBLE label, a description explaining what
    it does, and constraint text stating the accepted values. This app previously hid
    the description behind a hover-only info glyph to keep each knob on one line, which
    made the form unreadable at a glance: you had to hover five fields in turn to learn
    what any of them did, and hover text is unavailable on touch.

    Layout: label and control share the top line (control right-aligned, so a column of
    inputs aligns down the panel), with the description and constraint on a quieter
    second line. That keeps a dense settings list scannable while still showing the
    guidance inline.

    ``help_text`` is Cloudscape's "info" affordance: a small glyph after the label whose
    tooltip carries the deeper explanation -- when to change the value, what it costs,
    when it takes effect. This is NOT the old anti-pattern: ``description`` stays visible,
    so the field is still fully readable without hovering, and the tooltip only holds the
    detail that would bloat the row. Use it for a knob whose guidance is genuinely long.

    Returns the **control container** so the caller places the input via ``with``::

        with form_field(ui, label="Rows per batch", description="…", constraint="1–3000"):
            ui.number(...)
    """
    with ui.column().classes("gap-0.5 w-full"):
        with ui.row().classes("items-center gap-3 no-wrap w-full"):
            if help_text:
                # Label + glyph must sit together, so wrap them; without this the glyph
                # is pushed to the far right by the label's flex-1.
                with ui.row().classes("items-center gap-1 no-wrap flex-1 min-w-0"):
                    ui.label(label).classes(
                        "text-sm font-medium text-gray-900 truncate"
                    )
                    ui.icon("info_outline").classes(
                        "text-gray-400 text-sm cursor-help shrink-0"
                    ).tooltip(help_text)
            else:
                ui.label(label).classes(
                    "text-sm font-medium text-gray-900 flex-1 min-w-0 truncate"
                )
            slot = ui.row().classes(
                f"items-center justify-end no-wrap shrink-0 {control_width}"
            )
        if description or constraint:
            with ui.row().classes("items-baseline gap-2 no-wrap w-full"):
                if description:
                    ui.label(description).classes(
                        "text-xs text-gray-500 leading-snug flex-1 min-w-0"
                    )
                if constraint:
                    # Monospace so the accepted values read as data, and right-aligned
                    # under the control they constrain.
                    ui.label(constraint).classes(
                        "text-xs text-gray-400 font-mono shrink-0"
                    )
    return slot


__all__ = [
    "CODE_THEME",
    "install_theme",
    "NOTICE_STYLE",
    "notice_box_classes",
    "notice_container",
    "render_notice",
    "fenced_code",
    "render_code",
    "ACTIVITY_EVENT_STYLE",
    "render_activity_event",
    "render_segmented_bar",
    "INLINE_HINT_TEXT",
    "inline_hint",
    "BADGE_TONES",
    "badge_classes",
    "STATE_TONES",
    "render_state",
    "render_tag",
    "STATUS_DOT_TONES",
    "render_status_dot",
    "STATUS_PILL_TONES",
    "render_status_pill",
    "CHIP_GROUP_PALETTE",
    "CHIP_GROUP_QUASAR_COLOR",
    "chip_group_index",
    "chip_group_text_class",
    "chip_group_quasar_color",
    "schema_chip_classes",
    "EXPANSION_PANEL_CLASSES",
    "WRAP_CELLS_PROP",
    "FILTER_SELECT_PROPS",
    "FILTER_SELECT_CLASSES",
    "filter_bar",
    "filter_select",
    "definition_row",
    "form_field",
    "section_header",
]
