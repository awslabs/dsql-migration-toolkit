# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the shared AWS-style design system (ui.design).

These lock in the single-source-of-truth contract: the tone palette is complete
and Tailwind-only, and the renderers emit the expected box/label structure with a
NiceGUI double (no running server). Other UI modules delegate to these helpers, so
keeping them correct keeps the whole app's visual language consistent.
"""

from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from dsql_migrator.ui import design
from dsql_migrator.ui.design import (
    AI_ACCENT_BG,
    AI_ACCENT_BORDER,
    AI_ACCENT_BUBBLE_BG,
    AI_ACCENT_COLOR,
    AI_ACCENT_TEXT,
    BADGE_TONES,
    CHIP_GROUP_TEXT,
    INLINE_HINT_TEXT,
    NOTICE_STYLE,
    STATE_TONES,
    STATUS_PILL_TONES,
    EXPANSION_PANEL_CLASSES,
    badge_classes,
    button_spinner,
    chip_group_text_class,
    fenced_code,
    inline_hint,
    install_theme,
    render_code,
    render_notice,
    render_state,
    render_tag,
    section_header,
)


class _El:
    """Chainable no-op element double; records classes/props/icon if asked."""

    def __init__(self, recorder, kind, icon=None):
        self._recorder = recorder
        self._kind = kind
        self._icon = icon

    def classes(self, value="", *_a, **_k):
        if value:
            self._recorder.classes.append(value)
        return self

    def props(self, value="", *_a, **_k):
        if value:
            self._recorder.props.append(value)
        return self

    def on(self, event, handler=None, *_a, **_k):
        # radio_tiles registers each tile's selection as a click on its card.
        if event == "click" and handler is not None:
            self._recorder.clicks.append(handler)
        return self

    def tooltip(self, text="", *_a, **_k):
        # Recorded separately from `texts`: tooltip content is NOT visible text, and the
        # design rule is that guidance must not live only here.
        if text:
            self._recorder.tooltips.append(str(text))
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _RecordingUi:
    """Minimal NiceGUI stand-in capturing emitted text, icons, classes and props."""

    def __init__(self):
        self.texts: list[str] = []
        self.icons: list[str] = []
        self.classes: list[str] = []
        self.props: list[str] = []
        self.spinner_colors: list[str] = []
        self.clicks: list = []  # radio_tiles click handlers, in render order
        self.tooltips: list[str] = []  # hover-only text, kept apart from `texts`

    def spinner(self, *_a, color=None, **_k):
        self.spinner_colors.append(str(color))
        return _El(self, "spinner")

    def card(self, *_a, **_k):
        return _El(self, "card")

    def row(self, *_a, **_k):
        return _El(self, "row")

    def column(self, *_a, **_k):
        return _El(self, "column")

    def label(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _El(self, "label")

    def icon(self, name="", *_a, **_k):
        if name:
            self.icons.append(str(name))
        return _El(self, "icon", icon=name)

    def space(self, *_a, **_k):
        return _El(self, "space")

    def badge(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _El(self, "badge")

    def element(self, tag="div", *_a, **_k):
        return _El(self, tag)

    def select(self, options=None, *_a, value=None, label=None, on_change=None, **_k):
        # Record the option labels and the floating property label so a test can
        # assert what the filter dropdown offered; returns a chainable double.
        if label:
            self.texts.append(str(label))
        if isinstance(options, dict):
            self.texts.extend(str(v) for v in options.values())
        elif isinstance(options, (list, tuple)):
            self.texts.extend(str(v) for v in options)
        return _El(self, "select")

    def input(self, *_a, placeholder=None, value=None, on_change=None, **_k):
        # The placeholder is what an empty box shows, so it is recorded as visible text.
        if placeholder:
            self.texts.append(str(placeholder))
        self.input_on_change = on_change
        return _El(self, "input")


# ---------------------------------------------------------------------------
# Palette invariants
# ---------------------------------------------------------------------------


def test_notice_palette_has_all_four_tones() -> None:
    assert set(NOTICE_STYLE) == {"info", "success", "warning", "error"}
    for tone, (bg, border, icon_color, icon) in NOTICE_STYLE.items():
        # One palette: Tailwind *-50 backgrounds, *-200 borders, *-600 icons.
        assert bg.endswith("-50"), f"{tone} bg should be a -50 shade: {bg}"
        assert border.endswith("-200"), f"{tone} border should be -200: {border}"
        assert icon_color.endswith("-600"), f"{tone} icon should be -600: {icon_color}"
        assert icon, f"{tone} must have a default icon"


def test_notice_palette_uses_amber_not_orange_for_warning() -> None:
    bg, border, icon_color, _icon = NOTICE_STYLE["warning"]
    assert "amber" in bg and "amber" in border and "amber" in icon_color
    assert "orange" not in (bg + border + icon_color)


def test_ai_accent_tokens_are_a_single_indigo_source_of_truth() -> None:
    # The AI DBA brand accent must live in ONE place (design.py), not be re-typed
    # inline in the panel. One indigo family across the token set; caller composes
    # the border shorthand (border / border-b) with the border COLOR token.
    assert AI_ACCENT_COLOR == "indigo-6"
    assert AI_ACCENT_TEXT == "text-indigo-700"
    assert AI_ACCENT_BG == "bg-indigo-50"
    assert AI_ACCENT_BORDER == "indigo-100"  # color only (no "border-" prefix)
    assert AI_ACCENT_BUBBLE_BG == "bg-indigo-600"
    # All accent tokens are the same brand hue (indigo), so the surface reads coherent.
    for token in (AI_ACCENT_COLOR, AI_ACCENT_TEXT, AI_ACCENT_BG,
                  AI_ACCENT_BORDER, AI_ACCENT_BUBBLE_BG):
        assert "indigo" in token


def test_ai_panel_does_not_hardcode_indigo_inline() -> None:
    # Regression: the panel must reference the design-system AI-accent tokens, not
    # re-type "indigo-..." in class/props strings (the CLAUDE.md single-source rule).
    import inspect

    from dsql_migrator.ui import ai_panel

    src = inspect.getsource(ai_panel)
    for line in src.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            continue  # a descriptive comment may mention the color
        assert "indigo-" not in line, f"hardcoded indigo in ai_panel: {line!r}"


def test_badge_tones_present_and_fallback() -> None:
    assert {"ok", "bad", "active", "neutral", "reconnect"} <= set(BADGE_TONES)
    assert badge_classes("ok") == BADGE_TONES["ok"]
    # Unknown tone falls back to neutral, never raises.
    assert badge_classes("does-not-exist") == BADGE_TONES["neutral"]


# ---------------------------------------------------------------------------
# Status pill, state and tag
# ---------------------------------------------------------------------------


def test_status_pill_tones_cover_badge_tones() -> None:
    from dsql_migrator.ui.design import STATUS_PILL_TONES

    assert set(STATUS_PILL_TONES) >= {"ok", "bad", "active", "neutral", "reconnect"}


def test_render_status_pill_emits_dot_text_and_tinted_container() -> None:
    from dsql_migrator.ui.design import STATUS_PILL_TONES, render_status_pill

    ui = _RecordingUi()
    render_status_pill(ui, "Connected", tone="ok")
    assert "Connected" in ui.texts
    blob = " ".join(ui.classes)
    dot_bg, text_color, pill_bg = STATUS_PILL_TONES["ok"]
    assert dot_bg in blob  # the leading status dot
    assert text_color in blob  # the label color
    assert pill_bg in blob  # the tinted pill container
    assert "rounded-full" in blob  # rendered as a pill, not loose text


def test_render_status_pill_unknown_tone_falls_back() -> None:
    from dsql_migrator.ui.design import STATUS_PILL_TONES, render_status_pill

    ui = _RecordingUi()
    render_status_pill(ui, "Unknown", tone="does-not-exist")
    blob = " ".join(ui.classes)
    _dot_bg, _text_color, pill_bg = STATUS_PILL_TONES["neutral"]
    assert pill_bg in blob


@pytest.mark.parametrize("tone", sorted(STATE_TONES))
def test_a_state_is_told_by_an_icon_and_by_words(tone: str) -> None:
    ui = _RecordingUi()
    render_state(ui, "In progress", tone=tone)
    assert ui.icons == [STATE_TONES[tone][0]] and ui.texts == ["In progress"]
    assert "text-[13px]" in " ".join(ui.classes)


def test_only_a_link_or_a_button_has_blue_text() -> None:
    # A running state in the blue of a link invites a click that does nothing.
    blue = re.compile(r"text-(blue|sky)-")
    words = [tone[2] for tone in STATE_TONES.values()]
    words += [tone[1] for tone in STATUS_PILL_TONES.values()]
    words += BADGE_TONES.values()
    assert not [classes for classes in words if blue.search(classes)]


def test_a_tag_is_grey_and_a_long_name_wraps_inside_it() -> None:
    ui = _RecordingUi()
    render_tag(ui, "id=7", classes="font-mono")
    (classes,) = ui.classes
    assert ui.icons == [] and "bg-gray-100" in classes and "text-gray-700" in classes
    assert "max-w-full" in classes and "[overflow-wrap:anywhere]" in classes
    assert classes.endswith(" font-mono")


# ---------------------------------------------------------------------------
# render_notice
# ---------------------------------------------------------------------------


def test_render_notice_emits_header_body_and_tone_icon() -> None:
    ui = _RecordingUi()
    render_notice(ui, tone="success", header="Done", body="All good.")
    assert "Done" in ui.texts
    assert "All good." in ui.texts
    # Default icon for the tone is used.
    assert NOTICE_STYLE["success"][3] in ui.icons
    # The box carries the tone's background + border classes.
    blob = " ".join(ui.classes)
    assert NOTICE_STYLE["success"][0] in blob  # bg
    assert NOTICE_STYLE["success"][1] in blob  # border


def test_render_notice_unknown_tone_falls_back_to_info() -> None:
    ui = _RecordingUi()
    render_notice(ui, tone="bogus", header="Heads up")
    assert NOTICE_STYLE["info"][3] in ui.icons


def test_render_activity_event_is_a_cohesive_tinted_chip() -> None:
    from dsql_migrator.ui.design import ACTIVITY_EVENT_STYLE, render_activity_event

    ui = _RecordingUi()
    render_activity_event(ui, "Source (MySQL) connection test failed", tone="error")
    assert "Source (MySQL) connection test failed" in ui.texts
    blob = " ".join(ui.classes)
    bg, border, icon_color, icon = ACTIVITY_EVENT_STYLE["error"]
    # Cohesive: tinted background + matching border + matching icon color (not a bare
    # white box with a loud edge), and the tone's default glyph.
    assert bg in blob and border in blob and icon_color in blob
    assert icon in ui.icons
    # Text stays dark and readable, not faint gray.
    assert "text-gray-700" in blob


def test_render_activity_event_unknown_tone_falls_back_to_info() -> None:
    from dsql_migrator.ui.design import ACTIVITY_EVENT_STYLE, render_activity_event

    ui = _RecordingUi()
    render_activity_event(ui, "Something happened", tone="bogus")
    assert ACTIVITY_EVENT_STYLE["info"][3] in ui.icons


def test_notice_container_is_the_same_box_and_yields_room_for_the_actions() -> None:
    """One alert can state a situation AND carry the routes out of it.

    The Cloudscape pattern; the alternative (one notice per option) repeats the severity
    per box and makes whichever option happens to carry a button read as the endorsed one.
    """
    from dsql_migrator.ui.design import notice_box_classes, notice_container

    ui = _RecordingUi()
    with notice_container(
        ui, tone="warning", header="Cannot be gapless", body="Two ways forward."
    ):
        ui.label("Route A")
        ui.label("Route B")

    assert "Cannot be gapless" in ui.texts
    assert "Two ways forward." in ui.texts
    # The content really landed INSIDE (after the header/body), not before or instead.
    assert ui.texts.index("Route A") > ui.texts.index("Two ways forward.")
    assert "Route B" in ui.texts
    # Identical box treatment to render_notice -- same tone palette, same geometry.
    assert notice_box_classes("warning") in ui.classes
    assert NOTICE_STYLE["warning"][3] in ui.icons


def test_notice_container_and_render_notice_share_one_box_definition() -> None:
    """Two hand-copied class strings would drift the moment one is tuned."""
    from dsql_migrator.ui.design import notice_box_classes, notice_container

    a = _RecordingUi()
    render_notice(a, tone="error", header="h")
    b = _RecordingUi()
    with notice_container(b, tone="error", header="h"):
        pass
    box = notice_box_classes("error")
    assert box in a.classes and box in b.classes
    bg, border, _ic, _icon = NOTICE_STYLE["error"]
    assert bg in box and border in box


def test_notice_container_icon_override_and_unknown_tone_fallback() -> None:
    from dsql_migrator.ui.design import notice_box_classes, notice_container

    ui = _RecordingUi()
    with notice_container(ui, tone="warning", header="h", icon="history_toggle_off"):
        pass
    assert "history_toggle_off" in ui.icons
    assert NOTICE_STYLE["warning"][3] not in ui.icons

    other = _RecordingUi()
    with notice_container(other, tone="bogus", header="h"):
        pass
    assert NOTICE_STYLE["info"][3] in other.icons
    assert notice_box_classes("bogus") == notice_box_classes("info")


class _Node:
    """An element of :class:`_TreeUi`: its kind, text, classes and children."""

    def __init__(self, ui, kind, text=""):
        self._ui = ui
        self.kind = kind
        self.text = text
        self.class_list: list[str] = []
        self.children: list["_Node"] = []

    def classes(self, value="", *_a, **_k):
        if value:
            self.class_list.append(value)
        return self

    def props(self, *_a, **_k):
        return self

    def __enter__(self):
        self._ui.stack.append(self)
        return self

    def __exit__(self, *exc):
        self._ui.stack.pop()
        return False


class _TreeUi:
    """A NiceGUI stand-in that records which element each one was created in."""

    def __init__(self):
        self.root = _Node(self, "root")
        self.stack = [self.root]

    def _make(self, kind, text=""):
        node = _Node(self, kind, str(text))
        self.stack[-1].children.append(node)
        return node

    def column(self, *_a, **_k):
        return self._make("column")

    def row(self, *_a, **_k):
        return self._make("row")

    def icon(self, name="", *_a, **_k):
        return self._make("icon", name)

    def label(self, text="", *_a, **_k):
        return self._make("label", text)

    def badge(self, text="", *_a, **_k):
        return self._make("badge", text)

    def space(self, *_a, **_k):
        return self._make("space")


def test_notice_panel_puts_header_controls_in_the_header_row_and_content_below() -> None:
    """cdcui-7: a monitoring panel's header carries controls (a count badge, a refresh)
    and its content runs full-width below -- what notice_container cannot lay out."""
    from dsql_migrator.ui.design import notice_box_classes, notice_panel

    ui = _TreeUi()
    with notice_panel(ui, tone="warning", header="Dead letters") as (header_row, body):
        with header_row:
            ui.badge("3 quarantined")
            ui.space()
        ui.label("Health message")
    (panel,) = ui.root.children
    assert panel is body and panel.kind == "column"
    bg, border, icon_color, icon = NOTICE_STYLE["warning"]
    assert panel.class_list == [f"w-full gap-2 rounded-md border {border} {bg} p-3"]
    header, message = panel.children
    assert header is header_row and header.kind == "row"
    assert [(c.kind, c.text) for c in header.children] == [
        ("icon", icon), ("label", "Dead letters"), ("badge", "3 quarantined"), ("space", ""),
    ]
    assert f"{icon_color} text-lg" in header.children[0].class_list
    assert "text-sm font-semibold text-gray-900" in header.children[1].class_list
    assert (message.kind, message.text) == ("label", "Health message")
    # The panel has the notice box's tint, border and padding.
    assert bg in notice_box_classes("warning") and "p-3" in notice_box_classes("warning")


def test_notice_panel_icon_override_and_unknown_tone_fallback() -> None:
    from dsql_migrator.ui.design import notice_panel

    ui = _TreeUi()
    with notice_panel(ui, tone="error", header="h", icon="schema"):
        pass
    (panel,) = ui.root.children
    assert panel.children[0].children[0].text == "schema"
    assert NOTICE_STYLE["error"][2] + " text-lg" in panel.children[0].children[0].class_list

    other = _TreeUi()
    with notice_panel(other, tone="bogus", header="h"):
        pass
    (panel,) = other.root.children
    bg, border, _icon_color, icon = NOTICE_STYLE["info"]
    assert panel.class_list == [f"w-full gap-2 rounded-md border {border} {bg} p-3"]
    assert panel.children[0].children[0].text == icon


def test_notice_panel_and_notice_box_share_one_frame_definition(monkeypatch) -> None:
    """Review follow-up to cdcui-7: the panel's tint, border, rounding and padding come
    from the same definition as notice_box_classes, so retuning that one frame moves
    render_notice, notice_container and the CDC panels together -- a hand-copied string
    in notice_panel would leave the panels behind with the suite green."""
    from dsql_migrator.ui import design

    bg, border, _icon_color, _icon = NOTICE_STYLE["warning"]
    assert design._notice_frame_classes("warning") == f"rounded-md border {border} {bg} p-3"
    assert design._notice_frame_classes("bogus") == design._notice_frame_classes("info")

    monkeypatch.setattr(design, "_notice_frame_classes", lambda tone: f"FRAME-{tone}")
    assert design.notice_box_classes("error") == "items-start gap-2 no-wrap w-full FRAME-error"
    ui = _TreeUi()
    with design.notice_panel(ui, tone="error", header="h"):
        pass
    (panel,) = ui.root.children
    assert panel.class_list == ["w-full gap-2 FRAME-error"]


def test_the_cdc_monitoring_panels_are_notice_panels() -> None:
    """The catalog-drift notice, the schema-drift banner and the dead-letter panel no
    longer assemble their box from NOTICE_STYLE by hand."""
    import inspect

    from dsql_migrator.ui.data_migration import _cdc_monitoring as cm

    for render in (
        cm._render_cdc_catalog_drift_notice,
        cm._render_cdc_schema_drift_banner,
        cm._render_cdc_dlq_panel,
    ):
        source = inspect.getsource(render)
        assert "with notice_panel(" in source, render.__name__
        assert "NOTICE_STYLE" not in source and "rounded-md border" not in source


def test_render_notice_icon_override() -> None:
    ui = _RecordingUi()
    render_notice(ui, tone="info", header="Cost", body="x", icon="payments")
    assert "payments" in ui.icons
    assert NOTICE_STYLE["info"][3] not in ui.icons


def test_render_notice_body_optional() -> None:
    ui = _RecordingUi()
    render_notice(ui, tone="info", header="Header only")
    assert ui.texts == ["Header only"]


def test_render_notice_busy_swaps_the_glyph_for_a_spinner_and_badge() -> None:
    # A static icon cannot distinguish "this is happening right now" from "here is a
    # fact", so a notice reporting a long-running background operation (a CDC teardown
    # runs ~15-45 min) marks itself busy: animated spinner + "In progress" badge.
    ui = _RecordingUi()
    render_notice(ui, tone="info", header="Teardown in progress", body="~15-45 min.")
    assert ui.spinner_colors == []          # not busy -> no spinner
    assert NOTICE_STYLE["info"][3] in ui.icons

    busy = _RecordingUi()
    render_notice(
        busy, tone="info", header="Teardown in progress", body="~15-45 min.", busy=True
    )
    assert busy.spinner_colors == ["primary"]  # tone -> Quasar color
    assert busy.icons == []                    # the spinner REPLACES the static glyph
    assert "In progress" in busy.texts
    assert "Teardown in progress" in busy.texts
    assert "~15-45 min." in busy.texts


def test_render_notice_busy_spinner_color_follows_the_tone() -> None:
    # ui.spinner takes a Quasar color name, while NOTICE_STYLE holds a Tailwind text
    # class -- so the mapping is explicit and must cover every tone.
    from dsql_migrator.ui.design import _QUASAR_SPINNER_COLOR, quasar_color

    assert set(_QUASAR_SPINNER_COLOR) == set(NOTICE_STYLE)
    for tone, expected in _QUASAR_SPINNER_COLOR.items():
        ui = _RecordingUi()
        render_notice(ui, tone=tone, header="x", busy=True)
        assert ui.spinner_colors == [expected], tone

        assert quasar_color(tone) == expected  # a badge beside the notice

    # An unknown tone still renders (falls back like the palette does).
    unknown = _RecordingUi()
    render_notice(unknown, tone="bogus", header="x", busy=True)
    assert unknown.spinner_colors == ["primary"]


# ---------------------------------------------------------------------------
# section_header
# ---------------------------------------------------------------------------


def test_section_header_with_badge_returns_badge_element() -> None:
    ui = _RecordingUi()
    badge_el = section_header(
        ui, icon="storage", title="Source", badge=("Connected", "positive")
    )
    assert "Source" in ui.texts
    assert "Connected" in ui.texts
    assert "storage" in ui.icons
    assert badge_el is not None


def test_section_header_without_badge_returns_none() -> None:
    ui = _RecordingUi()
    result = section_header(ui, icon="cloud", title="Target")
    assert result is None
    assert "Target" in ui.texts


# ---------------------------------------------------------------------------
# inline_hint
# ---------------------------------------------------------------------------


def test_inline_hint_palette_complete_and_warning_is_amber() -> None:
    assert set(INLINE_HINT_TEXT) == {"info", "success", "warning", "error", "neutral"}
    # One palette: warnings are amber (never orange), all are Tailwind text colors.
    assert INLINE_HINT_TEXT["warning"] == "text-amber-700"
    assert "orange" not in " ".join(INLINE_HINT_TEXT.values())
    for tone, cls in INLINE_HINT_TEXT.items():
        assert cls.startswith("text-"), tone


def test_inline_hint_applies_tone_color_and_emits_text() -> None:
    ui = _RecordingUi()
    inline_hint(ui, "Select at least one table", tone="warning")
    assert "Select at least one table" in ui.texts
    blob = " ".join(ui.classes)
    assert INLINE_HINT_TEXT["warning"] in blob
    assert "text-xs" in blob


def test_inline_hint_defaults_to_neutral_and_unknown_tone_falls_back() -> None:
    ui = _RecordingUi()
    inline_hint(ui, "just guidance")  # default neutral
    inline_hint(ui, "bogus tone", tone="does-not-exist")
    blob = " ".join(ui.classes)
    # Both resolve to the neutral gray (default + fallback).
    assert blob.count(INLINE_HINT_TEXT["neutral"]) == 2


# ---------------------------------------------------------------------------
# expansion panel
# ---------------------------------------------------------------------------


def test_expansion_panel_border_token_matches_the_card_palette() -> None:
    # Collapsible panels must read as bordered panels like the cards around them,
    # using the one palette (Tailwind border-*-200, rounded).
    assert "border" in EXPANSION_PANEL_CLASSES
    assert "rounded" in EXPANSION_PANEL_CLASSES
    assert "border-gray-200" in EXPANSION_PANEL_CLASSES




# ---------------------------------------------------------------------------
# filter_select / filter_bar
# ---------------------------------------------------------------------------


def test_filter_select_tokens_are_aws_style() -> None:
    from dsql_migrator.ui.design import FILTER_SELECT_CLASSES, FILTER_SELECT_PROPS

    # Cloudscape filtering "Select": compact, outlined, white background.
    assert "outlined" in FILTER_SELECT_PROPS
    assert "dense" in FILTER_SELECT_PROPS
    assert "bg-white" in FILTER_SELECT_CLASSES


def test_filter_select_emits_label_options_and_props() -> None:
    from dsql_migrator.ui.design import filter_select

    ui = _RecordingUi()
    captured: list[object] = []
    select = filter_select(
        ui,
        label="Classification",
        options={"ALL": "All classifications", "AUTO": "Automatic"},
        value="ALL",
        on_change=lambda e: captured.append(e),
    )
    assert select is not None
    # The floating property label and the option labels were offered.
    assert "Classification" in ui.texts
    assert "All classifications" in ui.texts and "Automatic" in ui.texts
    # The shared AWS-style outlined/dense props + white bg were applied.
    props_blob = " ".join(ui.props)
    assert "outlined" in props_blob and "dense" in props_blob
    assert "bg-white" in " ".join(ui.classes)


def test_filter_bar_is_a_wrapping_row() -> None:
    from dsql_migrator.ui.design import filter_bar

    ui = _RecordingUi()
    bar = filter_bar(ui)
    assert bar is not None
    classes_blob = " ".join(ui.classes)
    assert "flex-wrap" in classes_blob and "items-center" in classes_blob


def test_filter_input_matches_the_bar_and_is_debounced() -> None:
    from dsql_migrator.ui.design import FILTER_INPUT_DEBOUNCE_MS, filter_input

    ui = _RecordingUi()
    changes: list[object] = []
    box = filter_input(
        ui,
        placeholder="Filter objects by name",
        value="",
        on_change=lambda e: changes.append(e),
    )
    assert box is not None
    assert "Filter objects by name" in ui.texts
    ui.input_on_change("x")
    assert changes == ["x"], "the caller's handler is the one wired"
    props_blob = " ".join(ui.props)
    # Outlined, dense and clearable like Schema Conversion's name filter; debounced, since
    # what it filters is redrawn on the server.
    for prop in ("outlined", "dense", "clearable", f"debounce={FILTER_INPUT_DEBOUNCE_MS}"):
        assert prop in props_blob, prop
    assert FILTER_INPUT_DEBOUNCE_MS > 0
    # White, like the selects beside it in the bar.
    assert "bg-white" in " ".join(ui.classes)


# ---------------------------------------------------------------------------
# definition_row
# ---------------------------------------------------------------------------


def test_definition_row_emits_bold_term_and_description() -> None:
    from dsql_migrator.ui.design import definition_row

    ui = _RecordingUi()
    desc = definition_row(ui, "Stream lag", "how far behind in time")
    assert desc is not None
    assert "Stream lag" in ui.texts
    assert "how far behind in time" in ui.texts
    # The term is rendered bold (semibold) so it stands out as the key.
    assert "font-semibold" in " ".join(ui.classes)


def test_definition_row_returns_container_for_rich_description() -> None:
    # With no description text, the caller fills the returned container (e.g. with
    # status badges) — it must be a usable context manager and stay empty of text.
    from dsql_migrator.ui.design import definition_row

    ui = _RecordingUi()
    desc = definition_row(ui, "Consistency")
    assert "Consistency" in ui.texts
    with desc:
        ui.badge("consistent")
    assert "consistent" in ui.texts


# ---------------------------------------------------------------------------
# The heading of a group of tables, colored by the group (schema)
# ---------------------------------------------------------------------------


def test_a_group_keeps_its_color() -> None:
    # Python's own hash is salted per process; this one must not change after a restart.
    assert chip_group_text_class("customers_sample_new") == CHIP_GROUP_TEXT[5]
    assert chip_group_text_class("schema_a") != chip_group_text_class("schema_b")


# ---------------------------------------------------------------------------
# radio_tiles (Cloudscape "Tiles")
# ---------------------------------------------------------------------------


def _tile_options():
    return (
        ("KEEP", "vpn_key", "Keep source PK", "Nothing in the application changes."),
        ("COMPOSITE", "shuffle", "Composite key", "Higher insert throughput."),
    )


def test_radio_tiles_render_label_description_and_radio_glyph() -> None:
    from dsql_migrator.ui.design import radio_tiles

    ui = _RecordingUi()
    radio_tiles(
        ui, _tile_options(), selected="KEEP", on_select=lambda _v: None
    )
    # Both options' labels + descriptions are emitted.
    assert "Keep source PK" in ui.texts
    assert "Composite key" in ui.texts
    assert "Nothing in the application changes." in ui.texts
    # The selected tile gets the filled radio, the other the empty one.
    assert "radio_button_checked" in ui.icons
    assert "radio_button_unchecked" in ui.icons
    # Each option's leading icon is rendered too.
    assert "vpn_key" in ui.icons and "shuffle" in ui.icons
    # One palette: selected tile is primary-bordered + tinted (design system).
    blob = " ".join(ui.classes)
    assert "border-blue-500" in blob and "bg-blue-50" in blob


def test_radio_tiles_report_the_clicked_value_including_the_current_one() -> None:
    # Re-selecting must still fire: a caller may treat clicking the already-selected
    # tile as CONFIRMING a default (the migration-type picker does exactly that).
    from dsql_migrator.ui.design import radio_tiles

    ui = _RecordingUi()
    picked: list[str] = []
    radio_tiles(
        ui, _tile_options(), selected="KEEP", on_select=picked.append
    )
    assert len(ui.clicks) == 2  # one handler per tile, in render order
    ui.clicks[0]()
    ui.clicks[1]()
    assert picked == ["KEEP", "COMPOSITE"]


def test_radio_tiles_locked_group_wires_no_handlers() -> None:
    # A locked group must be inert AND look inert -- not silently clickable.
    from dsql_migrator.ui.design import radio_tiles

    ui = _RecordingUi()
    radio_tiles(
        ui, _tile_options(), selected="KEEP", on_select=lambda _v: None, locked=True
    )
    assert ui.clicks == []
    blob = " ".join(ui.classes)
    # Greyed by the stylesheet; opacity would grey the text too and make it hard to read.
    assert "cursor-not-allowed" in blob and "opacity" not in blob
    assert "cursor-pointer" not in blob
    props = " ".join(ui.props)
    assert "aria-disabled=true" in props and "tabindex" not in props


def test_radio_tiles_are_reached_and_chosen_with_the_keyboard(page) -> None:
    from dsql_migrator.ui.design import radio_tiles

    picked: list[str] = []

    async def choose(value: str) -> None:
        picked.append(value)

    radio_tiles(page, _tile_options(), selected="KEEP", on_select=choose)
    tiles = [
        element
        for element in page.context.client.elements.values()
        if element.props.get("role") == "radio"
    ]
    assert [tile.props["aria-checked"] for tile in tiles] == ["true", "false"]
    assert [tile.props["tabindex"] for tile in tiles] == ["0", "0"]
    listeners = list(tiles[1]._event_listeners.values())
    assert {listener.type for listener in listeners} >= {"click", "keydown.enter"}
    assert any(listener.type.startswith("keydown.space") for listener in listeners)
    for listener in listeners:
        asyncio.run(listener.handler(None))  # a page that does slow work gets its turn
    assert picked == ["COMPOSITE"] * 3


def test_radio_tiles_tolerate_missing_icon_and_description() -> None:
    from dsql_migrator.ui.design import radio_tiles

    ui = _RecordingUi()
    radio_tiles(
        ui, (("A", "", "Only a label", ""),), selected="A", on_select=lambda _v: None
    )
    assert "Only a label" in ui.texts
    # No leading icon beyond the radio glyph, and no description label.
    assert ui.icons == ["radio_button_checked"]
    assert ui.texts == ["Only a label"]


# ---------------------------------------------------------------------------
# Code surface + diff tokens (Cloudscape "CodeEditor")
# ---------------------------------------------------------------------------


def test_code_surface_is_neutral_not_tinted() -> None:
    # AWS renders code on a NEUTRAL surface and keeps semantic color to narrow
    # accents. A washed panel made a heterogeneous conversion (which rewrites nearly
    # every line) look like an error report.
    from dsql_migrator.ui.design import (
        CODE_HEADER_CLASSES,
        CODE_SURFACE_CLASSES,
        CODE_TEXT_CLASSES,
    )

    assert "bg-white" in CODE_SURFACE_CLASSES
    assert "border" in CODE_SURFACE_CLASSES and "rounded" in CODE_SURFACE_CLASSES
    # No semantic (red/green) fill anywhere on the reading surface.
    for token in (CODE_SURFACE_CLASSES, CODE_HEADER_CLASSES, CODE_TEXT_CLASSES):
        for hue in ("rose", "emerald", "red", "green"):
            assert hue not in token, f"{hue} must not tint the code surface: {token}"
    assert "font-mono" in CODE_TEXT_CLASSES


# ---------------------------------------------------------------------------
# Sidebar footer: one "Settings" entry whose modal groups the utilities in tabs.
# ---------------------------------------------------------------------------


def test_footer_is_one_settings_entry_not_three_inline_panels() -> None:
    """The three runtime utilities live behind ONE sidebar row.

    They used to be two inline ``ui.expansion`` panels plus a button: that put a
    nine-field form into the ~16rem sidebar column, and opening one panel shoved the
    others around. They are also all the same kind of thing -- app-wide runtime settings,
    none part of the migration flow -- so they belong behind a single entry point.
    """
    import inspect

    from dsql_migrator.ui import app

    src = inspect.getsource(app._render_footer_tools)
    # A single gear row, with a caption short enough not to wrap in the sidebar.
    assert 'ui.icon("settings"' in src
    assert 'ui.item_label("Settings")' in src
    # No inline expansions for these utilities any more.
    for module_fn in (
        app._render_tuning_group_controls,
        app._render_activity_log_controls,
    ):
        body = inspect.getsource(module_fn)
        assert 'ui.expansion(' not in body, module_fn.__name__


def test_settings_modal_gives_each_tuning_group_its_own_tab() -> None:
    """One tab per tuning GROUP, not one "Performance" tab holding all of them.

    "Performance" is not a category the operator thinks in: they arrive wanting to change
    the Full Load or the CDC sink. A combined panel made them read past the other groups,
    and each group's timing caption ("the next run" vs "the next Start CDC") sat mid-list
    where it read as a note on whichever field came next. The tabs are DERIVED from the
    registry, so a knob added in a new group grows the tab strip on its own.
    """
    import inspect

    from dsql_migrator.config import tunable_groups
    from dsql_migrator.ui import app

    src = inspect.getsource(app._render_footer_tools)
    assert "ui.tabs(" in src and "ui.tab_panels(" in src
    # Group tabs come from the registry rather than a hard-coded list.
    assert "tunable_groups()" in src
    # No catch-all Performance TAB (the prose may still mention why it went away, so
    # match the ui.tab(...) call rather than the bare string).
    assert 'ui.tab("Performance"' not in src, "the catch-all Performance tab is gone"
    # ONE merged "Activity log" tab (the former separate "Diagnostics" tab is gone --
    # level + mirror + download are the same subject, so they share one tab + panel).
    assert 'ui.tab("Activity log"' in src
    assert 'ui.tab("Diagnostics"' not in src, "Diagnostics merged into Activity log"
    assert "_render_tuning_group_controls(name)" in src
    assert "_render_activity_log_controls(activity_log_path)" in src

    # The tab list must be DERIVED, not a literal that happens to match today's
    # registry: hard-coding it would silently drop a group's tab (its knobs would be
    # unreachable from the UI while still existing in config) -- so assert on the
    # assignment itself, and that no group name is spelled out as a literal.
    import ast

    tree = ast.parse(src.lstrip())
    assigns = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(t, ast.Name) and t.id == "groups" for t in node.targets
        )
    ]
    assert len(assigns) == 1, "expected exactly one `groups = ...` assignment"
    rhs = ast.unparse(assigns[0].value)
    assert "tunable_groups()" in rhs, f"tab list must come from the registry: {rhs}"
    literals = {
        node.value
        for node in ast.walk(assigns[0].value)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }
    registry_groups = {name for name, _knobs in tunable_groups()}
    assert not (literals & registry_groups), (
        f"group names must not be hard-coded in the tab list: {literals & registry_groups}"
    )


def test_settings_modal_panel_height_is_fixed_so_tabs_do_not_move() -> None:
    """Switching tabs must not resize the dialog.

    With a min/max range the panel took each tab's natural height (Full Load has three
    knobs, Validation one), so the card grew and shrank on every switch -- and because a
    centred dialog is positioned from its middle, the tab strip itself moved under the
    pointer, making the whole panel jump as you clicked through. A single fixed height
    anchors the strip so only the content changes.
    """
    import inspect
    import re

    from dsql_migrator.ui import app

    src = inspect.getsource(app._render_footer_tools)
    style = re.search(r'"(height:[^"]*)"', src)
    assert style is not None, "the panel container must set an explicit height"
    declared = style.group(1)
    # A FIXED height, not a floor that lets the panel grow with its content.
    assert re.search(r"(^|;\s*)height:\s*\d", declared), declared
    assert "min-height" not in declared, (
        f"a min-height lets the tallest tab stretch the dialog: {declared}"
    )
    # Still capped against a small viewport, and a panel that exceeds it scrolls
    # internally rather than resizing the card.
    assert "max-height: 68vh" in declared
    assert "overflow-y: auto" in declared
    # Persistent + an explicit close, so an outside click cannot lose a half-typed value.
    assert '.props("persistent")' in src
    assert 'icon="close"' in src


def test_tuning_panel_leads_with_its_own_apply_timing() -> None:
    """Each tab must state ITS timing, taken from the registry.

    The panel holds two kinds of knob: Full Load / Validation values are re-read by
    ``load_config()`` on the next run, while the CDC value is a cdc-stack CloudFormation
    parameter read at the next Start CDC. One blanket "applies to the next run" would be a
    false promise for CDC -- nothing re-reads it, and a sink already RUNNING keeps its
    capacity until the connector is updated. So the renderer must call ``group_applies``
    rather than hard-code a phrase, and the toast must repeat the knob's OWN timing.
    """
    import inspect

    from dsql_migrator.ui import app

    src = inspect.getsource(app._render_tuning_group_controls)
    assert "group_applies(group)" in src
    # The confirmation names the knob's own timing, not a hard-coded "next run".
    assert "{k.applies}" in src
    # Cloudscape FormField rows: label + description + constraint are all VISIBLE.
    assert "form_field(" in src
    assert "description=knob.description" in src
    # The description must not be hidden behind a hover-only glyph again.
    assert "tooltip(knob.description)" not in src
    # An enum-valued knob renders as a select (only legal values), not a spinner.
    assert "if knob.allowed" in src
    assert "ui.select(" in src and "ui.number(" in src


class _FormUi:
    """NiceGUI double for the Settings form: records text, selects, numbers, switches."""

    def __init__(self):
        self.texts: list[str] = []
        self.selects: list[tuple] = []
        self.numbers: list[dict] = []
        self.switches: list[dict] = []

    class _El:
        def __init__(self, ui):
            self._ui = ui

        def classes(self, *_a, **_k):
            return self

        def props(self, *_a, **_k):
            return self

        def style(self, *_a, **_k):
            return self

        def tooltip(self, text="", *_a, **_k):
            self._ui.texts.append(f"[tooltip]{text}")
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    def label(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return self._El(self)

    def select(self, options=None, value=None, label=None, **_k):
        self.selects.append((tuple(options or ()), value))
        # Quasar renders a select's `label` as a floating caption INSIDE the control, so
        # it is user-visible text and must be recorded -- otherwise a control that
        # duplicates its form_field row label looks identical to one that does not.
        if label:
            self.texts.append(str(label))
        return self._El(self)

    def number(self, **kw):
        self.numbers.append(kw)
        return self._El(self)

    def switch(self, *_a, **kw):
        self.switches.append(kw)
        return self._El(self)

    def icon(self, name="", *_a, **_k):
        return self._El(self)

    def row(self, *_a, **_k):
        return self._El(self)

    def column(self, *_a, **_k):
        return self._El(self)

    def spinner(self, *_a, **_k):
        return self._El(self)

    def separator(self, *_a, **_k):
        return self._El(self)

    def badge(self, *_a, **_k):
        return self._El(self)

    def button(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return self._El(self)

    def notify(self, *_a, **_k):
        return None


def _render_tuning_tab(group: str, ui):
    """Render one tuning tab through the REAL renderer with a NiceGUI double."""
    import sys
    import types

    from dsql_migrator.ui import app

    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        app._render_tuning_group_controls(group)
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved


def test_cdc_tab_shows_the_mcu_dropdown_and_its_own_timing() -> None:
    """End-to-end through the real renderer.

    Asserting on the registry alone would not catch a renderer that ignores a group --
    exactly how a "state exists but is never rendered" gap hides.
    """
    import os

    from dsql_migrator.config import ENV_PREFIX

    # Pin the value rather than inheriting the ambient environment: the form shows the
    # CURRENTLY effective value, so a stray env var would decide what this test sees.
    key = f"{ENV_PREFIX}CDC_SINK_MCU_COUNT"
    saved = os.environ.get(key)
    os.environ[key] = "4"
    try:
        ui = _FormUi()
        _render_tuning_tab("CDC", ui)
    finally:
        if saved is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = saved

    blob = " ".join(ui.texts)
    # Leads with the CDC timing -- never the Full Load one.
    assert "Changes apply to the next Start CDC." in blob
    assert "the next run" not in blob
    # The MCU knob is a select over exactly the CloudFormation AllowedValues.
    assert ((1, 2, 4, 8), 4) in ui.selects
    assert not ui.numbers, "an enum knob must not render as a free number field"
    # Label, description and the accepted values are all visible (not hover-only).
    assert "Sink compute (MCU)" in blob
    assert "CPU-bound" in blob
    assert "1 / 2 / 4 / 8" in blob
    # An info tooltip is allowed -- and here expected -- but ONLY as extra depth on top of
    # a visible description. The regression to guard is the old anti-pattern: guidance
    # available *only* on hover (unreachable on touch). So require that the visible text
    # already explains the field, and that the tooltip adds detail rather than repeating
    # the description as its sole home.
    tooltips = [t[len("[tooltip]") :] for t in ui.texts if t.startswith("[tooltip]")]
    assert len(tooltips) == 1, "the MCU field should carry exactly one info tooltip"
    help_text = tooltips[0]
    assert "When to raise it" in help_text
    # The three facts that do not fit a one-line description: the symptom, the cost, and
    # the fact a running pipeline needs Start CDC re-run.
    assert "lag" in help_text
    assert "bill" in help_text
    assert "Start CDC" in help_text
    # The tooltip is NOT just a copy of the visible description.
    assert help_text.strip() != next(
        t for t in ui.texts if "CPU-bound" in t and not t.startswith("[tooltip]")
    ).strip()
    # The in-flight notice belongs to Full Load only.
    assert "batches per key range" not in blob and "Connections" not in blob


def test_full_load_tab_shows_ranges_and_the_in_flight_notice(monkeypatch) -> None:
    # The notice shows the caps the loader applies; its measurement seams stay unset here.
    for seam in ("RANGE_IN_FLIGHT", "IN_FLIGHT_BUDGET"):
        monkeypatch.delenv(f"DSQL_MIGRATOR_FULL_LOAD_{seam}", raising=False)
    ui = _FormUi()
    _render_tuning_tab("Full Load", ui)
    blob = " ".join(ui.texts)

    assert "Changes apply to the next run." in blob
    # How many batches (and so Aurora DSQL connections) a run keeps in flight: capped by the
    # tool (P3), no longer the product of the two parallelism knobs.
    assert ("Batches in flight are capped at 2 per key range (never fewer than 4 per table "
            "or part unless Batches per table is lower) and 128 per run") in blob
    assert "Each batch in flight holds one Aurora DSQL connection;" in blob
    assert "Tables in parallel is how many tables, or parts of a large table" in blob
    assert "Connections ≈" not in blob
    # Range-valued knobs stay numeric inputs, with their bounds shown as constraints.
    # Five Full Load knobs: tables-in-parallel, batches-per-table, rows-per-batch,
    # reader-shards-per-large-table, and the opt-in source-load throttle (all
    # range-valued -> numeric inputs, no selects).
    assert len(ui.numbers) == 5
    assert not ui.selects
    assert "Reader shards per large table" in blob  # lifts a huge single table off one reader
    assert "1–3000" in blob  # rows per batch (DSQL's per-transaction cap)
    assert "Rows per batch" in blob
    # The source-load throttle is settable here (the only path on Fargate), with 0=off
    # and its 0–10000 range shown as the constraint.
    assert "Source-load throttle (max Threads_running)" in blob
    assert "0–10000" in blob


def test_validation_tab_is_rendered_without_the_full_load_notice() -> None:
    ui = _FormUi()
    _render_tuning_tab("Validation", ui)
    blob = " ".join(ui.texts)

    assert "Changes apply to the next run." in blob
    assert "Tables in parallel" in blob
    assert len(ui.numbers) == 1
    # Scoped notice: meaningless beside a single field, so it must not appear.
    assert "batches per key range" not in blob and "Connections" not in blob


@pytest.mark.parametrize("destination", ["cloudwatch", "journald", "console"])
def test_activity_log_tab_uses_the_same_form_field_rows(monkeypatch, destination) -> None:
    """The merged Activity-log tab's two runtime knobs share the tuning tabs' shape.

    Level + mirror route through ``form_field`` so they read as one form (same
    label/description structure as every tuning tab). The tab also carries the
    download action (the former separate "Diagnostics"/"Activity log" split is gone),
    and the mirror control is named by its DESTINATION, not the opaque "stdout"
    mechanism -- the destination this process's stdout actually has: CloudWatch Logs on
    ECS, the system journal on the EC2 host (where "CloudWatch Logs" named a log group
    that does not exist), the console for a local run.
    """
    import sys
    import types

    from dsql_migrator.ui import app

    monkeypatch.setattr(app, "activity_stdout_destination", lambda: destination)
    ui = _FormUi()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        app._render_activity_log_controls("/tmp/does-not-matter.ndjson")
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved

    blob = " ".join(ui.texts)  # tooltips included
    assert "Level and mirroring changes apply immediately." in blob
    # Renamed control: destination, not "stdout".
    assert "Log level" in blob
    assert "Mirror to stdout" not in blob, "the opaque 'stdout' label must be gone"
    # Where the Log level description sends the DEBUG data-path trace: the package logger's
    # stderr, which goes where stdout goes on each host.
    trace = {
        "cloudwatch": "the container log",
        "journald": "the service's journal (journalctl -u dsql-migrator)",
        "console": "the console",
    }[destination]
    assert f"OCC retries) in {trace}, so you can see" in blob
    if destination == "cloudwatch":
        assert "Mirror to CloudWatch Logs" in blob
    elif destination == "journald":
        assert "Mirror to the system journal" in blob
        assert "journalctl -u dsql-migrator" in blob
        assert "CloudWatch" not in blob
    else:
        assert "Mirror to the console" in blob
        assert "CloudWatch" not in blob and "journal" not in blob
    # DEBUG/INFO only: every non-failure audit event is INFO (a waiver/stop is
    # WARNING), so WARNING/ERROR could not filter noise -- only discard the audit
    # trail, which this tab must never offer.
    assert ui.selects and ui.selects[0][0] == ("DEBUG", "INFO")
    assert ui.switches
    # Merged in: the download action lives on this same tab now.
    assert "Download activity log" in ui.texts
    # The form_field row supplies the label, so the control must NOT carry a floating
    # one too -- Quasar would render "Log level" twice, stacked, in the same row.
    assert ui.texts.count("Log level") == 1, (
        f"the label is duplicated by the control: {ui.texts}"
    )




# ---------------------------------------------------------------------------
# form_field (Cloudscape "FormField")
# ---------------------------------------------------------------------------


def test_form_field_shows_label_description_and_constraint_visibly() -> None:
    """Cloudscape pairs every control with a visible label, description and constraint.

    The app previously hid the description behind a hover-only info glyph to keep each
    knob on one line, which made the form unreadable at a glance -- you had to hover each
    field in turn to learn what it did, and hover text is unavailable on touch.
    """
    from dsql_migrator.ui.design import form_field

    ui = _RecordingUi()
    slot = form_field(
        ui,
        label="Rows per batch",
        description="Rows per INSERT batch.",
        constraint="1–3000",
    )
    assert ui.texts == ["Rows per batch", "Rows per INSERT batch.", "1–3000"]
    # The returned value is a container the caller puts the control into.
    assert hasattr(slot, "__enter__")
    blob = " ".join(ui.classes)
    # The label is the prominent one; description/constraint are quieter.
    assert "text-sm font-medium text-gray-900" in blob
    assert "text-xs text-gray-500" in blob
    # Constraint text is monospace so accepted values read as data.
    assert "font-mono" in blob


def test_form_field_omits_the_second_line_when_there_is_nothing_to_say() -> None:
    from dsql_migrator.ui.design import form_field

    ui = _RecordingUi()
    form_field(ui, label="Just a label")
    assert ui.texts == ["Just a label"]


def test_form_field_control_width_is_overridable_and_right_aligned() -> None:
    """Controls right-align so a column of inputs lines up down the panel."""
    from dsql_migrator.ui.design import form_field

    ui = _RecordingUi()
    form_field(ui, label="Wide", control_width="w-40")
    blob = " ".join(ui.classes)
    assert "w-40" in blob
    assert "justify-end" in blob


def test_settings_tab_order_follows_the_migration_journey() -> None:
    """Tabs follow Full Load -> CDC -> Validation, the order the work happens in.

    The tab strip is derived from TUNABLE_KNOBS' group order, so this is a property of the
    registry, not of the render loop. CDC pairs with Full Load (both are data-movement
    throughput); Validation is the after-the-fact check and comes last. Previously CDC sat
    after Validation purely because that knob was added later.
    """
    from dsql_migrator.config import tunable_groups

    assert [name for name, _knobs in tunable_groups()] == [
        "Full Load",
        "CDC",
        "Validation",
    ]


def test_form_field_info_tooltip_supplements_a_visible_description() -> None:
    """The info glyph is EXTRA depth, never the only home for the guidance.

    The regression it must not reintroduce: guidance available only on hover, which is
    unreadable at a glance and unreachable on touch. So the glyph is additive -- the
    label, description and constraint all still render as visible text.
    """
    from dsql_migrator.ui.design import form_field

    ui = _RecordingUi()
    form_field(
        ui,
        label="Sink compute (MCU)",
        description="Visible one-liner.",
        constraint="1 / 2 / 4 / 8",
        help_text="The long version.",
    )
    # Everything visible is still emitted as text -- the tooltip is NOT among it.
    assert ui.texts == ["Sink compute (MCU)", "Visible one-liner.", "1 / 2 / 4 / 8"]
    # Plus an info glyph carrying the deeper guidance on hover.
    assert "info_outline" in ui.icons
    assert ui.tooltips == ["The long version."]
    blob = " ".join(ui.classes)
    assert "cursor-help" in blob

    # Without help_text there is no glyph at all (no empty tooltip target).
    plain = _RecordingUi()
    form_field(plain, label="Rows per batch", description="Visible.")
    assert "info_outline" not in plain.icons
    assert plain.tooltips == []


def test_activity_log_tab_presents_its_action_at_full_size(monkeypatch) -> None:
    """This tab is an ACTION, so the button is NOT wedged into a form-field slot.

    Routing it through ``form_field`` (as an earlier pass did) put the button in the
    right-hand control slot, which is sized for a number input and right-aligned so a
    COLUMN of inputs lines up -- meaningless for a single button. The result was a small
    button stranded far from the text it belongs to, with the description wrapping beneath
    it. It now reads as a described section with the action below it at full size.
    """
    import sys
    import types

    from dsql_migrator.ui import app

    # On ECS, the one place the file goes with the task (the caveat below is ECS's).
    monkeypatch.setattr(app, "activity_stdout_destination", lambda: "cloudwatch")
    ui = _FormUi()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        app._render_activity_log_controls("/tmp/does-not-matter.ndjson")
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved

    blob = " ".join(ui.texts)
    # The download's own timing/what note (now folded into the merged tab).
    assert "Downloads the log as it stands right now." in blob
    assert "One UTC line per event" in blob
    # The action NAMES what it downloads, matching the Full Load error-log button
    # ("Download" alone left the verb to be paired with a heading by eye).
    assert "Download activity log" in ui.texts
    # The ephemeral-storage caveat is available without leaving the dialog.
    tooltips = [t for t in ui.texts if t.startswith("[tooltip]")]
    assert any("CloudWatch" in t for t in tooltips)

    import inspect
    import re

    src = inspect.getsource(app._render_activity_log_controls)
    # The DOWNLOAD button must not be wedged into a form_field control slot (that would
    # shrink and right-align it). The merged tab DOES use form_field for its two runtime
    # knobs (level + mirror), so assert on the button call itself, not the whole function:
    # the button is created directly under the column, never inside a `with form_field(...)`.
    button_call = re.search(
        r'ui\.button\(\s*"Download activity log".*?\.props\(\s*"([^"]*)"', src, re.S
    )
    assert button_call is not None, "expected the download button in the merged tab"
    # Full-size primary action -- not shrunk by dense/size=sm, since nothing competes.
    button_props = button_call
    assert button_props is not None, "expected a props() call on the download button"
    props = button_props.group(1)
    assert "color=primary" in props
    assert "dense" not in props and "size=sm" not in props, (
        f"the tab's only action should not be styled down: {props}"
    )


def test_settings_footer_warns_that_values_do_not_persist() -> None:
    """The non-persistence caveat must be a notice, and sit at the modal FOOTER.

    It prevents a real mistake: an operator who tunes here and walks away assumes the
    value sticks, but any restart -- including a Fargate task replacement they did not
    initiate -- silently reverts it to the deploy-time default, so a carefully tuned run
    behaves differently next time with no sign why. It sits below the tabs as a closing
    note on the whole panel (a caption under the title read as boilerplate; a banner above
    the tabs competed with the title). It also must NOT claim "changes apply to the next
    run", which is true only of the Full Load / Validation groups (each panel states its
    own timing).
    """
    import inspect

    from dsql_migrator.ui import app

    src = inspect.getsource(app._render_footer_tools)
    # Rendered through the shared notice component (box + border + icon carry the weight).
    assert "render_notice(" in src
    assert '"These settings are not permanent"' in src
    # Leads with the consequence and names the durable alternative.
    assert "revert to the" in src and "restarts" in src
    assert "DSQL_MIGRATOR_*" in src
    # A FOOTER below the tabs, not a header banner: the notice is rendered after the
    # tab panels are built, so it reads as a closing note on the whole panel.
    assert src.index("ui.tab_panels(") < src.index('"These settings are not permanent"')
    # The dialog-wide line must not assert a per-group timing. Check the STRING LITERALS
    # only -- the prose above explains why that wording was dropped, and matching the
    # whole source would flag the explanation as the thing it warns against.
    import ast

    literals = " ".join(
        node.value
        for node in ast.walk(ast.parse(src.lstrip()))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ).lower()
    assert "changes apply to the next run" not in literals


def test_fit_table_css_is_installed_once_per_call_site() -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui.design import FIT_TABLE_CSS, fit_table_css

    added = []
    fit_table_css(SimpleNamespace(add_css=lambda css: added.append(css)))
    assert added == [FIT_TABLE_CSS]


def test_the_per_table_migration_status_table_opts_into_fitting_its_card() -> None:
    """Behavioral, not a source grep: RENDER the real view and read what it emitted.

    The CSS is inert unless the stylesheet is installed AND the table carries the class,
    and each half is independently easy to drop -- so assert both from the render output.
    An ``inspect.getsource`` check here would also match the explanatory comment beside
    the call, which is a documented way this repo has produced false passes.
    """
    from dsql_migrator.ui.design import FIT_TABLE_CLASS, FIT_TABLE_CSS
    from tests.test_ui_data_migration import _render_cdc_per_table_for_design

    ui = _render_cdc_per_table_for_design()
    assert FIT_TABLE_CSS in ui.css  # the stylesheet reached the page
    assert any(FIT_TABLE_CLASS in c for c in ui.classes_applied)  # ...and the table opted in


def test_the_sidebar_highlights_the_active_view_with_the_tailwind_shade() -> None:
    """AS-12: the Quasar numeric shade bg-blue-1 is out of the sidebar's three active-item
    highlights (Connect, the steps, the tools); bg-blue-50 is what every other active
    surface uses."""
    import inspect

    from dsql_migrator.ui import workflow

    source = inspect.getsource(workflow)
    assert "bg-blue-1" not in source
    assert source.count('"bg-blue-50" if connect_active else ""') == 1
    assert source.count('"bg-blue-50" if active else ""') == 1
    assert source.count('"bg-blue-50" if tool_active else ""') == 1


def test_the_replace_confirmation_states_its_impact_in_a_notice() -> None:
    """AS-12: the irreversible-impact text of the REPLACE dialog is a warning notice's
    body, not loose red text; the confirm button stays color=negative."""
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    source = inspect.getsource(sc.build_schema_conversion_screen)
    dialog = source[source.index("def _open_replace_dialog("):source.index("def _open_conflict_dialog(")]
    assert (
        'render_notice(ui, tone="warning", header="This cannot be undone", body=detail)'
        in dialog
    )
    assert "text-red-700" not in dialog
    assert 'ui.button("Confirm REPLACE", on_click=_confirm).props(\n' in dialog
    assert '"color=negative"' in dialog


def test_button_spinner_is_a_small_primary_spinner_after_the_label() -> None:
    """A busy button's spinner: 1em (the label's size), primary like an outline button's
    label, spaced after the label; drawn hidden for an idle button, shown in place later."""

    class _Spinner:
        def __init__(self, kwargs) -> None:
            self.kwargs = kwargs
            self.classes_seen: list[str] = []
            self.visible = True

        def classes(self, value=""):
            self.classes_seen.append(value)
            return self

        def set_visibility(self, visible):
            self.visible = visible

    class _Ui:
        def spinner(self, *args, **kwargs):
            assert not args, "the default spinner type"
            return _Spinner(kwargs)

    shown = button_spinner(_Ui())
    assert shown.kwargs == {"size": "1em", "color": "primary"}
    assert shown.classes_seen == ["ml-2"] and shown.visible is True
    hidden = button_spinner(_Ui(), visible=False)
    assert hidden.visible is False


# ---------------------------------------------------------------------------
# Code box: text from a database, a log or the AI stays text
# ---------------------------------------------------------------------------

_FORM = '<form action="https://ext.invalid/"><input type="password"></form>'
_IMAGE = "<img src=\"https://ext.invalid/x.png\">\n![x](https://ext.invalid/y.png)"
# A view definition keeps the line breaks inside its string literals, so any line can be there.
_BREAKOUTS = [
    f"SELECT '\n```\n{_FORM}\n{_IMAGE}\n```\n' AS a",
    f"SELECT '\n````\n{_FORM}\n```\n{_IMAGE}\n' AS a",
    f"-- ends a line with a fence ``````\n{_FORM}\n{_IMAGE}",
    f"```\n{_FORM}\n{_IMAGE}",
    f"{_FORM}\n{_IMAGE}\n```",
    f"  ```\n  {_FORM}\n{_IMAGE}\n  ```sql",
    f"```\r\n{_FORM}\r\n{_IMAGE}\r\n```\r\n",
]


def _html(markdown: str) -> str:
    """The HTML that ``ui.markdown`` sends to the browser."""
    from nicegui.elements.markdown import prepare_content

    return prepare_content(markdown, extras="fenced-code-blocks tables")


def _tags(html: str) -> set[str]:
    return set(re.findall(r"<([A-Za-z]\w*)", html))


@pytest.mark.parametrize("language", ["", "sql", "text"])
@pytest.mark.parametrize("text", _BREAKOUTS)
def test_nothing_in_the_text_closes_a_fenced_block(text: str, language: str) -> None:
    html = _html(fenced_code(text, language))
    assert _tags(html) <= {"div", "pre", "span", "code"}
    assert html.count("<pre") == 1


def test_a_text_without_backticks_gets_the_usual_fence() -> None:
    assert fenced_code("SELECT 1", "sql") == "```sql\nSELECT 1\n```"
    assert fenced_code("SELECT `a`") == "```\nSELECT `a`\n```"


@pytest.fixture()
def page():
    """A page of the real NiceGUI to build elements in (no server, no browser)."""
    from nicegui import Client, ui

    client = Client(ui.page("/test-render-code"), request=None)
    try:
        with client:
            yield ui
    finally:
        client.delete()


@pytest.mark.parametrize("language", ["sql", "python", None])
@pytest.mark.parametrize("text", _BREAKOUTS)
def test_the_code_box_shows_a_line_of_backticks_as_code(page, text: str, language) -> None:
    # ui.code fences with three backticks, so such a line ended the box and what followed it
    # was drawn on the page: a form that asks for a password, an image from another site.
    block = render_code(page, text, language=language)
    html = block.markdown.props["innerHTML"]
    assert _tags(html) <= {"div", "pre", "span", "code"}
    assert html.count("<pre") == 1
    assert "&lt;" in html
    # The browser's own filter stays on, and the copy button copies the text as it is.
    assert block.markdown.props["sanitize"] is True
    assert block.props["content"].splitlines() == [
        line[len(text) - len(text.lstrip(" ")):] for line in text.splitlines()
    ]


def test_the_code_box_follows_a_later_text(page) -> None:
    block = render_code(page, _BREAKOUTS[0], language="sql")
    block.set_content(_BREAKOUTS[1])
    html = block.markdown.props["innerHTML"]
    assert _tags(html) <= {"div", "pre", "span", "code"} and "````" in html


def test_the_code_box_of_an_ordinary_text_is_ui_code(page) -> None:
    ours = render_code(page, "SELECT a < b", language="sql")
    theirs = page.code("SELECT a < b", language="sql")
    assert ours.markdown.props["innerHTML"] == theirs.markdown.props["innerHTML"]
    assert type(ours) is type(theirs)


def test_every_screen_uses_the_code_box_and_no_screen_replaces_the_browsers_filter() -> None:
    root = Path(__file__).resolve().parents[1] / "src" / "dsql_migrator" / "ui"
    for path in sorted(root.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if path.name != "design.py":
            assert not re.search(r"(?<!`)\bui\.code\(", text), f"{path.name}: use render_code"
        # NiceGUI switches the browser's filter off for any sanitize= that is not True.
        assert "sanitize=" not in text, path.name


def test_the_theme_is_installed_once_and_needs_no_internet() -> None:
    from unittest.mock import MagicMock

    app, ui = MagicMock(), MagicMock()
    install_theme(app, ui)
    app.colors.assert_called_once()
    folder = app.add_static_files.call_args.args[1]
    css = ui.add_css.call_args.args[0].read_text(encoding="utf-8")
    assert "http" not in css and "@import" not in css
    fonts = re.findall(r'url\("_static/([^"]+)"\)', css)
    assert len(fonts) == 2 and all((folder / name).is_file() for name in fonts)
    assert css.count("{") == css.count("}")


# ---------------------------------------------------------------------------
# The stylesheet
# ---------------------------------------------------------------------------

_STATIC = Path(design.__file__).parent / "static"


def _stylesheet() -> str:
    """console.css without its comments."""
    return re.sub(r"/\*.*?\*/", "", (_STATIC / "console.css").read_text("utf-8"), flags=re.S)


def test_every_color_is_written_once_and_quasar_has_the_same_ones() -> None:
    from unittest.mock import MagicMock

    css = _stylesheet()
    names = dict(re.findall(r"(--c-[\w-]+): (#[0-9a-f]{6});", css))
    assert sorted(re.findall(r"#[0-9a-fA-F]{3,8}\b", css)) == sorted(set(names.values()))
    assert set(re.findall(r"var\((--c-[\w-]+)\)", css)) == set(names)  # and every one is used

    app = MagicMock()
    install_theme(app, MagicMock())
    quasar = app.colors.call_args.kwargs
    assert quasar["primary"] == quasar["info"] == names["--c-blue"]
    assert quasar["positive"] == names["--c-green"]
    assert quasar["warning"] == names["--c-amber"]
    assert quasar["negative"] == names["--c-red"]
    source = Path(design.__file__).read_text("utf-8")
    assert source.count(names["--c-blue"]) == 1


def test_the_look_of_a_badge_does_not_guess_what_its_color_means() -> None:
    # "blue-grey" became a blue link and a primary key in amber a warning, because the rules
    # looked for a color's name inside the class. Only the four named colors tint a badge.
    css = _stylesheet()
    rules = [rule for rule in re.findall(r"([^{}]+)\{", css) if ".q-badge" in rule]
    assert rules and not [rule for rule in rules if "[class*=" in rule or "::before" in rule]
    tinted = set(re.findall(r"\.(?:bg|text)-([\w-]+)", " ".join(rules)))
    assert tinted == {"positive", "warning", "negative", "primary"}


def test_important_is_only_used_where_quasar_forces_it() -> None:
    # Outside an earlier layer it loses to Quasar's own !important, so there it does nothing:
    # the dark blue of a button under the mouse was such a rule.
    css = _stylesheet()
    layer = re.compile(r"@layer theme \{((?:[^{}]*\{[^{}]*\})*[^{}]*)\}")
    assert layer.search(css)
    rest = re.findall(r"([^{}]+)\{[^{}]*!important", layer.sub("", css))
    assert [rule.strip() for rule in rest] == ['.q-btn[style*="font-size: 10px"]']  # inline style


def test_the_font_is_shipped_with_its_licence() -> None:
    licence = (_STATIC / "OFL.txt").read_text("utf-8")
    assert licence.startswith("Copyright 2020 The Open Sans Project Authors")
    assert "SIL OPEN FONT LICENSE Version 1.1 - 26 February 2007" in licence
    assert licence.rstrip().endswith("OTHER DEALINGS IN THE FONT SOFTWARE.")
    notices = Path(__file__).resolve().parents[1] / "THIRD-PARTY-NOTICES.md"
    assert "src/dsql_migrator/ui/static/OFL.txt" in notices.read_text("utf-8")


def test_the_full_load_list_is_the_dense_table_with_a_frame(page) -> None:
    """console.css knows that list by these props: compact rows, and a figure such as
    "2,000 / 2,000" on one line although its cells may wrap."""
    from dsql_migrator.core.models import MigrationJob
    from dsql_migrator.ui.data_migration._full_load_ui import _render_full_load_progress
    from dsql_migrator.ui.data_migration._models import FullLoadTableRow

    row = FullLoadTableRow("shop.orders", "DONE", 2000, 2000, attempts=1, errors=0)
    _render_full_load_progress(page, MigrationJob(job_id="j", status="DONE"), [row])
    (table,) = [
        element
        for element in page.context.client.elements.values()
        if isinstance(element, page.table)
    ]
    assert {"dense", "wrap-cells"} <= set(table.props) and "flat" not in table.props
    assert ".q-table--dense:not(.q-table--flat) td:not(:first-child)" in _stylesheet()


_LONG = "shop." + "customer_subscription_renewal_notification_delivery_history_v26"


def _table(props: str, heads: list, rows: list) -> str:
    """The HTML of a Quasar table, with Quasar's own classes."""
    def line(tag: str, cells: list) -> str:
        return "<tr>" + "".join(f"<{tag} class='{c}'>{t}</{tag}>" for c, t in cells) + "</tr>"

    head = line("th", heads)
    body = "".join(line("td", [(c, t) for (c, _), t in zip(heads, row)]) for row in rows)
    return (
        f"<div class='q-table__container q-table__card q-table--horizontal-separator {props}'>"
        f"<div class='q-table__middle'><table class='q-table'><thead>{head}</thead>"
        f"<tbody>{body}</tbody></table></div></div>"
    )


@pytest.fixture(scope="module")
def look():
    """Opens HTML with Quasar's and the app's stylesheets in a browser, in the layers of a
    NiceGUI page. ``look(html, width)`` returns the browser page."""
    sync_api = pytest.importorskip("playwright.sync_api")
    import nicegui

    static = Path(nicegui.__file__).parent / "static"
    styles = (
        "@layer theme, base, quasar, nicegui, components, utilities, overrides, "
        "quasar_importants;"
    )
    for name, layer in (
        ("quasar.unimportant.css", "quasar"),
        ("quasar.important.css", "quasar_importants"),
        ("nicegui.css", "nicegui"),
    ):
        styles += f"@layer {layer} {{ {(static / name).read_text('utf-8')} }}"
    # The few of Tailwind's classes the HTML below uses.
    styles += (
        "@layer utilities { .bg-white { background: white } .border { border-width: 1px }"
        " .text-gray-500 { color: var(--color-gray-500) }"
        " .text-amber-700 { color: var(--color-amber-700) } .opacity-60 { opacity: .6 }"
        " .inline-flex { display: inline-flex } .gap-1 { gap: 4px }"
        " .items-center { align-items: center } .whitespace-nowrap { white-space: nowrap } }"
    )
    styles += "*, ::before, ::after { box-sizing: border-box }"
    css = (_STATIC / "console.css").read_text("utf-8") + design.FIT_TABLE_CSS
    colors = (
        ":root { --q-primary: #006ce0; --q-positive: #00802f; --q-negative: #db0000;"
        " --q-warning: #855900 }"
    )
    with sync_api.sync_playwright() as playwright:
        browser = playwright.chromium.launch()

        def show(html: str, width: int = 1048):
            tab = browser.new_page(viewport={"width": 1440, "height": 900})
            tab.set_content(
                f"<html dir='ltr'><style>{styles}{colors}{css}</style>"
                f"<body class='desktop'><div style='width:{width}px'>{html}</div>"
            )
            return tab

        yield show
        browser.close()


def _style(tab, selector: str, name: str, pseudo: str = "") -> str:
    return tab.evaluate(
        "([s, n, p]) => getComputedStyle(document.querySelector(s), p || null)[n]",
        [selector, name, pseudo],
    )


def _state(text: str) -> str:
    """A cell of ``_state_cell.state_cell_html`` as the browser gets it from Vue."""
    return (
        "<span class='inline-flex items-center gap-1 whitespace-nowrap'>"
        f"<i class='q-icon' style='font-size: 14px'></i>{text}</span>"
    )


_LEFT, _RIGHT = "text-left", "text-right"
_TABLES = {
    # The columns of the app's tables: name, figures or states, and a text in the last one.
    "full load": _table(
        "q-table--dense",
        [(_LEFT, "Table"), (_LEFT, "Status"), (_LEFT, "Rows (target / source est.)"),
         (_LEFT, "Progress"), (_LEFT, "Time"), (_LEFT, "Attempts")],
        [["shop.orders", _state("Done"), "2,000 / 2,000", "100%", "5m 40s", "1"],
         [_LONG, _state("Done"), "2,000 / 2,000",
          "<div style='min-width:140px'>100%</div>", "~1m 1s left", "1"]],
    ),
    "validation": _table(
        "q-table--no-wrap",
        [(_LEFT, "Table")] + [(_RIGHT, t) for t in (
            "Source rows", "Target rows", "Row count", "Checksum", "Missing", "Extra", "Result")],
        [[_LONG, "850,124,456", "850,124,456", "<span class='q-badge'>mismatch</span>",
          "<span class='q-badge'>mismatch</span>", "3", "0",
          "<span class='q-badge'>mismatch</span>"]],
    ),
    "schema": _table(
        "q-table--no-wrap",
        [(_LEFT, "Object"), (_RIGHT, "Result"), (_LEFT, "Detail")],
        [[_LONG, "FAILED", f'relation "{_LONG}" already exists on the target. ' * 3]],
    ),
    "cdc": _table(
        "q-table--dense q-table--flat q-table--no-wrap dsql-fit-table",
        [(_LEFT, "Table"), (_LEFT, "Full Load")] + [(_RIGHT, t) for t in (
            "Full Load rows", "Inserts", "Updates", "Deletes", "Source rows (est.)",
            "Target rows", "Stream lag", "Quarantined")] + [(_LEFT, "Consistency")],
        [[_LONG, _state("Done"), "850,123,456", "12,345", "1,204", "88",
          "850,124,456", "850,123,999", "caught up", "0",
          _state("data quarantined")]],
    ),
}


@pytest.mark.e2e
@pytest.mark.parametrize("width", [1048, 888])  # a page of 1440 px and of 1280 px
@pytest.mark.parametrize("name", sorted(_TABLES))
def test_a_long_name_does_not_push_a_column_out_of_view(look, name: str, width: int) -> None:
    tab = look(_TABLES[name], width)
    assert tab.evaluate(
        "() => { const e = document.querySelector('.q-table__middle');"
        " return e.scrollWidth - e.clientWidth }"
    ) == 0
    # A figure never breaks: one line of text in every cell but the first and the last.
    lines = tab.evaluate(
        "() => [...document.querySelectorAll('td:not(:first-child, :last-child)')].map(e => {"
        " const r = document.createRange(); r.selectNodeContents(e);"
        " return new Set([...r.getClientRects()].map(x => Math.round(x.bottom / 9))).size })"
    )
    assert max(lines) <= 2  # a badge is a box and its text, a state an icon and its text
    assert _style(tab, "td", "fontSize") == "13px"


@pytest.mark.e2e
def test_the_rows_of_a_table_are_compact(look) -> None:
    def height(name: str) -> float:
        html = _TABLES[name].replace(_LONG, "shop.orders")
        return look(html).locator("tbody tr").first.bounding_box()["height"]

    assert 28 <= height("full load") <= 30 and 32 <= height("validation") <= 33


def _field(classes: str) -> str:
    return (
        f"<label class='q-field {classes}'><div class='q-field__inner'>"
        "<div class='q-field__control'><div class='q-field__control-container'>"
        "<input class='q-field__native' value='postgres'></div></div>"
        "<div class='q-field__bottom'><div class='q-field__messages'>A message</div></div>"
        "</div></label>"
    )


_RED, _BLUE = "rgb(219, 0, 0)", "rgb(0, 108, 224)"


@pytest.mark.e2e
def test_a_field_shows_an_error_and_that_it_cannot_be_changed(look) -> None:
    tab = look(_field("q-field--standard q-field--error"))
    assert _style(tab, ".q-field__control", "borderTopColor") == _RED
    assert _style(tab, ".q-field__bottom", "color") == _RED
    for state in ("readonly", "disabled"):
        for kind in ("standard", "outlined"):
            tab = look(_field(f"q-field--{kind} q-field--{state}"))
            assert _style(tab, ".q-field__control", "backgroundColor") == "rgb(235, 235, 240)"
            assert _style(tab, "input", "color") == "rgb(66, 70, 80)"
            assert _style(tab, ".q-field__control-container", "opacity") == "1"
    tab = look(_field("q-field--standard"))
    assert _style(tab, ".q-field__control", "backgroundColor") == "rgb(255, 255, 255)"


@pytest.mark.e2e
@pytest.mark.parametrize("element", [
    "<button class='q-btn q-btn--flat no-outline'>Run</button>",
    "<div class='q-card' tabindex='0'>A tile</div>",
    "<div class='q-tab q-focusable' tabindex='0'>A tab</div>",
    "<div class='q-item q-focusable' tabindex='0'>A step</div>",
    _field("q-field--standard q-field--readonly"),
])
def test_the_keyboard_position_has_a_blue_ring(look, element: str) -> None:
    tab = look(element)
    tab.keyboard.press("Tab")
    ring = tab.evaluate(
        "() => { const e = document.activeElement, f = e.closest('.q-field__control');"
        " const s = getComputedStyle(f || e);"
        " return f ? [s.borderTopColor, s.boxShadow] : [s.outlineColor, s.outlineWidth] }"
    )
    assert ring == [_BLUE, f"{_BLUE} 0px 0px 0px 1px" if "q-field" in element else "2px"]


@pytest.mark.e2e
def test_what_cannot_be_used_now_is_grey_and_readable(look) -> None:
    tab = look(
        "<button class='q-btn q-btn--flat text-primary disabled'>Off</button>"
        "<div class='q-card bg-white opacity-60 cursor-not-allowed'>"
        "<span class='text-gray-500'>Needs Amazon MSK</span>"
        "<b class='text-amber-700'>A cost</b></div>"
    )
    assert _style(tab, ".q-btn", "color") == "rgb(140, 140, 148)"
    assert _style(tab, ".q-btn", "opacity") == "1"
    assert _style(tab, ".q-card", "opacity") == "1"  # so the contrast is that of the colors
    back = _style(tab, ".q-card", "backgroundColor")
    assert back == "rgb(235, 235, 240)"
    for text in (".text-gray-500", ".text-amber-700"):
        assert _contrast(_style(tab, text, "color"), back) >= 4.5


def _contrast(one: str, other: str) -> float:
    """The contrast ratio of WCAG 2 between two ``rgb(r, g, b)`` colors."""
    def light(color: str) -> float:
        parts = [int(part) / 255 for part in re.findall(r"\d+", color)]
        linear = [p / 12.92 if p <= 0.03928 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]
        return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

    high, low = sorted((light(one), light(other)), reverse=True)
    return (high + 0.05) / (low + 0.05)


@pytest.mark.e2e
def test_a_badge_is_a_readable_word_without_an_icon(look) -> None:
    colors = ("positive", "warning", "negative", "primary", "red-7", "blue-grey-6")
    tab = look(
        "".join(
            f"<div class='q-badge bg-{c} text-white' id='{c}'>x</div>"
            f"<div class='q-badge q-badge--outline text-{c}' id='{c}-outline'>x</div>"
            for c in colors
        )
        + "<div class='q-tooltip q-tooltip--style'>A hint</div>"
    )
    for name in colors:
        for badge in (f"#{name}", f"#{name}-outline"):
            text, back = _style(tab, badge, "color"), _style(tab, badge, "backgroundColor")
            assert _contrast(text, back) >= 4.5, badge
            assert _style(tab, badge, "content", "::before") == "none"
            grey = name in ("red-7", "blue-grey-6")
            assert (back == "rgb(235, 235, 240)") is grey, badge
    assert _style(tab, ".q-tooltip", "fontSize") == "12px"
