# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What is around the steps: the main button of the step header, the way back from Connect after
a restart, the newer version in the sidebar, and controls that the keyboard and a screen reader
can use."""

from __future__ import annotations

import sys
import types
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import SourceConnectionConfig, SourceType, StepStatus
from dsql_migrator.ui import workflow as wf
from dsql_migrator.ui.evaluation import EvaluationState
from dsql_migrator.ui.schema_conversion import SchemaConversionState
from dsql_migrator.ui.session import SessionConnectionState, SessionStore
from dsql_migrator.ui.session_persistence import (
    apply_session_snapshot,
    capture_session_snapshot,
)
from dsql_migrator.ui.data_migration import DataMigrationState
from dsql_migrator.ui.validation import ValidationState, _render_mode_tiles
from dsql_migrator.ui.workflow import StepAction, StepView, WorkflowStep, with_status
from tests.test_s3_bucket_owner import _NoPanel
from tests.test_ui_connect_ai_status import _io_bound, _render, _Ui

DONE, FAILED = StepStatus.DONE, StepStatus.FAILED
TOOL = "query_playground"


def _session(*done: WorkflowStep, view: WorkflowStep = WorkflowStep.FULL_LOAD) -> SessionStore:
    sessions = SessionStore()
    session = sessions.get_or_create("s1")
    for step in done:
        session.set_workflow(with_status(session.workflow, step, DONE))
    session.restore_workflow_unlock(True)
    session.set_active_view(view.value)
    return sessions


_BEFORE = (WorkflowStep.EVALUATION, WorkflowStep.SCHEMA_CONVERSION)


def _shell(monkeypatch, sessions, *, view=None, **kwargs) -> _Ui:
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui
    fake.run = SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    monkeypatch.setattr(wf, "build_ai_panel", lambda *_a, **_k: _NoPanel())
    ui.connects = []
    wf.build_workflow_sidebar(
        sessions, "s1", app_title="t", version="v",
        connect_builder=lambda go_on, _changed: ui.connects.append(go_on),
        step_content={step: lambda _refresh: None for step in wf.ordered_steps()},
        step_views={WorkflowStep.FULL_LOAD: lambda: view},
        optional_tools={TOOL: wf.OptionalTool(
            TOOL, "Query Converter", "", "science", lambda _refresh: None)},
        **kwargs,
    )
    return ui


def _step_buttons(ui: _Ui) -> dict:
    """The buttons beside the step's title, filled or not."""
    names = ("Start migration", "Re-run migration", "Next: Validation", "Retry unfinished tables")
    header: dict = {}
    for el in ui.els:
        if el.kind == "button" and el.text in names and el.text not in header:
            header[el.text] = "outline" not in el.props_str
    return header


@pytest.mark.parametrize(
    ("status", "view", "buttons"),
    [
        (DONE, None, {"Re-run migration": False, "Next: Validation": True}),
        (DONE, StepView("Streaming", "active"),
         {"Re-run migration": False, "Next: Validation": True}),
        # Nothing is pushed while the step has a problem that its page explains.
        (DONE, StepView("Loaded - 3 rows dropped", "warning"),
         {"Re-run migration": False, "Next: Validation": False}),
        (DONE, StepView("2 tables differ", "bad"),
         {"Re-run migration": False, "Next: Validation": False}),
        (DONE, StepView("2 tables not loaded", "bad",
                        StepAction("Retry unfinished tables", lambda: None)),
         {"Retry unfinished tables": True, "Next: Validation": False}),
        (FAILED, None, {"Re-run migration": True}),
        (StepStatus.NOT_STARTED, None, {"Start migration": True}),
    ],
)
def test_the_step_header_has_one_filled_button(monkeypatch, status, view, buttons) -> None:
    sessions = _session(*_BEFORE)
    session = sessions.get_or_create("s1")
    session.set_workflow(with_status(session.workflow, WorkflowStep.FULL_LOAD, status))
    shown = _step_buttons(_shell(monkeypatch, sessions, view=view))
    if status is not DONE:
        shown.pop("Next: Validation")  # the one below the content, disabled
    assert shown == buttons and sum(shown.values()) <= 1


# --- after a restart -------------------------------------------------------------------------


def _restarted(view: str, *done: WorkflowStep, source=None) -> SessionStore:
    """The sessions of a new process, with the saved session of an operator who was on ``view``."""
    old = _session(*done).get_or_create("s1")
    old.set_active_view(view)
    if source is not None:
        old.set_source(source, None)
    migration = DataMigrationState()
    migration.bind_session(old)
    saved = capture_session_snapshot(
        "s1", old, EvaluationState(), SchemaConversionState(), migration
    )
    sessions = SessionStore()
    session, migration = sessions.get_or_create("s1"), DataMigrationState()
    migration.bind_session(session)
    apply_session_snapshot(
        saved, session, EvaluationState(), SchemaConversionState(), migration
    )
    return sessions


def _back_to(session) -> "str | None":
    return wf.resume_title(session, {TOOL: "Query Converter"})


@pytest.mark.parametrize(
    ("view", "title"),
    [
        ("full_load", "Data Migration"), ("validation", "Validation"), (TOOL, "Query Converter"),
        ("evaluation", None), ("connect", None), ("cut_over", None), ("gone", None),
    ],
)
def test_connect_goes_back_to_where_a_restored_session_was(monkeypatch, view, title) -> None:
    sessions = _restarted(view, *_BEFORE, WorkflowStep.FULL_LOAD)
    session = sessions.get_or_create("s1")
    assert _back_to(session) == title
    ui = _shell(monkeypatch, sessions)
    if view == "full_load":
        ui.find_button("Open Connect").click()
        assert session.active_view == "connect" and _back_to(session) == title
    elif not ui.connects:
        return
    ui.connects[-1]()
    assert session.active_view == (view if title else "evaluation")


def test_the_way_back_follows_the_operator() -> None:
    session = _restarted("full_load", *_BEFORE, WorkflowStep.FULL_LOAD).get_or_create("s1")
    for view in ("validation", "connect"):
        session.set_active_view(view)
    assert _back_to(session) == "Validation"
    session.clear()  # Start over
    assert session.resume_view is None and _back_to(session) is None


def _source(**changes) -> SourceConnectionConfig:
    return SourceConnectionConfig(**{"host": "db.a.example", "database": "shop", **changes})


@pytest.mark.parametrize("changed, back", [
    ({}, "Data Migration"),
    ({"host": "DB.A.example"}, "Data Migration"),  # DNS ignores the case
    ({"username": "other"}, "Data Migration"),
    ({"host": "db.b.example"}, None),
    ({"database": "shop_staging"}, None),
    ({"source_type": SourceType.POSTGRES}, None),
])
def test_another_source_goes_to_evaluation_first(changed, back) -> None:
    # The steps of the restored session show the source it was saved with.
    session = _restarted(
        "full_load", *_BEFORE, source=_source()).get_or_create("s1")
    assert _back_to(session) == "Data Migration"
    session.set_source(_source(**changed), None)
    assert _back_to(session) == back


def test_connects_last_button_follows_a_change_of_the_source() -> None:
    title = ["Data Migration"]
    ui, state = _render(lambda _s: None, back_to=lambda: title[0])
    button = ui.find_button("Back to Data Migration")
    title[0] = None
    state.source_verified = state.target_verified = True
    for field in (el for el in ui.els if el.kind == "input"):  # any change, or a test
        for changed in field.value_handlers:
            changed(SimpleNamespace(value="db.b.example"))
    assert button.text == "Next: Evaluation"


def test_a_session_that_was_not_restored_goes_on_to_evaluation(monkeypatch) -> None:
    sessions = _session(*_BEFORE)
    session = sessions.get_or_create("s1")
    session.source_verified = session.target_verified = True
    assert all(el.text != "Open Connect" for el in _shell(monkeypatch, sessions).els)
    session.set_active_view("connect")
    assert _back_to(session) is None


@pytest.mark.parametrize(
    ("back_to", "label"), [(None, "Next: Evaluation"), ("Validation", "Back to Validation")]
)
def test_connects_last_button_says_where_it_goes(back_to, label) -> None:
    went: list = []
    ui, state = _render(
        lambda _s: None, back_to=lambda: back_to, on_next=lambda: went.append(1))
    button = ui.find_button(label)
    assert not button.enabled
    button.click()
    assert went == []
    state.source_verified = state.target_verified = True
    button.click()
    assert went == [1]


# --- a newer version -------------------------------------------------------------------------


def test_the_sidebar_names_a_newer_version_found_while_the_page_is_open(monkeypatch) -> None:
    newer: list = [None]
    sessions = _session(*_BEFORE)
    ui = _shell(monkeypatch, sessions, new_version_getter=lambda: newer[0])
    assert not [el for el in ui.els if el.kind == "link"]
    newer[0] = "0.1.700"
    next(el for el in ui.els if el.kind == "button" and el.text.startswith("Re-run")
         or el.text == "Start migration").click()  # any redraw
    (link,) = [el for el in ui.els if el.kind == "link"]
    assert link.text == "Version 0.1.700 is available" and link.props_str == "rel=noopener"


# --- keyboard and names ----------------------------------------------------------------------


class _Card:
    """One card: its props, and its handlers by event."""

    def __init__(self, client) -> None:
        self.client, self.seen, self.handlers = client, "", {}

    def props(self, text: str) -> "_Card":
        self.seen += f" {text}"
        return self

    def on(self, event, handler) -> "_Card":
        self.handlers[event] = handler
        return self


def test_a_card_is_a_radio_for_the_keyboard_and_keeps_the_focus() -> None:
    from dsql_migrator.ui.design import radio_card

    scripts: list = []
    client = SimpleNamespace(run_javascript=scripts.append)
    card, picked = _Card(client), []
    radio_card(card, group="Migration type", checked=True, on_pick=lambda: picked.append(1))
    assert card.seen == " role=radio aria-checked=true tabindex=0"
    # "prevent": Space would scroll the page.
    assert set(card.handlers) == {"click", "keydown.enter", "keydown.space.prevent"}
    for handler in card.handlers.values():
        handler(None)
    assert picked == [1, 1, 1] and len(scripts) == 3
    assert 'aria-label=\\"Migration type\\"' in scripts[0] and "focus(" in scripts[0]

    locked = _Card(client)
    radio_card(locked, group="g", checked=False, on_pick=lambda: picked.append(2), locked=True)
    assert locked.seen == " role=radio aria-checked=false aria-disabled=true"
    assert locked.handlers == {}


def _radios(ui) -> tuple:
    els = list(ui.context.client.elements.values())
    (group,) = [el for el in els if el.props.get("role") == "radiogroup"]
    return group.props["aria-label"], [el for el in els if el.props.get("role") == "radio"]


@pytest.fixture()
def page():
    """A page of the real NiceGUI to build elements in (no server, no browser)."""
    from nicegui import Client, ui

    client = Client(ui.page("/test-around-the-steps"), request=None)
    try:
        with client:
            yield ui
    finally:
        client.delete()


@pytest.mark.parametrize("locked", [False, True])
def test_the_comparison_mode_and_the_migration_type_are_radio_groups(page, locked) -> None:
    from dsql_migrator.ui.data_migration import _render_migration_type_selector

    with page.column():
        _render_mode_tiles(page, ValidationState(), disabled=locked)
    name, cards = _radios(page)
    assert name == "Comparison mode" and [c.props["aria-checked"] for c in cards] == [
        "true", "false"]
    assert all(("tabindex" in c.props) != locked for c in cards)
    assert all((c.props.get("aria-disabled") == "true") == locked for c in cards)
    page.context.client.elements.clear()
    state = DataMigrationState()
    state.bind_session(SessionConnectionState())
    with page.column():
        _render_migration_type_selector(
            page, state, status=StepStatus.NOT_STARTED, refresh=lambda: None, locked=locked)
    name, cards = _radios(page)
    assert name == "Migration type" and len(cards) == 3
    assert all(("tabindex" in c.props) != locked for c in cards)


def test_the_settings_fields_have_their_names(page) -> None:
    from dsql_migrator.ui.app import _render_footer_tools

    _render_footer_tools("/nonexistent/activity.log")
    fields = [
        el for el in page.context.client.elements.values()
        if type(el).__name__ in ("Number", "Select", "Switch")
    ]
    assert len(fields) > 5 and all(el.props.get("aria-label") for el in fields)


def test_every_icon_only_button_has_a_name() -> None:
    """A button that shows an icon and no text says nothing to a screen reader."""
    import ast
    from pathlib import Path

    root = Path(wf.__file__).parent
    nameless = []
    for path in sorted(root.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        for node in ast.walk(ast.parse(text)):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "button"
                and getattr(node.func.value, "id", "") == "ui"
                and not node.args
            ):
                continue
            # Its props follow it, in the same statement or in the next one.
            if "aria" not in "\n".join(lines[node.lineno - 1:node.end_lineno + 5]):
                nameless.append(f"{path.name}:{node.lineno}")
    assert nameless == []
