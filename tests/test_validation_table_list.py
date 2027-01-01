# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Objects to validate: many tables go into a closed list, the ones taken out stay in sight."""

from __future__ import annotations

from types import SimpleNamespace

from dsql_migrator.core.models import StepStatus
from dsql_migrator.ui.validation import ValidationState, _render_object_filter
from tests.test_ui_validation import _ScreenUi


class _Ui(_ScreenUi):
    """Keeps what is drawn inside the list apart from what is drawn outside of it."""

    def __init__(self) -> None:
        super().__init__()
        self.inside: list[str] = []
        self.lists: list[dict] = []
        self._depth = 0

    class _List(_ScreenUi._El):
        def __enter__(self):
            self._ui._depth += 1
            return self

        def __exit__(self, *_exc):
            self._ui._depth -= 1
            return False

    def _record(self, text):
        (self.inside if self._depth else self.texts).append(str(text))
        return self._El(self)

    def expansion(self, text="", *_a, **kw):
        self.lists.append({"text": text, **kw})
        return self._List(self)


def _draw(count: int, state: ValidationState) -> _Ui:
    ui = _Ui()
    _render_object_filter(
        ui, [f"app.t{i:03d}" for i in range(count)], state, StepStatus.NOT_STARTED, lambda: None
    )
    return ui


def _chips(texts) -> list[str]:
    return [t for t in texts if t.startswith("t0") or t.startswith("t1")]


def test_up_to_twenty_tables_stay_on_the_page() -> None:
    ui = _draw(20, ValidationState())
    assert ui.lists == [] and len(_chips(ui.texts)) == 20


def test_more_tables_are_in_a_closed_list_that_is_built_when_it_opens() -> None:
    state = ValidationState()
    ui = _draw(120, state)
    (listed,) = ui.lists
    assert listed["text"] == "Show the 120 tables" and listed["value"] is False
    assert not _chips(ui.texts) and not _chips(ui.inside)
    listed["on_value_change"](SimpleNamespace(value=True))
    assert len(_chips(ui.inside)) == 120
    listed["on_value_change"](SimpleNamespace(value=False))
    listed["on_value_change"](SimpleNamespace(value=True))
    assert len(_chips(ui.inside)) == 120  # built once


def test_the_opened_list_stays_open_when_a_table_is_taken_out() -> None:
    state = ValidationState()
    ui = _draw(120, state)
    ui.lists[0]["on_value_change"](SimpleNamespace(value=True))
    dict(ui.clicks)["t007"]()
    assert state.table_exclude == {"app.t007"}
    again = _draw(120, state)
    assert again.lists[0]["value"] is True and len(_chips(again.inside)) == 120
    # In sight without the list, and a click takes it back in.
    assert _chips(again.texts) == ["t007"] and "Left out of the validation" in again.texts
    again.clicks[2][1]()  # after Include all and Exclude all
    assert state.table_exclude == set()


def test_only_some_of_many_left_out_tables_are_in_sight() -> None:
    state = ValidationState()
    state.table_exclude = {f"app.t{i:03d}" for i in range(100)}
    ui = _draw(120, state)
    assert len(_chips(ui.texts)) == 20
    assert "and 80 more, in the list below" in ui.texts
