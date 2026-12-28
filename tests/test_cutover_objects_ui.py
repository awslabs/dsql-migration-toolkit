# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 7: the Cut over block "Before you repoint: re-create triggers and routines"
and its optional, read-only **Check Aurora DSQL**.

The tool migrates no trigger, function or procedure, and the Cut over runbook never said so:
an application could be repointed with nothing on Aurora DSQL doing what the source's
triggers did. Pinned here:

- the block lists Evaluation's groups (functions and procedures first), each group's line,
  names (a code-surface list, capped) and advice (collapsed, word for word), with when to
  create the triggers on each path; an aggregate or window function (no Aurora DSQL form)
  is counted apart and never as something to create; without such items the screen is
  unchanged and the numbered steps stay 1-5 / 1-6;
- **Check Aurora DSQL** shows only with a target and something to look up: a name, or a
  migrated table (v0.1.602: with no name listed the block is one sentence and the check, for
  a trigger the operator disabled for the load or CDC); it reads nothing on a render, runs in the background as a
  job kept out of the store, and says while it runs; the click reads the schemas of the
  migrated tables (the recorded selection, else the inventory's) and lists only their
  disabled triggers;
- its result: each checked name's status, one check row (amber only for a name not found or
  a listed trigger disabled or replica-only), a plain ``ENABLE TRIGGER`` (never ``ENABLE
  REPLICA``) under the line saying when to run it, the other disabled triggers as an info
  line, and a failed read as a warning line with "Check again";
- ValidationState drops the check on a REPLACE, a new verdict and a re-run, and a check a
  reset overtook stores nothing;
- the acknowledgement line names the triggers and routines left to the operator and what the
  check found, counts only; with none listed it is unchanged.

Fake connections only: no AWS, no Aurora DSQL.
"""

from __future__ import annotations

import sys
import types
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.activity_log import _MAX_DETAIL_CHARS
from dsql_migrator.core.assessor import unsupported_routine_finding_texts
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    EffortLevel,
    ObjectType,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.target_introspector import TARGET_ROUTINES_QUERY, TARGET_TRIGGERS_QUERY
from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.cutover_objects import (
    CutoverObjectGroup,
    CutoverObjectsCheck,
    classify_target_objects,
    cutover_source_objects,
)
from dsql_migrator.ui.design import CODE_SURFACE_CLASSES, EXPANSION_PANEL_CLASSES, INLINE_HINT_TEXT
from dsql_migrator.ui.trigger_notices import alter_trigger_statement
from dsql_migrator.ui.validation import ValidationState, _render_cutover_section

from tests.test_cutover_objects import _Catalog, _report, _routine, _t, _trigger
from tests.test_g127_cutover_identity_review import _item
from tests.test_ui_validation import _cutover_summary, _no_drift

_NOW = datetime(2026, 12, 21, 10, 42, tzinfo=timezone.utc)
_HEADER = "Before you repoint: re-create triggers and routines"
_NO_FORM_HEADER = "Before you repoint: aggregates and window functions Aurora DSQL cannot create"
_TARGET = TargetConnectionConfig(cluster_endpoint="c.dsql.example", region="us-east-1")
_ENABLE_LINE = (
    "Run the statement for each one you disabled for the load or CDC, one at a time outside "
    "a transaction that writes rows; leave one that is disabled or replica-only on the "
    "source as it is."
)
_BOTH_ROUTINES = [("shop", "recalc"), ("shop", "fmt_total")]
_ALSO_LINE = (
    "Also disabled on Aurora DSQL, not on the source's list (enable one if you disabled it "
    "for the load or CDC):"
)


# ---------------------------------------------------------------------------
# A recording NiceGUI double: every element with its kind, text, classes and props
# ---------------------------------------------------------------------------


class _El:
    def __init__(self, ui, kind, text="", kwargs=None):
        self.kind = kind
        self.text = text
        self.kwargs = kwargs or {}
        self.classes_list: list = []
        self.props_list: list = []
        ui.elements.append(self)

    def classes(self, add="", **_k):
        self.classes_list.append(add)
        return self

    def props(self, add="", **_k):
        self.props_list.append(add)
        return self

    @property
    def disabled(self) -> bool:
        return any("disable" in str(p).split() for p in self.props_list)

    def __getattr__(self, _name):
        return lambda *_a, **_k: self

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class _Ui:
    def __init__(self):
        self.elements: list = []
        self.timers: list = []

    def label(self, text="", *_a, **k):
        return _El(self, "label", str(text or ""), k)

    def button(self, text="", *_a, **k):
        return _El(self, "button", str(text or ""), k)

    def expansion(self, text="", *_a, **k):
        return _El(self, "expansion", str(text or ""), k)

    def checkbox(self, text="", *_a, **k):
        return _El(self, "checkbox", str(text or ""), k)

    def badge(self, text="", *_a, **k):
        return _El(self, "badge", str(text or ""), k)

    def timer(self, interval, callback, *_a, **k):
        self.timers.append((interval, callback, k))
        return _El(self, "timer")

    def __getattr__(self, name):
        return lambda *_a, **_k: _El(self, name)

    @property
    def texts(self) -> "list[str]":
        return [e.text for e in self.elements if e.text]

    def body(self) -> str:
        return "\n".join(self.texts)

    def label_el(self, text: str) -> _El:
        (el,) = [e for e in self.elements if e.kind == "label" and e.text == text]
        return el

    def buttons(self, text: str) -> "list[_El]":
        return [e for e in self.elements if e.kind == "button" and e.text == text]

    def kinds(self, kind: str) -> "list[_El]":
        return [e for e in self.elements if e.kind == kind]


def _tone_of(el: _El) -> str:
    """The inline_hint tone of a label, by its palette color."""
    joined = " ".join(el.classes_list)
    (tone,) = [tone for tone, color in INLINE_HINT_TEXT.items() if color and color in joined]
    return tone


# ---------------------------------------------------------------------------
# Groups and checks
# ---------------------------------------------------------------------------


def _mysql_groups():
    report = _report(
        is_postgres=False,
        tables=["shop.orders"],
        triggers=[_trigger("shop.trg_orders_bi")],
        routines=[_routine("shop.recalc", ObjectType.PROCEDURE), _routine("shop.fmt_total")],
    )
    return cutover_source_objects(report, is_postgres=False)


def _pg_groups():
    report = _report(
        is_postgres=True,
        tables=["app.orders"],
        triggers=[_trigger("app.orders.set_upd")],
        routines=[
            _routine("app.set_upd()"),
            _routine("app.agg(integer)", unsupported_kind="aggregate"),
        ],
    )
    return cutover_source_objects(report, is_postgres=True)


def _check(groups, triggers=(), routines=(), *, is_postgres=False, selected=("shop.orders",)):
    return classify_target_objects(
        groups,
        triggers,
        routines,
        is_postgres=is_postgres,
        now=_NOW,
        selected_tables=list(selected),
    )


def _section(groups=(), *, cdc_in_use=True, **kw) -> _Ui:
    ui = _Ui()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use, source_objects=groups, **kw
    )
    return ui


def _steps(ui: _Ui, cdc_in_use: bool) -> "list[str]":
    heading = "Steps to cut over (with CDC)" if cdc_in_use else "Steps to cut over (Full Load)"
    texts = ui.texts[ui.texts.index(heading) + 1:]
    nums = []
    for num in texts[0::2]:
        if not num.isdigit():
            break
        nums.append(num)
    return nums


# ---------------------------------------------------------------------------
# The block
# ---------------------------------------------------------------------------


def test_the_cdc_runbook_lists_the_triggers_and_routines_to_re_create() -> None:
    # FAILS WITHOUT THE FIX: the Cut over runbook never mentioned triggers or routines, so a
    # migration could repoint the application with no trigger on Aurora DSQL.
    ui = _section(_mysql_groups(), cdc_in_use=True)
    body = ui.body()
    assert _HEADER in body
    assert "shop.trg_orders_bi" in body and "shop.recalc" in body and "shop.fmt_total" in body
    intro = ui.texts[ui.texts.index(_HEADER) + 1]
    assert intro == (
        "The tool does not migrate triggers, functions or procedures, so until you create "
        "them on Aurora DSQL nothing there does what they did. Evaluation found 1 trigger and "
        "2 routines, listed below with what it advises for each. Create each function and "
        "procedure before anything calls it, and a trigger's function before its trigger. "
        "Create the triggers now, after the final drain and before you repoint: a trigger "
        "that exists while CDC writes does again what the copied rows already hold. Enable "
        "any you created disabled."
    )


def test_the_full_load_runbook_says_to_create_the_triggers_now_the_load_is_done() -> None:
    ui = _section(_mysql_groups(), cdc_in_use=False)
    intro = ui.texts[ui.texts.index(_HEADER) + 1]
    assert intro.endswith(
        "Create the triggers now that the load is done, before you repoint: a Drop & reload "
        "drops a table's triggers, so re-create them after one."
    )
    assert "after the final drain" not in intro and "CDC" not in intro


def test_without_a_trigger_the_text_gives_no_trigger_timing() -> None:
    report = _report(is_postgres=False, routines=[_routine("shop.fmt_total")])
    groups = cutover_source_objects(report, is_postgres=False)
    for cdc in (True, False):
        intro = _section(groups, cdc_in_use=cdc).texts
        intro = intro[intro.index(_HEADER) + 1]
        assert "Evaluation found 1 routine," in intro
        assert intro.endswith("Create each function and procedure before anything calls it.")
    report = _report(is_postgres=False, triggers=[_trigger("shop.a"), _trigger("shop.b")])
    groups = cutover_source_objects(report, is_postgres=False)
    texts = _section(groups, cdc_in_use=False).texts
    intro = texts[texts.index(_HEADER) + 1]
    assert "Evaluation found 2 triggers," in intro
    assert "Create a trigger's function before its trigger." in intro


_NO_FORM = (
    "Aurora DSQL cannot create an aggregate or a window function: compute what it did in a "
    "query or in the application instead."
)


def _intro(groups, cdc_in_use: bool) -> str:
    texts = _section(groups, cdc_in_use=cdc_in_use).texts
    return texts[texts.index(_HEADER) + 1]


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_an_aggregate_only_list_is_never_something_to_create(cdc_in_use: bool) -> None:
    # FAILS WITHOUT THE FIX: the aggregate counted as a routine to create, so the text said
    # "until you create them on Aurora DSQL" and "Create each function and procedure before
    # anything calls it" over a list whose only advice is that Aurora DSQL cannot host it.
    report = _report(
        is_postgres=True,
        tables=["app.orders"],
        routines=[_routine("app.agg(integer)", unsupported_kind="aggregate")],
    )
    groups = cutover_source_objects(report, is_postgres=True)
    assert [group.checked for group in groups] == [False]
    texts = _section(groups, cdc_in_use=cdc_in_use).texts
    # FAILS WITHOUT THE FIX (final review): the header still said "re-create" over a list
    # whose body says Aurora DSQL cannot create it.
    assert _HEADER not in texts
    at = texts.index(_NO_FORM_HEADER)
    assert texts[at + 1] == (
        "The tool does not migrate triggers, functions or procedures. Evaluation found 1 "
        "routine with no Aurora DSQL form, listed below with what it advises for each. "
        + _NO_FORM
    )
    assert "re-create" not in _NO_FORM_HEADER
    # One group Aurora DSQL can hold beside it brings the usual header back.
    mixed = _report(
        is_postgres=True,
        tables=["app.orders"],
        triggers=[_trigger("app.orders.set_upd")],
        routines=[_routine("app.agg(integer)", unsupported_kind="aggregate")],
    )
    texts = _section(cutover_source_objects(mixed, is_postgres=True)).texts
    assert _HEADER in texts and _NO_FORM_HEADER not in texts


def test_a_trigger_and_an_aggregate_count_only_the_trigger_as_something_to_create() -> None:
    # FAILS WITHOUT THE FIX: "Evaluation found 1 trigger and 1 routine ... Create each
    # function and procedure before anything calls it" counted the aggregate as one.
    report = _report(
        is_postgres=True,
        tables=["app.orders"],
        triggers=[_trigger("app.orders.set_upd")],
        routines=[_routine("app.agg(integer)", unsupported_kind="aggregate")],
    )
    groups = cutover_source_objects(report, is_postgres=True)
    assert _intro(groups, True) == (
        "The tool does not migrate triggers, functions or procedures, so until you create "
        "them on Aurora DSQL nothing there does what they did. Evaluation found 1 trigger, "
        "plus 1 routine with no Aurora DSQL form, listed below with what it advises for each. "
        "Create a trigger's function before its trigger. Create the triggers now, after the "
        "final drain and before you repoint: a trigger that exists while CDC writes does "
        "again what the copied rows already hold. Enable any you created disabled. "
        + _NO_FORM
    )
    intro = _intro(groups, False)
    assert "Create each function and procedure" not in intro
    assert "Evaluation found 1 trigger, plus 1 routine with no Aurora DSQL form," in intro
    assert intro.endswith(
        "a Drop & reload drops a table's triggers, so re-create them after one. " + _NO_FORM
    )
    # A function to create beside them keeps its order sentence; the no-form ones stay apart.
    intro = _intro(_pg_groups(), True)
    assert "Evaluation found 1 trigger and 1 routine, plus 1 routine with no Aurora DSQL " in (
        intro
    )
    assert "Create each function and procedure before anything calls it, and a trigger's " in (
        intro
    )
    assert intro.endswith(_NO_FORM)


def test_without_an_aggregate_the_text_says_nothing_of_one() -> None:
    for cdc in (True, False):
        assert "no Aurora DSQL form" not in _intro(_mysql_groups(), cdc)
        assert _NO_FORM not in _intro(_mysql_groups(), cdc)


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_no_item_leaves_the_screen_unchanged(cdc_in_use: bool) -> None:
    plain = _Ui()
    _render_cutover_section(plain, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use)
    with_none = _section((), cdc_in_use=cdc_in_use, on_check_objects=None)
    assert with_none.texts == plain.texts
    assert "trigger" not in plain.body().lower()


_CHECK_HEADER = "Before you repoint: check for disabled triggers"
_CHECK_SENTENCE = (
    "If you disabled a trigger on Aurora DSQL for the load or CDC, enable it again before you "
    "repoint."
)
_NONE_DISABLED = "No disabled trigger on the migrated tables"


def test_with_no_item_the_check_is_still_offered_in_one_sentence() -> None:
    # FAILS WITHOUT THE FIX: nothing was drawn, though the Full Load and Start CDC dialogs ask
    # the operator to disable a trigger of their own and enable it again later.
    ui = _section((), on_check_objects=lambda: None)
    at = ui.texts.index(_CHECK_HEADER)
    assert ui.texts[at + 1] == _CHECK_SENTENCE and ui.buttons("Check Aurora DSQL")
    assert _HEADER not in ui.texts and "Evaluation found" not in ui.body()


def test_with_no_item_the_result_is_a_success_row_or_the_enable_statements() -> None:
    ui = _section((), on_check_objects=lambda: None, objects_check=_check(()))
    assert _NONE_DISABLED in ui.texts and "0 of 0" not in ui.body()
    assert not any(e.text == "Heads-up" for e in ui.elements)
    off = _check((), [_t("shop", "orders", "legacy", "D"), _t("shop", "orders", "on")])
    ui = _section((), on_check_objects=lambda: None, objects_check=off)
    assert "ALTER TABLE shop.orders ENABLE TRIGGER legacy;" in ui.texts
    assert _ENABLE_LINE in ui.texts and _NONE_DISABLED not in ui.texts
    line = "Disabled on Aurora DSQL, on the migrated tables (checked 10:42 UTC):"
    assert _tone_of(ui.label_el(line)) == "info"
    assert "source's list" not in ui.body() and "0 of 0" not in ui.body()


@pytest.mark.parametrize("cdc_in_use, numbers", [(True, 8), (False, 6)])
def test_the_numbered_steps_stay_and_the_block_sits_before_the_rollback_notice(
    cdc_in_use: bool, numbers: int
) -> None:
    ui = _section(
        _mysql_groups(), cdc_in_use=cdc_in_use, standalone_sequences=["public.orders_seq"]
    )
    assert _steps(ui, cdc_in_use) == [str(n) for n in range(1, numbers + 1)]
    body = ui.body()
    standalone = "Before you repoint: move standalone sequences past the source"
    assert body.index(standalone) < body.index(_HEADER)
    assert body.index(_HEADER) < body.index("Keep the source as your rollback anchor")


def test_each_group_has_its_line_its_names_and_its_advice_word_for_word() -> None:
    groups = _pg_groups()
    ui = _section(groups)
    lines = [uic._cutover_objects_group_line(group) for group in groups]
    assert lines == [
        "Functions: Review needed, effort Medium (1)",
        "Triggers: Review needed, effort Simple (1)",
        "Functions: Unsupported, effort Significant (1)",
    ]
    assert uic._cutover_objects_group_line(_mysql_groups()[1]) == (
        "Stored procedures: Review needed, effort Significant (1)"
    )
    for line in lines:
        assert line in ui.texts
    expansions = ui.kinds("expansion")
    assert [e.text for e in expansions] == ["What Evaluation advises"] * 3
    for expansion in expansions:
        assert f"w-full {EXPANSION_PANEL_CLASSES}" in expansion.classes_list
    for group in groups:
        assert group.recommendation in ui.texts
    assert groups[-1].recommendation == unsupported_routine_finding_texts("aggregate")[1]
    # The names are a mono list on the code surface, as every other "Before you repoint"
    # block on this screen.
    name = ui.label_el("app.orders.set_upd")
    assert "font-mono" in " ".join(name.classes_list)
    surfaces = [
        e for e in ui.kinds("column") if any(CODE_SURFACE_CLASSES in c for c in e.classes_list)
    ]
    assert len(surfaces) >= 3


def test_a_group_line_without_an_effort_has_none() -> None:
    group = CutoverObjectGroup("PROCEDURE", Classification.MANUAL, None, "r", ("db.p",))
    assert uic._cutover_objects_group_line(group) == "Stored procedures: Review needed (1)"


def test_a_long_group_lists_fifty_names_then_points_to_evaluation() -> None:
    names = tuple(f"shop.trg_{i:03d}" for i in range(53))
    group = CutoverObjectGroup("TRIGGER", Classification.MANUAL, EffortLevel.MEDIUM, "r", names)
    body = _section([group]).body()
    assert "shop.trg_049" in body and "shop.trg_050" not in body
    assert "(+3 more: see Evaluation's report)" in body
    assert "Triggers: Review needed, effort Medium (53)" in body


# ---------------------------------------------------------------------------
# Check Aurora DSQL
# ---------------------------------------------------------------------------


def test_the_check_button_shows_only_with_its_handler() -> None:
    groups = _mysql_groups()
    assert _section(groups).buttons("Check Aurora DSQL") == []
    clicks: list = []
    ui = _section(groups, on_check_objects=lambda: clicks.append(1))
    (button,) = ui.buttons("Check Aurora DSQL")
    assert button.kwargs["icon"] == "fact_check"
    assert "color=primary outline no-caps" in button.props_list
    assert not button.disabled
    button.kwargs["on_click"]()
    assert clicks == [1]
    hint = ui.label_el("Reads Aurora DSQL's catalog only; changes nothing.")
    assert _tone_of(hint) == "info"
    # Nothing is shown of a check before the click.
    assert not any(text.startswith("On Aurora DSQL:") for text in ui.texts)
    assert "Checking Aurora DSQL" not in ui.texts


def test_while_the_check_runs_the_button_is_disabled_and_a_spinner_says_so() -> None:
    ui = _section(_mysql_groups(), objects_checking=True, on_check_objects=lambda: None)
    (button,) = ui.buttons("Check Aurora DSQL")
    assert button.disabled
    assert "Checking Aurora DSQL" in ui.texts
    assert ui.kinds("spinner")


def test_a_check_with_a_disabled_trigger_is_a_heads_up_with_its_enable_statement() -> None:
    groups = _mysql_groups()
    check = _check(
        groups, [_t("shop", "orders", "trg_orders_bi", "D")], _BOTH_ROUTINES
    )
    ui = _section(groups, objects_check=check, on_check_objects=lambda: None)
    texts = ui.texts
    at = texts.index("On Aurora DSQL: 3 of 3 found")
    assert texts[at + 1] == "Heads-up"
    assert texts[at + 2] == "checked 10:42 UTC; 1 trigger disabled"
    # DELIBERATE v0.1.602 UPDATE, here and below: a found MySQL trigger names its table.
    assert "shop.trg_orders_bi — disabled, on shop.orders" in texts
    assert "shop.recalc — found" in texts and "shop.fmt_total — found" in texts
    statement = "ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;"
    assert texts.index(_ENABLE_LINE) < texts.index(statement)
    assert "font-mono" in " ".join(ui.label_el(statement).classes_list)
    assert ui.buttons("Check again") and not ui.buttons("Check Aurora DSQL")
    assert _ALSO_LINE not in texts


def test_a_missing_name_reads_not_found_and_is_a_heads_up() -> None:
    groups = _mysql_groups()
    check = _check(groups, [_t("shop", "orders", "trg_orders_bi")], [("shop", "recalc")])
    texts = _section(groups, objects_check=check, on_check_objects=lambda: None).texts
    at = texts.index("On Aurora DSQL: 2 of 3 found")
    assert (texts[at + 1], texts[at + 2]) == ("Heads-up", "checked 10:42 UTC")
    assert "shop.fmt_total — not found under this name" in texts
    assert "shop.trg_orders_bi — enabled, on shop.orders" in texts
    assert _ENABLE_LINE not in texts  # nothing to enable


def test_a_replica_only_trigger_gets_its_suffix_and_a_plain_enable() -> None:
    groups = _mysql_groups()
    check = _check(
        groups, [_t("shop", "orders", "trg_orders_bi", "R")], _BOTH_ROUTINES
    )
    ui = _section(groups, objects_check=check, on_check_objects=lambda: None)
    texts = ui.texts
    assert "shop.trg_orders_bi — replica only (never fires on Aurora DSQL), on shop.orders" in texts
    at = texts.index("On Aurora DSQL: 3 of 3 found")
    assert (texts[at + 1], texts[at + 2]) == (
        "Heads-up", "checked 10:42 UTC; 1 trigger replica only"
    )
    assert "ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;" in texts
    assert "ENABLE REPLICA" not in ui.body()


def test_a_trigger_disabled_on_no_list_is_information_and_leaves_the_row_passed() -> None:
    # FAILS WITHOUT THE FIX (finding 5): a trigger disabled on Aurora DSQL that is on no
    # source list is not the source's state, so it must not turn the row amber.
    groups = _mysql_groups()
    check = _check(
        groups,
        [_t("shop", "orders", "trg_orders_bi"), _t("shop", "orders", "legacy_audit", "D")],
        _BOTH_ROUTINES,
    )
    ui = _section(groups, objects_check=check, on_check_objects=lambda: None)
    texts = ui.texts
    at = texts.index("On Aurora DSQL: 3 of 3 found")
    assert (texts[at + 1], texts[at + 2]) == ("Passed", "checked 10:42 UTC")
    assert _tone_of(ui.label_el(_ALSO_LINE)) == "info"
    statement = "ALTER TABLE shop.orders ENABLE TRIGGER legacy_audit;"
    assert texts.index(_ENABLE_LINE) < texts.index(_ALSO_LINE) < texts.index(statement)
    assert "font-mono" in " ".join(ui.label_el(statement).classes_list)


def test_every_match_enabled_and_found_passes_with_no_statement() -> None:
    groups = _mysql_groups()
    check = _check(
        groups, [_t("shop", "orders", "trg_orders_bi", "A")], _BOTH_ROUTINES
    )
    texts = _section(groups, objects_check=check, on_check_objects=lambda: None).texts
    at = texts.index("On Aurora DSQL: 3 of 3 found")
    assert texts[at + 1] == "Passed"
    assert _ENABLE_LINE not in texts and _ALSO_LINE not in texts
    assert not any("ENABLE TRIGGER" in text for text in texts)


def test_a_failed_read_is_a_warning_line_and_check_again() -> None:
    groups = _mysql_groups()
    check = CutoverObjectsCheck(
        checked_at=_NOW, status={}, enable_statements=(), also_disabled=(),
        error="connection refused",
    )
    ui = _section(groups, objects_check=check, on_check_objects=lambda: None)
    hint = ui.label_el("Could not read Aurora DSQL's catalog: connection refused")
    assert _tone_of(hint) == "warning"
    assert ui.buttons("Check again")
    assert not any(text.startswith("On Aurora DSQL:") for text in ui.texts)
    assert "shop.trg_orders_bi" in ui.texts  # no suffix: nothing was read


def test_a_name_with_no_aurora_dsql_form_gets_no_status() -> None:
    groups = _pg_groups()
    check = _check(
        groups,
        [_t("app", "orders", "set_upd")],
        [("app", "set_upd"), ("app", "agg")],
        is_postgres=True,
        selected=("app.orders",),
    )
    texts = _section(groups, objects_check=check, on_check_objects=lambda: None).texts
    assert "app.agg(integer)" in texts
    assert not any(text.startswith("app.agg(integer) —") for text in texts)
    assert "app.orders.set_upd — enabled" in texts and "app.set_upd() — found" in texts
    assert "On Aurora DSQL: 2 of 2 found" in texts


def test_the_check_is_never_an_error() -> None:
    groups = _mysql_groups()
    missing = _check(groups)
    ui = _section(groups, objects_check=missing, on_check_objects=lambda: None)
    texts = ui.texts
    at = texts.index("On Aurora DSQL: 0 of 3 found")
    assert texts[at + 1] == "Heads-up"
    assert "Failed" not in texts


def test_the_cut_over_enable_is_the_dialogs_disable_with_the_other_verb() -> None:
    """One statement text on both screens (finding 15): the Cut over's ENABLE and the dialogs'
    DISABLE of the same trigger come from the one helper."""
    trigger = _t("App", "Order Items", "Audit", "D")
    groups = [CutoverObjectGroup("TRIGGER", Classification.MANUAL, EffortLevel.MEDIUM, "r",
                                 ("App.Order Items.Audit",))]
    check = _check(groups, [trigger], is_postgres=True, selected=("App.Order Items",))
    texts = _section(groups, objects_check=check, on_check_objects=lambda: None).texts
    enable = 'ALTER TABLE "App"."Order Items" ENABLE TRIGGER "Audit";'
    assert enable in texts
    assert enable.replace(" ENABLE ", " DISABLE ") == alter_trigger_statement(trigger, "DISABLE")


# ---------------------------------------------------------------------------
# ValidationState
# ---------------------------------------------------------------------------


def _a_check():
    return CutoverObjectsCheck(checked_at=_NOW, status={}, enable_statements=(), also_disabled=())


@pytest.mark.parametrize(
    "reset",
    [
        lambda s: s.clear_cutover_outcomes(),
        lambda s: s.set_result(ValidationReport(mode=ValidationMode.ROW_COUNT)),
        lambda s: s.clear_outputs(),
    ],
    ids=["replace", "new-verdict", "re-run"],
)
def test_each_reset_forgets_the_check_and_a_check_it_overtook_stores_nothing(reset) -> None:
    state = ValidationState()
    state.begin_cutover_objects_check("job-1")
    assert state.finish_cutover_objects_check(_a_check(), "job-1")
    assert state.cutover_objects_check is not None
    reset(state)
    assert (state.cutover_objects_check, state.cutover_objects_check_job_id) == (None, None)
    # A check running across the reset lands after it: dropped.
    state.begin_cutover_objects_check("job-2")
    reset(state)
    assert not state.finish_cutover_objects_check(_a_check(), "job-2")
    assert state.cutover_objects_check is None


def test_a_new_check_forgets_the_last_result_and_an_older_one_stores_nothing() -> None:
    state = ValidationState()
    state.begin_cutover_objects_check("job-1")
    state.finish_cutover_objects_check(_a_check(), "job-1")
    state.begin_cutover_objects_check("job-2")
    assert state.cutover_objects_check is None
    assert not state.finish_cutover_objects_check(_a_check(), "job-1")
    assert state.cutover_objects_check is None
    newer = _a_check()
    assert state.finish_cutover_objects_check(newer, "job-2")
    assert state.cutover_objects_check is newer


# ---------------------------------------------------------------------------
# The acknowledgement clause
# ---------------------------------------------------------------------------


def test_the_ack_clause_counts_what_is_left_and_what_the_check_found() -> None:
    groups = _mysql_groups()
    assert uic._cutover_objects_ack_clause(groups, None) == (
        "; triggers and routines left to the operator: 1 trigger, 2 routines "
        "(not checked on Aurora DSQL)"
    )
    check = _check(groups, [_t("shop", "orders", "legacy", "D")], _BOTH_ROUTINES)
    assert uic._cutover_objects_ack_clause(groups, check) == (
        "; triggers and routines left to the operator: 1 trigger, 2 routines (Aurora DSQL "
        "check 10:42 UTC: 0 of 1 trigger found; 2 of 2 routines found; 1 other trigger "
        "disabled on the migrated tables)"
    )
    disabled = _check(groups, [_t("shop", "orders", "trg_orders_bi", "D")])
    assert "1 of 1 trigger found (1 not enabled); 0 of 2 routines found)" in (
        uic._cutover_objects_ack_clause(groups, disabled)
    )
    failed = CutoverObjectsCheck(
        checked_at=_NOW, status={}, enable_statements=(), also_disabled=(), error="boom"
    )
    assert uic._cutover_objects_ack_clause(groups, failed).endswith(
        "(Aurora DSQL check 10:42 UTC: the catalog could not be read)"
    )
    assert "boom" not in uic._cutover_objects_ack_clause(groups, failed)


def test_the_ack_clause_counts_the_ones_with_no_aurora_dsql_form_apart() -> None:
    groups = _pg_groups()
    assert uic._cutover_objects_ack_clause(groups, None) == (
        "; triggers and routines left to the operator: 1 trigger, 1 routine +1 with no "
        "Aurora DSQL form (not checked on Aurora DSQL)"
    )
    only_aggregates = (groups[-1],)
    assert uic._cutover_objects_ack_clause(only_aggregates, None) == (
        "; triggers and routines left to the operator: 1 with no Aurora DSQL form"
    )


def test_a_disabled_trigger_adds_its_count_when_no_name_is_checked() -> None:
    found = _check((), [_t("shop", "orders", f"t{i}", "D") for i in range(2)])
    assert uic._cutover_objects_ack_clause((), found) == (
        "; 2 triggers disabled on the migrated tables (Aurora DSQL check 10:42 UTC)"
    )
    aggregates = (_pg_groups()[-1],)
    assert uic._cutover_objects_ack_clause(aggregates, found) == (
        "; triggers and routines left to the operator: 1 with no Aurora DSQL form (Aurora DSQL "
        "check 10:42 UTC: 2 triggers disabled on the migrated tables)"
    )
    # A check that found none, or failed, leaves the clause as it was.
    failed = CutoverObjectsCheck(
        checked_at=_NOW, status={}, enable_statements=(), also_disabled=(), error="boom")
    for check in (_check(()), failed):
        assert uic._cutover_objects_ack_clause((), check) == ""
        assert uic._cutover_objects_ack_clause(aggregates, check) == (
            uic._cutover_objects_ack_clause(aggregates, None))


def test_no_item_gives_no_clause() -> None:
    assert uic._cutover_objects_ack_clause((), None) == ""
    assert uic._cutover_objects_ack_clause((), _a_check()) == ""


def test_the_ack_clause_is_bounded_whatever_the_number_of_names() -> None:
    names = tuple(f"shop.trg_{i:04d}_with_a_long_name" for i in range(2000))
    group = CutoverObjectGroup("TRIGGER", Classification.MANUAL, EffortLevel.MEDIUM, "r", names)
    check = _check([group], [_t("shop", "t", f"x{i}", "D") for i in range(500)], selected=())
    clause = uic._cutover_objects_ack_clause([group], check)
    assert "0 of 2000 triggers found" in clause
    assert "500 other triggers disabled on the migrated tables" in clause
    assert len(clause) <= _MAX_DETAIL_CHARS // 4


# ---------------------------------------------------------------------------
# The screen: wiring, the read on the click only, the job, the acknowledgement
# ---------------------------------------------------------------------------


class _Jobs:
    """A JobManager double: records each submit and reports a set status."""

    def __init__(self, status="RUNNING"):
        self.status = status
        self.submitted: list = []

    def submit(self, work, *, job_id=None, durable=True, **_k):
        self.submitted.append((work, job_id, durable))
        return job_id

    def get_status(self, job_id):
        return SimpleNamespace(status=self.status)


class _Connector:
    """Stands in for DsqlConnector: records how it was built, connects to a fake catalog."""

    built: list = []
    catalog = None

    def __init__(self, config, *, aws_profile=None, **_k):
        _Connector.built.append((config, aws_profile))

    def connect(self):
        return _Connector.catalog()


@pytest.fixture(autouse=True)
def _no_index_check(monkeypatch):
    """Cut over's own read of the UNIQUE indexes (tests/test_cutover_indexes.py) is one more
    job; the ones counted here are Check Aurora DSQL's."""
    monkeypatch.setattr(uic, "_run_cutover_index_check", lambda *_a, **_k: None)


def _screen(monkeypatch, *, postgres=False, mtype=MigrationType.FULL_LOAD_AND_CDC, groups_of=None,
            target=True, job_manager=None, logged=None, catalog=None, selection=None):
    from dsql_migrator.core import target_connection
    from dsql_migrator.ui import validation as uiv
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.workflow import WorkflowStep, with_status

    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    _Connector.built = []
    _Connector.catalog = catalog or _Catalog()
    monkeypatch.setattr(target_connection, "DsqlConnector", _Connector)
    if logged is not None:
        monkeypatch.setattr(uic, "log_activity", lambda *a, **k: logged.append((a, k)))
    if groups_of is None:
        groups_of = dict(
            is_postgres=postgres,
            tables=["app.orders", "app.items"] if postgres else ["shop.orders"],
            triggers=(
                [_trigger("app.orders.set_upd"), _trigger("app.items.audit")]
                if postgres
                else [_trigger("shop.trg_orders_bi")]
            ),
            routines=[_routine("app.set_upd()")] if postgres else [_routine("shop.fmt_total")],
        )
    report = _report(**groups_of)
    sessions = SessionStore()
    session = sessions.get_or_create("s1")
    session.set_source(
        SourceConnectionConfig(
            host="h",
            database="d",
            source_type=SourceType.POSTGRES if postgres else SourceType.MYSQL,
        ),
        None,
    )
    if target:
        session.set_target(_TARGET)
    session.aws_profile = "migration"
    session.set_migration_type(mtype)
    session.set_workflow(with_status(session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE))
    session.set_workflow(with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    evals = EvaluationStore()
    evals.get_or_create("s1").set_result(EvaluationResult(
        inventory=SourceInventory(tables=[
            TableDef(
                name=t,
                columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
                primary_key=["id"],
            )
            for t in groups_of.get("tables", [])
        ]),
        assessment=report, target_inventory=TargetInventory(schemas=[]), target_conflicts=[],
        source_type=SourceType.POSTGRES if postgres else SourceType.MYSQL))
    conversions = SchemaConversionStore()
    conversions.get_or_create("s1")
    vstore = uiv.ValidationStore()
    migrations = None
    if selection is not None:
        from dsql_migrator.core.models import TableSelection
        from dsql_migrator.ui.data_migration import DataMigrationStore

        migrations = DataMigrationStore()
        migrations.get_or_create("s1").set_selection(TableSelection(selected_tables=selection))
    content, runner = uiv.build_cutover_screen(
        sessions, "s1", validation_store=vstore, eval_store=evals, conversion_store=conversions,
        job_manager=job_manager, migration_store=migrations,
    )
    state = vstore.get_or_create("s1")
    state.set_result(ValidationReport.build(
        mode=ValidationMode.CHECKSUM,
        items=[_item(t, 1) for t in groups_of.get("tables", [])],
    ))

    def render():
        ui.elements.clear()
        ui.timers.clear()
        content(render)
        return ui

    return render, runner, state


def test_the_screen_shows_the_block_and_reads_nothing_until_the_click(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the screen never listed Evaluation's triggers and routines.
    render, _runner, _state = _screen(monkeypatch)
    ui = render()
    assert _HEADER in ui.texts and "shop.trg_orders_bi" in ui.texts
    assert ui.buttons("Check Aurora DSQL")
    assert _Connector.built == [] and _Connector.catalog.connects == 0


def test_the_click_reads_aurora_dsql_with_the_sessions_profile_and_shows_the_result(
        monkeypatch) -> None:
    catalog = _Catalog(triggers=[_t("shop", "orders", "trg_orders_bi", "D")],
                       routines=[("shop", "fmt_total")])
    render, _runner, state = _screen(monkeypatch, catalog=catalog)
    (button,) = render().buttons("Check Aurora DSQL")
    button.kwargs["on_click"]()  # no job manager: the read runs at once, then refreshes
    assert _Connector.built and all(
        built == (_TARGET, "migration") for built in _Connector.built
    )
    assert catalog.executed == [
        (TARGET_TRIGGERS_QUERY, {"schemas": ["shop"]}),
        (TARGET_ROUTINES_QUERY, {"schemas": ["shop"]}),
    ]
    assert catalog.closed == catalog.connects == 2
    texts = render().texts
    assert "shop.trg_orders_bi — disabled, on shop.orders" in texts and "shop.fmt_total — found" in texts
    assert "On Aurora DSQL: 2 of 2 found" in texts
    assert "ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;" in texts
    assert state.cutover_objects_check is not None


def _click_check_over_two_schemas(monkeypatch, *, tables, selection=None):
    # Evaluation lists one trigger, in shop; a migrated table sits in sales, where the
    # operator disabled its trigger for CDC, beside a table of sales with a disabled trigger.
    catalog = _Catalog(
        triggers=[_t("sales", "orders", "legacy", "D"), _t("sales", "other", "x", "D")]
    )
    render, _runner, _state = _screen(
        monkeypatch,
        catalog=catalog,
        selection=selection,
        groups_of=dict(is_postgres=False, tables=tables, triggers=[_trigger("shop.trg_orders_bi")]),
    )
    (button,) = render().buttons("Check Aurora DSQL")
    button.kwargs["on_click"]()
    return catalog, render().texts


def test_the_screen_checks_the_migrated_tables_schemas_and_only_their_triggers(
        monkeypatch) -> None:
    # FAILS WITHOUT THE WIRING (the click passing the inventory's tables to the check): only
    # shop would be read, so the trigger disabled on sales.orders would never be offered for
    # re-enable, and a disabled trigger on a table not migrated would be listed.
    catalog, texts = _click_check_over_two_schemas(
        monkeypatch, tables=["shop.orders", "sales.orders"]
    )
    assert catalog.executed == [
        (TARGET_TRIGGERS_QUERY, {"schemas": ["sales", "shop"]}),
        (TARGET_ROUTINES_QUERY, {"schemas": ["sales", "shop"]}),
    ]
    assert "shop.trg_orders_bi — not found under this name" in texts
    assert _ALSO_LINE in texts
    assert "ALTER TABLE sales.orders ENABLE TRIGGER legacy;" in texts
    assert not [text for text in texts if "sales.other" in text]


def test_the_screen_checks_the_recorded_selection_not_every_table(monkeypatch) -> None:
    # FAILS WITHOUT THE WIRING (the click passing the recorded selection to the check): the
    # inventory's sales.other, not migrated, would have its disabled trigger listed.
    catalog, texts = _click_check_over_two_schemas(
        monkeypatch,
        tables=["shop.orders", "sales.orders", "sales.other"],
        selection=["shop.orders", "sales.orders"],
    )
    assert catalog.executed[0] == (TARGET_TRIGGERS_QUERY, {"schemas": ["sales", "shop"]})
    assert "ALTER TABLE sales.orders ENABLE TRIGGER legacy;" in texts
    assert not [text for text in texts if "sales.other" in text]


def test_with_a_selection_the_screen_keeps_a_view_s_trigger_and_drops_an_unmigrated_table_s(
        monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the screen passed only the selection, and the filter kept only
    # the triggers on a selected table, so the view's INSTEAD OF trigger left the list (and
    # its counts). Evaluation's tables reach the filter now: only app.items' trigger, on a
    # table not migrated, is left out.
    render, _runner, _state = _screen(
        monkeypatch,
        postgres=True,
        selection=["app.orders"],
        groups_of=dict(
            is_postgres=True,
            tables=["app.orders", "app.items"],
            triggers=[
                _trigger("app.orders.set_upd"),
                _trigger("app.v_orders.v_ins"),
                _trigger("app.items.audit"),
            ],
        ),
    )
    texts = render().texts
    assert "app.v_orders.v_ins" in texts and "app.orders.set_upd" in texts
    assert "app.items.audit" not in texts
    assert any("Evaluation found 2 triggers" in text for text in texts), texts


def test_the_check_runs_as_a_job_kept_out_of_the_store_and_shows_it_runs(monkeypatch) -> None:
    jobs = _Jobs(status="RUNNING")
    catalog = _Catalog(triggers=[_t("shop", "orders", "trg_orders_bi")])
    render, _runner, state = _screen(monkeypatch, job_manager=jobs, catalog=catalog)
    (button,) = render().buttons("Check Aurora DSQL")
    button.kwargs["on_click"]()
    ((work, job_id, durable),) = jobs.submitted
    assert durable is False and job_id == state.cutover_objects_check_job_id
    assert catalog.connects == 0  # the job has not run yet
    ui = render()
    assert "Checking Aurora DSQL" in ui.texts
    (button,) = ui.buttons("Check Aurora DSQL")
    assert button.disabled
    assert any(interval == uic._OBJECTS_CHECK_POLL_SECONDS for interval, _cb, _k in ui.timers)
    button.kwargs["on_click"]()  # a second click while it runs submits nothing
    assert len(jobs.submitted) == 1
    work(SimpleNamespace())
    jobs.status = "DONE"
    ui = render()
    assert "Checking Aurora DSQL" not in ui.texts
    assert "shop.trg_orders_bi — enabled, on shop.orders" in ui.texts
    assert ui.buttons("Check again") and not ui.timers


def test_no_target_shows_no_check_and_only_aggregates_check_for_disabled_ones(
    monkeypatch,
) -> None:
    render, _runner, _state = _screen(monkeypatch, target=False)
    ui = render()
    assert _HEADER in ui.texts and not ui.buttons("Check Aurora DSQL")
    only_aggregates = dict(
        is_postgres=True, tables=["app.orders"],
        routines=[_routine("app.agg(integer)", unsupported_kind="aggregate")],
    )
    render, _runner, _state = _screen(monkeypatch, postgres=True, groups_of=only_aggregates)
    ui = render()
    assert _NO_FORM_HEADER in ui.texts and _HEADER not in ui.texts
    assert "Functions: Unsupported, effort Significant (1)" in ui.texts
    # DELIBERATE v0.1.602 UPDATE (it asserted no button): the aggregate is still not looked
    # up, but a trigger disabled for the load is.
    assert _CHECK_SENTENCE in ui.texts and _CHECK_HEADER not in ui.texts
    assert ui.buttons("Check Aurora DSQL")


def _no_items(**kw) -> dict:
    return dict(is_postgres=False, tables=["shop.orders"], **kw)


def test_with_no_item_the_click_reads_the_triggers_once_and_no_routine(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: no button, no read, and the disabled trigger stayed unseen.
    catalog = _Catalog(triggers=[_t("shop", "orders", "legacy", "D"),
                                 _t("shop", "elsewhere", "other", "D")])
    logged: list = []
    render, runner, state = _screen(monkeypatch, groups_of=_no_items(), catalog=catalog,
                                    logged=logged)
    (button,) = render().buttons("Check Aurora DSQL")
    assert catalog.connects == 0
    button.kwargs["on_click"]()
    assert catalog.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["shop"]})]
    ui = render()
    assert "ALTER TABLE shop.orders ENABLE TRIGGER legacy;" in ui.texts
    assert "elsewhere" not in ui.body()
    runner()
    stamp = uic._objects_check_stamp(state.cutover_objects_check)
    assert f"; 1 trigger disabled on the migrated tables (Aurora DSQL check {stamp})" in (
        _ack(logged))


def test_with_every_trigger_on_an_unselected_table_the_check_is_offered(monkeypatch) -> None:
    groups_of = dict(is_postgres=True, tables=["app.orders", "app.items"],
                     triggers=[_trigger("app.items.audit")])
    catalog = _Catalog()
    render, _runner, _state = _screen(monkeypatch, postgres=True, groups_of=groups_of,
                                      selection=["app.orders"], catalog=catalog)
    ui = render()
    assert _CHECK_HEADER in ui.texts and "app.items.audit" not in ui.texts
    (button,) = ui.buttons("Check Aurora DSQL")
    button.kwargs["on_click"]()
    assert _NONE_DISABLED in render().texts


@pytest.mark.parametrize("kw", [{"target": False}, {"groups_of": dict(is_postgres=False)}])
def test_with_no_item_and_no_target_or_no_table_nothing_is_drawn_or_read(monkeypatch, kw) -> None:
    catalog = _Catalog()
    kw = {"groups_of": _no_items(), **kw}
    render, _runner, state = _screen(monkeypatch, catalog=catalog, **kw)
    ui = render()
    assert _CHECK_HEADER not in ui.texts and not ui.buttons("Check Aurora DSQL")
    session = SimpleNamespace(target_config=None if kw.get("target") is False else _TARGET)
    uic._run_cutover_objects_check(session, state, ())
    assert state.cutover_objects_check is None and catalog.connects == 0


def test_a_postgres_trigger_on_a_table_not_migrated_is_not_listed(monkeypatch) -> None:
    render, _runner, _state = _screen(monkeypatch, postgres=True, selection=["app.orders"])
    texts = render().texts
    assert "app.orders.set_upd" in texts and "app.items.audit" not in texts


def _ack(logged) -> str:
    (detail,) = [k["detail"] for a, k in logged if a[1] == "cut over acknowledged"]
    return detail


def test_the_ack_line_names_the_triggers_and_routines_left_and_the_check(monkeypatch) -> None:
    logged: list = []
    catalog = _Catalog(routines=[("shop", "fmt_total")])
    render, runner, _state = _screen(monkeypatch, logged=logged, catalog=catalog)
    render()
    runner()
    detail = _ack(logged)
    assert ("; triggers and routines left to the operator: 1 trigger, 1 routine (not checked "
            "on Aurora DSQL)") in detail
    assert len(detail) <= _MAX_DETAIL_CHARS
    logged.clear()
    (button,) = render().buttons("Check Aurora DSQL")
    button.kwargs["on_click"]()
    runner()
    assert ("(Aurora DSQL check " in _ack(logged)
            and "0 of 1 trigger found; 1 of 1 routine found)" in _ack(logged))


def test_with_no_item_the_ack_line_is_unchanged(monkeypatch) -> None:
    logged: list = []
    render, runner, _state = _screen(
        monkeypatch, logged=logged, groups_of=dict(is_postgres=False, tables=["shop.orders"])
    )
    ui = render()
    assert _HEADER not in ui.texts
    runner()
    detail = _ack(logged)
    assert "trigger" not in detail and "routine" not in detail
    assert detail.endswith(
        "identity sequences not synced; unique indexes not checked on Aurora DSQL")
