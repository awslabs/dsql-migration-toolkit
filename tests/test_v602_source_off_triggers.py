# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.602: a PostgreSQL trigger the source has disabled or replica-only is told apart.

The collector read no trigger state, so a trigger that does nothing on the source got the
advice to re-create it, and Cut over's check gave an ``ENABLE TRIGGER`` that would have
turned on, on Aurora DSQL, a trigger the source has off. The state is now read in the same
one query, the advice is to leave the trigger out, and the check counts only one that is
enabled on Aurora DSQL as a Heads-up. A trigger that fires on the source is unchanged.

Doubles only: no source, no Aurora DSQL, no AWS.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.assessor import (
    SOURCE_OFF_TRIGGER_ADVICE,
    TriggerRule,
    trigger_finding_texts,
    truncate_trigger_finding_texts,
)
from dsql_migrator.core.models import (
    Classification,
    EffortLevel,
    ObjectRef,
    ObjectType,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.source_dialect.postgres import _pg_collect_triggers
from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.cutover_objects import (
    STATUS_DISABLED,
    STATUS_ENABLED,
    STATUS_MISSING,
    STATUS_REPLICA,
    cutover_source_objects,
)

from tests.test_ai_tools import _Obj, _Store, _unsupported_objects_payload
from tests.test_cutover_objects import _report, _t
from tests.test_cutover_objects_ui import _check
from tests.test_source_dialect import _DispatchPgConnection


def _collect(*rows) -> list:
    refs = _pg_collect_triggers(
        _DispatchPgConnection({"pg_trigger": lambda _p: list(rows)}), "app"
    )
    return [ref.model_copy(update={"name": f"app.{ref.name}"}) for ref in refs]


def _row(name: str, state: str, on_truncate: bool = False) -> dict:
    return {"name": f"orders.{name}", "on_truncate": on_truncate, "state": state}


def _groups(*rows, routines=()):
    return cutover_source_objects(
        _report(is_postgres=True, tables=["app.orders"], triggers=_collect(*rows),
                routines=routines),
        is_postgres=True,
    )


def _pg_check(groups, *triggers):
    return _check(groups, triggers, is_postgres=True, selected=("app.orders",))


# -- The collector and the model ---------------------------------------------------------------


def test_the_collector_reads_each_state_in_its_one_query() -> None:
    refs = _collect(_row("t_o", "O"), _row("t_d", "D"), _row("t_r", "R"), _row("t_a", "A"))
    assert {ref.name: ref.source_state for ref in refs} == {
        "app.orders.t_o": None,
        "app.orders.t_d": "disabled",
        "app.orders.t_r": "replica only",
        "app.orders.t_a": None,
    }


def test_a_row_without_the_state_and_an_object_without_one_are_unchanged() -> None:
    (ref,) = _collect({"name": "orders.t", "on_truncate": False})
    assert ref.source_state is None
    # Left out at its default, so a saved inventory reads the same in an earlier version.
    assert "source_state" not in ref.model_dump()
    assert ObjectRef.model_validate(ref.model_dump()) == ref
    off = ref.model_copy(update={"source_state": "disabled"})
    assert ObjectRef.model_validate(off.model_dump(mode="json")).source_state == "disabled"


# -- Evaluation's finding ----------------------------------------------------------------------


def _item(ref: ObjectRef):
    (item,) = TriggerRule(is_postgres=True).evaluate(SourceInventory(triggers=[ref]))
    return item


@pytest.mark.parametrize(
    ("state", "on_truncate", "keeps"),
    [("D", False, True), ("D", True, False), ("R", False, False), ("R", True, False)],
)
def test_a_trigger_the_source_has_off_is_left_out(state, on_truncate, keeps) -> None:
    (ref,) = _collect(_row("t", state, on_truncate))
    item = _item(ref)
    assert item.classification is Classification.MANUAL and item.effort is EffortLevel.SIMPLE
    assert item.recommendation.startswith(SOURCE_OFF_TRIGGER_ADVICE)
    assert ("disabled on the source" in item.risk) is (state == "D")
    assert ("replica-only on the source" in item.risk) is (state == "R")
    # Only a disabled one Aurora DSQL would accept can be kept there, disabled.
    assert ("DISABLE TRIGGER" in item.recommendation) is keeps


@pytest.mark.parametrize("state", ["O", "A"])
def test_a_trigger_that_fires_keeps_its_advice(state) -> None:
    plain, truncate = _collect(_row("a", state), _row("b", state, True))
    assert (_item(plain).risk, _item(plain).recommendation) == trigger_finding_texts(
        is_postgres=True
    )
    assert (_item(truncate).risk, _item(truncate).recommendation) == (
        truncate_trigger_finding_texts()
    )
    assert _item(truncate).effort is EffortLevel.MEDIUM


# -- Schema Conversion and the AI assistant ----------------------------------------------------


def test_schema_conversion_says_to_leave_it_out_and_never_to_re_create_it() -> None:
    from dsql_migrator.ui.schema_conversion import (
        TABLE_PREFIX,
        generate_ddl_event_data,
        generate_ddl_summary,
        not_migrated_notice,
    )

    inventory = SourceInventory(
        tables=[TableDef(name="app.orders")],
        triggers=_collect(_row("t_d", "D"), _row("t_rt", "R", True)),
    )
    _header, body = not_migrated_notice(inventory, is_postgres=True)
    data = generate_ddl_event_data([f"{TABLE_PREFIX}app.orders"], inventory)
    assert (data["triggers"], data["truncate_triggers"], data["off_triggers"]) == (0, 0, 2)
    for text in (body, generate_ddl_summary(data)):
        assert "2 disabled or replica-only trigger(s)" in text, text
        assert "from their definitions" not in text, text
        assert "DELETE trigger" not in text, text
        assert "leave out" in text.lower(), text


def test_the_assistant_lists_it_apart_and_shows_its_state() -> None:
    from dsql_migrator.ui.ai_tools import build_ai_tool_executor

    import json

    inventory = SourceInventory(
        triggers=_collect(_row("t_o", "O"), _row("t_d", "D"), _row("t_rt", "R", True))
    )
    payload = _unsupported_objects_payload(
        inventory, _Obj(source_config=None, restored_source_type=SourceType.POSTGRES)
    )
    assert payload["triggers_off_on_source"] == [
        {"name": "app.orders.t_d", "source_state": "disabled"},
        {"name": "app.orders.t_rt", "source_state": "replica only"},
    ]
    assert payload["triggers_without_dsql_form"] == []
    assert "A trigger in triggers_off_on_source is disabled or replica-only" in payload["note"]

    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False,
                                  source_config=None, source_password=None)),
        evaluation_store=_Store(get_returns=_Obj(result=_Obj(inventory=inventory))),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(_Obj(job_id=None, get_prereq_report=lambda _m: None)),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )

    def _detail(name: str) -> dict:
        return json.loads(execute("get_source_object_detail", {"object_name": name}))

    assert _detail("app.orders.t_d")["source_state"] == "disabled"
    assert "source_state" not in _detail("app.orders.t_o")


# -- Cut over ----------------------------------------------------------------------------------


def test_cut_over_groups_it_apart_and_still_looks_it_up() -> None:
    on, off = sorted(
        _groups(_row("t_o", "O"), _row("t_d", "D")), key=lambda group: group.source_off
    )
    assert (on.names, on.to_create) == (("app.orders.t_o",), True)
    assert (off.names, off.checked, off.to_create) == (("app.orders.t_d",), True, False)


def test_no_enable_for_the_source_s_disabled_one_and_still_one_for_the_operator_s() -> None:
    groups = _groups(_row("t_o", "O"), _row("t_d", "D"))
    check = _pg_check(
        groups, _t("app", "orders", "t_o", "D"), _t("app", "orders", "t_d", "D")
    )
    assert check.enable_statements == ("ALTER TABLE app.orders ENABLE TRIGGER t_o;",)
    assert check.also_disabled == ()
    assert check.status == {("TRIGGER", "app.orders.t_o"): STATUS_DISABLED}
    assert check.source_off == {("TRIGGER", "app.orders.t_d"): STATUS_DISABLED}


@pytest.mark.parametrize(
    ("target_state", "status", "passed"),
    [(None, STATUS_MISSING, True), ("D", STATUS_DISABLED, True), ("R", STATUS_REPLICA, True),
     ("O", STATUS_ENABLED, False), ("A", STATUS_ENABLED, False)],
)
def test_only_one_enabled_on_aurora_dsql_is_a_heads_up(target_state, status, passed) -> None:
    groups = _groups(_row("t_o", "O"), _row("t_d", "D"))
    found = [_t("app", "orders", "t_o")]
    if target_state:
        found.append(_t("app", "orders", "t_d", target_state))
    check = _pg_check(groups, *found)
    assert check.source_off == {("TRIGGER", "app.orders.t_d"): status}
    ok, label, detail = uic._cutover_objects_check_row(check)
    # Not one of the names to find.
    assert (ok, label) == (passed, "On Aurora DSQL: 1 of 1 found")
    assert ("1 trigger enabled that does not fire on the source" in detail) is not passed
    clause = uic._cutover_objects_ack_clause(groups, check)
    assert "operator: 1 trigger (Aurora DSQL check 10:42 UTC: 1 of 1 trigger found" in clause
    assert ("1 trigger enabled that does not fire on the source" in clause) is not passed
    body = _block(groups, check)
    suffix = uic._SOURCE_OFF_SUFFIX[status]
    assert f"app.orders.t_d — {suffix}" in body
    assert "ENABLE TRIGGER" not in body


def _block(groups, check=None) -> str:
    from tests.test_cutover_objects_ui import _Ui

    ui = _Ui()
    uic._render_cutover_objects_block(
        ui, groups, cdc_in_use=True, check=check, on_check=lambda: None
    )
    return ui.body()


def test_the_intro_counts_it_apart_from_the_triggers_to_create() -> None:
    intro = uic._cutover_objects_intro(
        _groups(_row("t_o", "O"), _row("t_d", "D")), cdc_in_use=True
    )
    assert "Evaluation found 1 trigger, plus 1 trigger that does not fire on the source" in intro
    assert uic._SOURCE_OFF_SENTENCE in intro
    # Unchanged with none.
    assert "source" not in uic._cutover_objects_intro(_groups(_row("t_o", "O")), cdc_in_use=True)


def test_a_list_of_only_such_triggers_asks_to_create_nothing() -> None:
    groups = _groups(_row("t_d", "D"), _row("t_r", "R"))
    body = _block(groups)
    assert body.startswith(uic._CHECK_HEADER)
    assert "Create the triggers now" not in body and uic._OBJECTS_HEADER not in body
    assert uic._cutover_objects_ack_clause(groups, None) == ""

    # Nothing on Aurora DSQL, or there disabled: a passed row, never "0 of 0 found".
    for found in ((), (_t("app", "orders", "t_d", "D"),)):
        check = _pg_check(groups, *found)
        assert uic._cutover_objects_check_row(check) == (
            True, "No trigger to enable on the migrated tables", "checked 10:42 UTC"
        )
        assert uic._cutover_objects_ack_clause(groups, check) == ""
        assert "0 of 0" not in _block(groups, check)

    # One of them enabled and nothing else listed: a Heads-up row, never a passed one.
    assert uic._cutover_objects_check_row(_pg_check(groups, _t("app", "orders", "t_d"))) == (
        False,
        "On Aurora DSQL: enabled, but off on the source",
        "checked 10:42 UTC; 1 trigger enabled that does not fire on the source",
    )

    # One of them enabled, and one of the operator's disabled: both are said.
    check = _pg_check(groups, _t("app", "orders", "t_d"), _t("app", "orders", "mine", "D"))
    body = _block(groups, check)
    assert "On Aurora DSQL: enabled, but off on the source" in body
    assert "ALTER TABLE app.orders ENABLE TRIGGER mine;" in body
    assert uic._cutover_objects_ack_clause(groups, check) == (
        "; 1 trigger disabled on the migrated tables; 1 trigger enabled that does not fire on "
        "the source (Aurora DSQL check 10:42 UTC)"
    )


@pytest.mark.parametrize("language", ["en", "ko", "ja"])
def test_the_manual_says_to_leave_it_out(language) -> None:
    from pathlib import Path

    (chapter,) = (Path(__file__).parents[1] / "docs/manual" / language).glob("02-*.md")
    text = chapter.read_text(encoding="utf-8")
    # The findings row names the rule; "Triggers and routines" says what to do.
    assert any(
        line.startswith("| ") and "`TRIGGER_UNSUPPORTED`" in line and "`TRUNCATE`" in line
        for line in text.splitlines()
    )
    rows = [block for block in text.split("\n\n") if "`ENABLE REPLICA TRIGGER`" in block]
    assert len(rows) == 1
    assert "DISABLE TRIGGER" in rows[0] and "`TRUNCATE`" in rows[0]
