# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.602: Check Aurora DSQL shows where a trigger or routine of another name would be.

The check matches by name only, so one re-created under another name read "not found under
this name" and appeared nowhere, and a MySQL trigger found on another table read "enabled"
with no table. The catalogs do not link a re-created object to its source, so nothing is
matched by guess: while a listed name is missing, the names on no list are shown beside it as
information, and a found MySQL trigger names its tables. No status, ``ENABLE`` or verdict
changes.
"""

from __future__ import annotations

from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.cutover_objects import STATUS_ENABLED, STATUS_MISSING

from tests.test_cutover_objects import _classify, _group, _t
from tests.test_cutover_objects_ui import _tone_of, _Ui


def _names(check) -> "list[str]":
    return [f"{t.qualified_table}.{t.name}" for t in check.unlisted_triggers]


def _mysql(triggers, *names, selected=("app.orders", "app.items")):
    return _classify(
        [_group("TRIGGER", *(names or ("app.trg_bi",)))], triggers, selected_tables=selected
    )


def test_a_renamed_mysql_trigger_is_shown_beside_the_missing_name() -> None:
    check = _mysql(
        [
            _t("app", "orders", "orders_bi"),
            _t("app", "items", "FOUND_ONE"),  # listed, matched ignoring case
            _t("app", "other", "x"),  # not a migrated table
            _t("shop", "orders", "y"),  # not the missing name's schema
            _t("app", "items", "off", "D"),
        ],
        "app.trg_bi", "app.found_one",
        selected=("app.orders", "app.items", "shop.orders"),
    )
    assert check.status[("TRIGGER", "app.trg_bi")] == STATUS_MISSING
    assert _names(check) == ["app.orders.orders_bi"]
    # A disabled one is on the other list only.
    assert check.also_disabled == ("ALTER TABLE app.items ENABLE TRIGGER off;",)


def test_nothing_is_shown_when_every_listed_name_is_found() -> None:
    check = _mysql([_t("app", "orders", "trg_bi"), _t("app", "orders", "mine")])
    assert check.unlisted_triggers == () and check.unlisted_routines == ()


def test_a_renamed_postgres_trigger_is_looked_for_on_its_own_table_or_view() -> None:
    check = _classify(
        [_group("TRIGGER", "app.orders.audit", "app.v_o.ins", "app.a.b.t")],
        [
            _t("app", "orders", "audit_v2"),
            _t("app", "v_o", "ins_v2"),  # a view: on no list of migrated tables
            _t("app", "a.b", "t2"),  # a '.' inside the table's name
            _t("app", "items", "other"),  # another table: not this trigger renamed
        ],
        is_postgres=True,
        selected_tables=["app.orders", "app.items", "app.a.b"],
    )
    assert _names(check) == ["app.orders.audit_v2", "app.v_o.ins_v2", "app.a.b.t2"]
    assert set(check.status.values()) == {STATUS_MISSING}
    assert check.tables == {}


def test_a_found_postgres_trigger_s_table_is_not_searched() -> None:
    check = _classify(
        [_group("TRIGGER", "app.orders.audit", "app.items.gone")],
        [_t("app", "orders", "audit"), _t("app", "orders", "mine"), _t("app", "items", "new")],
        is_postgres=True,
    )
    assert _names(check) == ["app.items.new"]


def test_unlisted_routines_are_those_of_a_missing_routine_s_schema() -> None:
    routines = [("app", "FMT"), ("app", "calc_v2"), ("app", "calc_v2"), ("shop", "z")]
    check = _classify([_group("FUNCTION", "app.fmt", "app.calc", "shop.z")], (), routines)
    assert check.unlisted_routines == ("app.calc_v2",)
    assert _classify([_group("FUNCTION", "app.fmt")], (), routines).unlisted_routines == ()
    # A missing trigger alone lists no routine.
    assert _mysql([]).unlisted_routines == ()

    pg = _classify(
        [_group("FUNCTION", "app.fmt(integer)", "app.fmt(text)", "app.calc()")],
        (),
        [("app", "fmt"), ("app", "Calc"), ("other", "calc")],
        is_postgres=True,
    )
    assert pg.unlisted_routines == ("app.Calc",)


def test_a_found_mysql_trigger_names_its_tables() -> None:
    check = _mysql([_t("app", "items", "trg_bi")])
    assert check.status == {("TRIGGER", "app.trg_bi"): STATUS_ENABLED}
    assert check.tables == {"app.trg_bi": ("app.items",)}
    two = _mysql([_t("app", "orders", "trg_bi"), _t("app", "items", "trg_bi", "D")])
    assert two.tables == {"app.trg_bi": ("app.items (disabled)", "app.orders")}


# -- What the screen shows ---------------------------------------------------------------------


def _render(groups, check) -> _Ui:
    ui = _Ui()
    uic._render_cutover_objects_block(
        ui, groups, cdc_in_use=True, check=check, on_check=lambda: None
    )
    return ui


def test_the_screen_shows_them_as_information_and_the_verdict_is_unchanged() -> None:
    groups = [_group("TRIGGER", "app.gone", "app.here"), _group("FUNCTION", "app.fmt")]
    check = _classify(
        groups,
        [_t("app", "items", "here"), _t("app", "orders", "orders_bi")],
        [("app", "orders_bi_fn")],
        selected_tables=["app.orders", "app.items"],
    )
    ui = _render(groups, check)
    assert "app.here — enabled, on app.items" in ui.texts
    assert "app.gone — not found under this name" in ui.texts
    triggers = uic._UNLISTED_TRIGGERS.format(names="orders_bi on app.orders")
    routines = uic._UNLISTED_ROUTINES.format(names="app.orders_bi_fn")
    assert "each trigger function you wrote" in routines
    assert _tone_of(ui.label_el(triggers)) == _tone_of(ui.label_el(routines)) == "info"
    assert uic._cutover_objects_check_row(check)[:2] == (False, "On Aurora DSQL: 1 of 3 found")
    assert "ENABLE TRIGGER" not in ui.body()


def test_the_screen_caps_a_long_list() -> None:
    groups = [_group("TRIGGER", "app.gone"), _group("FUNCTION", "app.fmt")]
    check = _classify(
        groups,
        [_t("app", "orders", f"t{i:03d}") for i in range(300)],
        [("app", f"f{i:03d}") for i in range(300)],
    )
    body = _render(groups, check).body()
    assert "t005 on app.orders and 294 more." in body and "app.f005 and 294 more." in body
    assert "t006" not in body and "f006" not in body


def test_a_found_postgres_trigger_shows_no_table_after_its_status() -> None:
    groups = [_group("TRIGGER", "app.orders.audit")]
    check = _classify(groups, [_t("app", "orders", "audit")], is_postgres=True)
    ui = _render(groups, check)
    assert "app.orders.audit — enabled" in ui.texts
    assert "not on this list" not in ui.body()
