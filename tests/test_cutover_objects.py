# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 6: the NiceGUI-free grouping and name check of the triggers and routines
Cut over lists to re-create before the repoint (``ui/cutover_objects.py``).

- ``cutover_source_objects`` groups Evaluation's trigger, function, procedure and routine
  items by (kind, grade, effort, advice): functions and procedures first, triggers next,
  and only the groups with no Aurora DSQL form (an aggregate or a window function, whose
  advice is shared) last and unchecked. A PostgreSQL trigger on a table outside the recorded
  selection is left out, matched on its "schema.table." prefix, never by splitting the name.
- ``classify_target_objects`` matches by name only (a MySQL one ignoring case, in its stored
  form; a PostgreSQL one exactly), gives a trigger ``enabled`` / ``disabled`` / ``replica``
  / ``missing`` and a routine ``found`` / ``missing``, a plain ``ENABLE TRIGGER`` for each
  matched one that does not fire, and lists the other triggers that do not fire on the
  migrated tables (``also_disabled``).
- ``read_cutover_objects_check`` reads triggers then routines over one schema list (the
  checked names' schemas and the migrated tables' schemas), never raises, reads the triggers
  only when no group is checked (v0.1.602) and nothing with no migrated table either.

Fake connections only: no AWS, no Aurora DSQL.
"""

from __future__ import annotations

import ast
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dsql_migrator.core.assessor import (
    CompatibilityAssessor,
    ProcedureRule,
    TriggerRule,
    routine_finding_texts,
    trigger_finding_texts,
    truncate_trigger_finding_texts,
    unsupported_routine_finding_texts,
)
from dsql_migrator.core.models import (
    Classification,
    EffortLevel,
    ObjectRef,
    ObjectType,
    SourceInventory,
    TableDef,
)
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.target_introspector import (
    TARGET_ROUTINES_QUERY,
    TARGET_TRIGGERS_QUERY,
    TargetTrigger,
)
from dsql_migrator.ui import cutover_objects
from dsql_migrator.ui.cutover_objects import (
    STATUS_DISABLED,
    STATUS_ENABLED,
    STATUS_FOUND,
    STATUS_MISSING,
    STATUS_REPLICA,
    CutoverObjectGroup,
    classify_target_objects,
    cutover_source_objects,
    read_cutover_objects_check,
)
from dsql_migrator.ui.trigger_notices import disable_statements

_NOW = datetime(2026, 12, 21, 10, 42, tzinfo=timezone.utc)

# pg_trigger.tgtype: BEFORE INSERT OR UPDATE ... FOR EACH ROW.
_BIU = 1 | 2 | 4 | 16


def _t(schema: str, table: str, name: str, enabled: str = "O") -> TargetTrigger:
    return TargetTrigger(
        schema=schema,
        table=table,
        name=name,
        enabled=enabled,
        definition=f"CREATE TRIGGER {name} BEFORE INSERT ON {schema}.{table} FOR EACH ROW "
        "EXECUTE FUNCTION fn()",
        tgtype=_BIU,
    )


def _group(kind: str, *names: str, classification=Classification.MANUAL, recommendation="r"):
    return CutoverObjectGroup(
        kind=kind,
        classification=classification,
        effort=EffortLevel.MEDIUM,
        recommendation=recommendation,
        names=tuple(sorted(names)),
    )


def _aggregate_group(*names: str) -> CutoverObjectGroup:
    return _group(
        "FUNCTION",
        *names,
        classification=Classification.UNSUPPORTED,
        recommendation=unsupported_routine_finding_texts("aggregate")[1],
    )


def _report(*, is_postgres: bool, triggers=(), routines=(), tables=()):
    inventory = SourceInventory(
        tables=[TableDef(name=name) for name in tables],
        triggers=list(triggers),
        routines=list(routines),
    )
    return CompatibilityAssessor(
        rules=[TriggerRule(is_postgres=is_postgres), ProcedureRule(is_postgres=is_postgres)],
        inventory_rules=[],
    ).assess(inventory)


def _trigger(name: str, unsupported_kind=None) -> ObjectRef:
    return ObjectRef(name=name, object_type=ObjectType.TRIGGER, unsupported_kind=unsupported_kind)


def _routine(name: str, object_type=ObjectType.FUNCTION, unsupported_kind=None) -> ObjectRef:
    return ObjectRef(name=name, object_type=object_type, unsupported_kind=unsupported_kind)


def _classify(groups, triggers=(), routines=(), *, is_postgres=False, selected_tables=None):
    return classify_target_objects(
        groups,
        triggers,
        routines,
        is_postgres=is_postgres,
        now=_NOW,
        selected_tables=selected_tables,
    )


# ---------------------------------------------------------------------------
# The module
# ---------------------------------------------------------------------------


def _ui_imports(source: str) -> "list[str]":
    """Each import in ``source`` of NiceGUI or of a ``dsql_migrator.ui`` module, relative ones
    included."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                found.append(f"{'.' * node.level}{node.module or ''}")
                continue
            modules = [node.module or ""]
        else:
            continue
        found.extend(
            module
            for module in modules
            if module.split(".")[0] == "nicegui"
            or module == "dsql_migrator.ui"
            or module.startswith("dsql_migrator.ui.")
        )
    return found


def test_the_module_imports_no_nicegui_and_only_the_trigger_texts_from_the_ui() -> None:
    """Pure, like ``trigger_notices`` (itself NiceGUI-free), whose one statement text it
    shares."""
    source = Path(cutover_objects.__file__).read_text(encoding="utf-8")
    assert _ui_imports(source) == ["dsql_migrator.ui.trigger_notices"]


# ---------------------------------------------------------------------------
# Grouping Evaluation's report
# ---------------------------------------------------------------------------


def test_a_mysql_report_lists_functions_and_procedures_before_triggers_with_their_advice() -> None:
    report = _report(
        is_postgres=False,
        tables=["shop.orders"],
        triggers=[_trigger("shop.trg_orders_bu"), _trigger("shop.trg_orders_bi")],
        routines=[
            _routine("shop.recalc", ObjectType.PROCEDURE),
            _routine("shop.fmt_total"),
            _routine("shop.archive", ObjectType.PROCEDURE),
        ],
    )
    groups = cutover_source_objects(report, is_postgres=False)
    assert [(group.kind, group.names) for group in groups] == [
        ("FUNCTION", ("shop.fmt_total",)),
        ("PROCEDURE", ("shop.archive", "shop.recalc")),
        ("TRIGGER", ("shop.trg_orders_bi", "shop.trg_orders_bu")),
    ]
    function, procedure, trigger = groups
    assert function.recommendation == routine_finding_texts("function", is_postgres=False)[1]
    assert procedure.recommendation == (
        routine_finding_texts("stored procedure", is_postgres=False)[1]
    )
    assert trigger.recommendation == trigger_finding_texts(is_postgres=False)[1]
    assert {group.classification for group in groups} == {Classification.MANUAL}
    assert (function.effort, trigger.effort) == (EffortLevel.SIGNIFICANT, EffortLevel.MEDIUM)
    assert all(group.checked for group in groups)


def test_a_postgres_report_puts_only_the_groups_with_no_aurora_dsql_form_last() -> None:
    report = _report(
        is_postgres=True,
        tables=["app.orders", "app.items"],
        triggers=[
            _trigger("app.orders.set_upd"),
            _trigger("app.items.no_trunc", unsupported_kind="TRUNCATE trigger"),
        ],
        routines=[
            _routine("app.win_rank(integer)", unsupported_kind="window function"),
            _routine("app.agg_sum(integer)", unsupported_kind="aggregate"),
            _routine("app.py_fmt(text)", unsupported_kind="LANGUAGE plpython3u function"),
            _routine("app.set_upd()"),
        ],
    )
    groups = cutover_source_objects(report, is_postgres=True)
    no_form = ("app.agg_sum(integer)", "app.win_rank(integer)")
    assert [(g.kind, g.classification, g.names, g.checked) for g in groups] == [
        ("FUNCTION", Classification.MANUAL, ("app.set_upd()",), True),
        ("FUNCTION", Classification.UNSUPPORTED, ("app.py_fmt(text)",), True),
        ("TRIGGER", Classification.MANUAL, ("app.orders.set_upd",), True),
        ("TRIGGER", Classification.MANUAL, ("app.items.no_trunc",), True),
        ("FUNCTION", Classification.UNSUPPORTED, no_form, False),
    ]
    assert groups[3].recommendation == truncate_trigger_finding_texts()[1]


def test_an_aggregate_and_a_window_function_share_the_advice_a_language_routine_does_not() -> None:
    """The one test ``CutoverObjectGroup.checked`` rests on: the no-form advice is the same
    text for both kinds, and a LANGUAGE <x> routine (rewrite it in PL/pgSQL, under the same
    name) has other advice, so it is checked."""
    no_form = unsupported_routine_finding_texts("aggregate")[1]
    assert unsupported_routine_finding_texts("window function")[1] == no_form
    language = unsupported_routine_finding_texts("LANGUAGE plpython3u function")[1]
    assert language != no_form
    assert _aggregate_group("app.agg(integer)").checked is False
    assert _group(
        "FUNCTION",
        "app.py_fmt(text)",
        classification=Classification.UNSUPPORTED,
        recommendation=language,
    ).checked is True
    # The advice alone does not decide it: a MANUAL group is always checked.
    assert _group("FUNCTION", "app.f()", recommendation=no_form).checked is True


def test_a_postgres_trigger_on_a_table_not_selected_is_left_out() -> None:
    report = _report(
        is_postgres=True,
        triggers=[_trigger("app.orders.set_upd"), _trigger("app.audit.trg")],
        routines=[_routine("app.set_upd()")],
    )
    groups = cutover_source_objects(
        report, is_postgres=True, selected_tables={"app.orders"},
        inventory_tables=["app.orders", "app.audit"],
    )
    assert [(group.kind, group.names) for group in groups] == [
        ("FUNCTION", ("app.set_upd()",)),
        ("TRIGGER", ("app.orders.set_upd",)),
    ]


def test_the_table_filter_matches_the_prefix_and_never_splits_the_name() -> None:
    """A table name may hold a '.' (v0.1.589), and so may a trigger name: the filter leaves out
    a trigger whose name starts with a "schema.table." of a table not selected, unless it
    could be on a selected table too."""
    report = _report(
        is_postgres=True,
        triggers=[
            _trigger("app.v2.orders.trg"),  # on table "v2.orders"
            _trigger("app.orders.audit.v2"),  # trigger "audit.v2" on table "orders"
            _trigger("app.orders_x.trg"),  # on table "orders_x": not "orders"
            # On table "orders.audit" (not selected), or trigger "audit.x" on "orders"
            # (selected): it could be on a migrated table, so it is kept.
            _trigger("app.orders.audit.x"),
        ],
    )
    groups = cutover_source_objects(
        report, is_postgres=True, selected_tables=["app.v2.orders", "app.orders"],
        inventory_tables=["app.v2.orders", "app.orders", "app.orders_x", "app.orders.audit"],
    )
    assert [group.names for group in groups] == [
        ("app.orders.audit.v2", "app.orders.audit.x", "app.v2.orders.trg")
    ]


def test_a_trigger_on_a_view_stays_listed_whatever_the_selection() -> None:
    # FAILS WITHOUT THE FIX: the filter kept only the triggers on a selected table, so a
    # PostgreSQL INSTEAD OF trigger on a view -- which Schema Conversion creates whatever
    # the table selection, and Evaluation lists -- left the list once a selection was
    # recorded, and writes through the view stopped doing what they did.
    report = _report(
        is_postgres=True,
        tables=["app.orders", "app.items"],
        triggers=[
            _trigger("app.orders.set_upd"),
            _trigger("app.v_orders.v_ins"),  # on the view app.v_orders
            _trigger("app.items.audit"),  # on a table not selected
        ],
    )
    groups = cutover_source_objects(
        report, is_postgres=True, selected_tables=["app.orders"],
        inventory_tables=["app.orders", "app.items"],
    )
    assert [group.names for group in groups] == [("app.orders.set_upd", "app.v_orders.v_ins")]


def test_without_the_inventory_s_tables_no_trigger_is_left_out() -> None:
    # Nothing is known to be a table that is not migrated.
    report = _report(is_postgres=True, triggers=[_trigger("app.a.t1"), _trigger("app.b.t2")])
    for inventory in (None, ()):
        groups = cutover_source_objects(
            report, is_postgres=True, selected_tables=["app.a"], inventory_tables=inventory
        )
        assert [group.names for group in groups] == [("app.a.t1", "app.b.t2")]


def test_a_mysql_trigger_is_kept_whatever_the_selection() -> None:
    """Its name carries no table."""
    report = _report(is_postgres=False, triggers=[_trigger("shop.trg_orders_bi")])
    groups = cutover_source_objects(report, is_postgres=False, selected_tables={"shop.items"})
    assert [group.names for group in groups] == [("shop.trg_orders_bi",)]


def test_no_selection_keeps_every_postgres_trigger() -> None:
    report = _report(is_postgres=True, triggers=[_trigger("app.a.t1"), _trigger("app.b.t2")])
    for selected in (None, (), []):
        groups = cutover_source_objects(
            report, is_postgres=True, selected_tables=selected,
            inventory_tables=["app.a", "app.b"],
        )
        assert [group.names for group in groups] == [("app.a.t1", "app.b.t2")]


def test_no_report_or_no_trigger_or_routine_gives_no_group() -> None:
    assert cutover_source_objects(None, is_postgres=False) == ()
    tables_only = _report(is_postgres=False, tables=["shop.orders"])
    assert cutover_source_objects(tables_only, is_postgres=False) == ()


# ---------------------------------------------------------------------------
# Matching on Aurora DSQL
# ---------------------------------------------------------------------------


def test_a_mysql_trigger_matches_its_schema_and_name_ignoring_case() -> None:
    check = _classify(
        [_group("TRIGGER", "shop.Trg_Orders_BI")], [_t("shop", "orders", "trg_orders_bi", "O")]
    )
    assert check.status == {("TRIGGER", "shop.Trg_Orders_BI"): STATUS_ENABLED}
    assert check.enable_statements == ()
    assert check.also_disabled == ()
    assert check.checked_at == _NOW
    assert check.error is None


def test_a_disabled_trigger_gets_its_enable_statement() -> None:
    check = _classify(
        [_group("TRIGGER", "shop.trg_orders_bi")], [_t("shop", "orders", "trg_orders_bi", "D")]
    )
    assert check.status == {("TRIGGER", "shop.trg_orders_bi"): STATUS_DISABLED}
    assert check.enable_statements == ("ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;",)


def test_a_replica_only_trigger_gets_a_plain_enable_never_enable_replica() -> None:
    """An 'R' trigger never fires on Aurora DSQL (verified live), and a plain ENABLE turns it
    into 'O'."""
    check = _classify(
        [_group("TRIGGER", "shop.trg_orders_bi")], [_t("shop", "orders", "trg_orders_bi", "R")]
    )
    assert check.status == {("TRIGGER", "shop.trg_orders_bi"): STATUS_REPLICA}
    assert check.enable_statements == ("ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;",)
    assert not any("REPLICA" in s for s in check.enable_statements + check.also_disabled)


def test_an_always_trigger_is_enabled() -> None:
    check = _classify([_group("TRIGGER", "shop.t")], [_t("shop", "orders", "t", "A")])
    assert check.status == {("TRIGGER", "shop.t"): STATUS_ENABLED}


def test_a_trigger_with_no_row_is_missing() -> None:
    check = _classify([_group("TRIGGER", "shop.trg_orders_bi")], [_t("shop", "orders", "other")])
    assert check.status == {("TRIGGER", "shop.trg_orders_bi"): STATUS_MISSING}
    assert check.enable_statements == ()


def test_a_mysql_trigger_matched_on_several_tables_is_enabled_when_one_fires() -> None:
    """A MySQL trigger name is unique in its schema, so at most one of these rows is the
    source's trigger; the other may be one the user created and disabled for the load. The
    name reads ``enabled``, and the match that does not fire still gets its ENABLE."""
    check = _classify(
        [_group("TRIGGER", "shop.audit")],
        [_t("shop", "items", "audit", "D"), _t("shop", "orders", "audit", "O")],
    )
    assert check.status == {("TRIGGER", "shop.audit"): STATUS_ENABLED}
    assert check.enable_statements == ("ALTER TABLE shop.items ENABLE TRIGGER audit;",)
    # Matched by name, so it is not listed a second time as "also disabled".
    assert check.also_disabled == ()


def test_a_mysql_trigger_matched_disabled_and_replica_only_reads_disabled() -> None:
    check = _classify(
        [_group("TRIGGER", "shop.audit")],
        [_t("shop", "items", "audit", "R"), _t("shop", "orders", "audit", "D")],
    )
    assert check.status == {("TRIGGER", "shop.audit"): STATUS_DISABLED}
    assert check.enable_statements == (
        "ALTER TABLE shop.items ENABLE TRIGGER audit;",
        "ALTER TABLE shop.orders ENABLE TRIGGER audit;",
    )


def test_a_mysql_name_of_64_characters_matches_its_stored_63_byte_form() -> None:
    long_name = "trg_" + "x" * 60
    assert len(long_name) == 64 and len(pg_stored_name(long_name)) == 63
    check = _classify(
        [_group("TRIGGER", f"shop.{long_name}"), _group("PROCEDURE", f"shop.{long_name}")],
        [_t("shop", "orders", pg_stored_name(long_name), "O")],
        [("shop", pg_stored_name(long_name))],
    )
    assert check.status == {
        ("TRIGGER", f"shop.{long_name}"): STATUS_ENABLED,
        ("PROCEDURE", f"shop.{long_name}"): STATUS_FOUND,
    }


def test_a_postgres_trigger_matches_exactly() -> None:
    check = _classify(
        [_group("TRIGGER", "app.orders.set_upd")],
        [_t("app", "Orders", "set_upd", "O")],
        is_postgres=True,
    )
    assert check.status == {("TRIGGER", "app.orders.set_upd"): STATUS_MISSING}


def test_a_mixed_case_postgres_table_is_quoted_in_its_enable_statement() -> None:
    check = _classify(
        [_group("TRIGGER", "app.Orders.set_upd")],
        [_t("app", "Orders", "set_upd", "D")],
        is_postgres=True,
    )
    assert check.status == {("TRIGGER", "app.Orders.set_upd"): STATUS_DISABLED}
    assert check.enable_statements == ('ALTER TABLE app."Orders" ENABLE TRIGGER set_upd;',)


def test_a_postgres_trigger_on_a_dotted_table_name_matches() -> None:
    check = _classify(
        [_group("TRIGGER", "app.v2.orders.trg")],
        [_t("app", "v2.orders", "trg", "O")],
        is_postgres=True,
    )
    assert check.status == {("TRIGGER", "app.v2.orders.trg"): STATUS_ENABLED}


def test_a_postgres_routine_matches_its_schema_and_name_and_overloads_share_it() -> None:
    names = ("app.set_upd()", "app.fmt(integer, text)", "app.calc(integer)", "app.calc(text)")
    check = _classify(
        [_group("FUNCTION", *names)],
        routines=[("app", "set_upd"), ("app", "calc"), ("other", "fmt")],
        is_postgres=True,
    )
    assert check.status == {
        ("FUNCTION", "app.set_upd()"): STATUS_FOUND,
        ("FUNCTION", "app.fmt(integer, text)"): STATUS_MISSING,
        ("FUNCTION", "app.calc(integer)"): STATUS_FOUND,
        ("FUNCTION", "app.calc(text)"): STATUS_FOUND,
    }


def test_a_postgres_routine_name_is_matched_exactly() -> None:
    check = _classify(
        [_group("PROCEDURE", "app.Recalc()")], routines=[("app", "recalc")], is_postgres=True
    )
    assert check.status == {("PROCEDURE", "app.Recalc()"): STATUS_MISSING}


def test_a_mysql_routine_matches_ignoring_case() -> None:
    check = _classify(
        [_group("PROCEDURE", "shop.CalcTotal", "shop.gone")], routines=[("shop", "calctotal")]
    )
    assert check.status == {
        ("PROCEDURE", "shop.CalcTotal"): STATUS_FOUND,
        ("PROCEDURE", "shop.gone"): STATUS_MISSING,
    }


def test_a_mysql_trigger_and_routine_of_one_name_have_a_status_each() -> None:
    check = _classify(
        [_group("PROCEDURE", "shop.audit"), _group("TRIGGER", "shop.audit")],
        routines=[("shop", "audit")],
    )
    assert check.status == {
        ("PROCEDURE", "shop.audit"): STATUS_FOUND,
        ("TRIGGER", "shop.audit"): STATUS_MISSING,
    }


def test_a_language_routine_is_checked_and_an_aggregate_is_not() -> None:
    language = _group(
        "FUNCTION",
        "app.py_fmt(text)",
        "app.py_gone(text)",
        classification=Classification.UNSUPPORTED,
        recommendation=unsupported_routine_finding_texts("LANGUAGE plpython3u function")[1],
    )
    check = _classify(
        [language, _aggregate_group("app.agg_sum(integer)")],
        routines=[("app", "py_fmt"), ("app", "agg_sum")],
        is_postgres=True,
    )
    assert check.status == {
        ("FUNCTION", "app.py_fmt(text)"): STATUS_FOUND,
        ("FUNCTION", "app.py_gone(text)"): STATUS_MISSING,
    }


def test_a_disabled_trigger_on_no_source_list_is_also_disabled() -> None:
    triggers = [
        _t("shop", "orders", "trg_orders_bi", "O"),
        _t("shop", "orders", "legacy_audit", "D"),
        _t("shop", "items", "replica_copy", "R"),
        _t("shop", "items", "live_one", "O"),
    ]
    groups = [_group("TRIGGER", "shop.trg_orders_bi")]
    check = _classify(groups, triggers)
    assert check.also_disabled == (
        "ALTER TABLE shop.orders ENABLE TRIGGER legacy_audit;",
        "ALTER TABLE shop.items ENABLE TRIGGER replica_copy;",
    )
    assert check.enable_statements == ()
    # Only the migrated tables, when a selection is recorded.
    assert _classify(groups, triggers, selected_tables={"shop.items"}).also_disabled == (
        "ALTER TABLE shop.items ENABLE TRIGGER replica_copy;",
    )
    assert _classify(groups, triggers, selected_tables=["shop.other"]).also_disabled == ()


def test_the_selection_is_matched_in_the_stored_form_of_a_long_table_name() -> None:
    long_table = "t" * 64
    check = _classify(
        [_group("PROCEDURE", "shop.p")],
        [_t("shop", pg_stored_name(long_table), "legacy", "D")],
        selected_tables=[f"shop.{long_table}"],
    )
    assert check.also_disabled == (f"ALTER TABLE shop.{'t' * 63} ENABLE TRIGGER legacy;",)


def test_the_cut_over_enable_and_the_dialogs_disable_differ_only_in_the_verb() -> None:
    """One statement text for both screens (``alter_trigger_statement``)."""
    trigger = _t("App", "Order Items", "Audit", "D")
    check = _classify([_group("TRIGGER", "App.Order Items.Audit")], [trigger], is_postgres=True)
    (enable,) = check.enable_statements
    assert enable == 'ALTER TABLE "App"."Order Items" ENABLE TRIGGER "Audit";'
    assert enable.replace(" ENABLE TRIGGER ", " DISABLE TRIGGER ") == disable_statements([trigger])


# ---------------------------------------------------------------------------
# The read
# ---------------------------------------------------------------------------


class _Catalog:
    """A connection factory over canned catalog rows, by statement, recording what it was
    asked and what it closed."""

    def __init__(self, triggers=(), routines=(), *, cursor_error=None, connect_error=None):
        self.rows = {
            TARGET_TRIGGERS_QUERY: [
                (t.schema, t.table, t.name, t.enabled, t.tgtype, t.definition, t.relkind or "r")
                for t in triggers
            ],
            TARGET_ROUTINES_QUERY: list(routines),
        }
        self.cursor_error = cursor_error
        self.connect_error = connect_error
        self.executed: list = []
        self.closed = 0
        self.connects = 0

    def __call__(self):
        self.connects += 1
        if self.connect_error is not None:
            raise self.connect_error
        catalog = self

        class _Cursor:
            statement = None

            def execute(self, statement, params=None):
                catalog.executed.append((statement, params))
                if catalog.cursor_error is not None:
                    raise catalog.cursor_error
                self.statement = statement

            def fetchall(self):
                return list(catalog.rows[self.statement])

            def close(self):
                pass

        class _Connection:
            def cursor(self):
                return _Cursor()

            def close(self):
                catalog.closed += 1

        return _Connection()


def _never_connects():
    raise AssertionError("no connection may be opened")


def test_the_check_reads_triggers_then_routines_over_one_schema_list() -> None:
    catalog = _Catalog(
        triggers=[_t("app", "orders", "set_upd", "D")], routines=[("app", "set_upd")]
    )
    groups = [_group("FUNCTION", "app.set_upd()"), _group("TRIGGER", "app.orders.set_upd")]
    check = read_cutover_objects_check(
        groups,
        connection_factory=catalog,
        is_postgres=True,
        inventory_tables=["app.orders"],
        now=_NOW,
    )
    assert catalog.executed == [
        (TARGET_TRIGGERS_QUERY, {"schemas": ["app"]}),
        (TARGET_ROUTINES_QUERY, {"schemas": ["app"]}),
    ]
    assert (catalog.connects, catalog.closed) == (2, 2)
    assert check.status == {
        ("FUNCTION", "app.set_upd()"): STATUS_FOUND,
        ("TRIGGER", "app.orders.set_upd"): STATUS_DISABLED,
    }
    assert check.enable_statements == ("ALTER TABLE app.orders ENABLE TRIGGER set_upd;",)
    assert (check.checked_at, check.error) == (_NOW, None)


def test_the_check_also_reads_the_migrated_tables_schemas() -> None:
    """A trigger disabled for the load on a migrated table is listed even where Evaluation
    found no object in that schema (review finding 14)."""
    catalog = _Catalog(triggers=[_t("sales", "orders", "legacy", "D")])
    check = read_cutover_objects_check(
        [_group("PROCEDURE", "app.recalc")],
        connection_factory=catalog,
        is_postgres=False,
        selected_tables=["sales.orders"],
        inventory_tables=["other.t"],
        now=_NOW,
    )
    assert [params for _statement, params in catalog.executed] == [
        {"schemas": ["app", "sales"]},
        {"schemas": ["app", "sales"]},
    ]
    assert check.also_disabled == ("ALTER TABLE sales.orders ENABLE TRIGGER legacy;",)


def test_with_no_selection_the_check_reads_the_inventory_tables_schemas() -> None:
    catalog = _Catalog(triggers=[_t("sales", "orders", "legacy", "D")])
    check = read_cutover_objects_check(
        [_group("PROCEDURE", "app.recalc")],
        connection_factory=catalog,
        is_postgres=False,
        selected_tables=None,
        inventory_tables=["sales.orders"],
        now=_NOW,
    )
    assert catalog.executed[0] == (TARGET_TRIGGERS_QUERY, {"schemas": ["app", "sales"]})
    assert check.also_disabled == ("ALTER TABLE sales.orders ENABLE TRIGGER legacy;",)


def test_with_no_selection_also_disabled_keeps_only_the_inventory_tables() -> None:
    """A schema the inventory's tables share with another application: a trigger disabled on
    a table the migration never wrote is not offered an ENABLE, as with a selection of every
    table."""
    catalog = _Catalog(
        triggers=[
            _t("public", "orders", "t1", "O"),
            _t("public", "orders", "paused", "D"),
            _t("public", "other_app_tbl", "legacy", "D"),
        ]
    )
    groups = [_group("TRIGGER", "public.orders.t1")]
    check = read_cutover_objects_check(
        groups,
        connection_factory=catalog,
        is_postgres=True,
        selected_tables=None,
        inventory_tables=["public.orders"],
        now=_NOW,
    )
    assert check.also_disabled == ("ALTER TABLE public.orders ENABLE TRIGGER paused;",)
    every_table = read_cutover_objects_check(
        groups,
        connection_factory=catalog,
        is_postgres=True,
        selected_tables=["public.orders"],
        inventory_tables=["public.orders"],
        now=_NOW,
    )
    assert every_table.also_disabled == check.also_disabled


def test_with_a_selection_also_disabled_keeps_only_the_selected_tables() -> None:
    catalog = _Catalog(
        triggers=[_t("sales", "orders", "legacy", "D"), _t("sales", "items", "paused", "D")]
    )
    check = read_cutover_objects_check(
        [_group("PROCEDURE", "app.recalc")],
        connection_factory=catalog,
        is_postgres=False,
        selected_tables=["sales.orders"],
        inventory_tables=["sales.orders", "sales.items"],
        now=_NOW,
    )
    assert check.also_disabled == ("ALTER TABLE sales.orders ENABLE TRIGGER legacy;",)


def test_a_group_with_no_aurora_dsql_form_adds_no_schema_to_the_read() -> None:
    """An aggregate's schema is not bound when no migrated table is in it: the read covers
    the checked names' schemas and the migrated tables' only."""
    catalog = _Catalog(routines=[("app", "set_upd")])
    check = read_cutover_objects_check(
        [_group("FUNCTION", "app.set_upd()"), _aggregate_group("stats.agg(integer)")],
        connection_factory=catalog,
        is_postgres=True,
        inventory_tables=["app.orders"],
        now=_NOW,
    )
    assert catalog.executed == [
        (TARGET_TRIGGERS_QUERY, {"schemas": ["app"]}),
        (TARGET_ROUTINES_QUERY, {"schemas": ["app"]}),
    ]
    assert check.status == {("FUNCTION", "app.set_upd()"): STATUS_FOUND}


def test_a_failed_read_is_an_error_never_a_raise() -> None:
    catalog = _Catalog(cursor_error=RuntimeError("permission denied for pg_trigger\ndetail"))
    check = read_cutover_objects_check(
        [_group("TRIGGER", "shop.trg")],
        connection_factory=catalog,
        is_postgres=False,
        now=_NOW,
    )
    assert check.error == "permission denied for pg_trigger"
    assert (check.status, check.enable_statements, check.also_disabled) == ({}, (), ())
    assert catalog.closed == 1
    failed_connect = read_cutover_objects_check(
        [_group("TRIGGER", "shop.trg")],
        connection_factory=_Catalog(connect_error=OSError()),
        is_postgres=False,
        now=_NOW,
    )
    assert failed_connect.error == "OSError"
    assert failed_connect.status == {}


@pytest.mark.parametrize("groups", [[], [_aggregate_group("app.agg_sum(integer)")]])
def test_with_no_name_to_check_the_migrated_tables_triggers_are_still_read(groups) -> None:
    # DELIBERATE v0.1.602 UPDATE (it asserted no read): a trigger the operator disabled for the
    # load has to be found whether or not Evaluation listed one. No routine is read.
    catalog = _Catalog(triggers=[_t("app", "orders", "mine", "D"), _t("app", "orders", "on"),
                                 _t("app", "elsewhere", "other", "D")])
    check = read_cutover_objects_check(
        groups, connection_factory=catalog, is_postgres=True, inventory_tables=["app.orders"],
        now=_NOW,
    )
    assert catalog.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app"]})]
    assert (check.status, check.enable_statements) == ({}, ())
    assert check.also_disabled == ("ALTER TABLE app.orders ENABLE TRIGGER mine;",)


def test_with_no_name_and_no_table_to_check_nothing_is_read() -> None:
    check = read_cutover_objects_check(
        [_aggregate_group("app.agg_sum(integer)")],
        connection_factory=_never_connects,
        is_postgres=True,
        now=_NOW,
    )
    assert (check.status, check.enable_statements, check.also_disabled) == ({}, (), ())
    assert check.error is None
    assert read_cutover_objects_check(
        [], connection_factory=_never_connects, is_postgres=True, now=_NOW
    ).error is None


def test_the_check_is_stamped_in_utc_by_default() -> None:
    check = read_cutover_objects_check(
        [_aggregate_group("app.agg_sum(integer)")],
        connection_factory=_never_connects,
        is_postgres=True,
    )
    assert check.checked_at.tzinfo is timezone.utc


@pytest.mark.parametrize("is_postgres", [False, True])
def test_an_unchecked_group_has_no_status_even_when_a_routine_has_its_name(is_postgres) -> None:
    check = _classify(
        [_aggregate_group("app.agg_sum(integer)")],
        routines=[("app", "agg_sum")],
        is_postgres=is_postgres,
    )
    assert check.status == {}
