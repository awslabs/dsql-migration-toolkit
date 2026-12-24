# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A column name over 63 bytes is compared with the target catalog in its stored (cut) form.

Aurora DSQL stores such a name cut to 63 bytes. The Full Load, the foreign key pass and Fix
target schema compared the source's or the DDL's full name with the catalog's, so they read a
correct table as one with another key, a column to destroy, or a column to add. MySQL allows
64-character names (a 22-syllable Hangul name is 66 bytes). Doubles only.
"""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc_catalog_drift import LiveColumn, LiveTable
from dsql_migrator.core.cdc_schema_evolve import (
    AddColumnStep,
    RenameColumnStep,
    plan_add_columns,
    plan_target_fix,
)
from dsql_migrator.core.converter import TableConversion
from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef
from dsql_migrator.core.pg_names import pg_stored_name, pg_stored_names
from dsql_migrator.core.target_introspector import unique_index_state
from dsql_migrator.ui.data_migration import _full_load_engine as engine
from dsql_migrator.ui.data_migration._models import schema_recreate_tables
from tests.test_target_introspector import _IdxConnection
from tests.test_ui_data_migration import (
    BatchedTableMigrator,
    _FakeExporter,
    _FakeImporter,
    _FakeWatermarkCapturer,
    _inputs,
    _watermark,
)

LONG = "customer_reference_identifier_with_a_long_descriptive_name_for_z"  # 64 bytes
HANGUL = ("주문상세항목테이블아주긴한국어이름입니다요" * 2)[:22]  # 66 bytes
NAMES = pytest.mark.parametrize("name", [LONG, HANGUL], ids=["ascii", "hangul"])


def _ddl(name: str, *, key: bool = True) -> str:
    pk = f'"{name}", "id"' if key else '"id"'
    return (
        f'CREATE TABLE "app"."orders" ("id" bigint NOT NULL, "{name}" bigint NOT NULL, '
        f'"amount" numeric(10,2), PRIMARY KEY ({pk}))'
    )


def _table(name: str) -> TableDef:
    return TableDef(
        name="app.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name=name, mysql_type="bigint", nullable=False),
            ColumnDef(name="amount", mysql_type="decimal(10,2)"),
        ],
        primary_key=["id"],
    )


def test_the_helper_cuts_each_name_and_keeps_the_others() -> None:
    assert pg_stored_names([LONG, "id", HANGUL]) == [LONG[:63], "id", HANGUL[:21]]


# ---------------------------------------------------------------------------
# Full Load
# ---------------------------------------------------------------------------


def _migrator(name, importer, *, live_key, rows, recreated, **overrides):
    done = {"loaded": False}

    def _recreate(table):
        recreated.append(table.name)
        done["loaded"] = True
        return []

    inputs = dataclasses.replace(
        _inputs(),
        inventory=SourceInventory(tables=[_table(name)]),
        table_conversions={
            "app.orders": TableConversion(table="app.orders", target_ddl=_ddl(name))
        },
        **overrides,
    )
    return BatchedTableMigrator(
        inputs,
        exporter=_FakeExporter(),
        watermark_capturer=_FakeWatermarkCapturer(_watermark()),
        importer_factory=lambda _i: importer,
        table_recreator=_recreate,
        target_counter=lambda _t: 1 if done["loaded"] else rows,
        target_pk_reader=lambda _t: live_key,
    )


@NAMES
@pytest.mark.parametrize("rows", [0, 5], ids=["empty", "populated"])
def test_a_load_into_a_table_that_has_the_applied_key_appends(name, rows) -> None:
    # FAILS WITHOUT THE FIX: an empty table was dropped and created again for the key it
    # already had, and a load that adds to a populated one was refused.
    importer, recreated = _FakeImporter(), []
    migrator = _migrator(
        name, importer, live_key=[pg_stored_name(name), "id"], rows=rows, recreated=recreated
    )
    migrator.migrate_table(_table(name))
    assert recreated == []
    # Keyed by the full names: the source row is looked up by them.
    assert importer.key_columns_by_table["app.orders"] == [name, "id"]


@NAMES
def test_another_key_is_still_refused(name) -> None:
    migrator = _migrator(name, _FakeImporter(), live_key=["id"], rows=5, recreated=[])
    with pytest.raises(RuntimeError, match="cannot be changed by appending"):
        migrator.migrate_table(_table(name))


@NAMES
def test_the_start_dialog_lists_no_recreate_for_the_key_the_table_has(name) -> None:
    def listed(live):
        return schema_recreate_tables(
            ["app.orders"],
            table_conversions={"app.orders": SimpleNamespace(target_ddl=_ddl(name))},
            inventory=SourceInventory(tables=[_table(name)]),
            tables_with_data=[],
            target_keys={"app.orders": live},
        )

    assert listed([pg_stored_name(name), "id"]) == []
    assert listed(["id"]) == listed(None) == ["app.orders"]


class _Columns:
    """An Aurora DSQL connection answering the one column read."""

    def __init__(self, names) -> None:
        self._names = names

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_exc) -> bool:
        return False

    def execute(self, *_a) -> None:
        pass

    def fetchall(self):
        return [(n,) for n in self._names]

    def close(self) -> None:
        pass


@NAMES
def test_drop_and_reload_of_a_table_made_from_the_same_ddl_is_not_refused(name) -> None:
    # FAILS WITHOUT THE FIX: the cut name read as a column the recreate would destroy, for any
    # column over 63 bytes, so every Drop & reload of the table was refused.
    def destroyed(*names):
        return engine._target_columns_the_conversion_would_drop(
            None,
            "app.orders",
            SimpleNamespace(target_ddl=_ddl(name, key=False)),
            connection_factory=lambda: _Columns(names),
        )

    assert destroyed("id", pg_stored_name(name), "amount") == []
    assert destroyed("id", pg_stored_name(name), "amount", "by_hand") == ["by_hand"]


@NAMES
def test_a_split_load_is_planned_as_for_a_short_name(name) -> None:
    stored = pg_stored_name(name)

    def refusal(lead, live_key, live_unique):
        migrator = SimpleNamespace(
            _inputs=SimpleNamespace(
                table_conversions={
                    "app.orders": TableConversion(table="app.orders", target_ddl=_ddl(name))
                }
            ),
            _target_pk_reader=lambda _t: live_key,
            _target_unique_keys_reader=lambda _t: live_unique,
        )
        return engine._split_refusal(
            migrator, _table(name), lead, table_is_replace=False, shared_snapshot=False
        )

    # FAILS WITHOUT THE FIX: both the key and the unique keys read as another column's.
    assert refusal(name, [stored, "id"], [[stored, "id"], [stored]]) is None
    assert "does not include" in refusal(name, [stored, "id"], [["amount"]])
    assert "differs from the source's" in refusal(name, ["id"], [["id"]])


@NAMES
def test_a_building_unique_index_on_a_long_column_is_waited_for(name) -> None:
    # FAILS WITHOUT THE FIX: "absent", so the foreign key pass gave up on an index that was
    # still being built.
    def state(valid, column):
        rows = [("ux", valid, [column])]
        return unique_index_state(
            "app.orders", [name], connection_factory=lambda: _IdxConnection(rows=rows)
        )

    assert state(False, pg_stored_name(name)) == "building"
    assert state(True, pg_stored_name(name)) == "valid"
    assert state(True, "id") == "absent"


@NAMES
def test_a_long_column_the_table_still_has_does_not_block_the_load(name) -> None:
    from dsql_migrator.ui.data_migration._models import (
        ExclusionInputs,
        missing_column_block_reason,
    )
    from tests.test_exclusion_review_fixes import _state

    # An applied DDL without the column, over a table that has it (or not).
    applied = {"app.orders": SimpleNamespace(
        target_ddl='CREATE TABLE "app"."orders" ("id" bigint PRIMARY KEY, "amount" numeric)',
        foreign_key_ddls=[], preserved_foreign_keys=[])}

    def reason(*columns):
        state = _state()
        live = {"app.orders": frozenset(columns)}
        state.set_exclusion_inputs_resolver(
            lambda: ExclusionInputs(["app.orders"], applied, True, live))
        return missing_column_block_reason(state, SourceInventory(tables=[_table(name)]))

    # FAILS WITHOUT THE FIX: the full name is not the one the catalog holds.
    assert reason("id", "amount", pg_stored_name(name)) is None
    assert f"app.orders.{name} is not in your Aurora DSQL table" in reason("id", "amount")


# ---------------------------------------------------------------------------
# Fix target schema
# ---------------------------------------------------------------------------


def _live(*names, key=("id",)) -> LiveTable:
    return LiveTable(
        columns=tuple(
            LiveColumn(name=n, type="bigint", position=i, nullable=True, generated=False)
            for i, n in enumerate(names, start=1)
        ),
        primary_key=frozenset(key),
    )


def _baseline(*names, key=("id",)) -> TableDef:
    return TableDef(
        name="app.orders",
        columns=[ColumnDef(name=n, mysql_type="bigint") for n in names],
        primary_key=list(key),
    )


@NAMES
def test_a_long_column_the_target_has_is_not_offered(name) -> None:
    plan = plan_add_columns(
        "app.orders", [("id", "bigint"), (name, "bigint")], ["id", pg_stored_name(name)]
    )
    assert plan.is_empty
    added = plan_add_columns("app.orders", [("id", "bigint"), (name, "bigint")], ["id"])
    assert [s.column for s in added.steps] == [name] and f'"{name}"' in added.ddl_text


@NAMES
def test_a_table_with_a_long_key_column_still_gets_its_new_column(name) -> None:
    # FAILS WITHOUT THE FIX: the live key's cut name read as a key column gone from the
    # source, so the whole table was refused.
    plan = plan_target_fix(
        "app.orders",
        _live(name, "id", "extra", key=(name, "id")),
        [pg_stored_name(name), "id"],
        baseline=_baseline(name, "id", key=(name, "id")),
        record_key=[pg_stored_name(name), "id"],
        rule_matches={},
    )
    assert plan.refusal is None and plan.orphans == ()
    assert [(type(s), s.column) for s in plan.steps] == [(AddColumnStep, "extra")]
    gone = plan_target_fix(
        "app.orders", _live("id", "extra"), [pg_stored_name(name), "id"],
        record_key=[pg_stored_name(name), "id"], rule_matches={},
    )
    assert gone.refusal is not None and gone.refusal.gone == (pg_stored_name(name),)


@NAMES
@pytest.mark.parametrize("evidence", ["inventory", "re-check"])
def test_a_renamed_long_column_is_renamed(name, evidence) -> None:
    first = evidence == "inventory"
    plan = plan_target_fix(
        "app.orders",
        _live("id", "short"),
        ["id", pg_stored_name(name)],
        baseline=_baseline("id", name) if first else _baseline("id", "short"),
        seen_renames=() if first else ((name, "short", "bigint"),),
        rule_matches={},
    )
    (step,) = plan.steps
    assert isinstance(step, RenameColumnStep)
    assert (step.old, step.column, step.evidence) == (name, "short", evidence)
    assert step.ddl == f'ALTER TABLE "app"."orders" RENAME COLUMN "{name}" TO "short"'


def test_a_case_only_rename_of_a_long_column_is_found() -> None:
    plan = plan_target_fix(
        "app.orders", _live("id", LONG.capitalize()), ["id", LONG[:63]], rule_matches={}
    )
    (step,) = plan.steps
    assert isinstance(step, RenameColumnStep) and step.column == LONG.capitalize()
