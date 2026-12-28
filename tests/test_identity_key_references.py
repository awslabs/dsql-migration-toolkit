# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A key that becomes an identity takes the columns that reference it with it.

Aurora DSQL generates only a ``bigint`` key, and refuses a foreign key from a numeric column
to a bigint one (42804). So a MySQL ``bigint unsigned`` (or PostgreSQL ``numeric``) column that
references such a key is created as bigint too -- by the default conversion, and by the
primary-key picker in every table whose DDL the user did not edit. A mismatch that is left is
named before the load starts, because the foreign keys are added after it.

Also here: the picker asks before it discards the user's own DDL edits, and Skip mode does not
say it created a table it left as it was.
"""

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from typing import Optional

import pytest

from dsql_migrator.core.converter import (
    PrimaryKeyStrategy,
    SchemaConverter,
    SchemaConvertOptions,
)
from dsql_migrator.core.ddl_text import (
    identity_from_ddl,
    primary_key_strategy_from_ddl,
    script_column_types,
)
from dsql_migrator.core.models import (
    ApplyResult,
    ApplyStatus,
    ColumnDef,
    ConversionNoteKind,
    ForeignKeyDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteStatus,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import (
    ForeignKeyColumns,
    check_foreign_key_types,
    foreign_key_types_match,
)
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.data_migration._foreign_keys import (
    _fk_failure_detail,
    foreign_key_columns,
)
from dsql_migrator.ui.schema_conversion import (
    IdentityReferences,
    SchemaConversionState,
    _render_pk_strategy_picker,
    effective_table_notes,
    has_user_edits,
    render_target_ddl,
    store_key_strategy,
)
from dsql_migrator.ui.schema_conversion_apply import (
    ApplyMode,
    ApplyOutcome,
    DsqlSchemaApplier,
    NotedApplyOutcome,
    applied_table_conversions,
)
from tests.test_ui_schema_conversion import _event, _FakeCoreApplier, _PickerEl, _PickerUi, _target

PG, MYSQL = SourceType.POSTGRES, SourceType.MYSQL


def _keyed(name: str, key_type: str, *references: "tuple[str, str, str]",
           generated: bool = True, extra: "Optional[dict[str, str]]" = None) -> TableDef:
    """A table keyed by ``id``, with ``(column, type, referenced table)`` foreign keys to
    another table's ``id``."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type=key_type, nullable=False),
            *(ColumnDef(name=c, mysql_type=t, nullable=False) for c, t, _r in references
              if c != "id"),
            *(ColumnDef(name=c, mysql_type=t) for c, t in (extra or {}).items()),
        ],
        primary_key=["id"],
        auto_increment_column="id" if generated else None,
        foreign_keys=[
            ForeignKeyDef(name=f"fk_{name.split('.')[-1]}_{c}", columns=[c],
                          referenced_table=r, referenced_columns=["id"])
            for c, _t, r in references
        ],
    )


# MySQL: users.id is bigint unsigned AUTO_INCREMENT (kept as numeric(20,0) by default).
USERS = _keyed("app.users", "bigint unsigned", ("parent_id", "bigint unsigned", "app.users"))
ORDERS = _keyed("app.orders", "int", ("user_id", "bigint unsigned", "app.users"),
                extra={"big": "bigint unsigned", "status": "varchar(20)"})
PROFILES = _keyed("app.profiles", "bigint unsigned", ("id", "bigint unsigned", "app.users"),
                  generated=False)
BADGES = _keyed("app.badges", "int", ("profile_id", "bigint unsigned", "app.profiles"))
SCHEMA = [USERS, ORDERS, PROFILES, BADGES]

IDENTITY = PrimaryKeyStrategy.IDENTITY_WITH_CACHE
KEEP = PrimaryKeyStrategy.KEEP_INTEGER


def _convert(tables, source_type=MYSQL):
    return SchemaConverter(source_type=source_type).convert(SourceInventory(tables=list(tables)))


def _types(script: str) -> "dict[str, str]":
    return dict(script_column_types(script))


def _applied(state, tables, source_type=MYSQL, **kw):
    return applied_table_conversions(_convert(tables, source_type), state.edited_target_ddls, **kw)


def _mismatches(applied, tables) -> "list[str]":
    return [key.mismatch for key in foreign_key_columns(applied, [t.name for t in tables])
            if not key.types_match]


# ---------------------------------------------------------------------------
# The default conversion
# ---------------------------------------------------------------------------


def test_a_postgresql_numeric_key_takes_its_references_to_bigint() -> None:
    # FAILS WITHOUT THE FIX: the identity is the default for this key, so every child kept
    # numeric(20,0) and its foreign key was refused after the load.
    users = _keyed("public.users", "numeric(20,0)", ("parent_id", "numeric(20,0)", "public.users"))
    posts = _keyed("public.posts", "integer", ("user_id", "numeric(20,0)", "public.users"),
                   extra={"amount": "numeric(20,0)"})
    result = _convert([users, posts], PG)
    ddls = {t.table: _types(t.target_ddl) for t in result.tables}
    assert ddls["public.users"] == {"id": "bigint", "parent_id": "bigint"}
    assert ddls["public.posts"]["user_id"] == "bigint"
    assert ddls["public.posts"]["amount"] == "decimal"  # references nothing
    (note,) = [w for w in result.tables[1].warnings if w.column_name == "user_id"]
    assert note.kind is ConversionNoteKind.LOSS and note.target_type == "bigint"
    assert "references public.users.id" in note.message
    assert "9223372036854775807" in note.message
    assert _mismatches({t.table: t for t in result.tables}, [users, posts]) == []


def test_a_key_kept_as_it_is_leaves_its_references_alone() -> None:
    ddls = {t.table: _types(t.target_ddl) for t in _convert(SCHEMA).tables}
    assert ddls["app.users"] == {"id": "decimal", "parent_id": "decimal"}
    assert ddls["app.orders"]["user_id"] == "decimal"


def test_the_references_follow_through_a_key_that_follows() -> None:
    options = SchemaConvertOptions(primary_key_strategy=IDENTITY)
    result = SchemaConverter().convert(SourceInventory(tables=SCHEMA), options)
    ddls = {t.table: _types(t.target_ddl) for t in result.tables}
    assert ddls["app.profiles"] == {"id": "bigint"}  # its key references users.id
    assert ddls["app.badges"]["profile_id"] == "bigint"  # ... and this references that key
    assert ddls["app.orders"]["big"] == "decimal"
    assert _mismatches({t.table: t for t in result.tables}, SCHEMA) == []


def test_the_types_do_not_depend_on_the_preserve_foreign_keys_choice() -> None:
    # The load converts without the option: one table must not get two DDLs.
    users = _keyed("public.users", "numeric(20,0)")
    posts = _keyed("public.posts", "integer", ("user_id", "numeric(20,0)", "public.users"))
    converter = SchemaConverter(source_type=PG)
    inventory = SourceInventory(tables=[users, posts])
    on = converter.convert(inventory, SchemaConvertOptions(preserve_foreign_keys=True))
    off = converter.convert(inventory, SchemaConvertOptions(preserve_foreign_keys=False))
    assert [t.target_ddl for t in on.tables] == [t.target_ddl for t in off.tables]


def test_a_load_without_an_applied_conversion_creates_the_same_columns() -> None:
    from dsql_migrator.ui.data_migration._full_load_engine import _derived_table_conversion

    users = _keyed("public.users", "numeric(20,0)")
    posts = _keyed("public.posts", "integer", ("user_id", "numeric(20,0)", "public.users"))
    inventory = SourceInventory(tables=[users, posts])
    inputs = SimpleNamespace(
        source_config=SimpleNamespace(source_type=PG), inventory=inventory, index_renames=None)
    whole = _convert(inventory.tables, PG).tables
    for table, expected in zip(inventory.tables, whole):
        assert _derived_table_conversion(inputs, table).target_ddl == expected.target_ddl


def _status_tables(child_type: str, default: "Optional[str]" = None):
    status = _keyed("app.status", "tinyint(1)")
    orders = _keyed("app.orders", "int", ("status_id", child_type, "app.status"))
    orders.columns[1] = orders.columns[1].model_copy(update={"default": default})
    return [status, orders]


@pytest.mark.parametrize(("default", "expected"), [("0", " DEFAULT 0"), ("1", " DEFAULT 1"),
                                                   ("TRUE", " DEFAULT 1"), (None, "")])
def test_a_boolean_reference_takes_its_default_to_bigint(default, expected) -> None:
    # FAILS WITHOUT THE FIX: BIGINT NOT NULL DEFAULT TRUE, which has no cast (42804), so the
    # CREATE TABLE was refused. The key is an identity without any choice.
    orders = _convert(_status_tables("tinyint(1)", default)).tables[1].target_ddl
    assert f'"status_id" BIGINT NOT NULL{expected},' in orders


def test_a_reference_that_is_an_integer_anyway_is_not_named() -> None:
    # tinyint(1) unsigned is a smallint, which a bigint key accepts.
    tables = _status_tables("tinyint(1) unsigned", "1")
    assert '"status_id" SMALLINT NOT NULL DEFAULT 1,' in _convert(tables).tables[1].target_ddl
    assert IdentityReferences(tables, {}.get, source_type=MYSQL).of_key(tables[0]) == []


# ---------------------------------------------------------------------------
# A primary-key choice in Schema Conversion
# ---------------------------------------------------------------------------


def _choose(state, strategy, table=USERS, tables=SCHEMA, **kw):
    assert store_key_strategy(state, table, strategy, tables=tables, **kw) is None


def test_choosing_the_identity_changes_the_tables_that_reference_the_key() -> None:
    # FAILS WITHOUT THE FIX: only app.users changed, and each foreign key to it was refused
    # after the load.
    state = SchemaConversionState()
    _choose(state, IDENTITY)
    applied = _applied(state, SCHEMA)
    assert _types(applied["app.users"].target_ddl) == {"id": "bigint", "parent_id": "bigint"}
    assert _types(applied["app.orders"].target_ddl)["user_id"] == "bigint"
    assert _types(applied["app.badges"].target_ddl)["profile_id"] == "bigint"
    assert _mismatches(applied, SCHEMA) == []
    # app.orders keeps its own key (an identity by default) and its foreign key.
    assert identity_from_ddl(ORDERS, applied["app.orders"].target_ddl)
    assert len(applied["app.orders"].foreign_key_ddls) == 1

    # Back to Keep: nothing is left of it.
    _choose(state, KEEP)
    assert state.edited_target_ddls == {}


def test_a_reference_keeps_the_key_choice_of_its_own_table() -> None:
    state = SchemaConversionState()
    _choose(state, KEEP, table=ORDERS)
    _choose(state, IDENTITY)
    orders = state.get_edited_target_ddl("app.orders")
    assert primary_key_strategy_from_ddl(ORDERS, orders) is KEEP
    assert _types(orders)["user_id"] == "bigint"
    # The other order: the table's own choice keeps the bigint column.
    _choose(state, IDENTITY, table=ORDERS)
    assert _types(state.get_edited_target_ddl("app.orders"))["user_id"] == "bigint"
    _choose(state, KEEP, table=ORDERS)
    _choose(state, KEEP)
    orders = state.get_edited_target_ddl("app.orders")
    assert primary_key_strategy_from_ddl(ORDERS, orders) is KEEP
    assert _types(orders)["user_id"] == "decimal"


def _edited_orders(state) -> str:
    script = render_target_ddl(_convert(SCHEMA).tables[1]).replace(
        '"status" VARCHAR(20)', '"status" VARCHAR(64)')
    assert "VARCHAR(64)" in script
    state.set_edited_target_ddl("app.orders", script)
    return script


def test_an_edited_table_is_not_changed_and_its_column_is_named() -> None:
    state = SchemaConversionState()
    script = _edited_orders(state)
    _choose(state, IDENTITY)
    assert state.get_edited_target_ddl("app.orders") == script
    assert _types(state.get_edited_target_ddl("app.badges"))["profile_id"] == "bigint"
    ui = _render(state, USERS)
    assert "Change these columns to bigint" in ui.body()
    refused = next(t for t in ui.texts if "is bigint, and Aurora DSQL refuses" in t)
    assert refused.startswith("app.orders.user_id: 'app.users.id' is bigint")
    assert "app.badges.profile_id" not in refused
    # ... and the checks before the load name both columns.
    assert _mismatches(_applied(state, SCHEMA), SCHEMA) == [
        "`app.orders.user_id` is decimal, but `app.users.id`, which it references, is bigint"
    ]


def test_the_picker_and_the_notes_name_the_columns_that_follow() -> None:
    state = SchemaConversionState()
    before = _render(state, USERS)
    tile = next(t for t in before.texts if "become bigint too" in t)
    for column in ("app.badges.profile_id", "app.orders.user_id", "app.profiles.id",
                   "app.users.parent_id"):
        assert column in tile
    assert "The columns that reference this key are bigint too" not in before.body()

    before.tile_clicks[_tile(USERS, IDENTITY)]()
    after = _render(state, USERS)
    assert "The columns that reference this key are bigint too" in after.body()
    assert "Change these columns to bigint" not in after.body()

    result = _convert(SCHEMA)
    following = IdentityReferences(
        SCHEMA, state.get_edited_target_ddl, source_type=MYSQL).following()
    generated = result.tables[1]
    notes = effective_table_notes(
        ORDERS, generated.warnings, state.get_edited_target_ddl("app.orders"),
        identity_columns=following["app.orders"], generated_ddl=generated.target_ddl)
    (note,) = [w for w in notes if w.column_name == "user_id"]
    assert note.target_type == "bigint" and "references app.users.id" in note.message


def test_a_script_the_picker_stored_is_not_an_edit() -> None:
    state = SchemaConversionState()
    _choose(state, IDENTITY)
    following = IdentityReferences(
        SCHEMA, state.get_edited_target_ddl, source_type=MYSQL).following()
    for table in SCHEMA:
        assert not has_user_edits(
            table, state.get_edited_target_ddl(table.name),
            identity_columns=following.get(table.name, ()))
    # A bigint typed by hand, on a key that is no identity, is one.
    script = render_target_ddl(_convert(SCHEMA).tables[1]).replace(
        '"user_id" DECIMAL(20, 0)', '"user_id" BIGINT')
    assert has_user_edits(ORDERS, script)
    assert has_user_edits(ORDERS, script, identity_columns=())


# ---------------------------------------------------------------------------
# The picker asks before it discards the user's edits
# ---------------------------------------------------------------------------


class _DialogUi(_PickerUi):
    """The picker's double with a dialog: its buttons by label, and whether it is open."""

    def __init__(self) -> None:
        super().__init__()
        self.buttons: dict = {}
        self.open = False
        self.notified: list[str] = []

    def dialog(self, *_a, **_k):
        ui = self

        class _Dialog(_PickerEl):
            def open(self) -> None:
                ui.open = True

            def close(self) -> None:
                ui.open = False

        return _Dialog(self, "dialog")

    def card(self, *_a, **_k):
        element = _PickerEl(self, "card")
        element.style = lambda *_a, **_k: element
        return element

    def button(self, text="", *_a, on_click=None, **_k):
        self.buttons[text] = on_click
        return _PickerEl(self, "button")

    def notify(self, message="", **_k) -> None:
        self.notified.append(str(message))


@pytest.fixture(autouse=True)
def _page(monkeypatch) -> None:
    """The dialog opens in the page's client, which a test has none of."""
    import nicegui

    monkeypatch.setattr(nicegui, "context", SimpleNamespace(client=nullcontext()))


def _render(state, table, tables=SCHEMA, refresh=lambda: None, source_type=MYSQL) -> _DialogUi:
    ui = _DialogUi()
    references = IdentityReferences(tables, state.get_edited_target_ddl, source_type=source_type)
    _render_pk_strategy_picker(
        ui, table, state, refresh, source_type=source_type, tables=tables,
        conversion=_convert(tables, source_type), references=references,
        identity_columns=references.following().get(table.name, ()),
    )
    return ui


def _tile(table, strategy) -> int:
    """The position of a strategy's tile (Keep, then the identity where it applies)."""
    return {KEEP: 0, IDENTITY: 1, PrimaryKeyStrategy.COMPOSITE_KEY: 2}[strategy]


def test_choosing_the_tile_already_chosen_keeps_the_edits() -> None:
    # FAILS WITHOUT THE FIX: the click on the selected tile dropped the edited script.
    state = SchemaConversionState()
    script = _edited_orders(state)
    refreshed: list = []
    ui = _render(state, ORDERS, refresh=lambda: refreshed.append(True))
    ui.tile_clicks[_tile(ORDERS, IDENTITY)]()
    assert state.get_edited_target_ddl("app.orders") == script
    assert not ui.open and not refreshed


@pytest.mark.parametrize("strategy", [KEEP, PrimaryKeyStrategy.COMPOSITE_KEY])
def test_a_choice_that_discards_edits_asks_first(strategy) -> None:
    # FAILS WITHOUT THE FIX: the edited script was replaced at the click.
    state = SchemaConversionState()
    script = _edited_orders(state)
    refreshed: list = []
    ui = _render(state, ORDERS, refresh=lambda: refreshed.append(True))
    ui.tile_clicks[_tile(ORDERS, strategy)]()
    assert ui.open and state.get_edited_target_ddl("app.orders") == script
    assert "Your edits to the target DDL of 'app.orders' will be lost" in ui.body()

    ui.buttons["Cancel"]()
    assert not ui.open and refreshed == [True]  # the tiles go back to the stored choice
    assert state.get_edited_target_ddl("app.orders") == script

    ui.tile_clicks[_tile(ORDERS, strategy)]()
    ui.buttons["Discard edits"]()
    stored = state.get_edited_target_ddl("app.orders")
    assert not ui.open and "VARCHAR(64)" not in stored
    assert primary_key_strategy_from_ddl(ORDERS, stored) is strategy


def test_the_leading_column_of_an_edited_composite_key_asks_first() -> None:
    state = SchemaConversionState()
    _choose(state, PrimaryKeyStrategy.COMPOSITE_KEY, table=ORDERS, leading="user_id")
    script = state.get_edited_target_ddl("app.orders").replace("VARCHAR(20)", "VARCHAR(64)")
    state.set_edited_target_ddl("app.orders", script)
    ui = _render(state, ORDERS)
    ui.select_el.on_change(_event(ui.select_value))  # the column it has: nothing to do
    assert not ui.open
    if len(ui.select_options) > 1:
        other = next(o for o in ui.select_options if o != ui.select_value)
        ui.select_el.on_change(_event(other))
        assert ui.open and state.get_edited_target_ddl("app.orders") == script


def test_nothing_is_asked_when_nothing_is_lost() -> None:
    # Every script here is one the picker made, with and without the foreign keys.
    for preserve in (True, False):
        state = SchemaConversionState()
        state.preserve_foreign_keys = preserve
        for strategy in (KEEP, PrimaryKeyStrategy.COMPOSITE_KEY, IDENTITY, KEEP, IDENTITY):
            ui = _render(state, ORDERS)
            ui.tile_clicks[_tile(ORDERS, strategy)]()
            assert not ui.open
        assert state.get_edited_target_ddl("app.orders") is None


# ---------------------------------------------------------------------------
# A mismatch is named before the load
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("column", "referenced", "match"), [
    ("bigint", "bigint", True),
    ("int", "bigint", True),
    ("bigint", "decimal(20,0)", True),
    ("numeric(20,0)", "numeric", True),
    ("decimal(20,0)", "bigint", False),
    ("numeric", "integer", False),
    ("boolean", "bigint", False),
    ("text", "bigint", False),
    ("character varying(20)", "text", True),
    ("char(3)", "varchar(3)", True),
    ("timestamptz", "timestamp without time zone", True),
    ("uuid", "text", False),
    ("shop.price", "bigint", True),  # a domain: not judged
])
def test_which_types_a_foreign_key_can_join(column, referenced, match) -> None:
    assert foreign_key_types_match(column, referenced) is match


def _key(column_type="decimal(20,0)", referenced_type="bigint", **kw) -> ForeignKeyColumns:
    return ForeignKeyColumns(
        table="app.orders", column="user_id", column_type=column_type,
        referenced_table="app.users", referenced_column="id", referenced_type=referenced_type,
        **kw)


def test_the_check_fails_on_the_ddl_and_warns_on_an_older_target() -> None:
    both = "`app.orders.user_id` is {}, but `app.users.id`, which it references, is bigint"
    (row,) = check_foreign_key_types([_key()], {})
    assert row.check_id is PrerequisiteCheckId.FOREIGN_KEY_TYPES
    assert row.status is PrerequisiteStatus.FAIL and row.required and row.target == "app.orders"
    assert both.format("decimal(20,0)") in row.detail
    assert "change `user_id` to bigint" in row.remediation
    # The one way to leave a key out: its statement is read-only in Schema Conversion.
    assert "turn off Preserve foreign keys" in row.remediation
    assert "ALTER TABLE" not in row.remediation

    # The DDL agrees, but app.orders was not applied again after the choice.
    held = {"app.orders": {"user_id": "numeric"}, "app.users": {"id": "bigint"}}
    (row,) = check_foreign_key_types([_key("bigint")], held)
    assert row.status is PrerequisiteStatus.WARN and not row.required
    assert row.detail.startswith("On the target, " + both.format("numeric"))
    # Only the table whose type is old, and in time for the load.
    assert row.remediation.startswith("Apply `app.orders` again with Replace in Step 2")
    assert "before the load, or choose Drop & reload" in row.remediation
    assert "app.users" not in row.remediation

    # No row when the target agrees, or does not hold the tables yet.
    held["app.orders"]["user_id"] = "bigint"
    assert check_foreign_key_types([_key("bigint")], held) == []
    assert check_foreign_key_types([_key("bigint")], {}) == []
    # A parent this run does not load is judged by the target alone.
    assert check_foreign_key_types([_key(not_loaded="app.users")], {}) == []


def test_a_table_outside_the_run_is_loaded_again_not_only_replaced() -> None:
    # FAILS WITHOUT THE FIX: "Apply app.orders, app.users again with Replace" emptied the
    # child of an earlier run, which this one does not load.
    held = {"app.orders": {"user_id": "numeric"}, "app.users": {"id": "bigint"}}
    (row,) = check_foreign_key_types([_key("bigint", not_loaded="app.orders")], held)
    assert row.status is PrerequisiteStatus.WARN
    assert row.remediation == (
        "This run does not load `app.orders`. Select it too and load it with Drop & reload: "
        "Replace alone leaves it empty.")
    # Its DDL has the old type as well: that is changed first.
    (row,) = check_foreign_key_types([_key(not_loaded="app.orders")], held)
    assert row.remediation.startswith(
        "In Step 2 (Schema Conversion), edit the target DDL of `app.orders`: change `user_id` "
        "to bigint. This run does not load `app.orders`.")


def test_which_table_of_a_key_is_outside_the_run() -> None:
    applied = _applied(SchemaConversionState(), [USERS, ORDERS])
    for tables, expected in ((["app.users"], "app.orders"), (["app.orders"], "app.users"),
                             (["app.users", "app.orders"], None)):
        (key,) = [k for k in foreign_key_columns(applied, tables) if k.table == "app.orders"]
        assert key.not_loaded == expected


def test_the_prerequisite_report_blocks_the_load() -> None:
    from dsql_migrator.core.models import PrerequisiteCheckRequest
    from dsql_migrator.core.prerequisites import PrerequisiteChecker
    from dsql_migrator.ui.data_migration._models import _PREREQ_CATEGORY_BY_CHECK
    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget

    asked: list = []

    class _Target(_FakeTarget):
        def column_types(self, columns):
            asked.append(dict(columns))
            return {}

    def _report(keys):
        names = {"app.users", "app.orders"}
        return PrerequisiteChecker(
            source_probe=_FakeSource(), target_probe=_Target(existing=names),
            msk_probe=_FakeMsk(),
        ).check(
            PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=sorted(names)),
            tables=[USERS, ORDERS], foreign_keys=keys)

    assert _report([_key("bigint")]).can_proceed
    assert asked == [{"app.orders": ["user_id"], "app.users": ["id"]}]
    report = _report([_key()])
    assert not report.can_proceed
    assert [r.check_id for r in report.results if r.status is PrerequisiteStatus.FAIL] == [
        PrerequisiteCheckId.FOREIGN_KEY_TYPES]
    assert PrerequisiteCheckId.FOREIGN_KEY_TYPES in _PREREQ_CATEGORY_BY_CHECK


def test_only_the_foreign_keys_the_migration_adds_are_judged() -> None:
    state = SchemaConversionState()
    _edited_orders(state)
    _choose(state, IDENTITY)
    names = [t.name for t in SCHEMA]
    assert _mismatches(_applied(state, SCHEMA), SCHEMA)
    # Preserve foreign keys off, or the key's ALTER TABLE removed: nothing is added.
    assert foreign_key_columns(_applied(state, SCHEMA, preserve_foreign_keys=False), names) == []
    script = state.get_edited_target_ddl("app.orders")
    state.set_edited_target_ddl("app.orders", script[: script.index("ALTER TABLE")])
    assert _mismatches(_applied(state, SCHEMA), SCHEMA) == []


def _load_screen(monkeypatch, scripts):
    """The REAL Data Migration screen over ``SCHEMA`` with ``scripts`` stored; its Start
    callback, and the runs it submitted."""
    import sys
    import types

    from dsql_migrator.core.models import (
        AssessmentReport,
        SourceConnectionConfig,
        TableSelection,
        TargetConnectionConfig,
        TargetInventory,
    )
    from dsql_migrator.ui import data_migration as dm
    from dsql_migrator.ui.data_migration import DataMigrationStore, MigrationType
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from tests.test_g25_wire_r6b import _Jobs, _record_new_start_point_runs, _step_callbacks
    from tests.test_ui_data_migration import _ScreenUi

    class _Run:
        @staticmethod
        async def io_bound(fn, *a, **k):
            return fn(*a, **k)

    fake = types.ModuleType("nicegui")
    fake.ui, fake.run = _ScreenUi(), _Run
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    sessions = SessionStore()
    session = sessions.get_or_create("s1")
    session.set_source(SourceConnectionConfig(host="h", database="app", username="u"), None)
    session.set_target(
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    session.set_migration_type(MigrationType.FULL_LOAD_ONLY)
    evals = EvaluationStore()
    evals.get_or_create("s1").set_result(EvaluationResult(
        inventory=SourceInventory(tables=SCHEMA), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(schemas=[]), target_conflicts=[]))
    convs = SchemaConversionStore()
    conv = convs.get_or_create("s1")
    conv.generated_node_ids = [f"table:{t.name}" for t in SCHEMA]
    conv.edited_target_ddls = dict(scripts)
    migrations = DataMigrationStore()
    state = migrations.get_or_create("s1")
    state.bind_session(session)
    state.set_selection(TableSelection(selected_tables=[t.name for t in SCHEMA]))
    built: list = []
    content, _header = dm.build_data_migration_screen(
        sessions, "s1", job_manager=_Jobs({}), eval_store=evals, migration_store=migrations,
        conv_store=convs,
        migrator_factory=lambda inputs: built.append(inputs) or SimpleNamespace())
    runs = _record_new_start_point_runs(monkeypatch)
    screen = SimpleNamespace(content=content)
    return state, runs, built, _step_callbacks(monkeypatch, screen)["start_full_load"]


def test_the_load_does_not_start_on_a_mismatch(monkeypatch) -> None:
    # The DDL can change after the prerequisite checks passed.
    conv = SchemaConversionState()
    _edited_orders(conv)
    _choose(conv, IDENTITY)
    state, runs, built, start = _load_screen(monkeypatch, conv.edited_target_ddls)
    start()
    assert built == [] and runs == []
    assert "The load did not start: `app.orders.user_id` is decimal, but `app.users.id`" in (
        state.error or "")
    assert "turn off Preserve foreign keys" in state.error and "ALTER TABLE" not in state.error


def test_the_load_starts_with_the_types_that_follow(monkeypatch) -> None:
    conv = SchemaConversionState()
    _choose(conv, IDENTITY)
    _state, _runs, built, start = _load_screen(monkeypatch, conv.edited_target_ddls)
    start()
    (inputs,) = built
    orders = inputs.table_conversions["app.orders"]
    assert _types(orders.target_ddl)["user_id"] == "bigint"


def test_full_load_cdc_and_validation_read_the_types_that_follow() -> None:
    """Each reads the applied DDL: the load's value specs (so a fraction is refused, as in the
    key itself), and the target types CDC and the CHECKSUM of Validation use."""
    from dsql_migrator.core.converter import parse_target_value_specs

    conv = SchemaConversionState()
    _choose(conv, IDENTITY)
    ddl = _applied(conv, SCHEMA)["app.orders"].target_ddl
    key, column = (parse_target_value_specs(ddl)[name] for name in ("id", "user_id"))
    assert key.kind == column.kind == "integral" and key.type_sql == column.type_sql


def test_a_refused_foreign_key_says_what_to_change() -> None:
    exc = RuntimeError('foreign key constraint "fk" cannot be implemented')
    exc.sqlstate = "42804"  # type: ignore[attr-defined]
    detail = _fk_failure_detail(exc, "ALTER TABLE a ADD CONSTRAINT fk ...", None)
    assert "give the referencing column the type of the column it references" in detail
    assert "SQLSTATE=42804" in detail and "apply it manually" not in detail


# ---------------------------------------------------------------------------
# Skip mode: a table left as it was, with a new index
# ---------------------------------------------------------------------------


def _apply(mode, *statuses):
    core = _FakeCoreApplier([ApplyResult(object_name="t", status=s) for s in statuses])
    applier = DsqlSchemaApplier(_target(), core_factory=lambda _t, _p: core)
    ddls = ('CREATE TABLE "t" ("id" INT PRIMARY KEY)', 'CREATE INDEX ASYNC "i" ON "t" ("id")',
            'CREATE INDEX ASYNC "j" ON "t" ("id")')
    return applier.apply_object("t", ddls[: len(statuses)], mode)


def test_skip_mode_says_the_table_was_left_as_it_was() -> None:
    # FAILS WITHOUT THE FIX: "Did not exist on the target; created new."
    from dsql_migrator.ui.schema_conversion_apply import (
        ApplyObject,
        ObjectApplyStatus,
        run_schema_apply,
    )

    outcome = _apply(ApplyMode.SKIP_IF_EXISTS, ApplyStatus.SKIPPED, ApplyStatus.CREATED,
                     ApplyStatus.SKIPPED)
    assert isinstance(outcome, NotedApplyOutcome)
    # Still CREATED: the target did change, and the screen reads it again.
    assert outcome.outcome is ApplyOutcome.CREATED
    applier = SimpleNamespace(apply_object=lambda *_a, **_k: outcome)
    (result,) = run_schema_apply(
        [ApplyObject(object_name="t", ddls=("CREATE TABLE t (id int)",))], applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False)
    assert result.status is ObjectApplyStatus.CREATED
    assert result.detail == (
        "The table already existed and was left unchanged; its missing index(es) were created. "
        "A change to the table's own DDL needs Replace.")

    created, skipped = ApplyStatus.CREATED, ApplyStatus.SKIPPED
    assert _apply(ApplyMode.SKIP_IF_EXISTS, created, created) is ApplyOutcome.CREATED
    assert _apply(ApplyMode.SKIP_IF_EXISTS, skipped, skipped) is ApplyOutcome.SKIPPED
    assert _apply(ApplyMode.REPLACE, created, created) is ApplyOutcome.CREATED


# ---------------------------------------------------------------------------
# The Schema Conversion screen: what counts as an edit, and Reset to generated
# ---------------------------------------------------------------------------


def _conversion_screen(monkeypatch, tables):
    """The REAL screen over ``tables``, all generated; ``render()`` draws it again and
    returns the labels and buttons."""
    import sys
    import types

    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import (
        AssessmentReport,
        SourceConnectionConfig,
        TargetConnectionConfig,
        TargetInventory,
    )
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_data_migration import _ScreenUi

    class _Ui(_ScreenUi):
        def button(self, text="", *_a, on_click=None, **_k):
            element = self._El(self)
            element.click = on_click
            element.on_click = lambda handler: setattr(element, "click", handler)
            self.buttons.append((str(text), element))
            return element

        def badge(self, text="", *_a, **_k):
            self.texts.append(str(text))
            return self._El(self)

    fake = types.ModuleType("nicegui")
    fake.run = SimpleNamespace()
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    sessions, evals, convs = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
    session = sessions.get_or_create("s1")
    session.set_source(SourceConnectionConfig(host="h", database="app"), None)
    session.set_target(
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    evals.get_or_create("s1").set_result(EvaluationResult(
        inventory=SourceInventory(tables=list(tables)), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(schemas=[]), target_conflicts=[]))
    state = convs.get_or_create("s1")
    state.generated_node_ids = [f"table:{t.name}" for t in tables]

    def render() -> _Ui:
        fake.ui = _Ui()
        content, _runner = sc.build_schema_conversion_screen(
            sessions, "s1", job_manager=JobManager(), eval_store=evals, conv_store=convs)
        content(lambda: None)
        return fake.ui

    return state, render


def _buttons(ui, label) -> list:
    return [button for text, button in ui.buttons if text == label]


def test_only_the_users_own_edit_shows_as_edited_and_reset_realigns(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: a primary-key choice showed its table as Edited.
    state, render = _conversion_screen(monkeypatch, SCHEMA)
    _choose(state, IDENTITY)
    ui = render()
    assert "Edited" not in ui.texts and not _buttons(ui, "Reset to generated")

    script = state.get_edited_target_ddl("app.users")
    state.set_edited_target_ddl(
        "app.users", script + "\n\nCREATE INDEX ASYNC x ON app.users (id);")
    ui = render()
    assert ui.texts.count("Edited") == 1
    (reset,) = _buttons(ui, "Reset to generated")
    reset.click()
    # The key is back at its default (kept), and so are the columns that reference it.
    assert state.edited_target_ddls == {}
