# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the Step 2 (Schema Conversion) screen's NiceGUI-agnostic logic.

These cover the parts of the Schema Conversion screen that do not touch NiceGUI:

- Object tree assembly from the source inventory (Requirement 10.1).
- Source DDL vs converted target DDL preview pairing (Requirement 10.2) and the
  existence/conflict annotation (Requirement 10.3).
- The apply orchestration's Property 12 safety semantics: a destructive REPLACE
  is never applied without explicit confirmation, each statement is applied as a
  single DDL, OC001 conflicts are idempotently retried, per-object results are
  reported, and the apply path never touches the source (Requirements 10.4-10.8).
- Job-status -> step-status mapping and per-session state/store isolation.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.converter import (
    ConversionNoteKind,
    ConversionWarning,
    SchemaConversionResult,
    SchemaConverter,
    TableConversion,
)
from dsql_migrator.core.models import (
    ApplyResult,
    ApplyStatus,
    Classification,
    ColumnDef,
    ForeignKeyDef,
    IndexDef,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    TargetObjectKind,
    TargetRelation,
    TargetSchemaNode,
    ViewDef,
)
from dsql_migrator.core.occ import OCC_SQLSTATE
from dsql_migrator.ui.schema_conversion import (
    TABLE_PREFIX,
    TARGET_PREFIX,
    TRIGGER_PREFIX,
    ROUTINE_PREFIX,
    VIEW_PREFIX,
    ApplyMode,
    ApplyObject,
    ApplyOutcome,
    DsqlSchemaApplier,
    ObjectApplyError,
    ObjectApplyResult,
    ObjectApplyStatus,
    OccRetryingSchemaApplier,
    SchemaConversionState,
    SchemaConversionStore,
    DdlPreview,
    _apply_should_replace,
    _object_header_summary,
    _render_copy_ddl_button,
    _render_editable_target,
    applied_table_conversions,
    build_apply_objects,
    build_object_tree,
    build_table_preview,
    build_target_object_tree,
    generate_previews,
    job_status_to_step_status,
    override_apply_objects,
    preview_for_selection,    render_source_table_ddl,
    render_target_ddl,
    replace_confirmation_message,
    run_schema_apply,
    tables_not_dropped,
    schema_apply_is_complete,
    selected_object_names,
    split_sql_statements,
)
from dsql_migrator.ui.schema_conversion import (
    _render_pk_strategy_picker,
    build_composite_conversion,
    composite_leading_candidates,
    composite_leading_from_ddl,
    default_composite_leading,
)
from dsql_migrator.ui.schema_conversion import (
    CDC_APPLY_BLOCK_BODY,
    CDC_APPLY_BLOCK_HEADER,
    _cdc_apply_is_blocked,
)


# ---------------------------------------------------------------------------
# Fixtures / fakes
# ---------------------------------------------------------------------------


def test_generate_ddl_event_data_and_summary() -> None:
    from dsql_migrator.core.models import ObjectRef, ObjectType
    from dsql_migrator.ui.schema_conversion import (
        generate_ddl_event_data,
        generate_ddl_summary,
    )

    inv = SourceInventory(
        tables=[TableDef(name="orders"), TableDef(name="customers")],
        views=[ViewDef(name="v_sales", definition="SELECT 1")],
        triggers=[
            ObjectRef(name="t1", object_type=ObjectType.TRIGGER),
            ObjectRef(name="t2", object_type=ObjectType.TRIGGER),
        ],
        routines=[ObjectRef(name="r1", object_type=ObjectType.PROCEDURE)],
        events=[ObjectRef(name="e1", object_type=ObjectType.EVENT)],
    )
    # A trigger tick is not counted as "converted" (only table/view leaves are).
    node_ids = [
        f"{TABLE_PREFIX}orders",
        f"{VIEW_PREFIX}v_sales",
        f"{TRIGGER_PREFIX}t1",
    ]
    data = generate_ddl_event_data(node_ids, inv)
    assert data["converted"] == 2 and data["tables"] == 1 and data["views"] == 1
    assert data["triggers"] == 2 and data["routines"] == 1 and data["events"] == 1
    assert data["unsupported_routines"] == 0
    text = generate_ddl_summary(data)
    assert "generated target DDL for 2 objects" in text
    # It must be clear Generate is a preview, not an apply/migration to the target.
    assert "NOT applied to Aurora DSQL" in text
    assert "2 trigger(s)" in text and "1 stored routine(s)" in text
    # Not migrated by this tool -- never "Aurora DSQL doesn't support" -- with what to
    # do per kind: triggers and routines re-created by hand, events to a scheduler.
    assert "Not migrated by this tool: 2 trigger(s), 1 stored routine(s), 1 event(s)" in text
    assert "doesn't support" not in text
    assert (
        "(re-create the triggers and routines on Aurora DSQL by hand, a trigger only "
        "after the data load, at cut over for a CDC migration; move events to an external "
        "scheduler)"
    ) in text

    # No objects left out -> no "Not migrated" clause; singular grammar.
    solo = generate_ddl_event_data([f"{TABLE_PREFIX}orders"], SourceInventory(
        tables=[TableDef(name="orders")]
    ))
    solo_text = generate_ddl_summary(solo)
    assert "generated target DDL for 1 object " in solo_text
    assert "Not migrated" not in solo_text


def test_generate_ddl_summary_counts_a_postgres_aggregate_apart() -> None:
    """A PostgreSQL aggregate or window function is not re-created by hand (Aurora DSQL
    has no form for it, Evaluation grades it UNSUPPORTED), so the Generate event counts
    it apart from the routines and the summary says it has no Aurora DSQL form; with
    routines alone there is no trigger timing."""
    from dsql_migrator.core.models import ObjectRef, ObjectType
    from dsql_migrator.ui.schema_conversion import (
        generate_ddl_event_data,
        generate_ddl_summary,
    )

    inv = SourceInventory(
        tables=[TableDef(name="orders")],
        routines=[
            ObjectRef(name="app.f()", object_type=ObjectType.FUNCTION),
            ObjectRef(
                name="app.agg(integer)", object_type=ObjectType.FUNCTION,
                unsupported_kind="aggregate",
            ),
        ],
    )
    data = generate_ddl_event_data([f"{TABLE_PREFIX}orders"], inv)
    assert data["routines"] == 1 and data["unsupported_routines"] == 1
    text = generate_ddl_summary(data)
    assert (
        "Not migrated by this tool: 1 stored routine(s), 1 routine(s) with no Aurora "
        "DSQL form (re-create the routines on Aurora DSQL by hand; aggregates, window "
        "functions and routines in other languages have no Aurora DSQL form)"
    ) in text
    assert "trigger" not in text


def test_apply_event_data_and_summary() -> None:
    from dsql_migrator.ui.schema_conversion import apply_event_data, apply_event_summary
    from dsql_migrator.ui.schema_conversion_apply import (
        ObjectApplyResult,
        ObjectApplyStatus as S,
    )

    results = [
        ObjectApplyResult("orders", S.CREATED),
        ObjectApplyResult("customers", S.CREATED),
        ObjectApplyResult("legacy", S.SKIPPED),
        ObjectApplyResult("geo", S.FAILED, "spatial type unsupported"),
    ]
    data = apply_event_data(results)
    assert data == {
        "created": 2, "skipped": 1, "failed": 1, "total": 4, "failed_objects": ["geo"],
    }
    text = apply_event_summary(data)
    assert "3 of 4 objects applied" in text  # created + skipped
    assert "2 created, 1 skipped" in text
    assert "1 FAILED" in text and "geo" in text  # names the failed object

    # Clean run -> no FAILED clause, singular grammar.
    clean = apply_event_data([ObjectApplyResult("t", S.CREATED)])
    clean_text = apply_event_summary(clean)
    assert "1 of 1 object applied" in clean_text and "FAILED" not in clean_text


def _inventory() -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[
                    ColumnDef(name="id", mysql_type="int", nullable=False),
                    ColumnDef(name="customer_id", mysql_type="int", nullable=False),
                ],
                primary_key=["id"],
                indexes=[IndexDef(name="idx_customer", columns=["customer_id"])],
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_customer",
                        columns=["customer_id"],
                        referenced_table="customers",
                        referenced_columns=["id"],
                    )
                ],
            ),
            TableDef(
                name="customers",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            ),
        ],
        views=[ViewDef(name="active_orders", definition="SELECT * FROM orders")],
    )


class _FakeApplier:
    """Records the objects it was asked to apply and returns canned outcomes."""

    def __init__(self, outcome: ApplyOutcome = ApplyOutcome.CREATED) -> None:
        self.outcome = outcome
        self.calls: list[tuple[str, tuple[str, ...], ApplyMode]] = []

    def apply_object(self, object_name, ddls, on_conflict):
        self.calls.append((object_name, tuple(ddls), on_conflict))
        return self.outcome


class _FakeExecutor:
    """A target-only DDL executor recording every statement it runs.

    ``exists`` lists object names already present on the target. ``fail_once_on``
    maps a statement substring to a remaining count of OC001 conflicts to raise
    before succeeding (to exercise idempotent retry).
    """

    def __init__(
        self,
        *,
        exists: tuple[str, ...] = (),
        fail_once_on: dict[str, int] | None = None,
        hard_fail_on: str | None = None,
    ) -> None:
        self.exists = set(exists)
        self.fail_remaining = dict(fail_once_on or {})
        self.hard_fail_on = hard_fail_on
        self.executed: list[str] = []
        self.dropped: list[str] = []
        self.exists_calls: list[str] = []

    def object_exists(self, object_name: str) -> bool:
        self.exists_calls.append(object_name)
        return object_name in self.exists

    def execute_ddl(self, ddl: str) -> None:
        if self.hard_fail_on is not None and self.hard_fail_on in ddl:
            raise RuntimeError("permission denied")
        for needle, remaining in list(self.fail_remaining.items()):
            if needle in ddl and remaining > 0:
                self.fail_remaining[needle] = remaining - 1
                raise _OccConflict()
        self.executed.append(ddl)

    def drop_object(self, object_name: str) -> None:
        self.dropped.append(object_name)


class _OccConflict(Exception):
    """A fake OC001 (SQLSTATE 40001) serialization conflict."""

    sqlstate = OCC_SQLSTATE


def _no_sleep(_seconds: float) -> None:
    """Sleep stub so retry tests never wait."""


def _no_jitter() -> float:
    """Deterministic jitter stub."""
    return 0.0


def _converted():
    return SchemaConverter().convert(_inventory())


# ---------------------------------------------------------------------------
# Object tree assembly (Requirement 10.1)
# ---------------------------------------------------------------------------


def test_build_object_tree_groups_tables_and_views() -> None:
    tree = build_object_tree(_inventory(), schema_label="app")

    assert len(tree) == 1
    schema = tree[0]
    assert schema["id"] == "schema:app"
    categories = {child["id"]: child for child in schema["children"]}
    assert "category:tables:app" in categories
    assert "category:views:app" in categories

    table_ids = {node["id"] for node in categories["category:tables:app"]["children"]}
    assert table_ids == {f"{TABLE_PREFIX}orders", f"{TABLE_PREFIX}customers"}
    view_ids = {node["id"] for node in categories["category:views:app"]["children"]}
    assert view_ids == {f"{VIEW_PREFIX}active_orders"}


def test_build_object_tree_groups_by_schema_for_qualified_names() -> None:
    # Cluster-wide introspection qualifies names as "database.object"; the tree
    # groups them under separate schema nodes with short object labels.
    inventory = SourceInventory(
        tables=[
            TableDef(name="shop.orders", primary_key=["id"]),
            TableDef(name="billing.invoices", primary_key=["id"]),
        ]
    )
    tree = build_object_tree(inventory)
    schema_ids = {node["id"] for node in tree}
    assert schema_ids == {"schema:shop", "schema:billing"}
    shop = next(n for n in tree if n["id"] == "schema:shop")
    shop_tables = shop["children"][0]["children"]
    assert shop_tables[0]["id"] == f"{TABLE_PREFIX}shop.orders"
    # The label shows the short (unqualified) object name.
    assert shop_tables[0]["label"] == "orders"


def test_generate_previews_only_for_ticked_tables_and_views() -> None:
    inventory = _inventory()
    result = SchemaConverter().convert(inventory)
    node_ids = [
        "schema:app",  # ignored (not an object leaf)
        "category:tables:app",  # ignored
        f"{TABLE_PREFIX}orders",  # -> table preview
        f"{VIEW_PREFIX}active_orders",  # -> view preview
        f"{TRIGGER_PREFIX}some_trigger",  # ignored (not previewable)
    ]
    previews = generate_previews(node_ids, inventory, result)
    names = [preview.object_name for preview in previews]
    assert names == ["orders", "active_orders"]


def test_build_object_tree_table_leaves_carry_pk_indicator_metadata() -> None:
    # Each table leaf carries has_pk + a "header": "table" hook so the source
    # browser's header-table slot can show a PK indicator. Views (and other
    # object kinds) are not tables and do not carry these keys.
    inventory = SourceInventory(
        tables=[
            TableDef(name="orders", primary_key=["id"]),
            TableDef(name="audit_log", primary_key=[]),  # no PK
        ],
        views=[ViewDef(name="active_orders", definition="SELECT 1")],
    )
    tree = build_object_tree(inventory, schema_label="app")
    categories = {child["id"]: child for child in tree[0]["children"]}
    tables = {n["id"]: n for n in categories["category:tables:app"]["children"]}
    assert tables[f"{TABLE_PREFIX}orders"]["has_pk"] is True
    assert tables[f"{TABLE_PREFIX}orders"]["header"] == "table"
    assert tables[f"{TABLE_PREFIX}audit_log"]["has_pk"] is False
    # A view leaf is not a table -> no PK hook on it.
    views = categories["category:views:app"]["children"]
    assert all("header" not in v and "has_pk" not in v for v in views)


def test_build_object_tree_annotates_existing_target_objects() -> None:
    tree = build_object_tree(_inventory(), existing_objects=["orders"])
    tables = tree[0]["children"][0]["children"]
    orders = next(node for node in tables if node["id"] == f"{TABLE_PREFIX}orders")
    customers = next(
        node for node in tables if node["id"] == f"{TABLE_PREFIX}customers"
    )
    assert "exists on target" in orders["label"]
    assert "exists on target" not in customers["label"]


# ---------------------------------------------------------------------------
# Source vs target DDL diff (Requirement 10.2)
# ---------------------------------------------------------------------------


class _CopyUi:
    """Minimal NiceGUI double capturing the copy button's click handler + effects."""

    class _Clipboard:
        def __init__(self, fail: bool = False) -> None:
            self.written: list[str] = []
            self._fail = fail

        def write(self, text: str) -> None:
            if self._fail:
                raise RuntimeError("clipboard unavailable")
            self.written.append(text)

    class _Btn:
        def props(self, *_a, **_k):
            return self

        def tooltip(self, *_a, **_k):
            return self

    def __init__(self, *, clipboard_fails: bool = False) -> None:
        self.clipboard = _CopyUi._Clipboard(fail=clipboard_fails)
        self.on_click = None
        self.notifications: list[tuple[str, str]] = []

    def button(self, *, on_click=None, **_k):
        self.on_click = on_click
        return _CopyUi._Btn()

    def notify(self, message, *, type="info", **_k):  # noqa: A002 - mirror ui.notify
        self.notifications.append((message, type))


def test_copy_ddl_button_writes_text_and_confirms() -> None:
    ui = _CopyUi()
    _render_copy_ddl_button(ui, "CREATE TABLE t (id INT);", label="Target DDL")
    assert ui.on_click is not None
    ui.on_click()  # simulate the click
    assert ui.clipboard.written == ["CREATE TABLE t (id INT);"]
    assert ui.notifications == [("Target DDL copied.", "positive")]


def test_copy_ddl_button_reads_a_callable_at_click_time() -> None:
    """The editor's Copy must reflect the user's typing, not the DDL at build time.

    In Edit mode the header captured ``current`` -- the DDL when the editor was built -- so
    after typing, Copy handed back the pre-edit text (with a positive "copied" toast) while
    Apply sent the edited text: copy and apply disagreeing on the same button row. A callable
    read at click time fixes it.
    """
    buffer = {"ddl": "CREATE TABLE t (id INT);"}
    ui = _CopyUi()
    _render_copy_ddl_button(ui, lambda: buffer["ddl"], label="Target DDL")

    # The user types; the buffer changes AFTER the button was rendered.
    buffer["ddl"] = "CREATE TABLE t (id INT); -- edited"
    ui.on_click()
    assert ui.clipboard.written == ["CREATE TABLE t (id INT); -- edited"], ui.clipboard.written


def test_edit_mode_copy_passes_a_live_buffer_reader_not_a_string() -> None:
    """The edit header must hand Copy a callable over the buffer, not a build-time string.

    Pairs with test_copy_ddl_button_reads_a_callable_at_click_time (which proves the button
    honours a callable); this proves the edit branch actually passes one.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion

    editing = inspect.getsource(schema_conversion._render_editable_target).split(
        "else:", 1
    )[1]
    assert "copy_ddl=lambda:" in editing, editing[:600]
    assert "get_edited_target_ddl(preview.object_name)" in editing
    # NOT the stale build-time string.
    assert "copy_ddl=current" not in editing


def test_copy_ddl_button_falls_back_when_clipboard_unavailable() -> None:
    ui = _CopyUi(clipboard_fails=True)
    _render_copy_ddl_button(ui, "CREATE TABLE t (id INT);", label="Source DDL")
    ui.on_click()
    # No crash; a calm info toast tells the user to copy from the block instead.
    assert ui.clipboard.written == []
    assert ui.notifications[0][1] == "info"
    assert "source ddl" in ui.notifications[0][0].lower()


# ---------------------------------------------------------------------------
# DDL preview pairing (Requirements 10.2, 10.3)
# ---------------------------------------------------------------------------


def test_render_source_table_ddl_includes_pk_index_and_fk() -> None:
    table = _inventory().tables[0]
    ddl = render_source_table_ddl(table)
    assert "CREATE TABLE `orders`" in ddl
    assert "PRIMARY KEY (`id`)" in ddl
    assert "KEY `idx_customer`" in ddl
    assert "FOREIGN KEY (`customer_id`)" in ddl


def test_render_source_table_ddl_postgres_uses_pg_syntax_not_mysql() -> None:
    # For a PostgreSQL source, the "Source — PostgreSQL" pane must render PG syntax
    # (double-quoted identifiers, exact PG types, CREATE INDEX not MySQL `KEY`, no
    # backticks/AUTO_INCREMENT), matching its label + highlight.
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef

    table = TableDef(
        name="public.users",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="tags", mysql_type="text[]"),
            ColumnDef(name="created", mysql_type="timestamp with time zone",
                      default="now()"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_created", columns=["created"], unique=False)],
    )
    ddl = render_source_table_ddl(table, source_type=SourceType.POSTGRES)
    assert "`" not in ddl  # no MySQL backticks
    assert 'CREATE TABLE "public"."users"' in ddl
    assert '"tags" text[]' in ddl
    assert "DEFAULT now()" in ddl
    assert 'PRIMARY KEY ("id")' in ddl
    assert 'CREATE INDEX "idx_created"' in ddl  # PG index, not `KEY`
    assert "AUTO_INCREMENT" not in ddl


def test_render_source_view_ddl_postgres_preserves_pg_syntax() -> None:
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl
    from dsql_migrator.core.models import ViewDef

    view = ViewDef(
        name="public.active",
        definition="CREATE VIEW public.active AS SELECT id FROM users WHERE name ILIKE 'a%'",
    )
    rendered = render_source_view_ddl(view, source_type=SourceType.POSTGRES)
    # The true source text, never re-rendered (no MySQL backticks, no sqlglot round trip).
    assert rendered == view.definition


def test_render_target_ddl_emits_async_index_and_post_load_foreign_key() -> None:
    conversion = _converted().tables[0]
    target = render_target_ddl(conversion)
    assert "CREATE INDEX ASYNC" in target
    # Aurora DSQL enforces FKs now: the preview shows the FK as a post-load
    # ALTER TABLE ... ADD CONSTRAINT (not inlined in CREATE TABLE).
    assert "CREATE TABLE" in target and "FOREIGN KEY" not in target.split("ALTER TABLE")[0]
    assert 'ALTER TABLE "orders" ADD CONSTRAINT "fk_customer" FOREIGN KEY' in target


def test_build_table_preview_pairs_source_and_target() -> None:
    table = _inventory().tables[0]
    conversion = _converted().tables[0]
    preview = build_table_preview(table, conversion, exists_on_target=True)
    assert preview.object_name == "orders"
    assert "CREATE TABLE `orders`" in preview.source_ddl
    assert '"orders"' in preview.target_ddl
    assert preview.exists_on_target is True
    # The removed foreign key is surfaced as a conversion warning (Property 6).
    assert any("Foreign key" in w.message for w in preview.warnings)


def test_preview_for_selection_resolves_table_and_existence() -> None:
    inventory = _inventory()
    result = _converted()

    class _Existing:
        def object_exists(self, name: str) -> bool:
            return name == "orders"

    preview = preview_for_selection(
        f"{TABLE_PREFIX}orders", inventory, result, existence_checker=_Existing()
    )
    assert preview is not None
    assert preview.object_name == "orders"
    assert preview.exists_on_target is True


def test_preview_for_selection_handles_view_and_unknown_nodes() -> None:
    inventory = _inventory()
    result = _converted()

    view_preview = preview_for_selection(
        f"{VIEW_PREFIX}active_orders", inventory, result
    )
    assert view_preview is not None
    # Views are now auto-converted to a PostgreSQL CREATE VIEW (editable/applyable).
    assert "CREATE VIEW" in view_preview.target_ddl
    assert view_preview.exists_on_target is None

    assert preview_for_selection(None, inventory, result) is None
    assert preview_for_selection("category:tables", inventory, result) is None


# ---------------------------------------------------------------------------
# Apply orchestration -- Property 12 safety semantics
# ---------------------------------------------------------------------------


def test_build_apply_objects_one_per_table_with_single_ddls() -> None:
    objects = build_apply_objects(_converted())
    names = [obj.object_name for obj in objects]
    # Tables first, then auto-converted views (applied after the tables).
    assert names == ["orders", "customers", "active_orders"]
    orders = objects[0]
    # CREATE TABLE plus one CREATE INDEX ASYNC, each a single statement.
    assert len(orders.ddls) == 2
    assert orders.ddls[0].strip().lower().startswith("create table")
    assert "CREATE INDEX ASYNC" in orders.ddls[1]
    # The view is a single CREATE VIEW statement.
    view_obj = objects[2]
    assert len(view_obj.ddls) == 1
    assert view_obj.ddls[0].strip().lower().startswith("create view")


def test_override_apply_objects_uses_edited_ddl_split_into_statements() -> None:
    objects = build_apply_objects(_converted())
    edited = {
        "orders": 'CREATE TABLE "orders" (id uuid PRIMARY KEY);\n'
        'CREATE INDEX ASYNC ix ON "orders" (id);'
    }
    overridden = override_apply_objects(objects, edited)

    # Names and order are preserved; only "orders" is replaced by the edit.
    assert [o.object_name for o in overridden] == ["orders", "customers", "active_orders"]
    orders = overridden[0]
    assert orders.ddls == (
        'CREATE TABLE "orders" (id uuid PRIMARY KEY)',
        'CREATE INDEX ASYNC ix ON "orders" (id)',
    )
    # The untouched object keeps its deterministic DDL.
    assert overridden[1].ddls == objects[1].ddls


def test_override_apply_objects_ignores_objects_without_edits() -> None:
    objects = build_apply_objects(_converted())
    assert override_apply_objects(objects, {}) == objects


def test_override_apply_objects_blank_edit_keeps_generated_ddl() -> None:
    objects = build_apply_objects(_converted())
    # A blank/whitespace edit must not silently apply nothing for the object.
    overridden = override_apply_objects(objects, {"orders": "   \n  "})
    assert overridden[0].ddls == objects[0].ddls


def test_override_apply_objects_defers_edited_preserved_foreign_key() -> None:
    # Regression: editing a table that has a preserved FK (e.g. changing its PK to
    # a composite key) leaves the rendered post-load "ALTER TABLE ... ADD CONSTRAINT
    # ... FOREIGN KEY" line in the edited script. Schema Apply must NOT send that
    # ALTER to the CREATE-only applier parser (SchemaApplyError); it belongs to the
    # post-load FK pass, exactly as build_apply_objects omits foreign_key_ddls.
    from dsql_migrator.core.schema_applier import parse_create_object

    edited = {
        "orders": (
            'CREATE TABLE "orders" ("user_id" integer, "id" integer, '
            '"customer_id" integer, PRIMARY KEY ("user_id", "id"));\n'
            'CREATE INDEX ASYNC ix_orders_customer ON "orders" ("customer_id");\n'
            'ALTER TABLE "orders" ADD CONSTRAINT "fk_customer" '
            'FOREIGN KEY ("customer_id") REFERENCES "customers" ("id") NOT VALID;'
        )
    }
    overridden = override_apply_objects(build_apply_objects(_converted()), edited)
    orders = next(o for o in overridden if o.object_name == "orders")

    # (1) The edited CREATE TABLE + its index are the apply unit; the FK ALTER is
    #     excluded, and every remaining statement parses as an applicable CREATE
    #     (so run_schema_apply/the applier never raises SchemaApplyError on it).
    assert orders.ddls == (
        'CREATE TABLE "orders" ("user_id" integer, "id" integer, '
        '"customer_id" integer, PRIMARY KEY ("user_id", "id"))',
        'CREATE INDEX ASYNC ix_orders_customer ON "orders" ("customer_id")',
    )
    assert not any("ALTER TABLE" in ddl.upper() for ddl in orders.ddls)
    for ddl in orders.ddls:
        parse_create_object(ddl)  # must not raise SchemaApplyError

    # (2) The FK is routed to the post-load pass (applied_table_conversions), not
    #     dropped: the edited ADD CONSTRAINT is honored there.
    applied = applied_table_conversions(_converted(), edited)
    assert applied["orders"].foreign_key_ddls
    assert 'ADD CONSTRAINT "fk_customer"' in applied["orders"].foreign_key_ddls[0]

    # (3) Removing the FK line from the edited script drops it (never applied) --
    #     Schema Apply is still FK-free and the post-load pass adds nothing.
    edited_no_fk = {
        "orders": (
            'CREATE TABLE "orders" ("user_id" integer, "id" integer, '
            '"customer_id" integer, PRIMARY KEY ("user_id", "id"));\n'
            'CREATE INDEX ASYNC ix_orders_customer ON "orders" ("customer_id");'
        )
    }
    overridden_no_fk = override_apply_objects(
        build_apply_objects(_converted()), edited_no_fk
    )
    orders_no_fk = next(o for o in overridden_no_fk if o.object_name == "orders")
    assert not any("ALTER TABLE" in ddl.upper() for ddl in orders_no_fk.ddls)
    assert applied_table_conversions(_converted(), edited_no_fk)[
        "orders"
    ].foreign_key_ddls == []


def test_selected_object_names_strips_leaf_prefixes_and_ignores_groups() -> None:
    node_ids = [
        "schema:app",  # ignored (group)
        "category:tables:app",  # ignored (group)
        f"{TABLE_PREFIX}shop.orders",
        f"{VIEW_PREFIX}active_orders",
        f"{TRIGGER_PREFIX}audit_trg",
        f"{ROUTINE_PREFIX}calc_proc",
    ]
    assert selected_object_names(node_ids) == {
        "shop.orders",
        "active_orders",
        "audit_trg",
        "calc_proc",
    }


def test_selected_object_names_empty_for_no_object_leaves() -> None:
    assert selected_object_names(["schema:app", "category:views:app"]) == set()


class _FakeCoreApplier:
    """Records per-statement apply calls and returns canned core ApplyResults."""

    def __init__(self, results: list[ApplyResult]) -> None:
        self._results = list(results)
        self.calls: list[tuple[str, object, bool]] = []
        self.dropped: list[str] = []

    def apply(self, target_ddl, on_conflict, *, confirmed=False):  # noqa: ANN001
        self.calls.append((target_ddl, on_conflict, confirmed))
        return self._results.pop(0)

    def drop(self, target_ddl) -> None:  # noqa: ANN001
        self.dropped.append(target_ddl)


def _target() -> TargetConnectionConfig:
    return TargetConnectionConfig(cluster_endpoint="c.dsql.aws", region="us-east-1")


def test_dsql_applier_reports_created_when_any_statement_created() -> None:
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="orders", status=ApplyStatus.CREATED),
            ApplyResult(object_name="orders", status=ApplyStatus.CREATED),
        ]
    )
    applier = DsqlSchemaApplier(
        _target(), core_factory=lambda target, profile: core
    )

    outcome = applier.apply_object(
        "orders", ("CREATE TABLE ...", "CREATE INDEX ASYNC ..."), ApplyMode.SKIP_IF_EXISTS
    )

    assert outcome is ApplyOutcome.CREATED
    # Each statement applied individually, with confirmation forwarded as True.
    assert len(core.calls) == 2
    assert all(call[2] is True for call in core.calls)


def test_dsql_applier_reports_skipped_when_all_statements_skipped() -> None:
    core = _FakeCoreApplier(
        [ApplyResult(object_name="orders", status=ApplyStatus.SKIPPED)]
    )
    applier = DsqlSchemaApplier(
        _target(), core_factory=lambda target, profile: core
    )

    outcome = applier.apply_object(
        "orders", ("CREATE TABLE ...",), ApplyMode.SKIP_IF_EXISTS
    )

    assert outcome is ApplyOutcome.SKIPPED


def test_dsql_applier_raises_on_failed_statement() -> None:
    core = _FakeCoreApplier(
        [
            ApplyResult(
                object_name="orders",
                status=ApplyStatus.FAILED,
                detail="target rejected the DDL",
            )
        ]
    )
    applier = DsqlSchemaApplier(
        _target(), core_factory=lambda target, profile: core
    )

    with pytest.raises(RuntimeError, match="target rejected the DDL"):
        applier.apply_object(
            "orders", ("CREATE TABLE ...",), ApplyMode.SKIP_IF_EXISTS
        )


def test_dsql_applier_maps_replace_mode_to_core_enum() -> None:
    core = _FakeCoreApplier(
        [ApplyResult(object_name="orders", status=ApplyStatus.CREATED)]
    )
    applier = DsqlSchemaApplier(
        _target(), core_factory=lambda target, profile: core
    )

    applier.apply_object("orders", ("CREATE TABLE ...",), ApplyMode.REPLACE)

    # The screen's ApplyMode IS core's (one enum, re-exported), so the mode the user chose
    # reaches the core applier as the same member -- the `is` tests there hold.
    assert core.calls[0][1] is ApplyMode.REPLACE


def test_the_ui_apply_mode_is_the_core_enum() -> None:
    """``ApplyMode`` was defined twice with the same members; ``mode is ApplyMode.REPLACE``
    between the two classes was silently False. The UI modules now re-export core's."""
    from dsql_migrator.core import models
    from dsql_migrator.ui import (
        schema_conversion,
        schema_conversion_apply,
        schema_conversion_report,
    )

    assert schema_conversion_apply.ApplyMode is models.ApplyMode
    assert schema_conversion.ApplyMode is models.ApplyMode
    assert schema_conversion_report.ApplyMode is models.ApplyMode
    assert schema_conversion_apply.ApplyMode.REPLACE is models.ApplyMode.REPLACE


def test_dsql_applier_drop_delegates_to_core_applier() -> None:
    core = _FakeCoreApplier([])
    applier = DsqlSchemaApplier(
        _target(), core_factory=lambda target, profile: core
    )

    applier.drop("CREATE VIEW v AS SELECT 1")

    assert core.dropped == ["CREATE VIEW v AS SELECT 1"]


_CREATE_CATEGORIES = 'CREATE TABLE "categories" ("id" uuid PRIMARY KEY)'
_CREATE_IDX_PARENT = (
    'CREATE INDEX ASYNC "idx_cat_parent" ON "categories" ("parent_id")'
)
_CREATE_IDX_NAME = 'CREATE INDEX ASYNC "idx_cat_name" ON "categories" ("name")'


def test_dsql_applier_reports_each_statement_on_failure() -> None:
    """A failure carries every statement's result, not only the first failure."""
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="categories", status=ApplyStatus.CREATED),
            ApplyResult(
                object_name="idx_cat_parent",
                status=ApplyStatus.FAILED,
                detail='Apply failed: relation "idx_cat_parent" already exists',
            ),
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)

    with pytest.raises(ObjectApplyError) as excinfo:
        applier.apply_object(
            "categories",
            (_CREATE_CATEGORIES, _CREATE_IDX_PARENT),
            ApplyMode.SKIP_IF_EXISTS,
        )

    error = excinfo.value
    assert [s.status for s in error.statements] == [
        ObjectApplyStatus.CREATED,
        ObjectApplyStatus.FAILED,
    ]
    summary = str(error)
    assert "TABLE categories: created" in summary
    assert "INDEX idx_cat_parent: failed" in summary
    # The redundant "Apply failed:" prefix is stripped from the reason.
    assert 'relation "idx_cat_parent" already exists' in summary
    assert "Apply failed:" not in summary
    # Both statements were attempted (the table succeeded, the index failed).
    assert len(core.calls) == 2


_OK = ApplyResult(object_name="x", status=ApplyStatus.CREATED)
_FAILED = ApplyResult(object_name="x", status=ApplyStatus.FAILED, detail="boom")
_REFUSED = _FAILED.model_copy(update={"drop_refused": True})


@pytest.mark.parametrize(
    ("results", "kept"),
    [
        (RuntimeError("the login has expired"), True),
        ([_FAILED], True),
        ([_OK, _REFUSED], True),
        ([_OK, _FAILED], False),
        ([_OK, _OK, _FAILED], False),
        ([_OK, _OK, _OK], False),
    ],
    ids=["catalog not read", "schema failed", "drop refused", "drop or create failed",
         "index failed", "replaced"],
)
def test_a_replace_tells_which_tables_it_did_not_drop(results, kept) -> None:
    def core(_target, _profile):
        if isinstance(results, Exception):
            raise results
        return _FakeCoreApplier(results)

    obj = ApplyObject(
        object_name="shop.categories",
        ddls=('CREATE SCHEMA IF NOT EXISTS "shop"',
              _CREATE_CATEGORIES.replace('"categories"', '"shop"."categories"'),
              _CREATE_IDX_PARENT))
    applied = run_schema_apply(
        [obj], applier=DsqlSchemaApplier(_target(), core_factory=core),
        mode=ApplyMode.REPLACE, confirmed=True)
    assert tables_not_dropped([obj], applied) == ({"shop.categories"} if kept else set())
    if isinstance(results, Exception):
        assert applied[0].detail == "RuntimeError: the login has expired"


def test_dsql_applier_aborts_indexes_when_table_fails() -> None:
    """A failed structural statement aborts its dependent index statements."""
    core = _FakeCoreApplier(
        [
            ApplyResult(
                object_name="categories",
                status=ApplyStatus.FAILED,
                detail="Apply failed: boom",
            )
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)

    with pytest.raises(ObjectApplyError) as excinfo:
        applier.apply_object(
            "categories",
            (_CREATE_CATEGORIES, _CREATE_IDX_PARENT),
            ApplyMode.SKIP_IF_EXISTS,
        )

    statuses = [s.status for s in excinfo.value.statements]
    assert statuses == [ObjectApplyStatus.FAILED, ObjectApplyStatus.FAILED]
    # The index DDL was never sent to the core applier (table is a prerequisite).
    assert len(core.calls) == 1
    assert "prerequisite" in excinfo.value.statements[1].detail.lower()


def test_dsql_applier_continues_after_index_failure() -> None:
    """An index failure does not stop the remaining sibling indexes."""
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="categories", status=ApplyStatus.CREATED),
            ApplyResult(
                object_name="idx_cat_parent",
                status=ApplyStatus.FAILED,
                detail="Apply failed: bad index",
            ),
            ApplyResult(object_name="idx_cat_name", status=ApplyStatus.CREATED),
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)

    with pytest.raises(ObjectApplyError) as excinfo:
        applier.apply_object(
            "categories",
            (_CREATE_CATEGORIES, _CREATE_IDX_PARENT, _CREATE_IDX_NAME),
            ApplyMode.SKIP_IF_EXISTS,
        )

    statuses = [s.status for s in excinfo.value.statements]
    assert statuses == [
        ObjectApplyStatus.CREATED,
        ObjectApplyStatus.FAILED,
        ObjectApplyStatus.CREATED,
    ]
    # All three statements were attempted.
    assert len(core.calls) == 3


def test_run_schema_apply_surfaces_per_statement_detail() -> None:
    """run_schema_apply reports the per-statement summary, no RuntimeError prefix."""
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="categories", status=ApplyStatus.SKIPPED),
            ApplyResult(
                object_name="idx_cat_parent",
                status=ApplyStatus.FAILED,
                detail='Apply failed: relation "idx_cat_parent" already exists',
            ),
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)
    objects = [
        ApplyObject(
            object_name="categories",
            ddls=(_CREATE_CATEGORIES, _CREATE_IDX_PARENT),
        )
    ]

    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False
    )

    assert len(results) == 1
    result = results[0]
    assert result.object_name == "categories"
    assert result.status is ObjectApplyStatus.FAILED
    assert "TABLE categories: skipped" in result.detail
    assert "INDEX idx_cat_parent: failed" in result.detail
    assert not result.detail.startswith("RuntimeError")


def test_apply_summary_rolls_up_created_skipped_failed() -> None:
    """The run-level "schema apply completed" summary counts and flags failures.

    The per-object apply lines were logged, but nothing rolled them up -- so a 45-object
    apply had no "42 of 45 applied, 3 failed" line the reader could see at a glance.
    """
    from dsql_migrator.ui.schema_conversion import _apply_summary

    results = [
        ObjectApplyResult(object_name="orders", status=ObjectApplyStatus.CREATED),
        ObjectApplyResult(object_name="customers", status=ObjectApplyStatus.SKIPPED),
        ObjectApplyResult(object_name="idx_x", status=ObjectApplyStatus.FAILED,
                          detail="already exists"),
    ]
    any_failed, detail = _apply_summary(results)
    assert any_failed is True  # -> the completed event is logged at FAILURE
    assert detail == "2 of 3 object(s) applied (1 created, 1 skipped), 1 failed"

    # An all-clean apply is not a failure.
    clean = [ObjectApplyResult(object_name="t", status=ObjectApplyStatus.CREATED)]
    any_failed2, detail2 = _apply_summary(clean)
    assert any_failed2 is False
    assert detail2 == "1 of 1 object(s) applied (1 created, 0 skipped), 0 failed"


def test_schema_apply_brackets_the_run_with_start_and_summary_events() -> None:
    # The apply work() logs a run-level "schema apply started" and "schema apply
    # completed" around the per-object stream (mirrors Full Load's run started/completed).
    import inspect

    from dsql_migrator.ui import schema_conversion as _sc

    src = inspect.getsource(_sc)
    assert '"schema apply started"' in src
    assert '"schema apply completed"' in src
    assert "_apply_summary(results)" in src  # summary drives the completed event


def test_edited_target_ddl_state_set_get_clear() -> None:
    state = SchemaConversionState()
    assert state.get_edited_target_ddl("orders") is None

    state.set_edited_target_ddl("orders", "CREATE TABLE x (id uuid PRIMARY KEY);")
    assert state.get_edited_target_ddl("orders") is not None
    assert "orders" in state.edited_target_ddls

    # A blank edit clears the override (revert to generated DDL).
    state.set_edited_target_ddl("orders", "   ")
    assert state.get_edited_target_ddl("orders") is None

    state.set_edited_target_ddl("orders", "CREATE TABLE x (id uuid PRIMARY KEY);")
    state.clear_edited_target_ddl("orders")
    assert state.get_edited_target_ddl("orders") is None


def test_reset_generation_clears_all_prior_analysis() -> None:
    state = SchemaConversionState()
    state.generated_node_ids = ["table:orders"]
    state.set_edited_target_ddl("orders", "CREATE TABLE x (id uuid PRIMARY KEY);")
    state.replace_confirmed = True
    state.job_id = "job-1"
    state.set_error("boom")

    state.reset_generation()

    # The Reset all button must wipe the generated DDL, edits, confirmation,
    # job linkage, and prior results/error so the screen is ready to run fresh.
    assert state.generated_node_ids is None
    assert state.edited_target_ddls == {}
    assert state.replace_confirmed is False
    assert state.job_id is None
    assert state.error is None
    assert state.apply_results is None


def test_run_schema_apply_reports_per_object_created() -> None:
    applier = _FakeApplier(ApplyOutcome.CREATED)
    objects = build_apply_objects(_converted())
    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False
    )

    assert [r.status for r in results] == [
        ObjectApplyStatus.CREATED,
        ObjectApplyStatus.CREATED,
        ObjectApplyStatus.CREATED,
    ]
    assert {r.object_name for r in results} == {"orders", "customers", "active_orders"}
    assert len(applier.calls) == 3


def test_run_schema_apply_skips_when_applier_returns_skipped() -> None:
    applier = _FakeApplier(ApplyOutcome.SKIPPED)
    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    assert all(r.status is ObjectApplyStatus.SKIPPED for r in results)


def test_unsupported_table_is_skipped_not_failed() -> None:
    # A table the converter could not auto-convert (e.g. MySQL spatial types) has a
    # comment placeholder as its target_ddl, not a CREATE. It must be reported
    # SKIPPED with the redesign reason and never sent to the applier (which would
    # otherwise raise a cryptic "target DDL must be a CREATE ..." SchemaApplyError).
    reason = (
        "Table app.typetest_spatial could not be auto-converted: it uses MySQL "
        "spatial column(s) (geom point) that Aurora DSQL does not support. "
        "Redesign it and reimplement manually on Aurora DSQL."
    )
    result = SchemaConversionResult(
        tables=[
            TableConversion(
                table="app.orders",
                target_ddl='CREATE TABLE "app"."orders" (id uuid PRIMARY KEY)',
            ),
            TableConversion(
                table="app.typetest_spatial",
                target_ddl=(
                    "-- Could not auto-convert table app.typetest_spatial for "
                    "Aurora DSQL; it uses MySQL spatial column(s) (geom point). "
                    "Redesign the table and reimplement it manually."
                ),
                warnings=[
                    ConversionWarning(
                        object_name="app.typetest_spatial",
                        classification=Classification.UNSUPPORTED,
                        message=reason,
                    )
                ],
            ),
        ]
    )

    objects = build_apply_objects(result)
    by_name = {o.object_name: o for o in objects}
    assert by_name["app.orders"].skip_reason is None
    assert by_name["app.typetest_spatial"].skip_reason == reason
    assert by_name["app.typetest_spatial"].ddls == ()

    applier = _FakeApplier(ApplyOutcome.CREATED)
    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False
    )
    by_res = {r.object_name: r for r in results}
    # The unsupported table is SKIPPED with the reason; the normal one is CREATED.
    assert by_res["app.typetest_spatial"].status is ObjectApplyStatus.SKIPPED
    assert by_res["app.typetest_spatial"].detail == reason
    assert by_res["app.orders"].status is ObjectApplyStatus.CREATED
    # The applier was never asked to apply the unsupported table.
    assert [call[0] for call in applier.calls] == ["app.orders"]


def test_replace_requires_confirmation_and_never_calls_applier() -> None:
    """Property 12: a destructive REPLACE must not apply without confirmation."""
    applier = _FakeApplier(ApplyOutcome.CREATED)
    objects = build_apply_objects(_converted())

    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.REPLACE, confirmed=False
    )

    assert applier.calls == []  # nothing was applied
    assert all(r.status is ObjectApplyStatus.SKIPPED for r in results)
    assert all("not confirmed" in r.detail for r in results)


# ---------------------------------------------------------------------------
# schema_apply_is_complete -- DONE-readiness (per-object inline apply)
# ---------------------------------------------------------------------------


def _res(name: str, status: ObjectApplyStatus) -> ObjectApplyResult:
    return ObjectApplyResult(object_name=name, status=status)


def test_schema_apply_complete_when_all_skipped() -> None:
    # The reported bug: every selected table already exists on target -> all
    # SKIPPED. The schema IS ready, so the step must be DONE (Next unlocks).
    names = ["orders", "customers"]
    results = [
        _res("orders", ObjectApplyStatus.SKIPPED),
        _res("customers", ObjectApplyStatus.SKIPPED),
    ]
    assert schema_apply_is_complete(names, results) is True


def test_schema_apply_complete_with_mixed_created_and_skipped() -> None:
    names = ["orders", "customers"]
    results = [
        _res("orders", ObjectApplyStatus.CREATED),
        _res("customers", ObjectApplyStatus.SKIPPED),
    ]
    assert schema_apply_is_complete(names, results) is True


def test_schema_apply_incomplete_when_any_failed() -> None:
    names = ["orders", "customers"]
    results = [
        _res("orders", ObjectApplyStatus.CREATED),
        _res("customers", ObjectApplyStatus.FAILED),
    ]
    assert schema_apply_is_complete(names, results) is False


def test_schema_apply_incomplete_when_object_has_no_result_yet() -> None:
    # Partial one-by-one apply: only 'orders' applied so far -> not DONE.
    names = ["orders", "customers"]
    results = [_res("orders", ObjectApplyStatus.SKIPPED)]
    assert schema_apply_is_complete(names, results) is False


def test_schema_apply_incomplete_with_no_applicable_or_no_results() -> None:
    assert schema_apply_is_complete([], [_res("x", ObjectApplyStatus.SKIPPED)]) is False
    assert schema_apply_is_complete(["orders"], None) is False
    assert schema_apply_is_complete(["orders"], []) is False


def test_confirmed_replace_applies_objects() -> None:
    applier = _FakeApplier(ApplyOutcome.CREATED)
    objects = build_apply_objects(_converted())

    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.REPLACE, confirmed=True
    )

    assert len(applier.calls) == 3
    assert all(call[2] is ApplyMode.REPLACE for call in applier.calls)
    assert all(r.status is ObjectApplyStatus.CREATED for r in results)


class _FakeApplierWithDrop(_FakeApplier):
    """A fake applier that also records the REPLACE pre-pass view drops."""

    def __init__(self, outcome: ApplyOutcome = ApplyOutcome.CREATED) -> None:
        super().__init__(outcome)
        self.dropped: list[str] = []

    def drop(self, target_ddl: str) -> None:
        self.dropped.append(target_ddl)


def test_confirmed_replace_drops_dependent_views_before_recreating_tables() -> None:
    # Regression: re-running REPLACE failed because dropping a table whose view
    # (created by an earlier apply) still selected from it raised "other objects
    # depend on it". The pre-pass drops the apply set's views first.
    applier = _FakeApplierWithDrop(ApplyOutcome.CREATED)
    objects = build_apply_objects(_converted())  # orders, customers, active_orders

    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.REPLACE, confirmed=True
    )

    # The view's CREATE VIEW was dropped (DROP happens before the table recreate).
    assert len(applier.dropped) == 1
    assert applier.dropped[0].strip().lower().startswith("create view")
    # All three objects were still applied (the view is recreated by its own unit).
    assert len(applier.calls) == 3
    assert all(r.status is ObjectApplyStatus.CREATED for r in results)


def test_predrop_skipped_for_skip_mode_and_unconfirmed_replace() -> None:
    objects = build_apply_objects(_converted())

    skip = _FakeApplierWithDrop(ApplyOutcome.SKIPPED)
    run_schema_apply(objects, applier=skip, mode=ApplyMode.SKIP_IF_EXISTS, confirmed=False)
    assert skip.dropped == []  # SKIP mode never drops anything

    unconfirmed = _FakeApplierWithDrop(ApplyOutcome.CREATED)
    run_schema_apply(objects, applier=unconfirmed, mode=ApplyMode.REPLACE, confirmed=False)
    assert unconfirmed.dropped == []  # unconfirmed REPLACE applies nothing
    assert unconfirmed.calls == []


def test_confirmed_replace_without_drop_seam_is_a_noop_prepass() -> None:
    # A test double (or any applier) without a ``drop`` method must still work:
    # the pre-pass is simply skipped, not an error.
    applier = _FakeApplier(ApplyOutcome.CREATED)  # no .drop attribute
    objects = build_apply_objects(_converted())

    results = run_schema_apply(
        objects, applier=applier, mode=ApplyMode.REPLACE, confirmed=True
    )
    assert all(r.status is ObjectApplyStatus.CREATED for r in results)


def test_replace_confirmation_message_lists_existing_objects() -> None:
    message = replace_confirmation_message(["orders", "customers"])
    # Names are listed (sorted) and the destructive nature is stated.
    assert "customers, orders" in message
    assert "drop and recreate" in message
    assert "destructive" in message


def test_replace_confirmation_message_generic_when_none_known() -> None:
    message = replace_confirmation_message([])
    assert "any target object that already exists" in message
    assert "destructive" in message


def test_apply_failure_is_isolated_per_object() -> None:
    class _OneFails:
        def apply_object(self, object_name, ddls, on_conflict):
            if object_name == "orders":
                raise RuntimeError("boom on orders")
            return ApplyOutcome.CREATED

    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=_OneFails(),
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    by_name = {r.object_name: r for r in results}
    assert by_name["orders"].status is ObjectApplyStatus.FAILED
    assert "boom on orders" in by_name["orders"].detail
    assert by_name["customers"].status is ObjectApplyStatus.CREATED


def test_apply_path_only_writes_target_ddl_never_source() -> None:
    """Property 12 / Property 1: the apply path applies only converted target DDL.

    The orchestration takes no source handle at all; here we further assert that
    the only SQL ever handed to the target executor is the converted target DDL
    and never the reconstructed source (MySQL) DDL.
    """
    inventory = _inventory()
    result = SchemaConverter().convert(inventory)
    source_ddls = {render_source_table_ddl(t) for t in inventory.tables}

    executor = _FakeExecutor()
    applier = OccRetryingSchemaApplier(
        executor, sleep=_no_sleep, jitter=_no_jitter
    )

    run_schema_apply(
        build_apply_objects(result),
        applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )

    assert executor.executed  # something was applied
    assert executor.dropped == []  # nothing existed, nothing dropped
    for statement in executor.executed:
        assert statement not in source_ddls
        assert "FOREIGN KEY" not in statement  # FKs only exist in source DDL


# ---------------------------------------------------------------------------
# OccRetryingSchemaApplier -- single-DDL txn, SKIP/REPLACE, OC001 retry
# ---------------------------------------------------------------------------


def test_applier_applies_each_statement_as_single_ddl() -> None:
    executor = _FakeExecutor()
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)
    obj = build_apply_objects(_converted())[0]  # orders: table + 1 index

    outcome = applier.apply_object(obj.object_name, obj.ddls, ApplyMode.SKIP_IF_EXISTS)

    assert outcome is ApplyOutcome.CREATED
    # Each statement executed individually (one DDL per transaction).
    assert len(executor.executed) == len(obj.ddls)


def test_applier_skips_existing_object_without_writing() -> None:
    executor = _FakeExecutor(exists=("orders",))
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)
    obj = build_apply_objects(_converted())[0]

    outcome = applier.apply_object(obj.object_name, obj.ddls, ApplyMode.SKIP_IF_EXISTS)

    assert outcome is ApplyOutcome.SKIPPED
    assert executor.executed == []
    assert executor.dropped == []


def test_applier_replace_drops_existing_then_recreates() -> None:
    executor = _FakeExecutor(exists=("orders",))
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)
    obj = build_apply_objects(_converted())[0]

    outcome = applier.apply_object(obj.object_name, obj.ddls, ApplyMode.REPLACE)

    assert outcome is ApplyOutcome.CREATED
    assert executor.dropped == ["orders"]
    assert len(executor.executed) == len(obj.ddls)


def test_applier_idempotently_retries_oc001_conflict() -> None:
    """Property 5/12: an OC001 conflict is retried until the idempotent op wins."""
    obj = build_apply_objects(_converted())[1]  # customers: single CREATE TABLE
    create_sql = obj.ddls[0]
    executor = _FakeExecutor(fail_once_on={create_sql[:20]: 2})
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)

    outcome = applier.apply_object(obj.object_name, obj.ddls, ApplyMode.SKIP_IF_EXISTS)

    assert outcome is ApplyOutcome.CREATED
    assert executor.executed == [create_sql]  # eventually succeeded once


def test_applier_propagates_non_occ_failure() -> None:
    obj = build_apply_objects(_converted())[1]
    executor = _FakeExecutor(hard_fail_on="CREATE TABLE")
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)

    with pytest.raises(RuntimeError, match="permission denied"):
        applier.apply_object(obj.object_name, obj.ddls, ApplyMode.SKIP_IF_EXISTS)


def test_applier_failure_surfaces_as_failed_result_in_orchestration() -> None:
    executor = _FakeExecutor(hard_fail_on="CREATE TABLE")
    applier = OccRetryingSchemaApplier(executor, sleep=_no_sleep, jitter=_no_jitter)

    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    # The CREATE TABLE objects fail and surface as FAILED per object (the view's
    # CREATE VIEW does not hit the CREATE TABLE failure, so it is unaffected).
    by_name = {r.object_name: r for r in results}
    assert by_name["orders"].status is ObjectApplyStatus.FAILED
    assert by_name["customers"].status is ObjectApplyStatus.FAILED
    assert "permission denied" in by_name["orders"].detail
    assert "permission denied" in by_name["customers"].detail


# ---------------------------------------------------------------------------
# Statement splitting
# ---------------------------------------------------------------------------


def test_split_sql_statements_drops_empty_fragments() -> None:
    assert split_sql_statements(" SELECT 1; ; SELECT 2 ;") == ["SELECT 1", "SELECT 2"]
    assert split_sql_statements("   ") == []


# ---------------------------------------------------------------------------
# Job-status mapping + per-session state/store
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("job_status", "expected"),
    [
        ("DONE", StepStatus.DONE),
        ("FAILED", StepStatus.FAILED),
        ("PENDING", None),
        ("RUNNING", None),
    ],
)
def test_job_status_to_step_status(job_status: str, expected) -> None:
    assert job_status_to_step_status(job_status) is expected


def _apply_result() -> ObjectApplyResult:
    """Build a minimal CREATED result for state tests."""
    return ObjectApplyResult(object_name="orders", status=ObjectApplyStatus.CREATED)


def test_state_apply_results_and_error_handoff() -> None:
    state = SchemaConversionState()
    assert state.apply_results is None
    assert state.error is None

    state.set_apply_results([_apply_result()])
    assert state.apply_results is not None
    assert state.error is None

    state.set_error("boom")
    assert state.error == "boom"
    state.clear_outputs()
    assert state.apply_results is None
    assert state.error is None


def test_state_set_results_clears_prior_error() -> None:
    state = SchemaConversionState()
    state.set_error("previous failure")
    state.set_apply_results([_apply_result()])
    assert state.error is None


def test_state_merge_apply_results_upserts_and_keeps_others() -> None:
    # "Retry failed" re-applies a subset and merges: the retried object's result
    # is updated while the other objects' results are preserved.
    state = SchemaConversionState()
    state.set_apply_results(
        [
            ObjectApplyResult("orders", ObjectApplyStatus.FAILED, "boom"),
            ObjectApplyResult("customers", ObjectApplyStatus.CREATED),
        ]
    )
    state.merge_apply_results(
        [ObjectApplyResult("orders", ObjectApplyStatus.CREATED)]
    )
    by_name = {r.object_name: r for r in (state.apply_results or [])}
    assert by_name["orders"].status is ObjectApplyStatus.CREATED
    assert by_name["customers"].status is ObjectApplyStatus.CREATED


def test_state_pending_target_refresh_defaults_false() -> None:
    assert SchemaConversionState().pending_target_refresh is False


def test_store_is_isolated_per_session() -> None:
    store = SchemaConversionStore()
    a = store.get_or_create("session-a")
    b = store.get_or_create("session-b")
    assert a is not b
    assert store.get_or_create("session-a") is a

    a.selected_node_id = "table:orders"
    assert b.selected_node_id is None


def test_store_clear_removes_only_target_session() -> None:
    store = SchemaConversionStore()
    store.get_or_create("session-a")
    store.get_or_create("session-b")

    store.clear("session-a")
    assert store.get("session-a") is None
    assert store.get("session-b") is not None
    store.clear("missing")
    store.clear(None)


# ---------------------------------------------------------------------------
# Target object browser tree (side-by-side with the source browser)
# ---------------------------------------------------------------------------


def _target_inventory() -> TargetInventory:
    return TargetInventory(
        schemas=[
            TargetSchemaNode(
                name="public",
                tables=[
                    TargetRelation(
                        schema_name="public", name="orders", kind=TargetObjectKind.TABLE
                    )
                ],
                views=[
                    TargetRelation(
                        schema_name="public",
                        name="active_orders",
                        kind=TargetObjectKind.VIEW,
                    )
                ],
            )
        ]
    )


def test_build_target_object_tree_groups_by_schema() -> None:
    tree = build_target_object_tree(_target_inventory())
    assert len(tree) == 1
    schema = tree[0]
    assert schema["id"] == f"{TARGET_PREFIX}schema:public"
    categories = schema["children"]
    table_nodes = categories[0]["children"]
    view_nodes = categories[1]["children"]
    assert table_nodes[0]["id"] == f"{TARGET_PREFIX}table:public.orders"
    assert table_nodes[0]["label"] == "orders"
    assert view_nodes[0]["id"] == f"{TARGET_PREFIX}view:public.active_orders"


def test_build_target_object_tree_empty_when_no_inventory() -> None:
    assert build_target_object_tree(None) == []
    assert build_target_object_tree(TargetInventory()) == []


# ---------------------------------------------------------------------------
# Generated-object header summary (expansion caption) + expand/collapse state
# ---------------------------------------------------------------------------


def test_object_header_summary_combines_all_status_parts() -> None:
    table = _inventory().tables[0]  # orders: has an advisory (preserved-FK) conversion note
    conversion = _converted().tables[0]
    preview = build_table_preview(table, conversion, exists_on_target=True)

    summary = _object_header_summary(
        preview,
        edited=True,
        applied=ObjectApplyResult(
            object_name="orders", status=ObjectApplyStatus.CREATED
        ),
    )

    assert "exists on target" in summary
    assert "recommendation" in summary  # the preserved-FK advisory note surfaced
    assert "edited" in summary
    assert "last apply: created" in summary
    assert " · " in summary  # parts are joined with a separator


def test_object_header_summary_surfaces_unsupported_severity() -> None:
    # An object the converter could not auto-convert (UNSUPPORTED warning) is
    # labeled "Unsupported" in the collapsed header, not just "1 warning", so the
    # user can tell it needs manual redesign at a glance.
    preview = DdlPreview(
        object_name="app.typetest_spatial",
        source_ddl="CREATE TABLE `typetest_spatial` (`geom` point)",
        target_ddl=(
            "-- Could not auto-convert table app.typetest_spatial for Aurora DSQL; "
            "it uses MySQL spatial column(s) (geom point). Redesign it manually."
        ),
        warnings=(
            ConversionWarning(
                object_name="app.typetest_spatial",
                classification=Classification.UNSUPPORTED,
                message="MySQL spatial columns are unsupported; redesign manually.",
            ),
        ),
    )
    summary = _object_header_summary(preview, edited=False, applied=None)
    assert "Unsupported" in summary
    assert "1 warning" in summary


def test_object_header_summary_empty_when_nothing_noteworthy() -> None:
    table = _inventory().tables[1]  # customers: PK only, no warnings
    conversion = _converted().tables[1]
    preview = build_table_preview(table, conversion)  # exists_on_target=None

    assert _object_header_summary(preview, edited=False, applied=None) == ""


def test_schema_conversion_state_starts_with_every_object_collapsed() -> None:
    assert SchemaConversionState().expanded_objects == set()


# ---------------------------------------------------------------------------
# Apply result detail disambiguates CREATED vs SKIPPED (Requirement 10.7).
# Answers "was it dropped and recreated, or created fresh, or skipped?"
# ---------------------------------------------------------------------------


def test_apply_detail_created_in_skip_mode_states_no_drop() -> None:
    applier = _FakeApplier(ApplyOutcome.CREATED)
    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    assert all(r.status is ObjectApplyStatus.CREATED for r in results)
    for r in results:
        detail = r.detail.lower()
        assert "created new" in detail
        # SKIP mode must make clear nothing was dropped/replaced.
        assert "never drops" in detail


def test_apply_detail_skipped_states_left_unchanged() -> None:
    applier = _FakeApplier(ApplyOutcome.SKIPPED)
    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=applier,
        mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    assert all(r.status is ObjectApplyStatus.SKIPPED for r in results)
    assert all("left unchanged" in r.detail.lower() for r in results)


def test_apply_detail_replace_created_states_dropped_and_recreated() -> None:
    applier = _FakeApplier(ApplyOutcome.CREATED)
    results = run_schema_apply(
        build_apply_objects(_converted()),
        applier=applier,
        mode=ApplyMode.REPLACE,
        confirmed=True,
    )
    assert all(r.status is ObjectApplyStatus.CREATED for r in results)
    assert all("dropped and recreated" in r.detail.lower() for r in results)


# ---------------------------------------------------------------------------
# Regression: a re-ensured CREATE SCHEMA must not make a re-applied qualified
# table look CREATED when the table/indexes were skipped (idempotent re-apply).
# ---------------------------------------------------------------------------

_QUALIFIED_TABLE_DDLS = (
    "CREATE SCHEMA IF NOT EXISTS app",
    "CREATE TABLE app.orders (id uuid PRIMARY KEY)",
    'CREATE INDEX ASYNC "idx_orders_id" ON app.orders (id)',
)


def test_dsql_applier_skipped_when_only_schema_created_on_reapply() -> None:
    """Re-apply of an existing qualified table: schema re-ensured (always CREATED)
    must not override the table/index SKIPPED into a misleading object CREATED."""
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="app", status=ApplyStatus.CREATED),
            ApplyResult(object_name="app.orders", status=ApplyStatus.SKIPPED),
            ApplyResult(object_name="idx_orders_id", status=ApplyStatus.SKIPPED),
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)

    outcome = applier.apply_object(
        "app.orders", _QUALIFIED_TABLE_DDLS, ApplyMode.SKIP_IF_EXISTS
    )

    assert outcome is ApplyOutcome.SKIPPED


def test_dsql_applier_created_when_qualified_table_actually_created() -> None:
    """First apply: schema ensured (CREATED) plus the table created -> CREATED."""
    core = _FakeCoreApplier(
        [
            ApplyResult(object_name="app", status=ApplyStatus.CREATED),
            ApplyResult(object_name="app.orders", status=ApplyStatus.CREATED),
            ApplyResult(object_name="idx_orders_id", status=ApplyStatus.CREATED),
        ]
    )
    applier = DsqlSchemaApplier(_target(), core_factory=lambda target, profile: core)

    outcome = applier.apply_object(
        "app.orders", _QUALIFIED_TABLE_DDLS, ApplyMode.SKIP_IF_EXISTS
    )

    assert outcome is ApplyOutcome.CREATED




def test_applied_table_conversions_overlays_edits_and_falls_back() -> None:
    # #1/#3 source of truth: a user-edited target DDL is parsed into the applied
    # TableConversion (CREATE TABLE -> target_ddl, CREATE INDEX -> index_ddls); an
    # unedited table keeps the deterministic conversion unchanged.
    result = _converted()  # tables: orders, customers
    edited = {
        "orders": (
            'CREATE TABLE "orders" ("id" uuid PRIMARY KEY, "qty" smallint);\n'
            'CREATE INDEX ASYNC ix_orders ON "orders" ("qty");'
        )
    }
    applied = applied_table_conversions(result, edited)

    orders = applied["orders"]
    assert orders.target_ddl.lower().startswith("create table")
    assert "smallint" in orders.target_ddl
    assert any("INDEX" in ddl.upper() for ddl in orders.index_ddls)

    deterministic_customers = next(t for t in result.tables if t.table == "customers")
    assert applied["customers"] is deterministic_customers


def test_applied_table_conversions_strips_fk_when_preservation_off() -> None:
    # The Schema Conversion "Preserve foreign keys" toggle (preserve_foreign_keys=False)
    # is the single choke point: Full Load never re-creates the FKs, but the
    # relationship stays as metadata (for the Validation orphan check).
    result = _converted()  # orders has FK fk_customer

    kept = applied_table_conversions(result, {}, preserve_foreign_keys=True)
    assert kept["orders"].foreign_key_ddls  # preserved by default

    stripped = applied_table_conversions(result, {}, preserve_foreign_keys=False)
    assert stripped["orders"].foreign_key_ddls == []
    assert [fk.name for fk in stripped["orders"].preserved_foreign_keys] == [
        "fk_customer"
    ]


def test_applied_table_conversions_strips_fk_from_an_edited_script() -> None:
    # Even when the FK DDL comes from a user-edited / baked script, the choke drops it
    # when preservation is off (it runs after the edited script is parsed).
    result = _converted()
    edited = {
        "orders": (
            'CREATE TABLE "orders" ("id" integer PRIMARY KEY, "customer_id" integer);\n'
            'ALTER TABLE "orders" ADD CONSTRAINT "fk_customer" '
            'FOREIGN KEY ("customer_id") REFERENCES "customers" ("id");'
        )
    }
    kept = applied_table_conversions(result, edited, preserve_foreign_keys=True)
    assert kept["orders"].foreign_key_ddls  # the edited ADD CONSTRAINT is honored
    stripped = applied_table_conversions(result, edited, preserve_foreign_keys=False)
    assert stripped["orders"].foreign_key_ddls == []


def test_apply_should_replace_routes_edits_to_replace() -> None:
    from dsql_migrator.ui.schema_conversion import _apply_should_replace

    # Global REPLACE always replaces.
    assert _apply_should_replace(apply_mode=ApplyMode.REPLACE, edited=False)
    # Any EDITED object replaces: SKIP would skip an existing one and silently drop
    # the edit; REPLACE's DROP IF EXISTS safely handles a not-yet-existing object.
    assert _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=True)
    # A non-edited object in SKIP mode is not replaced (idempotent skip/create).
    assert not _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=False)


# ---------------------------------------------------------------------------
# Per-table Primary-key strategy picker (Phase 2: opt-in composite key)
# ---------------------------------------------------------------------------


def _pk_table(name: str = "orders") -> TableDef:
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="BIGINT", nullable=False),
            ColumnDef(name="customer_id", mysql_type="BIGINT", nullable=False),
            ColumnDef(name="region", mysql_type="VARCHAR(20)", nullable=False),
            ColumnDef(name="note", mysql_type="TEXT", nullable=True),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )


def test_composite_leading_candidates_excludes_nullable_and_pk() -> None:
    # Only NOT NULL non-PK columns can lead a composite key (matches the converter
    # validation), so the dropdown never offers an invalid choice.
    assert composite_leading_candidates(_pk_table()) == ["customer_id", "region"]


def test_default_composite_leading_is_first_candidate_or_none() -> None:
    assert default_composite_leading(_pk_table()) == "customer_id"
    # A table with no eligible column returns None (composite can't be offered).
    no_lead = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="maybe", mysql_type="INT", nullable=True),
        ],
        primary_key=["id"],
    )
    assert default_composite_leading(no_lead) is None


def test_composite_leading_from_ddl_round_trips_the_stored_choice() -> None:
    # The picker keeps NO separate state: it infers the leading column back out of
    # the stored (edited) target DDL. build -> render -> infer must round-trip.
    table = _pk_table()
    conversion = build_composite_conversion(SchemaConverter(), table, "customer_id")
    stored = render_target_ddl(conversion)
    assert composite_leading_from_ddl(table, stored) == "customer_id"


def test_composite_leading_from_ddl_none_for_unchanged_key() -> None:
    table = _pk_table()
    deterministic = SchemaConverter().convert_table(table)
    stored = render_target_ddl(deterministic)
    # Unchanged key -> not composite -> the picker renders as "Keep source PK".
    assert composite_leading_from_ddl(table, stored) is None


def test_build_composite_conversion_emits_unique_index_on_original_key() -> None:
    conversion = build_composite_conversion(SchemaConverter(), _pk_table(), "customer_id")
    script = render_target_ddl(conversion)
    assert 'PRIMARY KEY ("customer_id", "id")' in script
    assert "CREATE UNIQUE INDEX ASYNC" in script and '("id")' in script


class _PickerEl:
    """Chainable element double that captures a toggle/select's on_change handler."""

    def __init__(self, recorder, kind, on_change=None):
        self._recorder = recorder
        self.kind = kind
        self.on_change = on_change
        self.disabled = False

    def classes(self, *_a, **_k):
        for value in _a:
            self._recorder.class_strings.append(str(value))
        return self

    def props(self, value="", *_a, **_k):
        if "disable" in str(value):
            self.disabled = True
        return self

    def tooltip(self, *_a, **_k):
        return self

    def on(self, event, handler=None, *_a, **_k):
        # The PK picker uses Cloudscape radio TILES (ui/design.radio_tiles), which
        # register their selection as a click on the tile card -- not a toggle.
        if event == "click" and handler is not None:
            self._recorder.tile_clicks.append(handler)
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _PickerUi:
    """Minimal NiceGUI double capturing the picker's tiles + select + notices."""

    def __init__(self):
        self.tile_clicks: list = []   # tile click handlers, in render order
        self.toggle_el = None
        self.select_el = None
        self.select_options = None
        self.select_value = None
        self.texts: list[str] = []    # every emitted label/badge string, in order
        # Every class string handed to an element. render_notice paints the tone's tint and
        # border through these, so recording them makes the TONE assertable -- otherwise a
        # test can only check a notice's WORDS and an amber/info flip goes unnoticed.
        self.class_strings: list[str] = []

    def card(self, *_a, **_k):
        return _PickerEl(self, "card")

    def badge(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return _PickerEl(self, "badge")

    def row(self, *_a, **_k):
        return _PickerEl(self, "row")

    def column(self, *_a, **_k):
        return _PickerEl(self, "column")

    def label(self, text="", *_a, **_k):
        # render_notice()/inline_hint() render their header/body/text via ui.label,
        # so recording label text lets a test assert the caveat wording was shown.
        if text:
            self.texts.append(str(text))
        return _PickerEl(self, "label")

    def icon(self, *_a, **_k):
        return _PickerEl(self, "icon")

    def body(self) -> str:
        return "\n".join(self.texts)

    def space(self, *_a, **_k):
        return _PickerEl(self, "space")

    def html(self, *_a, **_k):
        return _PickerEl(self, "html")

    def toggle(self, options=None, *, value=None, on_change=None, **_k):
        self.toggle_el = _PickerEl(self, "toggle", on_change=on_change)
        return self.toggle_el

    def select(self, options=None, *, value=None, on_change=None, label=None, **_k):
        self.select_options = options
        self.select_value = value
        self.select_el = _PickerEl(self, "select", on_change=on_change)
        return self.select_el


def _event(value):
    return type("Evt", (), {"value": value})()


def test_pk_picker_selecting_composite_stores_composite_ddl() -> None:
    ui = _PickerUi()
    state = SchemaConversionState()
    table = _pk_table()
    refreshed: list[bool] = []
    _render_pk_strategy_picker(ui, table, state, lambda: refreshed.append(True))

    # _pk_table() is a single-column AUTO_INCREMENT key, so all three tiles render in
    # order: Keep source PK, Server-generated (IDENTITY), Composite key.
    assert len(ui.tile_clicks) == 3
    ui.tile_clicks[2]()  # the "Composite key" tile

    stored = state.get_edited_target_ddl("orders")
    assert stored is not None
    assert composite_leading_from_ddl(table, stored) == "customer_id"  # default lead
    assert refreshed  # the screen re-rendered


def test_pk_picker_leading_dropdown_switches_leading_column() -> None:
    ui = _PickerUi()
    state = SchemaConversionState()
    table = _pk_table()
    # Pre-seed a composite choice so the dropdown renders.
    state.set_edited_target_ddl(
        "orders", render_target_ddl(build_composite_conversion(SchemaConverter(), table, "customer_id"))
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)

    # The dropdown offers exactly the eligible columns, preset to the current lead.
    assert ui.select_options == ["customer_id", "region"]
    assert ui.select_value == "customer_id"
    # Switch the leading column to "region".
    ui.select_el.on_change(_event("region"))
    assert composite_leading_from_ddl(table, state.get_edited_target_ddl("orders")) == "region"


def test_pk_picker_switching_back_to_the_default_clears_override() -> None:
    ui = _PickerUi()
    state = SchemaConversionState()
    table = _pk_table()
    state.set_edited_target_ddl(
        "orders", render_target_ddl(build_composite_conversion(SchemaConverter(), table, "customer_id"))
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    ui.tile_clicks[1]()  # Server-generated (IDENTITY): a MySQL AUTO_INCREMENT key's default
    # Reverting to the default drops the composite override entirely.
    assert state.get_edited_target_ddl("orders") is None
    # Keep is no longer the default, so choosing it stores its own script.
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    ui.tile_clicks[0]()
    kept = state.get_edited_target_ddl("orders")
    assert kept is not None and "IDENTITY" not in kept


def test_pk_picker_disables_composite_when_no_eligible_leading() -> None:
    ui = _PickerUi()
    state = SchemaConversionState()
    table = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="maybe", mysql_type="INT", nullable=True),
        ],
        primary_key=["id"],
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    # No NOT NULL non-PK column -> the tiles render but the group is locked, so no
    # click handler is wired and no dropdown/notice appears.
    assert ui.tile_clicks == []
    assert ui.select_el is None


def test_pk_picker_not_rendered_for_table_without_primary_key() -> None:
    ui = _PickerUi()
    state = SchemaConversionState()
    keyless = TableDef(
        name="k",
        columns=[ColumnDef(name="v", mysql_type="INT", nullable=False)],
        primary_key=[],
    )
    _render_pk_strategy_picker(ui, keyless, state, lambda: None)
    # No PK -> no hot-partition concern -> the picker renders nothing.
    assert ui.tile_clicks == []
    assert ui.select_el is None


# ---------------------------------------------------------------------------
# T1: Server-generated (IDENTITY) primary-key strategy in the picker
# ---------------------------------------------------------------------------


def _int_auto_inc_table(name: str = "orders") -> TableDef:
    """Single-column INT AUTO_INCREMENT PK -- the shape the IDENTITY tile targets."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="total", mysql_type="decimal(10,2)", nullable=True),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )


def test_build_identity_conversion_emits_cached_bigint_identity() -> None:
    # The IDENTITY tile bakes this DDL; it must be the BIGINT cached-identity form
    # (Aurora DSQL rejects an INT identity, and the CACHE clause is what spreads the
    # key across nodes). BY DEFAULT (not ALWAYS) so Full Load can still insert ids.
    from dsql_migrator.ui.schema_conversion import build_identity_conversion

    script = render_target_ddl(build_identity_conversion(SchemaConverter(), _int_auto_inc_table()))
    assert '"id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)' in script
    # It is the KEY, unchanged in name/position -- not a composite rewrite.
    assert 'PRIMARY KEY ("id")' in script


def test_identity_from_ddl_round_trips_and_is_false_for_other_strategies() -> None:
    # The picker keeps no separate state: build -> render -> infer must round-trip, and
    # the identity detector must NOT fire on the Keep or Composite scripts.
    from dsql_migrator.ui.schema_conversion import (
        build_identity_conversion,
        identity_from_ddl,
    )

    table = _int_auto_inc_table()
    identity = render_target_ddl(build_identity_conversion(SchemaConverter(), table))
    assert identity_from_ddl(table, identity) is True

    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    keep = render_target_ddl(
        SchemaConverter().convert_table(
            table, SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER)
        )
    )
    assert identity_from_ddl(table, keep) is False

    # A composite table has a customer_id to lead with; its script is not an identity.
    composite_table = _pk_table()
    composite = render_target_ddl(
        build_composite_conversion(SchemaConverter(), composite_table, "customer_id")
    )
    assert identity_from_ddl(composite_table, composite) is False

    # "GENERATED" alone must NOT count: a generated (computed) column on the key line
    # carries GENERATED without being an identity, so the detector requires BOTH
    # "GENERATED" and "AS IDENTITY" (guards against dropping the second half).
    generated_not_identity = (
        'CREATE TABLE "orders" (\n'
        '  "id" BIGINT NOT NULL GENERATED ALWAYS AS (1) STORED,\n'
        '  PRIMARY KEY ("id")\n'
        ")"
    )
    assert identity_from_ddl(table, generated_not_identity) is False


def test_primary_key_strategy_from_ddl_reads_back_every_picker_choice() -> None:
    """build -> render -> read: each strategy the picker stores is read back as itself, and
    the table's own conversion is read as its default strategy, for both engines."""
    from dsql_migrator.core.converter import PrimaryKeyStrategy, default_primary_key_strategy
    from dsql_migrator.core.ddl_text import primary_key_strategy_from_ddl
    from dsql_migrator.ui.schema_conversion import (
        build_identity_conversion,
        build_keep_conversion,
    )

    for source_type in (SourceType.MYSQL, SourceType.POSTGRES):
        converter = SchemaConverter(source_type=source_type)
        is_postgres = source_type is SourceType.POSTGRES
        for table in (_pk_table(), _int_auto_inc_table()):
            picks = {
                PrimaryKeyStrategy.IDENTITY_WITH_CACHE: build_identity_conversion(converter, table),
                PrimaryKeyStrategy.KEEP_INTEGER: build_keep_conversion(converter, table),
            }
            if composite_leading_candidates(table, is_postgres=is_postgres):
                picks[PrimaryKeyStrategy.COMPOSITE_KEY] = build_composite_conversion(
                    converter, table, "customer_id"
                )
            for strategy, conversion in picks.items():
                read = primary_key_strategy_from_ddl(table, render_target_ddl(conversion))
                assert read is strategy, (source_type, table.name, strategy, read)
            default = render_target_ddl(converter.convert_table(table))
            assert primary_key_strategy_from_ddl(table, default) is default_primary_key_strategy(
                table, is_postgres=is_postgres
            ), (source_type, table.name)


def test_primary_key_strategy_from_ddl_is_none_without_a_generated_key() -> None:
    """F6. A table with no generated key has no key strategy: None, not the KEEP_INTEGER
    that default_primary_key_strategy falls back to for it, so a report comparing the two
    cannot call its key one "you chose". A native uuid key is never read as
    CONVERT_TO_UUID, and a key a hand edit gave a keyless table is not a composite key."""
    from dsql_migrator.core.converter import (
        PrimaryKeyStrategy,
        SchemaConvertOptions,
        default_primary_key_strategy,
    )
    from dsql_migrator.core.ddl_text import primary_key_strategy_from_ddl

    natural = TableDef(
        name="shop.countries",
        columns=[
            ColumnDef(name="code", mysql_type="char(2)", nullable=False),
            ColumnDef(name="name", mysql_type="varchar(80)", nullable=False),
        ],
        primary_key=["code"],
    )
    ddl = render_target_ddl(SchemaConverter().convert_table(natural))
    assert primary_key_strategy_from_ddl(natural, ddl) is None
    # Why it must be None: the default for this table is a fallback, not a choice.
    assert default_primary_key_strategy(natural) is PrimaryKeyStrategy.KEEP_INTEGER

    uuid_key = TableDef(
        name="app.sessions",
        columns=[
            ColumnDef(
                name="id", mysql_type="uuid", nullable=False, default="gen_random_uuid()"
            ),
            ColumnDef(name="user_id", mysql_type="bigint", nullable=False),
        ],
        primary_key=["id"],
    )
    converter = SchemaConverter(source_type=SourceType.POSTGRES)
    scripts = [render_target_ddl(converter.convert_table(uuid_key))]
    scripts.append(render_target_ddl(build_composite_conversion(converter, uuid_key, "user_id")))
    reads = [primary_key_strategy_from_ddl(uuid_key, script) for script in scripts]
    assert reads == [None, PrimaryKeyStrategy.COMPOSITE_KEY]
    # A key a script retyped to uuid is never read as the UUID strategy...
    generated = _int_auto_inc_table()
    uuid_script = render_target_ddl(
        SchemaConverter().convert_table(
            generated,
            SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.CONVERT_TO_UUID),
        )
    )
    assert "UUID" in uuid_script.upper()
    # ...nor as kept: a uuid key (with or without a DEFAULT generating it), an integer key
    # with a DEFAULT, or a script that renamed the key column is no strategy at all, so
    # nothing calls it Keep source PK or says the target will not generate it.
    for edited_key in (
        uuid_script,
        'CREATE TABLE "orders" ("id" UUID NOT NULL DEFAULT gen_random_uuid(), '
        '"total" DECIMAL(10, 2), PRIMARY KEY ("id"));',
        'CREATE TABLE "orders" ("id" BIGINT NOT NULL DEFAULT 0, "total" DECIMAL(10, 2), '
        'PRIMARY KEY ("id"));',
        'CREATE TABLE "orders" ("key" BIGINT NOT NULL, PRIMARY KEY ("key"));',
    ):
        assert primary_key_strategy_from_ddl(generated, edited_key) is None, edited_key
    # A plain integer key, however written, is the kept one.
    for kept in (
        'CREATE TABLE "orders" ("id" INT NOT NULL, PRIMARY KEY ("id"));',
        "CREATE TABLE orders (id bigint not null primary key, total numeric(10,2));",
        'CREATE TABLE "orders" ("id" NUMERIC(20) NOT NULL, PRIMARY KEY ("id"));',
    ):
        assert primary_key_strategy_from_ddl(generated, kept) is PrimaryKeyStrategy.KEEP_INTEGER

    keyless = TableDef(
        name="k",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="v", mysql_type="int", nullable=True),
        ],
        primary_key=[],
    )
    edit = 'CREATE TABLE "k" (\n  "id" INT NOT NULL,\n  "v" INT,\n  PRIMARY KEY ("id")\n);'
    # The composite reader alone takes the added key for a leading column over an empty one.
    assert composite_leading_from_ddl(keyless, edit) == "id"
    assert primary_key_strategy_from_ddl(keyless, edit) is None


def test_primary_key_strategy_labels_are_the_pickers_tile_titles() -> None:
    """The labels a report names a key strategy with are the titles of the tiles the
    operator chose it from, one per offered strategy, and the picker offers no other."""
    from dsql_migrator.core.converter import PrimaryKeyStrategy
    from dsql_migrator.core.ddl_text import PRIMARY_KEY_STRATEGY_LABELS

    assert set(PRIMARY_KEY_STRATEGY_LABELS) == {
        PrimaryKeyStrategy.KEEP_INTEGER,
        PrimaryKeyStrategy.IDENTITY_WITH_CACHE,
        PrimaryKeyStrategy.COMPOSITE_KEY,
    }
    ui = _PickerUi()
    # _pk_table() gets all three tiles: an AUTO_INCREMENT key and a composite candidate.
    _render_pk_strategy_picker(ui, _pk_table(), SchemaConversionState(), lambda: None)
    assert len(ui.tile_clicks) == 3
    titles = [text for text in ui.texts if text in PRIMARY_KEY_STRATEGY_LABELS.values()]
    assert titles == [
        PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.KEEP_INTEGER],
        PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.IDENTITY_WITH_CACHE],
        PRIMARY_KEY_STRATEGY_LABELS[PrimaryKeyStrategy.COMPOSITE_KEY],
    ]


def test_identity_eligible_only_for_single_column_auto_increment_key() -> None:
    from dsql_migrator.ui.schema_conversion import _identity_eligible

    # Single-column AUTO_INCREMENT PK: eligible.
    assert _identity_eligible(_int_auto_inc_table()) is True

    # AUTO_INCREMENT column that is only PART of a composite PK: NOT eligible (the
    # identity strategy rewrites a single key column, not a composite key).
    composite_key = TableDef(
        name="line_items",
        columns=[
            ColumnDef(name="order_id", mysql_type="int", nullable=False),
            ColumnDef(name="line_no", mysql_type="int", nullable=False),
        ],
        primary_key=["order_id", "line_no"],
        auto_increment_column="line_no",
    )
    assert _identity_eligible(composite_key) is False

    # No AUTO_INCREMENT column at all: NOT eligible.
    plain = TableDef(
        name="ref",
        columns=[ColumnDef(name="code", mysql_type="varchar(10)", nullable=False)],
        primary_key=["code"],
    )
    assert _identity_eligible(plain) is False


def test_pk_picker_offers_identity_tile_for_auto_increment_and_stores_identity_ddl() -> None:
    from dsql_migrator.ui.schema_conversion import identity_from_ddl

    ui = _PickerUi()
    state = SchemaConversionState()
    table = _int_auto_inc_table()
    refreshed: list[bool] = []
    _render_pk_strategy_picker(ui, table, state, lambda: refreshed.append(True))

    # _int_auto_inc_table() has no NOT NULL non-key column, so no composite tile:
    # the tiles are Keep source PK, Server-generated (IDENTITY).
    assert len(ui.tile_clicks) == 2
    ui.tile_clicks[1]()  # the IDENTITY tile
    # An int AUTO_INCREMENT key already defaults to the identity: nothing to store, and
    # nothing to render again.
    assert state.get_edited_target_ddl("orders") is None
    assert not refreshed

    # A bigint unsigned key is offered the tile but not defaulted to it (bigint cannot
    # hold its whole range): choosing it stores the identity form.
    unsigned = table.model_copy(
        update={"columns": [table.columns[0].model_copy(update={"mysql_type": "bigint unsigned"}),
                            *table.columns[1:]]}
    )
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, unsigned, state, lambda: None)
    ui.tile_clicks[1]()
    stored = state.get_edited_target_ddl("orders")
    assert stored is not None
    assert identity_from_ddl(unsigned, stored) is True
    # It stores the identity form, not a composite rewrite.
    assert '"id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)' in stored


def test_pk_picker_renders_as_identity_when_identity_ddl_is_stored() -> None:
    # Pre-seeding the identity DDL makes the picker render with IDENTITY selected and
    # its info caveat, and it does NOT show the composite dropdown.
    from dsql_migrator.ui.schema_conversion import build_identity_conversion

    ui = _PickerUi()
    state = SchemaConversionState()
    table = _int_auto_inc_table()
    state.set_edited_target_ddl(
        "orders", render_target_ddl(build_identity_conversion(SchemaConverter(), table))
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)

    # The identity caveat is shown, and the composite dropdown is not.
    assert "gaps and loose ordering" in ui.body()
    assert ui.select_el is None


def test_pk_picker_switching_identity_to_keep_stores_keep() -> None:
    from dsql_migrator.ui.schema_conversion import build_identity_conversion, identity_from_ddl

    ui = _PickerUi()
    state = SchemaConversionState()
    table = _int_auto_inc_table()
    state.set_edited_target_ddl(
        "orders", render_target_ddl(build_identity_conversion(SchemaConverter(), table))
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    ui.tile_clicks[0]()  # the "Keep source PK" tile
    # Keep is an explicit choice now that the identity is the default: its script is stored.
    kept = state.get_edited_target_ddl("orders")
    assert kept is not None and identity_from_ddl(table, kept) is False
    # ...and the identity tile, the default, clears the override again.
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    ui.tile_clicks[1]()
    assert state.get_edited_target_ddl("orders") is None


def test_pk_picker_hides_identity_tile_for_composite_key_table() -> None:
    # A composite source key is not a single-column AUTO_INCREMENT key, and here has no
    # eligible composite-leading column either, so ONLY the Keep tile renders (locked).
    ui = _PickerUi()
    state = SchemaConversionState()
    composite_key = TableDef(
        name="line_items",
        columns=[
            ColumnDef(name="order_id", mysql_type="int", nullable=False),
            ColumnDef(name="line_no", mysql_type="int", nullable=False),
        ],
        primary_key=["order_id", "line_no"],
        auto_increment_column="line_no",
    )
    _render_pk_strategy_picker(ui, composite_key, state, lambda: None)
    # Only Keep applies -> group locked -> no click handlers, no dropdown.
    assert ui.tile_clicks == []
    assert ui.select_el is None


def test_pk_picker_uuid_tile_is_never_offered() -> None:
    # UUID retypes the key to uuid, which the tool's Full Load cannot populate from the
    # source's integer ids -- so it must not appear as a picker tile on any table shape.
    for table in (_int_auto_inc_table(), _pk_table()):
        ui = _PickerUi()
        state = SchemaConversionState()
        _render_pk_strategy_picker(ui, table, state, lambda: None)
        assert "uuid" not in ui.body().lower()


# ---------------------------------------------------------------------------
# Per-object "Apply to target" button — busy-state feedback
# ---------------------------------------------------------------------------


class _EditableUi:
    """NiceGUI double for _render_editable_target.

    Every element is a chainable, context-manager node; the Apply button records
    the sequence of props(add / remove=...) calls so a test can assert the busy
    state (loading + disable) is set for the duration of the apply and cleared
    afterwards. on_click(cb) stores the click callback so the test can invoke it.
    """

    class _Node:
        def __init__(self, ui: "_EditableUi", kind: str) -> None:
            self._ui = ui
            self.kind = kind
            self.click_cb = None
            self.prop_events: list[tuple[str, object]] = []

        def classes(self, *_a, **_k):
            return self

        def props(self, add: str = "", *, remove: str = ""):
            if add:
                self.prop_events.append(("add", add))
            if remove:
                self.prop_events.append(("remove", remove))
            return self

        def style(self, *_a, **_k):
            return self

        def tooltip(self, *_a, **_k):
            return self

        def on_click(self, cb):
            self.click_cb = cb
            return self

        def on(self, *_a, **_k):
            return self

        def clear(self):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

    def __init__(self) -> None:
        self.buttons: list["_EditableUi._Node"] = []

    def _node(self, kind: str) -> "_EditableUi._Node":
        return _EditableUi._Node(self, kind)

    def button(self, *_a, **_k):
        node = self._node("button")
        self.buttons.append(node)
        return node

    # Everything else the render path touches is a no-op chainable node.
    def __getattr__(self, name):  # noqa: ANN001
        def _factory(*_a, **_k):
            return self._node(name)

        return _factory


def _editable_preview() -> DdlPreview:
    return DdlPreview(
        object_name="orders",
        source_ddl="CREATE TABLE `orders` (`id` int)",
        target_ddl='CREATE TABLE "orders" ("id" integer)',
    )


def test_apply_button_shows_busy_state_during_apply() -> None:
    import asyncio

    ui = _EditableUi()
    calls: list[str] = []

    async def _on_apply(name: str) -> None:
        # While the apply runs, the button must be in the busy state.
        apply_btn = ui.buttons[-1]
        # Busy state = disabled (never the forbidden Quasar `loading` prop).
        assert ("add", "disable") in apply_btn.prop_events
        assert ("remove", "disable") not in apply_btn.prop_events
        calls.append(name)

    _render_editable_target(
        ui, _editable_preview(), SchemaConversionState(), on_apply_object=_on_apply
    )
    apply_btn = ui.buttons[-1]
    assert apply_btn.click_cb is not None

    asyncio.run(apply_btn.click_cb())

    assert calls == ["orders"]
    # After the apply completes the busy state is cleared (added, then removed).
    assert ("add", "disable") in apply_btn.prop_events
    assert ("remove", "disable") in apply_btn.prop_events
    assert apply_btn.prop_events.index(
        ("add", "disable")
    ) < apply_btn.prop_events.index(("remove", "disable"))


def test_apply_button_clears_busy_state_even_when_apply_raises() -> None:
    import asyncio

    ui = _EditableUi()

    async def _boom(_name: str) -> None:
        raise RuntimeError("apply failed")

    _render_editable_target(
        ui, _editable_preview(), SchemaConversionState(), on_apply_object=_boom
    )
    apply_btn = ui.buttons[-1]

    with pytest.raises(RuntimeError, match="apply failed"):
        asyncio.run(apply_btn.click_cb())

    # The finally block still clears the busy state so the button is usable again.
    assert ("remove", "disable") in apply_btn.prop_events


# ---------------------------------------------------------------------------
# _InventoryExistenceChecker (inventory-backed existence for per-object apply)
# ---------------------------------------------------------------------------


def test_inventory_existence_checker_detects_existing_tables() -> None:
    from dsql_migrator.core.models import (
        TargetInventory,
        TargetObjectKind,
        TargetRelation,
        TargetSchemaNode,
    )
    from dsql_migrator.ui.schema_conversion import _InventoryExistenceChecker

    def rel(name, kind=TargetObjectKind.TABLE):
        return TargetRelation(schema_name="public", name=name, kind=kind)

    inv = TargetInventory(
        schemas=[
            TargetSchemaNode(
                name="public",
                tables=[rel("orders"), rel("customers"), rel("t" * 63)],
                views=[rel("v_summary", TargetObjectKind.VIEW)],
            )
        ]
    )
    checker = _InventoryExistenceChecker(inv, view_names=["public.v_summary"])
    assert checker.object_exists("orders") is True
    assert checker.object_exists("ORDERS") is True  # an unqualified name: case-insensitive
    assert checker.object_exists("public.orders") is True
    # Qualified names decide as Schema Apply does: exact, cut to 63 bytes, by kind.
    assert checker.object_exists("public.Orders") is False
    assert checker.object_exists("public." + "t" * 64) is True
    assert checker.object_exists("public.v_summary") is True
    assert checker.object_exists("v_summary") is True
    assert checker.object_exists("nonexistent") is False
    # A source TABLE whose name a target view holds is no conflict but a blocker.
    blocked = _InventoryExistenceChecker(inv, view_names=[])
    assert blocked.object_exists("public.v_summary") is False
    assert blocked.blocked_by("public.v_summary") == "a view"


def test_inventory_existence_checker_handles_empty_inventory() -> None:
    from dsql_migrator.ui.schema_conversion import _InventoryExistenceChecker

    class _Inv:
        schemas = []

    checker = _InventoryExistenceChecker(_Inv())
    assert checker.object_exists("anything") is False


# ---------------------------------------------------------------------------
# CDC-live apply block (Step 2 must not apply schema while CDC is streaming)
# ---------------------------------------------------------------------------


def test_cdc_apply_is_blocked_none_probe_is_not_blocked() -> None:
    # No probe wired (tests / data-migration state not connected): apply is free.
    assert _cdc_apply_is_blocked(None) is False


def test_cdc_apply_is_blocked_reflects_probe_result() -> None:
    assert _cdc_apply_is_blocked(lambda: True) is True
    assert _cdc_apply_is_blocked(lambda: False) is False


def test_cdc_apply_is_blocked_coerces_truthy_to_bool() -> None:
    # A truthy/falsey non-bool probe result is normalised to a real bool.
    assert _cdc_apply_is_blocked(lambda: "streaming") is True
    assert _cdc_apply_is_blocked(lambda: 0) is False


def test_cdc_apply_is_blocked_swallows_probe_errors() -> None:
    # A status probe must never break the page: a raising probe reads as "not
    # blocked" so the UI stays usable rather than erroring on render.
    def _boom() -> bool:
        raise RuntimeError("status read failed")

    assert _cdc_apply_is_blocked(_boom) is False


def test_cdc_apply_block_message_is_actionable() -> None:
    # The single-sourced block message points to the two real paths forward
    # (Skip to continue, or stop CDC in Data Migration to change the schema) and
    # explains why applying now is unsafe (DDL is not replicated).
    assert "Skip conversion & continue" in CDC_APPLY_BLOCK_BODY
    assert "Data Migration" in CDC_APPLY_BLOCK_BODY
    assert "DDL is not replicated" in CDC_APPLY_BLOCK_BODY
    assert "CDC is streaming to the target" in CDC_APPLY_BLOCK_HEADER


# ---------------------------------------------------------------------------
# Conversion notes — recommendations are separated from real conversion gaps
# ---------------------------------------------------------------------------


class _NotesUi:
    """NiceGUI double for the notes block. ``cards`` pairs each tinted card surface with the texts and icons rendered inside it, so a test can assert which note got which."""

    def __init__(self):
        self.texts: list[str] = []
        self.icons: list[str] = []
        self.tooltips: list[str] = []
        self.classes: list[str] = []
        self.cards: list[dict] = []
        self.button_icons: list[str] = []
        self.handlers: list = []  # (event, callback) pairs registered via .on(...)

    class _El:
        def __init__(self, rec):
            self._rec = rec

        def classes(self, value="", *_a, **_k):
            if value:
                self._rec.classes.append(str(value))
                if "rounded-md" in str(value) and "border" in str(value):
                    self._rec.cards.append({"surface": str(value), "texts": [], "icons": []})
            return self

        def props(self, *_a, **_k):
            return self

        def tooltip(self, text="", *_a, **_k):
            self._rec.tooltips.append(str(text))
            return self

        def disable(self, *_a, **_k):
            return self

        def on(self, event="", handler=None, *_a, **_k):
            self._rec.handlers.append((str(event), handler))
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def label(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
            if self.cards:
                self.cards[-1]["texts"].append(str(text))
        return self._El(self)

    def icon(self, name="", *_a, **_k):
        if name:
            self.icons.append(str(name))
            if self.cards:
                self.cards[-1]["icons"].append(str(name))
        return self._El(self)

    def row(self, *_a, **_k):
        return self._El(self)

    def column(self, *_a, **_k):
        return self._El(self)

    def button(self, *_a, **_k):
        self.button_icons.append(str(_k.get("icon", "")))
        return self._El(self)


def _loss_note(message="Foreign keys (fk) are not supported and were removed."):
    return ConversionWarning(
        object_name="t", classification=Classification.MANUAL, message=message
    )


def _recommendation_note(message="The integer key was kept; consider a UUID key."):
    return ConversionWarning(
        object_name="t",
        column_name="id",
        classification=Classification.MANUAL,
        kind=ConversionNoteKind.RECOMMENDATION,
        message=message,
    )


def test_split_conversion_notes_defaults_to_loss() -> None:
    # LOSS is what every note historically meant, so anything that does not opt into
    # RECOMMENDATION -- including a payload restored from an older snapshot -- keeps
    # its current (warning) treatment.
    from dsql_migrator.ui.schema_conversion import split_conversion_notes

    losses, recs = split_conversion_notes([_loss_note(), _recommendation_note()])
    assert len(losses) == 1 and len(recs) == 1
    assert losses[0].kind is ConversionNoteKind.LOSS  # implicit default
    assert split_conversion_notes([]) == ([], [])


def test_conversion_notes_render_recommendations_in_their_own_section() -> None:
    """A recommendation must not read "Review needed" with a warning icon.

    A kept AUTO_INCREMENT key converts perfectly and works -- switching to a
    UUID/random key is throughput advice, not a defect. It used to sit under
    "Conversion warnings" with the same mark as a removed foreign key, which
    overstated it.
    """
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    ui = _NotesUi()
    _render_conversion_warnings(ui, [_recommendation_note(), _loss_note()])

    assert "Conversion warnings" in ui.texts
    assert "Recommendations" in ui.texts
    # The words Evaluation uses: the advice is a category, the real gap has its severity.
    assert ui.texts.count("Recommended") == ui.texts.count("Review needed") == 1


def test_conversion_notes_carry_a_per_note_ai_icon_when_ai_is_on() -> None:
    # Each conversion note gets a compact AI-guidance ICON (mirrors Evaluation) instead
    # of a separate labeled "AI guidance" button, wired to open the object's chat.
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    opened: list = []
    ui = _NotesUi()
    _render_conversion_warnings(
        ui,
        [_loss_note(), _recommendation_note()],
        on_ai_chat=lambda o, s, d: opened.append(o),
        object_name="t",
        source_ddl="CREATE TABLE t (...)",
        deterministic_ddl="CREATE TABLE t (...)",
    )
    # One auto_awesome icon-button per note (2 notes), and no labeled "AI guidance".
    assert ui.button_icons.count("auto_awesome") == 2
    assert "AI guidance" not in ui.texts


def test_per_note_ai_icon_seeds_the_specific_note_not_the_generic_object() -> None:
    # Regression: clicking a warning's AI icon must ask about THAT warning, not the
    # generic "How should I convert <table>? Walk me through the DDL changes." The icon
    # now passes its note through to the opener, which builds a note-specific scope +
    # seed question.
    from dsql_migrator.ui.schema_conversion import (
        _conversion_note_question,
        _note_scope_key,
        _render_conversion_warnings,
    )

    calls: list = []
    ui = _NotesUi()
    loss = _loss_note("Foreign key fk_customer was removed (DSQL has no FKs).")
    rec = _recommendation_note("The integer key was kept; consider a UUID key.")
    _render_conversion_warnings(
        ui,
        [loss, rec],
        on_ai_chat=lambda o, s, d, n=None: calls.append((o, n)),
        object_name="orders",
        source_ddl="SRC",
        deterministic_ddl="TGT",
    )
    # Invoke each captured click handler (one per note).
    click_handlers = [h for (ev, h) in ui.handlers if ev == "click.stop" and h]
    assert len(click_handlers) == 2
    for h in click_handlers:
        h()
    # Each click carried its SPECIFIC note (never None -> never the generic question).
    assert len(calls) == 2 and all(n is not None for (_o, n) in calls)
    notes = [n for (_o, n) in calls]
    # Distinct notes -> distinct scopes (so a second click re-seeds, not re-focuses).
    assert _note_scope_key(notes[0]) != _note_scope_key(notes[1])
    # The seed embeds the note's real message, grounded on the object.
    q = _conversion_note_question("orders", loss)
    assert "orders" in q and "Foreign key fk_customer was removed" in q


def test_conversion_notes_omit_the_warnings_heading_when_only_advice() -> None:
    # A table whose ONLY note is advice must not show a "Conversion warnings" heading
    # at all -- there is nothing wrong with it.
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    ui = _NotesUi()
    _render_conversion_warnings(ui, [_recommendation_note()])
    assert "Conversion warnings" not in ui.texts
    assert "Recommendations" in ui.texts
    assert "Review needed" not in ui.texts and "warning" not in ui.icons


def test_recommendations_explanation_is_a_tooltip_not_standing_text() -> None:
    # The "optional, not problems to fix" wording belongs in a help tooltip: the badge
    # and heading already carry it, and this block repeats per object, so a permanent
    # paragraph is noise.
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    ui = _NotesUi()
    _render_conversion_warnings(ui, [_recommendation_note()])
    assert "help_outline" in ui.icons
    assert any("not problems to fix" in t for t in ui.tooltips)
    # It must NOT be rendered as a visible label.
    assert not any("not problems to fix" in t for t in ui.texts)


# ---------------------------------------------------------------------------
# DDL diff rendering — AWS code-surface treatment
# ---------------------------------------------------------------------------


class _DiffCellUi:
    """Double recording a diff cell's emitted labels and the classes applied."""

    def __init__(self):
        self.labels: list[str] = []
        self.classes: list[str] = []

    class _El:
        def __init__(self, rec):
            self._rec = rec

        def classes(self, value="", *_a, **_k):
            if value:
                self._rec.classes.append(value)
            return self

        def props(self, *_a, **_k):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def label(self, text="", *_a, **_k):
        self.labels.append(str(text))
        return self._El(self)

    def row(self, *_a, **_k):
        return self._El(self)


# ---------------------------------------------------------------------------
# Object browser — layout + apply lock
# ---------------------------------------------------------------------------


def _browser_fn_source() -> str:
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    return inspect.getsource(sc._render_browser_and_preview)


def test_bulk_select_buttons_live_in_the_source_header() -> None:
    """Select all / Unselect all belong on the source ("Source (MySQL/PostgreSQL)") header row.

    On their own row below the header they pushed the source filter box down, so the
    source and target panels started at different y-positions and the side-by-side
    comparison read as misaligned.
    """
    src = _browser_fn_source()
    header_at = src.index("Source (")
    select_all_at = src.index('"Select all"')
    filter_at = src.index('placeholder="Filter objects by name"')
    # The bulk buttons come AFTER the header label and BEFORE the filter input...
    assert header_at < select_all_at < filter_at
    # ...and inside the same header row, i.e. no separate full-width row is opened
    # between the header label and the buttons.
    between = src[header_at:select_all_at]
    assert 'classes("items-center gap-1 w-full no-wrap")' not in between


def test_pk_legend_is_below_the_tree_so_both_panels_align() -> None:
    # The legend used to sit between the filter and the tree, pushing the SOURCE tree
    # down while the target tree started right after its filter.
    src = _browser_fn_source()
    filter_at = src.index('placeholder="Filter objects by name"')
    tree_at = src.index("tree = ui.tree(")
    legend_at = src.index('"Table has a primary key"')
    assert filter_at < tree_at < legend_at, (
        "the PK legend must render after the tree, not between filter and tree"
    )


def test_pk_legend_says_the_key_is_needed_to_migrate_not_by_aurora_dsql() -> None:
    # v0.1.595 D2 follow-up -- FAILS WITHOUT THE FIX: the legend read "No primary key
    # (required for Aurora DSQL)", but Aurora DSQL can create a table without one; the
    # tool needs it (Full Load pages by it, CDC applies by it). Same words as the leaf
    # tooltip and the Data Migration table picker's legend.
    import inspect

    from dsql_migrator.ui.data_migration import _selection_ui

    legend = '"No primary key (required to migrate to Aurora DSQL)"'
    src = _browser_fn_source()
    assert legend in src
    assert legend in inspect.getsource(_selection_ui)
    assert "required for Aurora DSQL" not in src


def test_object_browser_takes_an_apply_in_progress_flag() -> None:
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    params = inspect.signature(sc._render_browser_and_preview).parameters
    assert "apply_in_progress" in params
    assert params["apply_in_progress"].default is False  # opt-in, never locks by accident


def test_conversion_chat_wires_use_as_target_ddl_footer() -> None:
    # The per-object conversion chat now recloses the advisory loop: a reply with a
    # single fenced ```sql block gets a "Use as target DDL" footer that (after a
    # denylist check) adopts it as the object's edited target DDL -> Apply. This also
    # makes validate_suggested_sql (previously imported-unused) actually used.
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    assert 'footer_label="Use as target DDL"' in src
    # G105: the footer's visibility and its click run the same adopt_ddl_from_reply, which
    # takes only this object's statements from the reply, denylist-checks them and merges
    # them into its current target DDL -- so a shown button never refuses.
    assert "adopt_ddl_from_reply" in src
    assert src.count("_adoption(md)") == 2
    assert "validate_suggested_sql" in inspect.getsource(sc.adopt_ddl_from_reply)
    assert "set_edited_target_ddl" in src   # adopts into the editor, not the target


def test_object_browser_takes_a_reimplement_opener() -> None:
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    params = inspect.signature(sc._render_browser_and_preview).parameters
    assert "on_reimplement_chat" in params
    assert params["on_reimplement_chat"].default is None  # AI-off -> no button


def test_not_migrated_banner_offers_the_re_create_ai_action() -> None:
    # The banner listing the triggers/routines/events this tool does not migrate carries
    # an AI DBA action that deep-links the re-create chat -- turning bare counts into
    # "name each object + how to re-create it". Gated on the opener (AI on).
    src = _browser_fn_source()
    assert "Ask AI DBA how to re-create these" in src
    banner_at = src.index("not_migrated_notice(")
    button_at = src.index('"Ask AI DBA how to re-create these",')  # the button's label
    assert banner_at < button_at  # the action sits with the banner
    guard_at = src.rindex("if on_reimplement_chat is not None:", 0, button_at)
    assert guard_at < button_at  # no button unless the opener was wired
    # The banner is rendered with the source engine's wording.
    assert "is_postgres=source_type is SourceType.POSTGRES" in src[banner_at:button_at]


def _not_migrated_inventory(*, aggregate: bool = False, events: bool = True):
    from dsql_migrator.core.models import ObjectRef, ObjectType

    routines = [ObjectRef(name="r1", object_type=ObjectType.PROCEDURE)]
    if aggregate:
        routines.append(
            ObjectRef(name="agg(integer)", object_type=ObjectType.FUNCTION,
                      unsupported_kind="aggregate")
        )
    return SourceInventory(
        tables=[TableDef(name="orders")],
        triggers=[
            ObjectRef(name="t1", object_type=ObjectType.TRIGGER),
            ObjectRef(name="t2", object_type=ObjectType.TRIGGER),
        ],
        routines=routines,
        events=[ObjectRef(name="e1", object_type=ObjectType.EVENT)] if events else [],
    )


def test_not_migrated_banner_says_triggers_and_routines_are_re_created_by_hand() -> None:
    """Aurora DSQL supports triggers and PL/pgSQL routines, so the banner no longer says
    it "does not support" them or sends their logic to the application: the tool does not
    migrate them, a MySQL one is rewritten in PL/pgSQL and created by hand, a trigger only
    after the data load; only events (no scheduler) go outside the database."""
    from dsql_migrator.ui.schema_conversion import not_migrated_notice

    header, body = not_migrated_notice(_not_migrated_inventory(), is_postgres=False)
    assert header == "Some source objects are not migrated"
    assert body.startswith(
        "2 trigger(s), 1 stored routine(s), 1 event(s) are not shown below: this tool "
        "does not migrate them."
    )
    assert (
        "rewrite the triggers and routines in PL/pgSQL and create them on the target by hand"
        in body
    )
    assert "Create a trigger only after the data load (at cut over for a CDC migration)" in body
    assert "the copied rows already hold what the source trigger did" in body
    assert "move the events to an external scheduler such as Amazon EventBridge Scheduler" in body
    assert "does not support" not in body and "in your application" not in body

    # Nothing left out -> no banner.
    assert not_migrated_notice(
        SourceInventory(tables=[TableDef(name="orders")]), is_postgres=False
    ) is None


def test_not_migrated_banner_postgres_wording_and_aggregates() -> None:
    """A PostgreSQL trigger or routine is re-created from its definition (never "rewritten
    in PL/pgSQL", never "MySQL"); an aggregate or window function, which Evaluation grades
    UNSUPPORTED, is counted apart and has no Aurora DSQL form; with no trigger there is no
    trigger timing."""
    from dsql_migrator.ui.schema_conversion import not_migrated_notice

    _header, body = not_migrated_notice(
        _not_migrated_inventory(aggregate=True, events=False), is_postgres=True
    )
    assert body.startswith(
        "2 trigger(s), 1 stored routine(s), 1 routine(s) with no Aurora DSQL form are not "
        "shown below"
    )
    assert (
        "re-create the triggers and routines on the target by hand from their definitions"
        in body
    )
    assert "MySQL" not in body
    # "rewrite" appears only in the advice for a routine in another language.
    assert "rewrite the" not in body
    assert (
        "Aurora DSQL has no user-defined aggregates or window functions, and runs "
        "functions and procedures only in SQL or PL/pgSQL: compute an aggregate or window "
        "function in a query or the application, and rewrite a routine in another "
        "language in PL/pgSQL or move it to the application."
    ) in body
    assert "event" not in body

    from dsql_migrator.core.models import ObjectRef, ObjectType

    routines_only = SourceInventory(
        routines=[ObjectRef(name="f()", object_type=ObjectType.FUNCTION)]
    )
    _h, solo = not_migrated_notice(routines_only, is_postgres=True)
    assert "re-create the routines on the target by hand" in solo
    assert "Create a trigger" not in solo


def _collected_truncate_and_language_inventory():
    """A PostgreSQL inventory read by the real collectors (doubles only): one trigger that
    fires on TRUNCATE, one plain trigger and one PL/Perl function."""
    from dsql_migrator.core.source_dialect.postgres import (
        _pg_collect_routines,
        _pg_collect_triggers,
    )

    from tests.test_source_dialect import _DispatchPgConnection

    triggers = _pg_collect_triggers(_DispatchPgConnection({"pg_trigger": lambda _p: [
        {"name": "orders.orders_trunc", "on_truncate": True},
        {"name": "orders.audit_ins", "on_truncate": False},
    ]}), "app")
    routines = _pg_collect_routines(_DispatchPgConnection({"pg_proc": lambda _p: [
        {"name": "audit_perl()", "kind": "f", "language": "plperl"},
    ]}), "app")
    return SourceInventory(
        tables=[TableDef(name="app.orders")],
        triggers=[t.model_copy(update={"name": f"app.{t.name}"}) for t in triggers],
        routines=[r.model_copy(update={"name": f"app.{r.name}"}) for r in routines],
    )


def test_generate_ddl_counts_a_truncate_trigger_and_a_routine_in_another_language() -> None:
    """v0.1.594 (l). FAILS WITHOUT THE FIX: the TRUNCATE trigger was counted with the
    triggers re-created from their definitions, and the PL/Perl function with the
    routines, though Aurora DSQL refuses both as they are. Evaluation now marks them, so the
    Generate event counts them apart, and its summary says what to do with each."""
    from dsql_migrator.ui.schema_conversion import (
        generate_ddl_event_data,
        generate_ddl_summary,
    )

    data = generate_ddl_event_data(
        [f"{TABLE_PREFIX}app.orders"], _collected_truncate_and_language_inventory()
    )
    assert (data["triggers"], data["truncate_triggers"]) == (1, 1)
    assert (data["routines"], data["unsupported_routines"]) == (0, 1)
    text = generate_ddl_summary(data)
    assert (
        "Not migrated by this tool: 1 trigger(s), 1 TRUNCATE trigger(s), 1 routine(s) with "
        "no Aurora DSQL form (re-create the triggers on Aurora DSQL by hand, a trigger only "
        "after the data load, at cut over for a CDC migration; TRUNCATE triggers have no "
        "Aurora DSQL form: put their logic in a statement-level DELETE trigger that acts "
        "only on the deletes that empty the table (it fires on every DELETE), re-create one "
        "that also fires on other events for them without OR TRUNCATE, and skip one that "
        "only refuses TRUNCATE; aggregates, window functions and routines in other "
        "languages have no Aurora DSQL form)"
    ) in text
    assert text.count("only after the data load") == 1

    # A TRUNCATE trigger alone still gets the trigger timing, once, as its own advice.
    alone = generate_ddl_summary({"converted": 1, "truncate_triggers": 2})
    assert alone.endswith(
        "Not migrated by this tool: 2 TRUNCATE trigger(s) (TRUNCATE triggers have no "
        "Aurora DSQL form: put their logic in a statement-level DELETE trigger that acts "
        "only on the deletes that empty the table (it fires on every DELETE), re-create one "
        "that also fires on other events for them without OR TRUNCATE, and skip one that "
        "only refuses TRUNCATE; create a trigger only after the data load, at cut over for "
        "a CDC migration)"
    )


def test_not_migrated_banner_names_a_truncate_trigger_and_a_routine_in_another_language() -> None:
    """v0.1.594 (m). FAILS WITHOUT THE FIX: the banner told the operator to re-create the
    TRUNCATE trigger and the PL/Perl function "from their definitions", which Aurora DSQL
    refuses. It now names them apart and says what to do with each, in Evaluation's words."""
    from dsql_migrator.ui.schema_conversion import not_migrated_notice

    header, body = not_migrated_notice(
        _collected_truncate_and_language_inventory(), is_postgres=True
    )
    assert header == "Some source objects are not migrated"
    assert body.startswith(
        "1 trigger(s), 1 TRUNCATE trigger(s), 1 routine(s) with no Aurora DSQL form are not "
        "shown below: this tool does not migrate them."
    )
    # The plain trigger is re-created from its definition; the routine is not among those.
    assert "re-create the triggers on the target by hand from their definitions." in body
    assert "triggers and routines" not in body
    assert (
        " Aurora DSQL has no TRUNCATE: put a TRUNCATE trigger's logic in a statement-level "
        "DELETE trigger that acts only on the deletes that empty the table (a DELETE "
        "trigger fires on every DELETE). A TRUNCATE trigger that also fires on other events "
        "is re-created for them without OR TRUNCATE; one that only refuses TRUNCATE needs "
        "no replacement. Create a trigger only after the data load (at cut over for a CDC "
        "migration)"
    ) in body
    assert body.count("Create a trigger only after the data load") == 1
    assert "only in SQL or PL/pgSQL" in body
    assert "rewrite a routine in another language in PL/pgSQL" in body

    # A TRUNCATE trigger alone: its own advice, then the timing; nothing re-created "from
    # their definitions".
    from dsql_migrator.core.models import ObjectRef, ObjectType

    _h, alone = not_migrated_notice(SourceInventory(triggers=[ObjectRef(
        name="app.t.t_trunc", object_type=ObjectType.TRIGGER,
        unsupported_kind="TRUNCATE trigger",
    )]), is_postgres=True)
    assert alone == (
        "1 TRUNCATE trigger(s) are not shown below: this tool does not migrate them. "
        "Aurora DSQL has no TRUNCATE: put a TRUNCATE trigger's logic in a statement-level "
        "DELETE trigger that acts only on the deletes that empty the table (a DELETE "
        "trigger fires on every DELETE). A TRUNCATE trigger that also fires on other events "
        "is re-created for them without OR TRUNCATE; one that only refuses TRUNCATE needs "
        "no replacement. Create a trigger only after the data load (at cut over for a CDC "
        "migration): the copied rows already hold what the source trigger did, so a "
        "trigger created earlier applies it again."
    )


def test_a_truncate_trigger_on_other_events_too_is_told_to_keep_them_and_act_only_on_a_wipe() -> None:
    """v0.1.594 step 16 review follow-up. FAILS WITHOUT THE FIX, both ways:

    * ``AFTER INSERT OR TRUNCATE`` is marked a TRUNCATE trigger by the collector, so it
      never counts among the plain triggers told to be re-created from their definitions;
      the banner and the Generate summary said only to put its logic in a DELETE trigger,
      and its INSERT firing was lost on the target.
    * The replacement DELETE trigger fires on every DELETE, not only on the deletes that
      empty the table (what TRUNCATE did), so a guard that refused TRUNCATE would refuse
      every DELETE; neither text said so, nor that such a guard needs no replacement."""
    from dsql_migrator.core.source_dialect.postgres import _pg_collect_triggers
    from dsql_migrator.ui.schema_conversion import (
        generate_ddl_event_data,
        generate_ddl_summary,
        not_migrated_notice,
    )

    from tests.test_source_dialect import _DispatchPgConnection

    (trigger,) = _pg_collect_triggers(_DispatchPgConnection({"pg_trigger": lambda _p: [
        {"name": "orders.t_ins_trunc", "on_truncate": True},
    ]}), "app")
    inventory = SourceInventory(tables=[TableDef(name="app.orders")], triggers=[trigger])
    _header, body = not_migrated_notice(inventory, is_postgres=True)
    summary = generate_ddl_summary(
        generate_ddl_event_data([f"{TABLE_PREFIX}app.orders"], inventory)
    )
    assert "from their definitions" not in body
    assert "re-created for them without OR TRUNCATE" in body
    assert "re-create one that also fires on other events for them without OR TRUNCATE" in (
        summary
    )
    for text in (body, summary):
        assert "fires on every DELETE" in text, text
        assert "acts only on the deletes that empty the table" in text, text
    assert "one that only refuses TRUNCATE needs no replacement" in body
    assert "skip one that only refuses TRUNCATE" in summary


def test_not_migrated_seed_question_per_engine() -> None:
    """The re-create chat's first question asks how to re-create each object on Aurora
    DSQL (no longer "that Aurora DSQL can't convert" / "reimplement it in application
    logic"); a PostgreSQL source, which has no scheduled events, is not asked about them
    and never reads MySQL's "rewritten in PL/pgSQL"."""
    from dsql_migrator.ui.schema_conversion import not_migrated_seed_question

    mysql = not_migrated_seed_question("MySQL")
    assert "this tool does not migrate" in mysql and "can't convert" not in mysql
    assert "give its name, briefly explain what it does" in mysql
    assert "rewritten in PL/pgSQL for a trigger or routine" in mysql
    assert "an external scheduler for an event" in mysql
    pg = not_migrated_seed_question("PostgreSQL")
    assert "this tool does not migrate" in pg
    assert "give its name, briefly explain what it does" in pg
    assert "event" not in pg and "rewritten" not in pg


def test_generate_does_not_auto_open_ai_reimplementation_chat() -> None:
    # Re-create help is ON-DEMAND, matching every other step: Generate posts the
    # conversion event (counts) but must NOT auto-fire an AI turn -- the user opens it
    # via the banner's "Ask AI DBA how to re-create these" button. (Auto-opening was
    # the app's only auto-fired AI turn; it was removed for consistency + to not spend
    # tokens without a click.)
    src = _browser_fn_source()
    gen_at = src.index("async def on_generate")
    clear_at = src.index("def on_clear", gen_at)
    on_generate_body = src[gen_at:clear_at]
    assert "on_reimplement_chat()" not in on_generate_body  # no auto-fire on Generate

    # The reimplementation chat still exists (on-demand) and is seeded to give each
    # object's NAME + explanation + how-to.
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    module_src = inspect.getsource(sc)
    assert "give its " in module_src and "briefly explain what it does" in module_src
    # ...and the banner button remains the on-demand entry point.
    assert "Ask AI DBA how to re-create these" in src


def test_apply_in_progress_locks_every_selection_control() -> None:
    """A running apply must freeze the selection AND the DDL it is executing.

    The worker was handed a fixed object list at start, so re-ticking cannot change
    what it writes -- it would only desynchronize the screen from the target. Worse,
    "Generate DDL" or "Reset all" mid-run would swap or discard the DDL under the
    in-flight apply.
    """
    src = _browser_fn_source()
    # Each control is guarded by the flag.
    for control in ("select_all_btn", "unselect_all_btn", "src_filter", "tree", "gen_btn"):
        assert control in src, control
    # The tree, filter and bulk buttons are disabled under the flag.
    assert src.count("if apply_in_progress:") >= 4
    # Quasar's q-tree has NO `disable` prop, so props("disable") is silently ignored
    # and the tree would stay fully clickable. It must be blocked with
    # pointer-events-none (the same way the Data Migration table picker does it).
    assert 'tree.classes("pointer-events-none opacity-70")' in src
    assert 'tree.props("disable")' not in src, (
        "q-tree ignores the disable prop -- use pointer-events-none"
    )
    # q-input DOES accept disable, so the filter can use the prop.
    assert 'src_filter.props("disable")' in src
    # Generate and Reset are both blocked (they would change the applied DDL).
    assert "gen_btn.disable()" in src
    assert "reset_btn.disable()" in src
    # And the user is told why, rather than facing silently dead controls.
    assert "Selection is locked while the schema apply runs" in src


def test_apply_in_progress_is_wired_from_the_step_status() -> None:
    # The flag must come from the real in-progress signal, not be hardcoded.
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    screen_src = inspect.getsource(sc.build_schema_conversion_screen)
    assert "apply_in_progress=status is StepStatus.IN_PROGRESS" in screen_src


# ---------------------------------------------------------------------------
# View source DDL — readable, and diffable against the pretty-printed target
# ---------------------------------------------------------------------------


_RAW_VIEW = (
    "CREATE ALGORITHM=UNDEFINED DEFINER=`appuser`@`%` SQL SECURITY DEFINER VIEW "
    "`ecommerce_demo`.`customer_order_summary` AS select `c`.`customer_id` AS "
    "`customer_id`,`co`.`country_name` AS `country_name`,count(distinct "
    "`o`.`order_id`) AS `order_count` from ((`ecommerce_demo`.`customers` `c` join "
    "`ecommerce_demo`.`countries` `co` on((`co`.`country_id` = `c`.`country_id`))) "
    "left join `ecommerce_demo`.`orders` `o` on((`o`.`customer_id` = "
    "`c`.`customer_id`))) group by `c`.`customer_id`,`co`.`country_name`"
)


def test_view_source_ddl_is_pretty_printed() -> None:
    """MySQL returns SHOW CREATE VIEW on ONE line; the diff needs it formatted.

    Shown raw it was an unreadable wall of text -- and unusable in the side-by-side
    view, where the target side IS pretty-printed, so a one-line source could never
    align with it.
    """
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(
        ViewDef(name="ecommerce_demo.customer_order_summary", definition=_RAW_VIEW)
    )
    assert len(out.splitlines()) > 5, "the one-line definition must be broken up"
    assert "CREATE VIEW" in out
    # The SELECT list is on its own lines, not run together.
    assert "SELECT\n" in out


def test_view_source_ddl_drops_server_metadata() -> None:
    # ALGORITHM, DEFINER and SQL SECURITY DEFINER are server bookkeeping irrelevant to the
    # conversion -- and sqlglot mangles DEFINER's backticks into double quotes when it
    # round-trips them, which would show the user invalid MySQL. SQL SECURITY INVOKER is
    # kept: the conversion carries it (test_view_source_ddl_keeps_what_the_conversion_carries).
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(ViewDef(name="v", definition=_RAW_VIEW))
    assert "DEFINER" not in out
    assert "ALGORITHM" not in out
    assert "SQL SECURITY" not in out
    assert '"appuser"' not in out  # the mangled form must never appear


def test_view_source_ddl_keeps_what_the_conversion_carries() -> None:
    """v0.1.593 A2: the conversion carries SQL SECURITY INVOKER and a check option (as Aurora
    DSQL view options), so the source pane shows both. A trailing CHECK OPTION, which
    sqlglot cannot read, left the whole source on one line; it is formatted, the clause put
    back after the body as written."""
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(
        ViewDef(
            name="app.v",
            definition=(
                "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY INVOKER VIEW "
                "`app`.`v` AS select `app`.`t`.`id` AS `id` from `app`.`t` "
                "where (`app`.`t`.`id` > 0) WITH LOCAL CHECK OPTION"
            ),
        )
    )
    assert out.startswith("CREATE SQL SECURITY INVOKER VIEW `app`.`v` AS\nSELECT"), out
    assert out.endswith("\nWITH LOCAL CHECK OPTION"), out
    assert "DEFINER" not in out and "ALGORITHM" not in out
    assert len(out.splitlines()) > 3


def test_pg_view_source_ddl_shows_the_views_options() -> None:
    """The PostgreSQL source pane is the converter's verbatim CREATE VIEW: with the view's
    options (pg_class.reloptions), as the target has them."""
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(
        ViewDef(
            name="app.v",
            definition=" SELECT t.id\n   FROM app.t;",
            options=("security_invoker=true",),
        ),
        source_type=SourceType.POSTGRES,
    )
    assert out == 'CREATE VIEW "app"."v" WITH (security_invoker=true) AS\nSELECT t.id\n   FROM app.t'


def test_view_source_ddl_keeps_unparseable_definitions_verbatim() -> None:
    # An unparseable definition is exactly when the user needs the source as-is.
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    junk = "CREATE VIEW x AS SELECT ((( not sql at all %%%"
    assert render_source_view_ddl(ViewDef(name="x", definition=junk)) == junk


def test_view_source_ddl_wraps_a_bare_select_body() -> None:
    # Some introspection paths return only the SELECT body; the CREATE VIEW header
    # must survive pretty-printing or the source loses the object's identity.
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(ViewDef(name="s.v", definition="select 1 as a"))
    assert out.startswith("CREATE VIEW s.v")
    assert "SELECT" in out


def test_view_source_ddl_reports_a_missing_definition() -> None:
    from dsql_migrator.ui.schema_conversion import render_source_view_ddl

    out = render_source_view_ddl(ViewDef(name="s.v", definition=""))
    assert "unavailable" in out.lower()
    assert "s.v" in out


class _DdlPaneUi:
    """Double recording what the DDL comparison renders (codemirror calls, labels)."""

    def __init__(self):
        self.labels: list[str] = []
        self.editors: list[dict] = []
        self.css: list[str] = []
        self.clicks: list = []
        self.dialogs_opened: int = 0

    class _El:
        def __init__(self, rec):
            self._rec = rec

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def __getattr__(self, _name):
            return lambda *_a, **_k: self

    def codemirror(self, value="", **kwargs):
        entry = {"value": value, **kwargs, "props": [], "classes": []}
        self.editors.append(entry)
        return self._PropEl(self, entry)

    class _PropEl:
        """Element double recording ``.props()`` and ``.classes()`` on its editor."""

        def __init__(self, rec, entry):
            self._rec = rec
            self._entry = entry

        def props(self, value="", *_a, **_k):
            if value:
                self._entry["props"].append(str(value))
            return self

        def classes(self, value="", *_a, **_k):
            if value:
                self._entry["classes"].append(str(value))
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def __getattr__(self, _name):
            return lambda *_a, **_k: self

    def label(self, text="", *_a, **_k):
        self.labels.append(str(text))
        return self._El(self)

    def add_css(self, css="", *_a, **_k):
        self.css.append(str(css))

    def button(self, *_a, on_click=None, **_k):
        # Record every button's click handler so a test can invoke expand and see what it
        # does, instead of only grepping the source for the button's existence.
        if on_click is not None:
            self.clicks.append(on_click)
        return self._El(self)

    class _Dialog:
        def __init__(self, rec):
            self._rec = rec

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def open(self):
            self._rec.dialogs_opened += 1

        def close(self, *_a, **_k):
            return None

        def __getattr__(self, _name):
            return lambda *_a, **_k: self

    def dialog(self, *_a, **_k):
        return _DdlPaneUi._Dialog(self)

    def __getattr__(self, _name):
        return lambda *_a, **_k: self._El(self)


def test_ddl_comparison_renders_each_side_in_its_own_dialect() -> None:
    """Each pane is a real editor highlighted in ITS dialect, not one generic code block.

    The hand-built diff table this replaces had no syntax highlighting at all, and wrapped
    long lines with ``break-all`` -- an ENUM list came out split mid-token across two visual
    rows, which also pushed the two sides out of vertical alignment.
    """
    from dsql_migrator.ui.schema_conversion import _render_ddl_diff

    ui = _DdlPaneUi()
    _render_ddl_diff(ui, "CREATE TABLE `t` (`id` int)", 'CREATE TABLE "t" ("id" INT)')

    assert len(ui.editors) == 2, ui.editors
    source, target = ui.editors
    assert source["language"] == "MySQL", source
    assert target["language"] == "PostgreSQL", target
    assert source["value"] == "CREATE TABLE `t` (`id` int)"
    assert target["value"] == 'CREATE TABLE "t" ("id" INT)'
    # Both sides are still named, so the panes are never ambiguous.
    assert "Source — MySQL" in ui.labels
    assert "Target — Aurora DSQL" in ui.labels


def test_ddl_comparison_labels_and_highlights_a_postgres_source_as_postgres() -> None:
    """A PostgreSQL source pane must read as PostgreSQL, not be mislabeled as MySQL.

    The left "source" pane holds the session source's DDL; for a PostgreSQL source it
    must be titled "Source — PostgreSQL" and syntax-highlighted with the PostgreSQL
    CodeMirror language (the same id the DSQL/target pane uses), not "MySQL".
    """
    from dsql_migrator.ui.schema_conversion import _render_ddl_diff

    ui = _DdlPaneUi()
    _render_ddl_diff(
        ui,
        'CREATE TABLE "t" ("id" integer)',
        'CREATE TABLE "t" ("id" INT)',
        source_type=SourceType.POSTGRES,
    )

    assert len(ui.editors) == 2, ui.editors
    source, target = ui.editors
    assert source["language"] == "PostgreSQL", source
    assert target["language"] == "PostgreSQL", target
    assert "Source — PostgreSQL" in ui.labels
    assert "Source — MySQL" not in ui.labels
    assert "Target — Aurora DSQL" in ui.labels


def test_ddl_panes_do_not_wrap_lines() -> None:
    # One logical line stays one line and the editor scrolls horizontally, as a Markdown
    # fence and every editor do. Wrapping is what split ``'cancelled')`` mid-token before.
    from dsql_migrator.ui.schema_conversion import _render_ddl_diff

    ui = _DdlPaneUi()
    _render_ddl_diff(ui, "a", "b")
    for editor in ui.editors:
        assert editor["line_wrapping"] is False, editor


def test_ddl_pane_height_css_targets_the_editor_not_the_wrapper() -> None:
    """CodeMirror renders its own DOM, so a height on the wrapper does not reach it.

    A ``max-height`` on the outer element left ``.cm-editor`` at its default 256px and the
    taller pane was cut off mid-statement with no scrollbar to reveal it.
    """
    from dsql_migrator.ui.schema_conversion import _DDL_PANE_CSS, _render_ddl_diff

    # The INLINE pane rules must exist in their own right, not be satisfied by the unrelated
    # .ddl-expanded rules that carry the same substrings. Deleting the .ddl-pane block sent
    # the comparison panes back to CodeMirror's 256px default with no scroller cap -- the
    # clipping bug these rules fix -- yet a whole-sheet substring search still passed.
    pane_rules = [
        line for line in _DDL_PANE_CSS.splitlines()
        if line.strip().startswith(".ddl-pane")
    ]
    assert any(".ddl-pane .cm-editor" in r for r in pane_rules), _DDL_PANE_CSS
    scroller = next((r for r in pane_rules if ".ddl-pane .cm-scroller" in r), "")
    assert scroller, _DDL_PANE_CSS
    assert "max-height" in scroller and "overflow: auto" in scroller, scroller

    # And the inline panes actually carry the ddl-pane class, or the rules apply to nothing.
    ui = _DdlPaneUi()
    _render_ddl_diff(ui, "a", "b")
    assert ui.editors, "expected both panes to render"
    for editor in ui.editors:
        assert any("ddl-pane" in c for c in editor["classes"]), editor
    assert _DDL_PANE_CSS in ui.css, "the pane stylesheet was not injected"


def test_ddl_comparison_panes_are_not_editable() -> None:
    """The comparison is read-only; editing has its own mode behind the Edit button.

    ``readonly`` is the obvious guess and NiceGUI's CodeMirror silently ignores it -- the
    pane stayed editable (verified in a browser: contenteditable=true, typing worked), so a
    user could change the DDL here, watch it vanish on the next re-render, and have
    "Apply to target" still send the unedited version. ``disable`` reconfigures CodeMirror's
    ``editable`` compartment and actually blocks input.
    """
    from dsql_migrator.ui.schema_conversion import _render_ddl_diff

    ui = _DdlPaneUi()
    _render_ddl_diff(ui, "CREATE TABLE `t` (`id` int)", 'CREATE TABLE "t" ("id" INT)')

    assert ui.editors, "expected both panes to render"
    for editor in ui.editors:
        props = " ".join(editor["props"])
        assert "disable" in props, editor
        # A no-op prop must not stand in for the one that works.
        assert "readonly" not in props, editor
        # A read-only pane never writes back, so it takes no change handler.
        assert editor.get("on_change") is None, editor


def test_ddl_comparison_shows_the_edited_ddl_not_the_generated_one() -> None:
    """The comparison must show the edited DDL, since that is what Apply sends.

    Rendered, not grepped: an earlier version asserted the two source lines exist, so a later
    line that clobbered ``current`` back to the generated DDL passed while the saved edit
    vanished from view. This checks the target pane actually receives the edit.
    """
    from dsql_migrator.ui.schema_conversion import _render_editable_target

    edited = 'CREATE TABLE "t" ("id" INT); -- my edit'
    ui = _editable_target_ui()
    _render_editable_target(ui, _StubPreview(), _StubConvState(edited=edited))

    # Read-only mode renders two editors: source (left) and the effective target (right).
    targets = [e["value"] for e in ui.editors if e.get("language") == "PostgreSQL"]
    assert targets == [edited], (targets, edited)
    # The generated DDL is NOT what is shown when an edit exists.
    assert _StubPreview.target_ddl not in targets, targets


def test_split_target_ddl_fk_sections_separates_and_roundtrips() -> None:
    from dsql_migrator.ui.schema_conversion import (
        join_target_ddl_fk_sections,
        render_target_ddl,
        split_target_ddl_fk_sections,
    )

    script = render_target_ddl(_converted().tables[0])  # orders, has fk_customer
    create, fk = split_target_ddl_fk_sections(script)
    # CREATE side keeps the table + indexes but NOT the deferred FK ALTER.
    assert "CREATE TABLE" in create
    assert "ALTER TABLE" not in create.upper()
    # FK side is ONLY the post-load ADD CONSTRAINT.
    assert 'ADD CONSTRAINT "fk_customer"' in fk
    assert "CREATE TABLE" not in fk.upper()
    # Recombining keeps both (so the stored script stays whole for the post-load pass).
    joined = join_target_ddl_fk_sections(create, fk)
    assert "CREATE TABLE" in joined and 'ADD CONSTRAINT "fk_customer"' in joined


def test_split_target_ddl_fk_sections_verbatim_when_no_fk() -> None:
    from dsql_migrator.ui.schema_conversion import split_target_ddl_fk_sections

    # Nothing to separate -> the script is returned untouched (no reflow/mangling).
    script = 'CREATE TABLE "t" ("id" INT); -- note'
    create, fk = split_target_ddl_fk_sections(script)
    assert create == script
    assert fk == ""


def test_editing_create_part_preserves_fk_for_post_load_pass() -> None:
    # Risk-B guard: the editable box shows only CREATE, but on edit the FK section is
    # recombined back, so the STORED edited DDL keeps the FK ALTER and
    # applied_table_conversions still feeds it to the post-load foreign-key pass.
    from dsql_migrator.ui.schema_conversion import (
        join_target_ddl_fk_sections,
        render_target_ddl,
        split_target_ddl_fk_sections,
    )

    result = _converted()
    conversion = next(t for t in result.tables if t.table == "orders")
    create, fk = split_target_ddl_fk_sections(render_target_ddl(conversion))
    # The user edits ONLY the CREATE part (the FK section is read-only).
    create_edited = (
        create + '\n\nCREATE INDEX ASYNC "ix_new_fk" ON "orders" ("customer_id");'
    )
    stored = join_target_ddl_fk_sections(create_edited, fk)

    applied = applied_table_conversions(result, {"orders": stored})
    # The CREATE edit is honored...
    assert any("ix_new_fk" in ddl for ddl in applied["orders"].index_ddls)
    # ...and the foreign key still reaches the post-load pass (not dropped by the split).
    assert applied["orders"].foreign_key_ddls
    assert 'ADD CONSTRAINT "fk_customer"' in applied["orders"].foreign_key_ddls[0]


def test_editable_target_shows_fk_in_separate_readonly_section() -> None:
    # The FK ADD CONSTRAINT is rendered in its own read-only pane, not intermixed in
    # the editable/diff target (which shows CREATE only).
    from dsql_migrator.ui.schema_conversion import (
        _render_editable_target,
        render_target_ddl,
    )

    script = render_target_ddl(_converted().tables[0])  # orders + fk_customer
    ui = _editable_target_ui()
    _render_editable_target(ui, _StubPreview(), _StubConvState(edited=script))

    pg_editors = [e for e in ui.editors if e.get("language") == "PostgreSQL"]
    fk_panes = [e for e in pg_editors if "ADD CONSTRAINT" in e["value"]]
    diff_targets = [e for e in pg_editors if "ADD CONSTRAINT" not in e["value"]]
    # A separate FK pane exists and is read-only (disabled), and the diff target is
    # CREATE-only (the FK ALTER is not shown in the editable comparison).
    assert fk_panes, pg_editors
    assert all("disable" in " ".join(e["props"]) for e in fk_panes)
    assert diff_targets and all(
        "CREATE TABLE" in e["value"] and "ALTER TABLE" not in e["value"].upper()
        for e in diff_targets
    )


def _editable_target_ui():
    """A ``_DdlPaneUi`` that also records buttons, so both modes can be inspected."""

    class _Ui(_DdlPaneUi):
        def __init__(self):
            super().__init__()
            self.buttons: list[str] = []

        def button(self, text="", *_a, on_click=None, **_k):
            if text:
                self.buttons.append(str(text))
            if on_click is not None:
                self.clicks.append(on_click)
            return self._El(self)

    return _Ui()


class _StubConvState:
    def __init__(self, edited=None):
        self._edited = edited

    def get_edited_target_ddl(self, _name):
        return self._edited

    def set_edited_target_ddl(self, _name, _value):
        pass

    def clear_edited_target_ddl(self, _name):
        pass

    def get_apply_result(self, _name):
        return None


class _StubPreview:
    object_name = "ecommerce.orders"
    source_ddl = "CREATE TABLE `orders` (`id` int)"
    target_ddl = 'CREATE TABLE "orders" ("id" INT)'


def test_edit_mode_labels_the_pane_as_the_target() -> None:
    """Entering Edit must not leave an unlabeled code box.

    The editor used to render bare: both headers disappeared, so nothing said it is the
    TARGET being changed. Since the source pane is read-only by design, mistaking one for
    the other is a plausible misread of a screen whose whole point is source-vs-target.
    """
    from dsql_migrator.ui.schema_conversion import _render_editable_target

    ui = _editable_target_ui()
    _render_editable_target(ui, _StubPreview(), _StubConvState())
    # Read-only mode names both sides.
    assert "Source — MySQL" in ui.labels
    assert "Target — Aurora DSQL" in ui.labels

    # The editing branch is only reachable through the Edit button's handler, which a
    # double cannot click, so assert on that branch's source.
    import inspect

    from dsql_migrator.ui import schema_conversion

    src = inspect.getsource(schema_conversion._render_editable_target)
    editing_branch = src.split("else:", 1)[1]
    assert "_render_ddl_header(" in editing_branch, editing_branch[:400]
    assert 'title="Target — Aurora DSQL"' in editing_branch
    # "Editing" rides on that header band, not loose below the editor.
    assert 'trailing=lambda: render_state(ui, "Editing"' in editing_branch


def test_edit_mode_editor_matches_the_target_pane_treatment() -> None:
    # Same dialect highlighting and no wrapping as the read-only target pane, so switching
    # into Edit does not change how the SQL reads.
    import inspect

    from dsql_migrator.ui import schema_conversion

    editing = inspect.getsource(schema_conversion._render_editable_target).split(
        "else:", 1
    )[1]
    assert 'language="PostgreSQL"' in editing, editing[:400]
    assert "line_wrapping=False" in editing
    assert "ddl-pane" in editing
    # It IS editable -- unlike the comparison panes, this one writes to the buffer.
    assert "on_change=on_edit" in editing
    assert '.props("disable")' not in editing


def test_each_ddl_pane_offers_an_expand_to_a_content_sized_dialog() -> None:
    """A split view gives each pane half the window, which the DDL often outgrows.

    Measured against a real source: 14 of 18 tables had a line too long for a half-width
    pane and 4 exceeded its height. Both scroll, but reading a 144-character CHECK
    constraint through a half-width porthole is what makes an operator copy the DDL out to
    an editor instead of reviewing it here.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion

    src = inspect.getsource(schema_conversion._render_ddl_diff)
    # Both panes opt in, each with its own dialect so the expanded view highlights the same
    # way the pane did. The source pane's dialect follows the session's source engine
    # (MySQL or PostgreSQL) via ``source_engine``; the target is always DSQL (PostgreSQL).
    assert "expand_language=source_engine" in src, src
    assert 'expand_language="PostgreSQL"' in src, src

    expand = inspect.getsource(schema_conversion._render_expand_ddl_button)
    # Sized to the CONTENT, over the page rather than replacing it. A maximized dialog
    # covered a 1440x900 display to show a panel that needs ~1060x800 at its widest
    # (144-char line, 29 lines measured across a real source), and losing the page behind it
    # costs the context the comparison sat in.
    assert '.props("maximized")' not in expand, expand
    assert "width: min(1100px, 92vw)" in expand, expand
    # Read-only, like the pane it expands.
    assert '.props("disable")' in expand, expand
    # Its own height class, or it would inherit the 26rem cap it exists to escape. Check
    # the class actually applied, not prose: the docstring mentions ``ddl-pane`` by name.
    assert '.classes("w-full ddl-expanded")' in expand, expand
    assert '.classes("w-full ddl-pane")' not in expand, expand


def test_expanded_ddl_css_sizes_the_wrapper_and_the_scroller() -> None:
    """Sizing only the scroller leaves the wrapper at CodeMirror's 256px default.

    That produced a clipped editor under a tall blank band -- the same trap as the pane,
    one element further out.
    """
    from dsql_migrator.ui.schema_conversion import _DDL_PANE_CSS

    assert ".ddl-expanded {" in _DDL_PANE_CSS, _DDL_PANE_CSS
    assert ".ddl-expanded .cm-editor" in _DDL_PANE_CSS
    assert ".ddl-expanded .cm-scroller" in _DDL_PANE_CSS
    # ``height: auto`` on the WRAPPER is what lets the dialog track the DDL: CodeMirror
    # falls back to a fixed 256px otherwise, which pinned a 29-line DDL to the same height
    # as a 4-line one. Check that rule specifically -- ``.cm-editor`` carries the same
    # declaration, so searching the whole sheet for the string would pass without it.
    wrapper_rule = next(
        line for line in _DDL_PANE_CSS.splitlines()
        if line.strip().startswith(".ddl-expanded {")
    )
    assert "height: auto" in wrapper_rule, wrapper_rule
    # A cap still keeps a huge DDL on screen, and it is taller than the inline pane.
    assert "min(44rem, 74vh)" in _DDL_PANE_CSS
    assert "26rem" in _DDL_PANE_CSS  # the pane cap is still there for the inline view


def test_edit_mode_offers_no_expand() -> None:
    # The dialog is read-only; offering it beside a live editor would invite edits into a
    # copy that is discarded on close. In Edit the pane is already full width anyway.
    import inspect

    from dsql_migrator.ui import schema_conversion

    editing = inspect.getsource(schema_conversion._render_editable_target).split(
        "else:", 1
    )[1]
    assert "expand_language" not in editing, editing[:500]


def test_conversion_note_cards_match_the_evaluation_finding_treatment() -> None:
    """A note is one of this app's cards, not an outlined table cell.

    The rows carried a bare ``border``, which renders Tailwind's default near-black: it read
    as a table and put a harder line around a recommendation than Evaluation puts around an
    UNSUPPORTED finding. Both screens now use the same tinted surface with a matching *-200
    border.
    """
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    ui = _NotesUi()
    _render_conversion_warnings(ui, [_loss_note(), _recommendation_note()])

    # No uncolored border anywhere -- a bare `border` is Tailwind's near-black default.
    assert not any(
        "border" in c.split() and not any(t.startswith("border-") for t in c.split())
        for c in ui.classes
    ), ui.classes

    # WHICH note gets WHICH surface, not merely that both surfaces appear. A LOSS is the
    # neutral card, a RECOMMENDATION the calm sky one -- the pair Evaluation uses. Asserting
    # only that both strings exist let a severity inversion (LOSS painted sky, advice gray)
    # pass; this pins each card to its note.
    loss, advice = ui.cards
    assert all("rounded-md" in card["surface"] for card in ui.cards)  # not `rounded`
    assert "Review needed" in loss["texts"] and "border-gray-200 bg-gray-50" in loss["surface"]
    assert "Recommended" in advice["texts"] and "border-sky-200 bg-sky-50" in advice["surface"]
    # And the severity icon: a real gap has one, advice has none.
    assert loss["icons"][0] == "warning"
    assert not {"warning", "error"} & set(advice["icons"])


def test_conversion_note_surfaces_come_from_the_same_tokens_evaluation_uses() -> None:
    # Pin the pairing itself: if Evaluation restyles its cards, this assertion is what
    # surfaces that Schema Conversion was left behind.
    import inspect

    from dsql_migrator.ui import evaluation, schema_conversion

    notes = inspect.getsource(schema_conversion._render_conversion_warnings)
    # The finding cards an expanded Evaluation row builds (on its first expand).
    concern = inspect.getsource(evaluation._render_assessment_item_body)
    for surface in ("border-gray-200 bg-gray-50", "border-sky-200 bg-sky-50"):
        assert surface in notes, surface
        assert surface in concern, surface


def test_expand_button_opens_a_dialog_with_an_expanded_editor() -> None:
    """The expand affordance must actually open something.

    Every prior assertion about expand was an inspect.getsource() grep, so deleting
    dialog.open(), inverting the render guard, or making the handler raise all left the suite
    green. This calls the button's handler directly and checks a dialog opened and rendered
    the DDL in the EXPANDED editor surface (not the inline-capped one).
    """
    from dsql_migrator.ui.schema_conversion import _render_expand_ddl_button

    ui = _DdlPaneUi()
    _render_expand_ddl_button(
        ui, 'CREATE TABLE "t" ("id" INT)', title="Target — Aurora DSQL",
        language="PostgreSQL",
    )
    # The button registered a click handler; nothing has opened yet.
    assert ui.clicks, "expand button has no click handler"
    assert ui.dialogs_opened == 0
    assert ui.editors == []

    ui.clicks[-1]()  # click Expand

    assert ui.dialogs_opened == 1, "expand click did not open a dialog"
    # The dialog rendered the DDL in an editor, in the expanded surface, read-only.
    assert len(ui.editors) == 1, ui.editors
    editor = ui.editors[0]
    assert editor["value"] == 'CREATE TABLE "t" ("id" INT)'
    assert editor["language"] == "PostgreSQL"
    assert "disable" in editor["props"], editor


def test_ddl_diff_wires_an_expand_handler_to_each_pane() -> None:
    # Both comparison panes get an expand handler (over the copy handlers), so neither side
    # is left without the affordance.
    from dsql_migrator.ui.schema_conversion import _render_ddl_diff

    ui = _DdlPaneUi()
    _render_ddl_diff(ui, "CREATE TABLE `t` (`id` int)", 'CREATE TABLE "t" ("id" INT)')
    # Clicking every registered handler must open exactly two dialogs -- one per pane's
    # expand button (the copy handlers open none).
    for click in ui.clicks:
        click()
    assert ui.dialogs_opened == 2, (ui.dialogs_opened, len(ui.clicks))


# ---------------------------------------------------------------------------
# Apply controls: the bulk action must read as the action ON the Generated DDL
# list above it, not as a separate feature one card away.
# ---------------------------------------------------------------------------


class _ApplyControlsUi:
    """Records label text, button labels, and the apply button's props (disable)."""

    def __init__(self) -> None:
        self.texts: list[str] = []
        self.buttons: list[str] = []
        self.button_props: list[str] = []

    class _El:
        def __init__(self, ui=None):
            self._ui = ui

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def props(self, spec="", *_a, **_k):
            if self._ui is not None:
                self._ui.button_props.append(str(spec))
            return self

        def __getattr__(self, _name):
            return lambda *_a, **_k: self

    def label(self, text="", *_a, **_k):
        if text:
            self.texts.append(str(text))
        return self._El()

    def button(self, text="", *_a, **_k):
        if text:
            self.buttons.append(str(text))
        return self._El(self)  # carries `self` so .props("disable") is recorded

    def __getattr__(self, _name):
        return lambda *_a, **_k: _ApplyControlsUi._El()


def _render_apply_card(count: int, *, in_progress: bool = False, generated: bool = True):
    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        _render_apply_controls,
    )

    ui = _ApplyControlsUi()
    _render_apply_controls(
        ui,
        SchemaConversionState(),
        lambda: None,
        on_apply_all=lambda: None,
        table_count=count,
        in_progress=in_progress,
        generated=generated,
    )
    return ui


def test_apply_card_names_the_generated_ddl_it_applies() -> None:
    """The header and button must name their OBJECT, and the count must tie them to the
    list above.

    Reported in review: the bulk apply sits in a separate card below the Generated DDL
    list, so it read as a different feature -- and its title was the literal string
    "Apply to target", identical to each row's per-object button label. The copy even
    had to point back with "...in the Generated DDL list above" twice, which is the tell
    that the layout wasn't carrying the relationship.
    """
    ui = _render_apply_card(7)

    assert "Apply generated DDL to target" in ui.texts
    # Not the bare, scope-ambiguous old title.
    assert "Apply to target" not in ui.texts
    # The count is the concrete tie to the list (it moves with the selection).
    assert any("7 objects from the Generated DDL list above" in t for t in ui.texts)
    assert "Apply all 7 generated objects to target" in ui.buttons
    # Still says it is not the whole schema.
    assert any("not the whole schema" in t for t in ui.texts)
    # A DDL adopted from AI DBA is an edit counted in the 7, not an extra "approved AI
    # suggestion" (that pipeline was deleted, X1): the scope line says so.
    [scope] = [t for t in ui.texts if "from the Generated DDL list above" in t]
    assert 'with your edits (including DDL adopted from AI DBA with "Use as target DDL")' in scope
    assert "suggestion" not in scope


def test_reset_all_tooltip_names_what_reset_discards() -> None:
    """Reset all runs reset_generation(), which drops the generated DDL, the edits (a DDL
    adopted from AI DBA is one) and the apply results. Its tooltip also promised to discard
    "AI suggestions", which no longer exist (X1)."""
    import ast

    tips = [
        node.args[0].value
        for node in ast.walk(ast.parse(_browser_fn_source()))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "tooltip"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "reset_btn"
        and node.args
        and isinstance(node.args[0], ast.Constant)
    ]
    assert (
        "Discard the generated DDL, your edits (including DDL adopted from AI DBA) and "
        "the apply results, and start fresh."
    ) in tips
    assert not any("suggestion" in tip for tip in tips)


def test_apply_card_uses_singular_and_drops_the_redundant_pointer() -> None:
    # With exactly one object in scope, "use its Apply to target button instead" would
    # tell the user to do what the button already does, so it is omitted.
    ui = _render_apply_card(1)

    assert "Apply all 1 generated object to target" in ui.buttons
    assert any("the 1 object from the Generated DDL list" in t for t in ui.texts)
    assert not any("To apply just one object instead" in t for t in ui.texts)


def test_apply_card_keeps_the_single_object_pointer_for_a_multi_object_scope() -> None:
    ui = _render_apply_card(7)
    assert any("To apply just one object instead" in t for t in ui.texts)


def test_apply_card_button_shows_progress_label_while_applying() -> None:
    # The label stays visible while applying (Quasar's `loading` would blank it).
    ui = _render_apply_card(7, in_progress=True)
    assert "Applying…" in ui.buttons
    assert not any(b.startswith("Apply all") for b in ui.buttons)


def test_apply_card_is_disabled_before_ddl_is_generated() -> None:
    # Reported: "Apply ... to target" was clickable BEFORE "Generate DDL for selected"
    # (and after Start over, which clears the generated scope). This card applies the
    # GENERATED, reviewed DDL, so before generation the button must be DISABLED with a
    # hint -- never a live "Apply all N ..." that would apply an un-reviewed scope.
    ui = _render_apply_card(7, generated=False)
    # Button is present but reads as the generic (disabled) label, NOT a scope count.
    assert "Apply generated DDL to target" in ui.buttons
    assert not any(b.startswith("Apply all") for b in ui.buttons)
    # It is disabled.
    assert any("disable" in p for p in ui.button_props)
    # The scope line is replaced by a "generate first" hint, and the misleading count /
    # single-object pointer are gone.
    assert any("Generate the DDL first" in t for t in ui.texts)
    assert not any("from the Generated DDL list above" in t for t in ui.texts)
    assert not any("To apply just one object instead" in t for t in ui.texts)


def test_apply_card_is_enabled_once_ddl_is_generated() -> None:
    # The normal (generated) path stays live and un-disabled.
    ui = _render_apply_card(7, generated=True)
    assert "Apply all 7 generated objects to target" in ui.buttons
    assert not any("disable" in p for p in ui.button_props)


# ---------------------------------------------------------------------------
# Object browser: expansion must survive a re-render (Generate DDL / apply / poll)
# ---------------------------------------------------------------------------


def test_object_browser_trees_restore_their_expansion_after_a_rerender() -> None:
    """Pressing "Generate DDL for selected" collapsed the whole tree.

    The tree is rebuilt on every render (Generate, an apply, the progress poll) and
    NiceGUI's tree keeps open/closed state CLIENT-side, so anything not restored in Python
    snaps shut -- hiding the very tables the operator had just drilled into and ticked.
    Ticks were already carried across; expansion was the missing half. The target pane has
    the same problem: it is what the operator compares against while working.
    """
    import ast
    import inspect

    from dsql_migrator.ui import schema_conversion as module

    src = inspect.getsource(module)
    tree = ast.parse(src)

    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "tree"
    ]
    assert len(calls) == 2, f"expected the source + target trees, found {len(calls)}"
    # BOTH trees record their open nodes...
    for call in calls:
        kwargs = {kw.arg for kw in call.keywords if kw.arg}
        assert "on_expand" in kwargs, (
            f"ui.tree at line {call.lineno} does not record expansion"
        )
    # ...and both restore them on the next render.
    expands = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "expand"
    ]
    assert len(expands) == 2, f"expected two .expand() restores, found {len(expands)}"


def test_expansion_state_defaults_empty_and_survives_clear() -> None:
    """Fresh state starts collapsed; "Clear" discards ANALYSIS, not navigation.

    reset_generation() drops the generated DDL and edits -- but where the operator had
    navigated to in the browser is not analysis, and collapsing the tree on Clear would
    repeat the bug this fixes.
    """
    from dsql_migrator.ui.schema_conversion import SchemaConversionState

    state = SchemaConversionState()
    assert state.expanded_node_ids == []
    assert state.target_expanded_node_ids == []

    state.expanded_node_ids = ["ecommerce", "ecommerce.orders"]
    state.target_expanded_node_ids = ["public"]
    state.generated_node_ids = ["ecommerce.orders"]
    state.reset_generation()
    assert state.generated_node_ids is None  # analysis discarded
    assert state.expanded_node_ids == ["ecommerce", "ecommerce.orders"]
    assert state.target_expanded_node_ids == ["public"]


# ---------------------------------------------------------------------------
# One vocabulary across screens: the tree must not rename Evaluation's objects
# ---------------------------------------------------------------------------


def test_object_tree_uses_evaluations_vocabulary_for_routines() -> None:
    """Reported from a workshop: two screens named the same objects differently.

    Evaluation reports "Stored procedures" / "Functions" (assessor.KIND_LABELS); the
    conversion tree lumped both under "Routines (n)", so attendees could not match one
    screen's list to the other's. The introspector already distinguishes PROCEDURE from
    FUNCTION, so the tree was discarding information it had.
    """
    from dsql_migrator.core.assessor import kind_label
    from dsql_migrator.core.models import (
        ObjectRef,
        ObjectType,
        SourceInventory,
        TableDef,
    )
    from dsql_migrator.ui.schema_conversion import build_object_tree

    inventory = SourceInventory(
        tables=[TableDef(name="ecommerce.orders", columns=[], primary_key=["id"])],
        routines=[
            ObjectRef(name="ecommerce.sp_reorder", object_type=ObjectType.PROCEDURE),
            ObjectRef(name="ecommerce.sp_audit", object_type=ObjectType.PROCEDURE),
            ObjectRef(name="ecommerce.fn_total", object_type=ObjectType.FUNCTION),
        ],
    )
    tree = build_object_tree(inventory)
    labels = [cat["label"] for cat in tree[0]["children"]]

    # The headings are Evaluation's, and come from the shared mapping rather than being
    # restated here -- restating them is how the two screens drifted apart.
    assert f"{kind_label('PROCEDURE')} (2)" in labels
    assert f"{kind_label('FUNCTION')} (1)" in labels
    # ...and the generic heading is gone when every routine has a kind.
    assert not any(label.startswith("Routines") for label in labels)


def test_object_tree_keeps_routine_node_ids_stable_across_the_split() -> None:
    """The node ID must stay ``routine:<name>`` whatever the kind.

    IDs are parsed back via _OBJECT_NODE_PREFIXES and are what the ticked / generated sets
    persist across renders -- so re-keying them by kind would silently invalidate a
    restored selection (and the DDL-generation scope with it). Only the DISPLAY grouping
    changed.
    """
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory
    from dsql_migrator.ui.schema_conversion import ROUTINE_PREFIX, build_object_tree

    inventory = SourceInventory(
        routines=[
            ObjectRef(name="ecommerce.sp_x", object_type=ObjectType.PROCEDURE),
            ObjectRef(name="ecommerce.fn_y", object_type=ObjectType.FUNCTION),
        ],
    )
    ids = [
        leaf["id"]
        for cat in build_object_tree(inventory)[0]["children"]
        for leaf in cat.get("children", [])
    ]
    assert sorted(ids) == [
        f"{ROUTINE_PREFIX}ecommerce.fn_y",
        f"{ROUTINE_PREFIX}ecommerce.sp_x",
    ]


def test_object_tree_still_groups_an_untyped_routine() -> None:
    """An untyped routine keeps the generic heading rather than being mislabelled.

    ``ObjectType.ROUTINE`` is the introspector's fallback when MySQL's ROUTINE_TYPE is
    neither PROCEDURE nor FUNCTION; forcing it into one of the named buckets would state
    something the catalog did not say.
    """
    from dsql_migrator.core.assessor import kind_label
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory
    from dsql_migrator.ui.schema_conversion import build_object_tree

    inventory = SourceInventory(
        routines=[
            ObjectRef(name="ecommerce.mystery", object_type=ObjectType.ROUTINE),
        ],
    )
    labels = [cat["label"] for cat in build_object_tree(inventory)[0]["children"]]
    assert f"{kind_label('ROUTINE')} (1)" in labels
    assert not any(label.startswith("Stored procedures") for label in labels)
    assert not any(label.startswith("Functions") for label in labels)


# ---------------------------------------------------------------------------
# The source DDL must show what the target cannot reproduce
# ---------------------------------------------------------------------------


def _auto_inc_table():
    from dsql_migrator.core.models import ColumnDef, TableDef

    return TableDef(
        name="ecommerce.orders",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(
                name="created_at",
                mysql_type="datetime",
                nullable=True,
                default="CURRENT_TIMESTAMP",
                default_is_expression=True,
            ),
            ColumnDef(
                name="updated_at",
                mysql_type="datetime",
                nullable=True,
                default="CURRENT_TIMESTAMP",
                default_is_expression=True,
                auto_update_timestamp=True,
            ),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )


def test_source_ddl_shows_auto_increment_and_on_update() -> None:
    """Both are behaviour DSQL cannot reproduce, and the diff exists to show that.

    Evaluation already flags them (its AUTO_INCREMENT recommendation and the
    ON_UPDATE_TIMESTAMP MANUAL rule), but the reconstructed source DDL omitted both -- so
    the side-by-side claimed nothing was lost, and an operator following up on that finding
    could not locate the column. Each needs an application change: inserts must supply the
    key, and updated_at must be written explicitly (DSQL has no ON UPDATE clause; a BEFORE
    UPDATE trigger created after the load can stand in).
    """
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    ddl = render_source_table_ddl(_auto_inc_table())
    assert "`id` int NOT NULL AUTO_INCREMENT" in ddl
    assert "`updated_at` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" in ddl
    # A plain timestamp column must NOT gain the clause.
    created = next(line for line in ddl.splitlines() if "created_at" in line)
    assert "ON UPDATE" not in created
    # Only the auto-increment column is marked.
    updated = next(line for line in ddl.splitlines() if "updated_at" in line)
    assert "AUTO_INCREMENT" not in updated


def test_conversion_path_must_not_emit_auto_increment() -> None:
    """The DISPLAY renderer and the CONVERSION builder must stay separate.

    ``converter._build_source_ddl``'s output is PARSED to produce the target, and sqlglot
    transpiles MySQL ``AUTO_INCREMENT`` into ``GENERATED BY DEFAULT AS IDENTITY``. So
    adding the clause there -- the tempting "one-line fix" -- would silently turn every
    default (KEEP_INTEGER) conversion into an identity column, and an INT one, which
    Aurora DSQL rejects outright (identity must be BIGINT with CACHE stated). This test
    pins that boundary: the target of a default conversion stays a plain integer key.
    """
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions

    from dsql_migrator.core.converter import PrimaryKeyStrategy

    conversion = SchemaConverter().convert_table(
        _auto_inc_table(), SchemaConvertOptions()
    )
    target = conversion.target_ddl
    assert "AUTO_INCREMENT" not in target
    # The default is the identity strategy's own BIGINT + CACHE form -- never sqlglot's
    # transpiled INT identity, which Aurora DSQL rejects.
    assert '"id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)' in target
    assert "INT GENERATED" not in target
    keep = SchemaConverter().convert_table(
        _auto_inc_table(),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER),
    ).target_ddl
    assert "IDENTITY" not in keep, "an explicit Keep must not produce an identity column"
    assert '"id" INT NOT NULL' in keep
    # ...and the ON UPDATE clause must not leak into the target either: it is a syntax
    # error there, which is why _strip_on_update exists.
    assert "ON UPDATE" not in target


def test_sqlglot_would_convert_auto_increment_to_identity() -> None:
    """Documents WHY the two renderers are separate, against the real library.

    If sqlglot's behaviour ever changes, this is the assumption that would have silently
    broken -- so it is asserted rather than left as a comment.
    """
    import sqlglot

    parsed = sqlglot.parse_one(
        "CREATE TABLE `t` (`id` int NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`))",
        read="mysql",
    )
    postgres = parsed.sql(dialect="postgres")
    assert "GENERATED BY DEFAULT AS IDENTITY" in postgres
    # And it stays INT -- the type Aurora DSQL refuses for an identity column.
    assert '"id" INT GENERATED BY DEFAULT AS IDENTITY' in postgres


def test_source_ddl_shows_every_unreproducible_source_feature() -> None:
    """Audit result: each captured field that the target cannot reproduce is now visible.

    Comparing ColumnDef/TableDef/IndexDef against what the renderer emitted found six
    omissions, and Evaluation already flagged EVERY one of them (AUTO_INCREMENT,
    ON_UPDATE_TIMESTAMP, CI_COLLATION, GENERATED_COLUMN, PARTITIONED_TABLE, SPATIAL_TYPE).
    So the tool told the operator about each, then showed a diff implying nothing changed.
    """
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    table = TableDef(
        name="ecommerce.products",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(
                name="name",
                mysql_type="varchar(200)",
                nullable=False,
                collation="utf8mb4_0900_ai_ci",
            ),
            ColumnDef(name="body", mysql_type="text", nullable=True),
            ColumnDef(
                name="margin", mysql_type="decimal(10,2)", nullable=True, generated=True
            ),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="idx_name", columns=["name"], unique=True, index_type="BTREE"),
            IndexDef(
                name="ft_body", columns=["body"], unique=False, index_type="FULLTEXT"
            ),
        ],
        auto_increment_column="id",
        partitioned=True,
    )
    ddl = render_source_table_ddl(table)

    # A case-INSENSITIVE collation silently changes query results on DSQL, so it shows.
    assert "COLLATE utf8mb4_0900_ai_ci" in ddl
    # FULLTEXT has no DSQL equivalent; rendering it as a plain KEY understated the loss.
    assert "FULLTEXT KEY `ft_body`" in ddl
    # BTREE is MySQL's default and adds nothing to the diff, so it stays off.
    assert "BTREE" not in ddl
    assert "UNIQUE KEY `idx_name`" in ddl
    # Generated columns and partitioning are MARKED, not invented: introspection captures
    # only the boolean, never the expression / PARTITION BY body. Reconstructing syntax we
    # never read would make the source DDL lie in a new way.
    assert "GENERATED column" in ddl and "not captured" in ddl
    assert "PARTITION BY" in ddl and "not captured" in ddl


def test_source_ddl_omits_markers_for_a_plain_table() -> None:
    """No noise on an ordinary table: every marker is conditional.

    A schema with none of these features must render exactly as before, or the diff gains
    clutter that trains the reader to skip it.
    """
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    plain = TableDef(
        name="ecommerce.simple",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="label", mysql_type="varchar(50)", nullable=True),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_label", columns=["label"], unique=False)],
    )
    ddl = render_source_table_ddl(plain)
    for token in (
        "AUTO_INCREMENT",
        "ON UPDATE",
        "COLLATE",
        "GENERATED",
        "PARTITION",
        "FULLTEXT",
        "SPATIAL",
    ):
        assert token not in ddl, f"{token} leaked into a plain table's DDL:\n{ddl}"
    assert "KEY `idx_label`" in ddl


def test_source_ddl_quotes_literal_defaults_but_not_expressions() -> None:
    """The rendered DDL was invalid SQL: ``DEFAULT pending`` instead of ``'pending'``.

    ``information_schema.COLUMN_DEFAULT`` stores the value UNQUOTED, and it was emitted
    raw -- so the pane's "Copy Source DDL" button handed over text MySQL cannot run (a bare
    ``pending`` reads as a column reference). Present since the initial release.

    ``default_is_expression`` is the discriminator, the same one the converter keys on: it
    comes from EXTRA's DEFAULT_GENERATED flag, the only thing that can distinguish the
    literal string 'CURRENT_TIMESTAMP' from the function call. Verified against the live
    source: the reconstructed orders DDL now executes on MySQL and round-trips identically.
    """
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    table = TableDef(
        name="ecommerce.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            # An expression: emitted verbatim, or the target would default to a string.
            ColumnDef(
                name="created_at",
                mysql_type="datetime",
                nullable=True,
                default="CURRENT_TIMESTAMP",
                default_is_expression=True,
            ),
            # A literal that LOOKS like an expression -- the case the flag exists for.
            ColumnDef(
                name="label",
                mysql_type="varchar(30)",
                nullable=True,
                default="CURRENT_TIMESTAMP",
                default_is_expression=False,
            ),
            ColumnDef(
                name="status", mysql_type="varchar(20)", nullable=True, default="pending"
            ),
            # An embedded apostrophe must be escaped, not left to break the statement.
            ColumnDef(
                name="owner", mysql_type="varchar(30)", nullable=True, default="O'Brien"
            ),
        ],
        primary_key=["id"],
    )
    lines = {
        line.strip().split("`")[1]: line
        for line in render_source_table_ddl(table).splitlines()
        if "DEFAULT" in line
    }
    assert "DEFAULT CURRENT_TIMESTAMP" in lines["created_at"]
    assert "DEFAULT 'CURRENT_TIMESTAMP'" not in lines["created_at"]
    # ...and the identically-valued LITERAL is quoted.
    assert "DEFAULT 'CURRENT_TIMESTAMP'" in lines["label"]
    assert "DEFAULT 'pending'" in lines["status"]
    assert "DEFAULT 'O''Brien'" in lines["owner"]


def test_source_default_rendering_matches_the_converters_discriminator() -> None:
    """Display and conversion must decide quoting from the SAME signal.

    Two places deciding "is this an expression?" by different means is how they drift; the
    converter's ``_column_default_sql`` reads ``default_is_expression``, so the renderer
    must not fall back to a shape heuristic (which cannot tell a literal 'NOW()' from the
    call).
    """
    import inspect

    from dsql_migrator.ui import schema_conversion as module

    src = inspect.getsource(module._render_source_default)
    assert "default_is_expression" in src
    # No guessing from the value's shape.
    for heuristic in ("upper()", "startswith(", "endswith(", "CURRENT_TIMESTAMP\""):
        assert heuristic not in src, f"shape heuristic leaked in: {heuristic}"


def test_generate_rereads_the_target_before_committing_the_scope() -> None:
    """The reported defect: "already exists on target" survived deleting the target.

    The verdict comes from the cached TargetInventory snapshot (no SQL), filled only by
    Evaluation's browse or the manual "Refresh target" button -- so a target emptied
    since then still pushed the user toward REPLACE (destructive) for objects that were
    gone. Generate must re-read the catalog first, and must do so BEFORE it commits the
    scope, or the diffs render against the stale snapshot anyway.
    """
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        generate_selected_ddl,
    )

    calls: list[str] = []
    state = SchemaConversionState()
    state.ticked_node_ids = ["table:ecommerce.orders"]

    seen: dict = {}

    async def _sync() -> None:
        calls.append("sync")
        # RECORD the scope rather than asserting here: generate_selected_ddl swallows
        # exceptions from this hook (a refresh failure must not block generation), so an
        # inline assert would be caught and the ordering check would silently pass.
        seen["scope_at_sync"] = state.generated_node_ids

    asyncio.run(
        generate_selected_ddl(state, lambda: calls.append("refresh"), sync_target=_sync)
    )

    assert calls == ["sync", "refresh"]
    assert seen["scope_at_sync"] is None, (
        "the target must be re-read BEFORE the generation scope is committed, "
        "or the diffs render against the stale snapshot anyway"
    )
    assert state.generated_node_ids == ["table:ecommerce.orders"]


def test_generate_still_produces_ddl_when_the_target_reread_fails() -> None:
    """A refresh failure must not block generation.

    The diff is the point, and a stale verdict cannot misroute the apply (the apply path
    browses the target again and decides from that live read). Failing closed here would
    turn a transient AWS blip into "the button does nothing".
    """
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        generate_selected_ddl,
    )

    state = SchemaConversionState()
    state.ticked_node_ids = ["table:ecommerce.orders"]
    refreshed: list[str] = []

    async def _boom() -> None:
        raise RuntimeError("DSQL unreachable")

    asyncio.run(
        generate_selected_ddl(
            state, lambda: refreshed.append("refresh"), sync_target=_boom
        )
    )

    assert state.generated_node_ids == ["table:ecommerce.orders"]
    assert refreshed == ["refresh"], "the screen must still re-render"


def test_generate_works_without_a_target_sync_hook() -> None:
    # Tests (and any caller with no target configured) pass no hook; generation must
    # still commit the scope rather than raising.
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        generate_selected_ddl,
    )

    state = SchemaConversionState()
    state.ticked_node_ids = ["table:a"]
    asyncio.run(generate_selected_ddl(state, lambda: None))
    assert state.generated_node_ids == ["table:a"]


def test_generate_accepts_a_synchronous_sync_hook() -> None:
    # The hook is awaited only when awaitable, so a plain callable must work too.
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        generate_selected_ddl,
    )

    calls: list[str] = []
    state = SchemaConversionState()
    state.ticked_node_ids = ["table:a"]
    asyncio.run(
        generate_selected_ddl(
            state, lambda: None, sync_target=lambda: calls.append("sync")
        )
    )
    assert calls == ["sync"]
    assert state.generated_node_ids == ["table:a"]


def test_silent_target_sync_does_not_toast_or_double_render() -> None:
    """The Generate-time re-read must be silent; the manual button still announces.

    Generate renders once after committing its own state, so a toast plus an extra
    re-render from the refresh helper is noise mid-action.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    # The announce flag gates BOTH the toast and the helper's own refresh().
    assert "async def refresh_target(*, announce: bool = True)" in src
    gated = src[src.index("if announce:"):]
    assert "Target browser refreshed." in gated.split("\n\n")[0]
    # Generate is wired to the silent variant; the button keeps the announcing one.
    assert "on_sync_target=lambda: refresh_target(announce=False)" in src
    assert "on_refresh_target=refresh_target," in src


# --------------------------------------------------------------------------- #
# The cached applier must not outlive the target state it snapshotted
#
# The applier answers "does this object already exist?" from a name snapshot taken ONCE when
# it is built, and the screen caches it for the session so a per-object click does not
# re-browse the whole catalog. But an apply CHANGES the target. Apply to an empty target, then
# apply again as REPLACE in the same session: the stale snapshot still says "absent", the DROP
# is skipped, and every object fails with `relation "x" already exists` -- with nothing telling
# the operator that "Refresh target" is what clears it. Reproduced live while verifying
# v0.1.471: six tables created, then the identical REPLACE failed 6/6 exactly that way.
# --------------------------------------------------------------------------- #


def test_a_mutating_apply_invalidates_the_cached_applier() -> None:
    import inspect

    import dsql_migrator.ui.schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    body = src[src.index("def _invalidate_applier_cache_if_target_changed"):]
    body = body[:body.index("def _invalidate_applied_foreign_keys")]
    # Only a run that actually wrote to the target invalidates: a fully-skipped run changed
    # nothing, so its snapshot is still true and a browse would be the pure waste this cache
    # exists to avoid.
    assert "ObjectApplyStatus.CREATED" in body, body
    assert "_applier_cache.clear()" in body, body

    # BOTH apply paths must call it -- the bulk run and the per-object "Apply to target"
    # button, which is the one that mutates the target on every single click.
    assert src.count("_invalidate_applier_cache_if_target_changed(results)") >= 2, (
        "each apply path must invalidate, or the next apply reads a stale snapshot"
    )


def test_the_invalidation_runs_before_the_results_are_recorded() -> None:
    # Ordering guard: recording results can refresh the view, and a render that rebuilds the
    # applier from the stale cache before it is cleared would re-cache the wrong snapshot.
    import inspect

    import dsql_migrator.ui.schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    for recorder in ("conv_state.set_apply_results(results)", "conv_state.merge_apply_results(results)"):
        invalidate = src.index("_invalidate_applier_cache_if_target_changed(results)")
        assert invalidate < src.index(recorder), recorder


def test_the_foreign_key_pane_is_compact_not_the_tall_ddl_pane() -> None:
    """The deferred-FK section is two lines, not the DDL panes' 8rem-floor box.

    It reused ``ddl-pane``, whose ``min-height: 8rem`` gave a two-statement ALTER list the
    same tall box as a 30-line CREATE TABLE -- so the one section Schema Apply does not even
    run dominated the Generated DDL panel.
    """
    import re

    import dsql_migrator.ui.schema_conversion as sc

    css = sc._DDL_PANE_CSS
    scroller = re.search(r"\.ddl-fk-pane \.cm-scroller \{([^}]*)\}", css)
    assert scroller, css
    rule = scroller.group(1)
    # min == max, so one constraint and twenty render the same height.
    heights = re.findall(r"(?:min|max)-height:\s*([\d.]+)rem", rule)
    assert len(heights) == 2 and heights[0] == heights[1], rule
    assert float(heights[0]) < 4, f"a two-line box should be well under 4rem: {rule}"
    assert "overflow: auto" in rule, rule
    # CodeMirror falls back to a fixed 256px unless the wrapper and editor are auto -- the
    # trap the panes above this one document, and the reason a scroller bound alone is not
    # enough.
    assert ".ddl-fk-pane { height: auto; }" in css, css
    assert ".ddl-fk-pane .cm-editor { height: auto; }" in css, css


def test_the_foreign_key_pane_offers_expand_since_it_is_now_clipped() -> None:
    # A two-line box needs a way to read the whole list; the pane and the dialog are both
    # read-only, so offering it here cannot invite edits into a discarded copy.
    import inspect

    import dsql_migrator.ui.schema_conversion as sc

    src = inspect.getsource(sc._render_fk_section)
    assert "ddl-fk-pane" in src and "ddl-pane\"" not in src, src
    assert "_render_expand_ddl_button" in src, src


def test_who_applies_the_foreign_keys_is_told_once(monkeypatch) -> None:
    """The notice under "Preserve foreign keys" says it; each open table has a caption only,
    and the apply results do not repeat it."""
    from dsql_migrator.core.models import (
        ColumnDef,
        ForeignKeyDef,
        SourceInventory,
        TableDef,
    )
    from dsql_migrator.ui.schema_conversion_apply import ObjectApplyResult, ObjectApplyStatus

    from tests.test_schema_conversion_large_list import _Screen

    def _child(name):
        return TableDef(
            name=name,
            columns=[ColumnDef(name=c, mysql_type="int", nullable=False) for c in ("id", "p")],
            primary_key=["id"],
            foreign_keys=[ForeignKeyDef(name="fk_p", columns=["p"], referenced_table="app.a",
                                        referenced_columns=["id"])],
        )

    parent = TableDef(name="app.a", primary_key=["id"],
                      columns=[ColumnDef(name="id", mysql_type="int", nullable=False)])
    screen = _Screen(monkeypatch, inventory=SourceInventory(
        tables=[parent, _child("app.b"), _child("app.c")]))
    screen.state.expanded_objects = {"app.a", "app.b", "app.c"}
    screen.state.set_apply_results([ObjectApplyResult("app.b", ObjectApplyStatus.CREATED)])
    screen.render()
    texts = screen.texts
    header = 'Foreign keys need a separate "Apply foreign keys" step after the load'
    assert [t for t in texts if "Apply foreign keys" in t and t != header] == [
        t for t in texts if t.startswith("They are NOT created at Schema Apply")]
    assert texts.count(header) == 1
    (body,) = [t for t in texts if "with no foreign keys immediately after Schema Apply" in t]
    assert body.startswith("They are NOT created at Schema Apply")
    assert texts.count("Foreign keys (read-only, applied after the load)") == 2  # app.b, app.c
    # Not preserved: nothing is applied later, so none of it is shown.
    screen.state.preserve_foreign_keys = False
    screen.render()
    assert not [t for t in screen.texts if "pply foreign keys" in t or "after the load)" in t]


# ---------------------------------------------------------------------------
# CDC evidence that has not been checked THIS session (restart false-negative)
# ---------------------------------------------------------------------------


def test_cdc_unverified_notice_warns_without_blocking() -> None:
    """The restart hole: a live stream the screen could not see.

    The block reads ``cdc_controller`` / ``cdc_stack_phase``, and NEITHER is snapshotted;
    both are written only by a render of the CDC sub-step. So after a UI restart an
    operator who comes straight to Schema Conversion saw NOTHING while the pipeline was
    still running on AWS, and a REPLACE went ahead behind only the generic confirm.

    It must WARN, not block: connector names left behind by an out-of-band teardown would
    otherwise trap the operator forever (observed live -- a screen warned "CDC is
    streaming" for a stack deleted twelve hours earlier).
    """
    from dsql_migrator.ui.schema_conversion import (
        CDC_APPLY_UNVERIFIED_BODY,
        CDC_APPLY_UNVERIFIED_HEADER,
    )

    # Says it is UNCHECKED, not that CDC is definitely live.
    assert "may still be streaming" in CDC_APPLY_UNVERIFIED_HEADER
    assert "hasn't checked" in CDC_APPLY_UNVERIFIED_HEADER
    # Names the check, the danger, and the way out if the notice is stale.
    assert "CDC" in CDC_APPLY_UNVERIFIED_BODY
    assert "Replace, which drops and recreates" in CDC_APPLY_UNVERIFIED_BODY
    assert "dead-lettered" in CDC_APPLY_UNVERIFIED_BODY
    assert "already torn down" in CDC_APPLY_UNVERIFIED_BODY
    assert "continue" in CDC_APPLY_UNVERIFIED_BODY


def test_cdc_unverified_is_rendered_but_never_blocks_apply() -> None:
    # Structural: the unverified probe must reach the step's notice branch and must NOT
    # be consulted by _cdc_blocks_apply (which hard-returns from Apply).
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    step = inspect.getsource(sc.build_schema_conversion_screen)
    assert "cdc_unverified_check" in step
    # The branch CONDITION, not merely the constant: `elif False:` would leave the
    # header in the source and render the notice unreachable.
    assert "elif cdc_unverified:" in step
    assert "header=CDC_APPLY_UNVERIFIED_HEADER" in step
    # The blocking predicate stays keyed on the definite signal only.
    blocker = inspect.getsource(sc.build_schema_conversion_screen)
    assert "_cdc_apply_is_blocked(cdc_unverified_check)" in blocker
    # ...and the unverified state is only ever consulted when NOT already blocked, so the
    # definite notice wins and the two are never shown together.
    assert "not cdc_active and _cdc_apply_is_blocked(cdc_unverified_check)" in blocker


def test_cdc_evidence_unverified_only_fires_on_restored_names() -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui.data_migration import cdc_evidence_unverified

    # Restored session: names survived the snapshot, controller/phase did not.
    restored = SimpleNamespace(
        cdc_controller=None, cdc_stack_phase=None,
        cdc_connector_names=["src", "sink"],
    )
    assert cdc_evidence_unverified(restored) is True

    # Nothing recorded at all -> silent (a migration that never used CDC).
    fresh = SimpleNamespace(
        cdc_controller=None, cdc_stack_phase=None, cdc_connector_names=[]
    )
    assert cdc_evidence_unverified(fresh) is False

    # Checked this session and found live -> the DEFINITE notice applies instead.
    live = SimpleNamespace(
        cdc_controller=object(), cdc_stack_phase="running",
        cdc_connector_names=["src"],
    )
    assert cdc_evidence_unverified(live) is False

    # Probed this session and found nothing live -> not "unverified" any more.
    probed = SimpleNamespace(
        cdc_controller=None, cdc_stack_phase="absent",
        cdc_connector_names=["src"],
    )
    assert cdc_evidence_unverified(probed) is False

    # A controller wired but no names (mid-start): the live check is authoritative.
    wired = SimpleNamespace(
        cdc_controller=object(), cdc_stack_phase=None, cdc_connector_names=[]
    )
    assert cdc_evidence_unverified(wired) is False


def test_the_inline_apply_logs_its_object_like_the_bulk_path() -> None:
    """The per-object "Apply to target" button left no audit trace.

    It passed no result callback to ``run_schema_apply``, while the bulk path recorded every
    object -- and this is the path that force-REPLACEs an EDITED object, dropping and
    recreating the table. So the most destructive single-object action was the one with no
    record of what it did.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.schema_conversion_apply import (
        ObjectApplyResult,
        ObjectApplyStatus,
    )

    events: list = []
    real = sc.log_activity
    sc.log_activity = lambda category, action, **kw: events.append(  # type: ignore[assignment]
        (category, action, kw)
    )
    try:
        sc.log_apply_object(
            ObjectApplyResult(
                object_name="db.orders", status=ObjectApplyStatus.CREATED, detail=None
            )
        )
        sc.log_apply_object(
            ObjectApplyResult(
                object_name="db.items", status=ObjectApplyStatus.FAILED,
                detail="relation already exists",
            )
        )
        sc.log_apply_object(
            ObjectApplyResult(
                object_name="db.old", status=ObjectApplyStatus.SKIPPED, detail=None
            )
        )
    finally:
        sc.log_activity = real  # type: ignore[assignment]

    assert [e[1] for e in events] == ["apply object"] * 3, events
    assert events[0][2]["status"] is sc.ActivityStatus.SUCCESS
    assert events[0][2]["target"] == "db.orders"
    # A failure is a FAILURE, a skip is INFO -- the bulk path's calibration, shared.
    assert events[1][2]["status"] is sc.ActivityStatus.FAILURE
    assert "relation already exists" in events[1][2]["detail"]
    assert events[2][2]["status"] is sc.ActivityStatus.INFO

    # Wiring: both apply paths must route through the shared logger.
    inline = inspect.getsource(sc.build_schema_conversion_screen)
    assert "log_apply_object(_applied)" in inline, "the inline apply still logs nothing"
    assert inline.count("log_apply_object(") >= 2, "the bulk path must share it"


# --- The source engine must be read LIVE, not captured at page-build time ----------
#
# ``build_page`` builds every screen once at page load -- BEFORE the user has connected
# anything -- and nothing re-enters this builder afterwards (the sidebar re-invokes only
# the returned content callable). So a builder that bound the engine to a local at build
# time stayed on the MySQL default for the whole page session: a PostgreSQL user on a
# fresh session got backticked AUTO_INCREMENT source DDL, a PK tile naming a mechanism
# their database does not have, NO PG-only warnings, and MySQL-converter target DDL that
# Apply wrote to DSQL. Only a browser hard refresh recovered, and nothing said so.
#
# Every other test of this builder is an ``inspect.getsource`` string assertion, which is
# exactly why the defect survived a run of releases aimed at the PG path: the buggy line
# still MENTIONED the right helper, it just read it at the wrong TIME. These two tests
# therefore BUILD the real screen and RENDER it, which is the only way capture timing is
# observable.


class _RecordingUi:
    """Minimal recording NiceGUI double: collects rendered text, no-ops everything else.

    Same technique as ``tests/test_ui_validation.py``'s ``_ScreenUi``: the builder does
    ``from nicegui import ui`` at call time, so a double injected into ``sys.modules``
    drives the genuine render branches.
    """

    def __init__(self) -> None:
        self.texts: list[str] = []

    class _El:
        def __getattr__(self, _name):
            return lambda *_a, **_k: self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    def _record(self, text="", *_a, **kwargs):
        if text:
            self.texts.append(str(text))
        # ``ui.expansion(name, caption=...)`` carries a second text payload.
        caption = kwargs.get("caption")
        if caption:
            self.texts.append(str(caption))
        return self._El()

    # Text-bearing elements. ``code``/``codemirror`` carry the DDL panes.
    label = markdown = html = badge = link = expansion = _record
    code = _record

    def codemirror(self, value="", *_a, **_k):
        return self._record(value)

    def button(self, text="", *_a, **_k):
        return self._record(text)

    def __getattr__(self, _name):
        return lambda *_a, **_k: self._El()

    def body(self) -> str:
        return "\n".join(self.texts)


def _render_schema_conversion_after_connecting(source_type):
    """Build the REAL screen with NO source, then connect ``source_type``, then render.

    Returns ``(recorder, constructed_source_types)`` -- the second being the engine every
    ``SchemaConverter`` the builder made was constructed with, in order.
    """
    import sys
    import types

    from dsql_migrator.core.assessor import AssessmentReport
    from dsql_migrator.core.models import SourceConnectionConfig, TargetInventory
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.ui import conversion_memo
    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="ecommerce.orders",
                columns=[
                    ColumnDef(name="id", mysql_type="integer", nullable=False),
                    ColumnDef(name="note", mysql_type="text", nullable=True),
                ],
                primary_key=["id"],
                indexes=[
                    IndexDef(name="idx_orders_note", columns=["note"], unique=False)
                ],
                auto_increment_column="id",
            )
        ],
        views=[],
    )

    recorder = _RecordingUi()
    fake = types.ModuleType("nicegui")
    fake.ui = recorder  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    constructed: list[SourceType] = []
    real_converter_cls = sc.SchemaConverter
    try:
        def _spy(*args, **kwargs):
            constructed.append(kwargs.get("source_type", SourceType.MYSQL))
            return real_converter_cls(*args, **kwargs)

        sc.SchemaConverter = _spy  # type: ignore[assignment]
        conversion_memo.SchemaConverter = _spy  # type: ignore[assignment]

        store = SessionStore()
        eval_store = EvaluationStore()
        conv_store = sc.SchemaConversionStore()
        session_id = f"engine-capture-{source_type.value}"

        # The state at first page load: the page is built before anything is connected.
        content, _runner = sc.build_schema_conversion_screen(
            store,
            session_id,
            job_manager=JobManager(),
            eval_store=eval_store,
            conv_store=conv_store,
        )
        session = store.get_or_create(session_id)
        assert session.source_config is None, "the builder must run before Connect"

        # ...and only NOW does the user connect, which is what Connect's test does.
        session.set_source(
            SourceConnectionConfig(host="db", database="app", source_type=source_type),
            None,
        )
        eval_store.get_or_create(session_id).set_result(
            EvaluationResult(
                inventory=inventory,
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(),
                target_conflicts=[],
                source_type=source_type,
            )
        )
        # Previews render only for a GENERATED scope, and only the expanded ones emit the
        # PK tile + DDL panes -- so drive both, exactly as the "Generate DDL for selected"
        # / "Expand all" handlers do. Without this the
        # source-DDL and PK-tile assertions below would be vacuous.
        conv_state_obj = conv_store.get_or_create(session_id)
        conv_state_obj.ticked_node_ids = [f"{sc.TABLE_PREFIX}ecommerce.orders"]
        conv_state_obj.generated_node_ids = list(conv_state_obj.ticked_node_ids)
        conv_state_obj.expanded_objects = {"ecommerce.orders"}
        content(lambda: None)
    finally:
        sc.SchemaConverter = real_converter_cls  # type: ignore[assignment]
        conversion_memo.SchemaConverter = real_converter_cls  # type: ignore[assignment]
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    return recorder, constructed


def test_schema_conversion_reads_the_engine_connected_after_the_page_was_built() -> None:
    """A PostgreSQL source connected AFTER page build must still render as PostgreSQL."""
    ui, constructed = _render_schema_conversion_after_connecting(SourceType.POSTGRES)
    body = ui.body()

    assert "Source (PostgreSQL)" in body, (
        "the source pane is labelled with the build-time engine, not the connected one; "
        f"rendered instead: {[t for t in ui.texts if t.startswith('Source (')]}"
    )
    assert "Source (MySQL)" not in body
    # The PK decision tile must name the source's real key mechanism.
    assert "serial / identity" in body, "the primary-key tile lost the PostgreSQL wording"
    assert "AUTO_INCREMENT" not in body, (
        "the primary-key tile names AUTO_INCREMENT for a PostgreSQL source"
    )
    # The source DDL pane must be PostgreSQL, not MySQL backticks.
    assert "`ecommerce.orders`" not in body, "source DDL rendered in the MySQL dialect"
    # ...and the converter feeding the whole preview/apply path must be PG-dialect. Every
    # converter the builder built has to be, so a stale MySQL one cannot reach Apply.
    assert constructed, "no SchemaConverter was built at all"
    assert set(constructed) == {SourceType.POSTGRES}, constructed


def test_schema_conversion_still_renders_mysql_for_a_mysql_source() -> None:
    """Control: the same late-connect flow on MySQL keeps the MySQL dialect."""
    ui, constructed = _render_schema_conversion_after_connecting(SourceType.MYSQL)
    body = ui.body()
    assert "Source (MySQL)" in body
    assert "Source (PostgreSQL)" not in body
    assert set(constructed) == {SourceType.MYSQL}, constructed


def _build_and_render_n_times(n, *, injected=None):
    """Build with no source, connect PostgreSQL, render ``n`` times.

    Returns the engine of every ``SchemaConverter`` the builder constructed. Guards the
    two contracts the lazy resolver introduced: it must not construct a converter per
    render (the whole point of the cache), and an INJECTED converter must win and never
    be rebuilt -- the same contract ``existence_checker_injected`` has.
    """
    import sys
    import types

    from dsql_migrator.core.assessor import AssessmentReport
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import SourceConnectionConfig, TargetInventory
    from dsql_migrator.ui import conversion_memo
    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="app.t",
                columns=[ColumnDef(name="id", mysql_type="integer", nullable=False)],
                primary_key=["id"],
                indexes=[],
            )
        ],
        views=[],
    )
    recorder = _RecordingUi()
    fake = types.ModuleType("nicegui")
    fake.ui = recorder  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    built: list[SourceType] = []
    real_converter_cls = sc.SchemaConverter
    try:
        def _spy(*args, **kwargs):
            built.append(kwargs.get("source_type", SourceType.MYSQL))
            return real_converter_cls(*args, **kwargs)

        sc.SchemaConverter = _spy  # type: ignore[assignment]
        conversion_memo.SchemaConverter = _spy  # type: ignore[assignment]
        store = SessionStore()
        eval_store = EvaluationStore()
        conv_store = sc.SchemaConversionStore()
        session_id = "engine-capture-cache"
        content, _runner = sc.build_schema_conversion_screen(
            store,
            session_id,
            job_manager=JobManager(),
            eval_store=eval_store,
            conv_store=conv_store,
            converter=injected,
        )
        eval_store.get_or_create(session_id).set_result(
            EvaluationResult(
                inventory=inventory,
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(),
                target_conflicts=[],
            )
        )
        store.get_or_create(session_id).set_source(
            SourceConnectionConfig(
                host="db", database="app", source_type=SourceType.POSTGRES
            ),
            None,
        )
        for _ in range(n):
            content(lambda: None)
    finally:
        sc.SchemaConverter = real_converter_cls  # type: ignore[assignment]
        conversion_memo.SchemaConverter = real_converter_cls  # type: ignore[assignment]
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    return built


def test_schema_converter_is_rebuilt_only_when_the_engine_changes() -> None:
    """Lazy must not mean per-render: N renders on one engine build ONE converter."""
    built = _build_and_render_n_times(4)
    assert built == [SourceType.POSTGRES], (
        "the converter is being rebuilt on every render; the engine-keyed cache is not "
        f"working: {built}"
    )


def test_an_injected_schema_converter_is_never_rebuilt() -> None:
    """The test seam still wins: an injected converter is used as-is, engine ignored."""
    injected = SchemaConverter(source_type=SourceType.MYSQL)
    built = _build_and_render_n_times(4, injected=injected)
    assert built == [], f"an injected converter must never be replaced: {built}"


def test_a_render_before_connecting_does_not_poison_the_conversion_memo() -> None:
    """A pre-connect render must not leave MySQL-dialect target DDL in the memo.

    The nastier half of the engine-capture bug: once ``_conversion`` has memoized a
    result, keying that memo on the inventory alone means a later engine change fixes
    the LABELS while Apply still writes the MySQL-dialect DDL -- correct-looking screen,
    corrupt target. Here a PostgreSQL expression default (``'x'::text``) is the tell:
    the MySQL reader re-quotes it into the literal 10-character string ``'x'::text``,
    whereas the PostgreSQL path carries it verbatim -- after the converter's own
    upper-case ``TEXT`` type, which the PostgreSQL source pane (``text``) does not show.
    """
    import sys
    import types

    from dsql_migrator.core.assessor import AssessmentReport
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import SourceConnectionConfig, TargetInventory
    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="app.t",
                columns=[
                    ColumnDef(name="id", mysql_type="integer", nullable=False),
                    ColumnDef(
                        name="v", mysql_type="text", nullable=False, default="'x'::text"
                    ),
                ],
                primary_key=["id"],
                indexes=[],
            )
        ],
        views=[],
    )
    recorder = _RecordingUi()
    fake = types.ModuleType("nicegui")
    fake.ui = recorder  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        store = SessionStore()
        eval_store = EvaluationStore()
        conv_store = sc.SchemaConversionStore()
        session_id = "memo-poison"
        content, _runner = sc.build_schema_conversion_screen(
            store,
            session_id,
            job_manager=JobManager(),
            eval_store=eval_store,
            conv_store=conv_store,
        )
        eval_store.get_or_create(session_id).set_result(
            EvaluationResult(
                inventory=inventory,
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(),
                target_conflicts=[],
            )
        )
        state = conv_store.get_or_create(session_id)
        state.ticked_node_ids = [f"{sc.TABLE_PREFIX}app.t"]
        state.generated_node_ids = list(state.ticked_node_ids)
        state.expanded_objects = {"app.t"}

        # Render while still unconnected (the MySQL default) -- this fills the memo...
        content(lambda: None)
        assert "'''x''::text'" in recorder.body(), (
            "fixture no longer exercises the MySQL re-quoting, so this test is vacuous"
        )

        # ...then connect PostgreSQL and render again.
        store.get_or_create(session_id).set_source(
            SourceConnectionConfig(
                host="db", database="app", source_type=SourceType.POSTGRES
            ),
            None,
        )
        recorder.texts.clear()
        content(lambda: None)
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved

    body = recorder.body()
    assert "Source (PostgreSQL)" in body, "the label did not even follow the engine"
    assert "\"v\" TEXT NOT NULL DEFAULT 'x'::text" in body, (
        "the conversion memo still serves the MySQL-dialect target DDL after the engine "
        "changed -- correct labels over a corrupt target, the worst failure mode"
    )
    assert "'''x''::text'" not in body


def test_the_composite_key_picker_states_the_immutability_requirement_and_its_cost() -> None:
    """The requirement was buried as a DSQL property, so its real cost was invisible.

    The old wording was "'<col>' must be immutable (DSQL keys cannot change after
    creation)" -- which reads as a target-side rule about ALTER. The cost depends on the CDC
    infrastructure (G15). One deployed by this version keys the table's change records on the
    SOURCE primary key, so a source UPDATE of the leading column is ONE record the sink
    applies as delete-old + insert-new in one transaction (on PostgreSQL under REPLICA
    IDENTITY FULL, which Start checks). One deployed by an earlier version keys them on the
    composite key, so Debezium replicates the UPDATE as a DELETE of the old key plus an INSERT
    of the new one: different keys, different partitions, no ordering between them, and an
    insert that lands first is rejected by the UNIQUE index over the original primary key
    (23505), dead-lettered, and the delete then removes the row -- on both engines. The notice
    must say which is which, never the old race as unconditional.
    """
    ui = _PickerUi()
    state = SchemaConversionState()
    table = _pk_table()
    state.set_edited_target_ddl(
        "orders",
        render_target_ddl(
            build_composite_conversion(SchemaConverter(), table, "customer_id")
        ),
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    body = ui.body()

    # The requirement is stated as a CONFIRMATION to make, not as a fault report: this
    # notice is the only amber one in the picker, and it is amber because the tool cannot
    # verify it and violating it loses rows irreversibly.
    assert "is never UPDATEd on the source" in body, body[:500]
    assert "The tool cannot verify this" in body, body[:500]
    # The consequence, stated as loss -- not as a DSQL ALTER limitation.
    assert "delete of the old key" in body
    assert "disappear from the target" in body
    assert "dead-lettered" in body
    # The race is scoped to infrastructure deployed by an earlier version (on both engines);
    # this version's applies the UPDATE in order. Neither the old keying nor the old
    # "nothing prevents it" may be stated unconditionally (G15).
    assert "both source engines" in body
    assert "earlier version" in body
    assert "in one transaction" in body
    assert "no source setting prevents it" not in body
    assert "keyed on the composite key" not in body
    assert "the two go to different partitions" not in body
    # It must offer what a good column looks like, not only a prohibition.
    assert "tenant" in body or "customer id" in body
    # The surviving composite guidance is unchanged (queries must use the new key).
    assert "composite key" in body


# ---------------------------------------------------------------------------
# A target catalog from a DIFFERENT cluster is not browsed as if it were this one
# ---------------------------------------------------------------------------


def test_a_stale_target_catalog_is_not_browsed_and_says_why() -> None:
    """Nothing on this screen names the cluster it shows, so the operator had no cue.

    And the generic "Run Step 1 (Evaluation)" empty state would be the wrong advice --
    a target refresh is enough -- so the stale case gets its own notice naming BOTH
    endpoints plus a labelled refresh button (the header affordance is an icon only).
    """
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc._render_browser_and_preview)
    assert "stale_target" in src, "the renderer is not told about staleness"
    assert "Target catalog is from a different cluster" in src
    assert "Refresh target catalog" in src
    # Must NOT fall through to the generic empty state, which advises re-running Step 1.
    stale_branch = src[src.index("elif stale_target is not None:") :]
    generic = stale_branch.find("No target objects to browse yet")
    notice = stale_branch.find("Target catalog is from a different cluster")
    assert notice < generic or generic == -1, "stale must be handled before the empty state"


def test_the_content_closure_computes_staleness_and_withholds_the_inventory() -> None:
    import ast
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    tree = ast.parse(src)
    assert any(
        isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == "target_inventory_is_stale"
        for n in ast.walk(tree)
    ), "the screen must consult target_inventory_is_stale"
    flat = ast.unparse(tree)
    # The inventory is withheld, not merely annotated.
    assert "_stale_target is None" in flat, flat[:0] or "inventory not gated on staleness"


def test_the_derived_existence_checker_is_dropped_not_just_left_behind() -> None:
    """The old branch only ever REPLACED the checker.

    So with no usable inventory the nonlocal kept answering "exists on target" from the
    previous cluster -- wrong labels, and a Replace/Skip prompt for objects that are not
    on the connected cluster at all.
    """
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    assert "elif not existence_checker_injected and target_inventory is None:" in src
    reset = src[src.index("elif not existence_checker_injected and target_inventory is None:") :]
    assert "existence_checker = None" in reset[:900], reset[:900]
    assert '_derived_checker_state["snapshot"] = None' in reset[:900]


def test_refresh_target_restamps_the_provenance() -> None:
    import inspect

    from dsql_migrator.ui import schema_conversion as sc

    src = inspect.getsource(sc.build_schema_conversion_screen)
    assert "target_endpoint=target_conn.cluster_endpoint" in src, (
        "without a re-stamp the refresh reads the right cluster but the pair stays "
        "flagged stale forever"
    )


# ---------------------------------------------------------------------------
# The rendered SOURCE DDL must reproduce the source, not a flattened version
# ---------------------------------------------------------------------------


def test_the_source_ddl_shows_the_identity_clause() -> None:
    """Omitting it hid the one change that matters most on these tables.

    An identity column has NO pg_attrdef default, so the DEFAULT branch cannot stand in
    for it: `id integer GENERATED BY DEFAULT AS IDENTITY` rendered as plain
    `"id" integer NOT NULL` — byte-identical to the converted target, so the side-by-side
    diff showed NO difference on the column whose value generation does not survive. The
    MySQL renderer has always emitted AUTO_INCREMENT for exactly this reason.
    """
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import _render_source_table_ddl_postgres

    table = TableDef(
        name="ecommerce.order_items",
        primary_key=["id"],
        columns=[
            ColumnDef(
                name="id", mysql_type="integer", nullable=False,
                identity=True, identity_generation="BY DEFAULT",
            ),
            ColumnDef(
                name="strict", mysql_type="integer", nullable=False,
                identity=True, identity_generation="ALWAYS",
            ),
            ColumnDef(name="plain", mysql_type="integer", nullable=False),
        ],
    )
    ddl = _render_source_table_ddl_postgres(table)
    assert '"id" integer NOT NULL GENERATED BY DEFAULT AS IDENTITY' in ddl, ddl
    # The VARIANT is user-visible: ALWAYS rejects an explicit INSERT value.
    assert '"strict" integer NOT NULL GENERATED ALWAYS AS IDENTITY' in ddl, ddl
    # An ordinary column gains nothing.
    assert '"plain" integer NOT NULL,' in ddl, ddl


def test_an_identity_column_with_no_recorded_variant_still_shows_the_clause() -> None:
    # Older persisted inventories carry only the boolean; the clause must still appear
    # rather than silently reverting to the flattened rendering.
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import _render_source_table_ddl_postgres

    ddl = _render_source_table_ddl_postgres(
        TableDef(
            name="t", primary_key=["id"],
            columns=[ColumnDef(name="id", mysql_type="integer", nullable=False, identity=True)],
        )
    )
    assert "AS IDENTITY" in ddl, ddl


def test_the_source_ddl_shows_the_generated_columns_expression() -> None:
    """Evaluation told the operator to read it from the source; the tool discarded it.

    ``attgenerated`` only says a column IS generated, so the panel printed
    "expression not captured" — leaving the operator with no way to follow the very advice
    the finding gave them.
    """
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import _render_source_table_ddl_postgres

    ddl = _render_source_table_ddl_postgres(
        TableDef(
            name="t", primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(
                    name="line_total", mysql_type="numeric(12,2)", generated=True,
                    generated_expression="((quantity)::numeric * unit_price)",
                ),
            ],
        )
    )
    assert "GENERATED ALWAYS AS (((quantity)::numeric * unit_price)) STORED" in ddl, ddl
    assert "not captured" not in ddl, ddl

    # Without the expression it degrades to the honest placeholder, not a broken clause.
    ddl2 = _render_source_table_ddl_postgres(
        TableDef(
            name="t", primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="c", mysql_type="numeric(12,2)", generated=True),
            ],
        )
    )
    assert "expression not captured" in ddl2, ddl2
    assert "GENERATED ALWAYS AS ()" not in ddl2, ddl2


def test_the_pg_collector_reads_both_facts_from_the_catalog() -> None:
    """Both were available and discarded -- pin the SQL so they stay read."""
    import inspect

    from dsql_migrator.core.source_dialect import postgres as pg

    src = inspect.getsource(pg)
    # The identity variant, not just the boolean.
    assert 'column.identity_generation = (' in src, "the ALWAYS/BY DEFAULT variant is dropped again"
    assert '"ALWAYS" if resolved[2] == "a" else "BY DEFAULT"' in src
    # The generation expression, via pg_attrdef.
    assert "pg_get_expr(ad.adbin, ad.adrelid)" in src, "the expression is not selected"
    assert "LEFT JOIN pg_attrdef ad" in src, "pg_attrdef is not joined"
    assert "column.generated_expression = str(resolved[5])" in src


def test_pk_picker_renders_the_strategy_the_converter_actually_emits() -> None:
    """With nothing stored, the picker must show the per-engine DEFAULT, not always Keep.

    The picker derives its state from the stored (edited) target DDL and read "nothing
    stored" as Keep. That was right while KEEP_INTEGER was the only default; for a
    PostgreSQL source the converter now defaults to a server-generated identity, so the
    unchanged screen would have shown "Keep source PK" selected beside a DDL panel
    containing ``GENERATED BY DEFAULT AS IDENTITY`` -- the two surfaces disagreeing about
    the same table again.
    """
    from dsql_migrator.ui.schema_conversion import _render_pk_strategy_picker

    table = _int_auto_inc_table()

    # PostgreSQL: identity is the default, so that tile is the selected one.
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, table, SchemaConversionState(), lambda: None, source_type=SourceType.POSTGRES
    )
    # Asserted through the notice the picker renders ONLY for the identity state -- the
    # tile chrome (border/radio glyph) is not observable through the double.
    assert "expect gaps and loose ordering" in ui.body()
    assert "becomes a cached identity" in ui.body()

    # MySQL: the identity is the default too (bigint holds an int key)...
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, table, SchemaConversionState(), lambda: None, source_type=SourceType.MYSQL
    )
    assert "expect gaps and loose ordering" in ui.body(), ui.body()
    # ...but not for a bigint unsigned key, which keeps its range as numeric(20,0).
    unsigned = table.model_copy(
        update={"columns": [table.columns[0].model_copy(update={"mysql_type": "bigint unsigned"}),
                            *table.columns[1:]]}
    )
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, unsigned, SchemaConversionState(), lambda: None, source_type=SourceType.MYSQL
    )
    assert "expect gaps and loose ordering" not in ui.body(), ui.body()


def test_pk_picker_keep_is_stored_when_the_default_would_generate_the_key() -> None:
    """Choosing Keep must PRODUCE Keep, which now means storing an explicit script.

    Keep used to be expressed by CLEARING the override -- correct only while clearing fell
    back to KEEP_INTEGER. On a PostgreSQL source the no-override path is now the identity,
    so clearing would have handed the operator the very strategy they just opted out of.
    """
    from dsql_migrator.ui.schema_conversion import (
        _render_pk_strategy_picker,
        identity_from_ddl,
    )

    table = _int_auto_inc_table()

    state = SchemaConversionState()
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, table, state, lambda: None, source_type=SourceType.POSTGRES
    )
    ui.tile_clicks[0]()  # the "Keep source PK" tile
    stored = state.get_edited_target_ddl("orders")
    assert stored is not None, "Keep on a PG identity key must store its own script"
    assert "IDENTITY" not in stored, stored
    assert identity_from_ddl(table, stored) is False

    # MySQL now defaults to the identity too, so Keep stores its script there as well...
    state = SchemaConversionState()
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, table, state, lambda: None, source_type=SourceType.MYSQL
    )
    ui.tile_clicks[0]()
    stored = state.get_edited_target_ddl("orders")
    assert stored is not None and identity_from_ddl(table, stored) is False
    # ...except where Keep IS the default (bigint unsigned): no pointless override.
    unsigned = table.model_copy(
        update={"columns": [table.columns[0].model_copy(update={"mysql_type": "bigint unsigned"}),
                            *table.columns[1:]]}
    )
    state = SchemaConversionState()
    ui = _PickerUi()
    _render_pk_strategy_picker(
        ui, unsigned, state, lambda: None, source_type=SourceType.MYSQL
    )
    ui.tile_clicks[0]()
    assert state.get_edited_target_ddl("orders") is None


def test_keep_tile_does_not_promise_no_application_change_for_a_generated_key() -> None:
    """The DEFAULT tile claimed "Nothing in the application changes" on every table.

    For a key the SOURCE generates, keeping the column as-is is exactly what drops that
    generator (DSQL can only generate into a bigint identity), so the claim contradicted
    the conversion warning rendered beside it -- and a real operator read the tile,
    concluded the identity option was redundant, and proposed disabling it.
    """
    from dsql_migrator.ui.schema_conversion import _render_pk_strategy_picker

    generated = _int_auto_inc_table()
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, generated, SchemaConversionState(), lambda: None)
    body = ui.body()
    assert "Nothing in the application changes" not in body, body
    assert "DSQL will NOT fill it" in body, body
    assert "must supply the value on every insert" in body, body

    # On a table with no generated key, "nothing changes" is TRUE and must stay.
    plain = TableDef(
        name="regions",
        columns=[
            ColumnDef(name="code", mysql_type="varchar(8)", nullable=False),
            ColumnDef(name="name", mysql_type="varchar(64)", nullable=False),
        ],
        primary_key=["code"],
    )
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, plain, SchemaConversionState(), lambda: None)
    assert "Nothing in the application changes" in ui.body()


def test_the_source_panel_shows_the_real_generated_column_kind() -> None:
    """VIRTUAL is the DEFAULT kind on PostgreSQL 18 and the ONE kind DSQL rejects.

    The panel hardcoded STORED, so a VIRTUAL source column was mislabelled as the supported
    kind -- hiding the single difference the side-by-side diff exists to show (and the panel
    has a Copy Source DDL button, so the wrong text travels).
    """
    from dsql_migrator.ui.schema_conversion import _render_source_table_ddl_postgres

    def table(kind: str) -> TableDef:
        return TableDef(
            name="ecommerce.t",
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="q", mysql_type="integer", nullable=False),
                ColumnDef(
                    name="g",
                    mysql_type="numeric(12,2)",
                    generated=True,
                    generated_kind=kind,
                    generated_expression="((q)::numeric * 2)",
                ),
            ],
            primary_key=["id"],
        )

    stored = _render_source_table_ddl_postgres(table("STORED"))
    assert "GENERATED ALWAYS AS (((q)::numeric * 2)) STORED" in stored, stored
    virtual = _render_source_table_ddl_postgres(table("VIRTUAL"))
    assert "GENERATED ALWAYS AS (((q)::numeric * 2)) VIRTUAL" in virtual, virtual
    assert "STORED" not in virtual, virtual


def test_only_the_unverifiable_precondition_is_amber_in_the_pk_picker() -> None:
    """Choosing Composite used to raise TWO amber notices, so an opt-in strategy read as a
    problem with the table -- while the sibling IDENTITY tile's equally-consequential note
    was already `info`. Per the project's severity rule, something expected is `info`; amber
    means a real issue. What changes for the application is a CONSEQUENCE of the operator's
    own choice, so it is info; the leading column's immutability is a PRECONDITION the tool
    cannot check whose violation loses rows silently, so it stays amber.
    """
    from dsql_migrator.ui.schema_conversion import _render_pk_strategy_picker

    from dsql_migrator.ui.design import NOTICE_STYLE

    ui = _PickerUi()
    state = SchemaConversionState()
    table = _pk_table()
    state.set_edited_target_ddl(
        "orders",
        render_target_ddl(
            build_composite_conversion(SchemaConverter(), table, "customer_id")
        ),
    )
    _render_pk_strategy_picker(ui, table, state, lambda: None)
    body = ui.body()

    # The consequence note is no longer alarming, and no longer opens on "must".
    assert "What changes for the application with a composite key" in body, body
    assert "Queries must use the new composite key" not in body, body
    # ... and its substance is intact.
    assert "must key on the FULL composite key" in body
    assert "is created for you" in body
    assert "stops replication for this table" in body

    # The precondition is still prominent and still spells out the loss.
    assert "is never UPDATEd on the source" in body
    assert "disappear from the target" in body

    # And the TONES themselves, not just the words: exactly ONE amber notice (the
    # precondition) and at least one info one (the consequence). Asserting the wording
    # alone would let an amber/info flip through unnoticed.
    amber = NOTICE_STYLE["warning"][0]
    info = NOTICE_STYLE["info"][0]
    painted = " ".join(ui.class_strings)
    assert painted.count(amber) == 1, [c for c in ui.class_strings if amber in c]
    assert info in painted, ui.class_strings


def test_a_generate_that_converts_nothing_does_not_lock_the_button() -> None:
    """Ticking only SCHEMA rows produced no DDL, yet locked Generate behind "Reset all".

    The scope was committed unconditionally, so an attempt that converted NOTHING still
    flipped the screen into "generated" mode -- and the operator had to reset the whole
    session to correct a mis-tick. A failed Generate now leaves the scope untouched and
    records the reason, so they can tick objects and press Generate again.
    """
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        generate_selected_ddl,
    )

    state = SchemaConversionState()
    state.ticked_node_ids = ["schema:ecommerce"]
    refreshed: list[int] = []

    # Nothing convertible -> rejected, scope untouched, reason recorded.
    asyncio.run(
        generate_selected_ddl(
            state,
            lambda: refreshed.append(1),
            selection_is_convertible=lambda: False,
        )
    )
    assert state.generated_node_ids is None, "a failed generate must not commit a scope"
    assert state.generate_error, "the reason must be recorded for the screen"
    assert "table/view objects" in state.generate_error
    assert refreshed, "the screen must be refreshed so the message appears"

    # A convertible selection commits and clears the error.
    state.ticked_node_ids = ["table:ecommerce.orders"]
    asyncio.run(
        generate_selected_ddl(
            state, lambda: None, selection_is_convertible=lambda: True
        )
    )
    assert state.generated_node_ids == ["table:ecommerce.orders"]
    assert state.generate_error is None

    # ... and "Reset all" clears the error too, so a stale message cannot survive.
    state.generate_error = "stale"
    state.reset_generation()
    assert state.generate_error is None


def test_the_nothing_generated_message_is_an_error_notice_not_gray_text() -> None:
    """It was `inline_hint(tone="neutral")` -- plain gray, easy to miss entirely, so a
    Generate that did nothing looked like a Generate that did nothing VISIBLE.

    It is an ACTION REQUIRED that blocks progress, which the project's design system grades
    `error`.
    """
    import inspect as _inspect

    from dsql_migrator.ui import schema_conversion as sc

    source = _inspect.getsource(sc._render_browser_and_preview)
    # The rejected-generate banner and the defensive empty-preview path are BOTH notices.
    assert source.count('tone="error"') >= 2, source.count('tone="error"')
    assert "Nothing was generated" in source
    # ... and the old gray hint for this case is gone.
    assert "No tables or views were selected. Tick table/view objects (not just" not in source


def test_a_restored_scope_that_converts_nothing_does_not_lock_the_screen() -> None:
    """The regression this release's own fix left behind.

    ``session_persistence`` restores ``generated_node_ids``, so a scope saved earlier can
    reappear on a freshly-opened screen and resolve to NOTHING against a re-introspected
    inventory. The commit path refuses such a selection now, but the restored one still
    flipped the screen into "generated" mode -- Generate disabled, "use Reset all" -- with
    no DDL anywhere. It is healed to not-generated instead, so Generate stays usable.
    """
    from dsql_migrator.ui.schema_conversion import (
        SchemaConversionState,
        heal_stale_generated_scope,
    )

    # A restored scope that converts nothing is cleared, with the reason recorded.
    state = SchemaConversionState()
    state.generated_node_ids = ["table:gone.orders"]
    assert heal_stale_generated_scope(state, lambda _ids: False) is True
    assert state.generated_node_ids is None, "the scope must be cleared to re-enable Generate"
    assert state.generate_error and "no longer match the source" in state.generate_error
    # It must NOT send the operator to Reset all -- that is the dead end being removed.
    assert "Reset all" not in state.generate_error

    # A scope that DOES convert is left completely alone.
    state = SchemaConversionState()
    state.generated_node_ids = ["table:ecommerce.orders"]
    assert heal_stale_generated_scope(state, lambda _ids: True) is False
    assert state.generated_node_ids == ["table:ecommerce.orders"]
    assert state.generate_error is None

    # Nothing generated yet -> nothing to heal, and no spurious error.
    state = SchemaConversionState()
    assert heal_stale_generated_scope(state, lambda _ids: False) is False
    assert state.generate_error is None

    # The predicate is asked about the COMMITTED scope, not the ticked one.
    state = SchemaConversionState()
    state.ticked_node_ids = ["table:a"]
    state.generated_node_ids = ["table:b"]
    seen: list[list[str]] = []
    heal_stale_generated_scope(state, lambda ids: seen.append(list(ids)) or True)
    assert seen == [["table:b"]], seen

    # ... and the SCREEN actually calls it. A rule nothing consults is dead code, and this
    # is the one call that re-enables the button on a freshly-opened screen.
    import ast
    import inspect as _inspect

    from dsql_migrator.ui import schema_conversion as sc

    tree = ast.parse(_inspect.getsource(sc._render_browser_and_preview))
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "heal_stale_generated_scope"
        for node in ast.walk(tree)
    ), "_render_browser_and_preview must heal a stale generated scope"


def test_source_ddl_renders_mysql8_expression_defaults_like_show_create_table() -> None:
    """P2 review: information_schema reports a MySQL 8 expression default UNWRAPPED and
    with one extra escape layer (``_utf8mb4\\'none\\'``, ``uuid()``); emitted raw, "Copy
    Source DDL" handed over ``DEFAULT _utf8mb4\\'none\\'`` / ``DEFAULT uuid()`` -- neither
    runs on MySQL. SHOW CREATE TABLE writes ``DEFAULT (_utf8mb4'none')`` / ``DEFAULT
    (uuid())``; only the CURRENT_TIMESTAMP family stays bare (live MySQL 8.0.42)."""
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    def col(name, mysql_type, default):
        return ColumnDef(name=name, mysql_type=mysql_type, nullable=True, default=default,
                         default_is_expression=True)

    table = TableDef(
        name="app.t",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            col("tag", "varchar(20)", "_utf8mb4\\'none\\'"),
            col("quote", "varchar(20)", "_utf8mb4\\'it\\\\\\'s\\'"),
            col("path", "varchar(20)", "_utf8mb4\\'C:\\\\\\\\tmp\\'"),
            col("uid", "char(36)", "uuid()"),
            col("day", "date", "curdate()"),
            col("created", "datetime", "CURRENT_TIMESTAMP"),
            col("created3", "datetime(3)", "CURRENT_TIMESTAMP(3)"),
            col("odd", "varchar(20)", "concat('a','b')"),  # not print-escaped: kept verbatim
        ],
        primary_key=["id"],
    )
    lines = {
        line.strip().split("`")[1]: line.strip().rstrip(",")
        for line in render_source_table_ddl(table).splitlines()
        if "DEFAULT" in line
    }
    assert lines["tag"] == "`tag` varchar(20) DEFAULT (_utf8mb4'none')"
    assert lines["quote"] == "`quote` varchar(20) DEFAULT (_utf8mb4'it\\'s')"
    assert lines["path"] == "`path` varchar(20) DEFAULT (_utf8mb4'C:\\\\tmp')"
    assert lines["uid"] == "`uid` char(36) DEFAULT (uuid())"
    assert lines["day"] == "`day` date DEFAULT (curdate())"
    assert lines["created"] == "`created` datetime DEFAULT CURRENT_TIMESTAMP"
    assert lines["created3"] == "`created3` datetime(3) DEFAULT CURRENT_TIMESTAMP(3)"
    assert lines["odd"] == "`odd` varchar(20) DEFAULT (concat('a','b'))"


def test_source_ddl_quotes_a_qualified_mysql_name_per_part() -> None:
    """Table names are always ``schema.table``; one backtick pair around both made "Copy
    Source DDL" create a table literally named ``app.orders`` in the current database
    (and an FK referencing it). The PostgreSQL renderer already quotes per part."""
    from dsql_migrator.core.models import ColumnDef, ForeignKeyDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    ddl = render_source_table_ddl(TableDef(
        name="app.order_items",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                 ColumnDef(name="order_id", mysql_type="bigint", nullable=True)],
        primary_key=["id"],
        foreign_keys=[ForeignKeyDef(name="fk_o", columns=["order_id"],
                                    referenced_table="app.orders", referenced_columns=["id"])],
    ))
    assert ddl.startswith("CREATE TABLE `app`.`order_items` (")
    assert "REFERENCES `app`.`orders` (`id`)" in ddl
    assert "`app.order_items`" not in ddl and "`app.orders`" not in ddl
    # an unqualified name stays one identifier
    plain = render_source_table_ddl(TableDef(
        name="orders", columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
        primary_key=["id"]))
    assert plain.startswith("CREATE TABLE `orders` (")


def test_source_ddl_literal_bit_binary_fsp_and_non_ascii_defaults_match_show_create() -> None:
    """Review of the expression-default fix, against live MySQL 8.0.42 information_schema
    values: a literal's backslashes are escaped (SHOW CREATE writes 'C:\\\\tmp'), BIT and
    BINARY defaults are bare bit/hex literals (quoted, MySQL rejects b'1' as a BIT(1)
    default), ON UPDATE keeps the column's fractional-seconds precision (MySQL requires it),
    and a non-ASCII expression -- which information_schema reports garbled -- is flagged."""
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    def col(name, mysql_type, default, *, expr=False, on_update=False):
        return ColumnDef(name=name, mysql_type=mysql_type, nullable=True, default=default,
                         default_is_expression=expr, auto_update_timestamp=on_update)

    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        col("path", "varchar(20)", "C:\\tmp"),
        col("tailbs", "varchar(20)", "end\\"),
        col("quo", "varchar(20)", "it's"),
        col("flag", "bit(1)", "b'1'"),
        col("flags", "bit(8)", "b'101'"),
        col("vb", "varbinary(4)", "0x0102"),
        col("bn", "binary(2)", "0x0A0B"),
        col("u6", "datetime(6)", "CURRENT_TIMESTAMP(6)", expr=True, on_update=True),
        col("t3", "timestamp(3)", None, on_update=True),
        col("u0", "datetime", "CURRENT_TIMESTAMP", expr=True, on_update=True),
        col("cafe", "varchar(20)", "_utf8mb4\\'cafÃ©\\'", expr=True),
        col("cafel", "varchar(20)", "café"),
        col("bitword", "varchar(10)", "b'1'"),  # a TEXT column holding the string b'1'
    ])
    lines = {
        line.strip().split("`")[1]: line.strip().rstrip(",")
        for line in render_source_table_ddl(table).splitlines()
        if line.strip().startswith("`")
    }
    assert lines["path"] == "`path` varchar(20) DEFAULT 'C:\\\\tmp'"
    assert lines["tailbs"] == "`tailbs` varchar(20) DEFAULT 'end\\\\'"
    assert lines["quo"] == "`quo` varchar(20) DEFAULT 'it''s'"
    assert lines["flag"] == "`flag` bit(1) DEFAULT b'1'"
    assert lines["flags"] == "`flags` bit(8) DEFAULT b'101'"
    assert lines["vb"].startswith("`vb` varbinary(4) DEFAULT 0x0102 /* information_schema stops")
    assert lines["bn"] == "`bn` binary(2) DEFAULT 0x0A0B"
    assert lines["u6"] == "`u6` datetime(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"
    assert lines["t3"] == "`t3` timestamp(3) ON UPDATE CURRENT_TIMESTAMP(3)"
    assert lines["u0"] == "`u0` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
    assert lines["cafe"].startswith("`cafe` varchar(20) DEFAULT (_utf8mb4'cafÃ©') /* ")
    assert "check SHOW CREATE TABLE" in lines["cafe"]
    assert lines["cafel"] == "`cafel` varchar(20) DEFAULT 'café'"
    assert lines["bitword"] == "`bitword` varchar(10) DEFAULT 'b''1'''"


def test_source_ddl_binary_defaults_cut_at_a_zero_byte_and_control_chars() -> None:
    """Review round 2 (live MySQL 8.0.42): information_schema cuts a binary default at its
    first 0x00 byte (BINARY(16) DEFAULT '' -> "0x"), which the pane rendered as the string
    '0x'; and NUL / LF / CR in a literal were left raw (SHOW CREATE writes \\0 \\n \\r; a raw
    NUL makes the mysql client reject the statement)."""
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    def col(name, mysql_type, default, nullable=True):
        return ColumnDef(name=name, mysql_type=mysql_type, nullable=nullable, default=default)

    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        col("b16e", "binary(16)", "0x", nullable=False),
        col("b4ab", "binary(4)", "0x6162"),
        col("vb01", "varbinary(4)", "0x"),
        col("vb10", "varbinary(4)", "0x01"),
        col("b2", "binary(2)", "0x0A0B"),
        col("c3", "char(3)", "a\0b"),
        col("nl", "varchar(10)", "a\nb\rc"),
    ])
    lines = {
        line.strip().split("`")[1]: line.strip().rstrip(",")
        for line in render_source_table_ddl(table).splitlines()
        if line.strip().startswith("`")
    }
    note = (" /* information_schema stops a binary default at its first 0x00 byte, and this "
            "one starts with it -- check SHOW CREATE TABLE */")
    maybe = (" /* information_schema stops a binary default at its first 0x00 byte and SHOW "
             "CREATE TABLE could not be read -- this may be cut short */")
    # not restored by the introspector (still 0x..): padded / kept, flagged as possibly cut
    assert lines["b16e"] == "`b16e` binary(16) NOT NULL DEFAULT 0x" + "00" * 16 + maybe
    assert lines["b4ab"] == "`b4ab` binary(4) DEFAULT 0x61620000" + maybe
    assert lines["vb01"] == "`vb01` varbinary(4) DEFAULT 0x00" + note  # unreadable: flagged
    assert lines["vb10"] == "`vb10` varbinary(4) DEFAULT 0x01" + maybe
    assert lines["b2"] == "`b2` binary(2) DEFAULT 0x0A0B"  # full width: exact, no note
    assert lines["c3"] == "`c3` char(3) DEFAULT 'a\\0b'"
    assert lines["nl"] == "`nl` varchar(10) DEFAULT 'a\\nb\\rc'"



def test_source_ddl_shows_a_restored_binary_default_bare() -> None:
    """The introspector writes a binary default it restored from SHOW CREATE TABLE as
    x'..' (exact): the pane shows it as is, with no 'may be cut' note."""
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.schema_conversion import render_source_table_ddl

    ddl = render_source_table_ddl(TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="vb", mysql_type="varbinary(8)", default="x'610062'"),
        ColumnDef(name="bn", mysql_type="binary(4)", default="x'61006200'"),
    ]))
    assert "`vb` varbinary(8) DEFAULT x'610062'," in ddl
    assert "`bn` binary(4) DEFAULT x'61006200'," in ddl
    assert "/*" not in ddl


def test_a_stored_edit_is_shown_with_the_index_names_both_apply_paths_use() -> None:
    """An edit stored before a colliding index was renamed is applied renamed; the screen
    showed (and copied) the old name until something rewrote the stored text."""
    from dsql_migrator.ui.schema_conversion import _render_editable_target

    edited = (
        'CREATE TABLE "orders" ("id" INT);\n\n'
        'CREATE INDEX ASYNC "user_id" ON "shop"."orders" ("user_id");'
    )
    ui = _editable_target_ui()
    _render_editable_target(
        ui,
        _StubPreview(),
        _StubConvState(edited=edited),
        index_renames={"user_id": "orders_user_id"},
    )
    targets = [e["value"] for e in ui.editors if e.get("language") == "PostgreSQL"]
    assert targets == [edited.replace('"user_id" ON', '"orders_user_id" ON')], targets


def test_name_collision_notes_carry_no_ai_icon_rather_than_a_disabled_one() -> None:
    """A disabled icon reads as "AI is off: enable it on Connect" -- wrong while AI is on;
    only a source rename resolves these, so no AI affordance is drawn at all."""
    from dsql_migrator.ui.schema_conversion import _render_conversion_warnings

    ui = _NotesUi()
    _render_conversion_warnings(
        ui,
        [_loss_note(), _recommendation_note()],
        on_ai_chat=lambda *_a: None,
        object_name="t",
        ai_withheld=True,
    )
    assert "auto_awesome" not in ui.button_icons
    assert not any("Enable AI Assist" in t for t in ui.tooltips)


def test_a_view_sharing_a_stored_name_keeps_its_placeholder_in_the_preview() -> None:
    """The view showed "Reimplement this object manually" -- contradicting its own note
    (shorten the source names) -- and every placeholder check missed it."""
    from dsql_migrator.core.converter import SchemaConverter, is_name_collision_placeholder
    from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef, ViewDef
    from dsql_migrator.ui.schema_conversion import build_view_preview

    long = "t" * 63
    table = TableDef(
        name=f"app.{long}_a",
        columns=[ColumnDef(name="id", mysql_type="int")],
        primary_key=["id"],
    )
    view = ViewDef(name=f"app.{long}_b", definition="select 1 AS `x`")
    result = SchemaConverter().convert(SourceInventory(tables=[table], views=[view]))
    (conversion,) = result.views
    preview = build_view_preview(view, conversion)
    assert is_name_collision_placeholder(preview.target_ddl)


# ---------------------------------------------------------------------------
# Conversion-report seams (step 4): the screen's own rules, lifted out so a report
# grades, notes and names a table exactly as the screen does. No visible change.
# ---------------------------------------------------------------------------


def _one_note(classification: Classification, kind: ConversionNoteKind) -> ConversionWarning:
    return ConversionWarning(
        object_name="t", classification=classification, kind=kind, message=f"{classification} {kind}"
    )


def _notes_preview(*notes: ConversionWarning) -> DdlPreview:
    return DdlPreview(
        object_name="t", source_ddl="CREATE TABLE t (id int)", target_ddl="CREATE TABLE t (id INT)",
        warnings=tuple(notes),
    )


def test_caption_severity_is_loss_severity_so_advice_alone_is_not_review_needed() -> None:
    """F5 (caption side). A MySQL AUTO_INCREMENT table whose only note is the identity
    RECOMMENDATION (classified MANUAL: it implies work) grades AUTO: no 'Review needed'.
    For every mix of notes the caption's label is loss_severity's, the rule the report
    grades by."""
    from dsql_migrator.core.converter import loss_severity
    from dsql_migrator.ui.evaluation import classification_label

    table = _int_auto_inc_table()
    conversion = SchemaConverter().convert(SourceInventory(tables=[table])).tables[0]
    (note,) = conversion.warnings
    assert note.classification is Classification.MANUAL
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    assert loss_severity(conversion.warnings) is Classification.AUTO
    caption = _object_header_summary(
        build_table_preview(table, conversion), edited=False, applied=None
    )
    assert caption == "1 recommendation"

    loss, advice = ConversionNoteKind.LOSS, ConversionNoteKind.RECOMMENDATION
    mixes = [
        (_one_note(Classification.MANUAL, advice),),
        (_one_note(Classification.AUTO, loss),),
        (_one_note(Classification.MANUAL, loss), _one_note(Classification.UNSUPPORTED, advice)),
        (_one_note(Classification.UNSUPPORTED, loss), _one_note(Classification.MANUAL, loss)),
    ]
    labels = {c: classification_label(c.value) for c in Classification}
    for notes in mixes:
        caption = _object_header_summary(_notes_preview(*notes), edited=False, applied=None)
        severity = loss_severity(notes)
        shown = [c for c in (Classification.MANUAL, Classification.UNSUPPORTED) if labels[c] in caption]
        assert shown == ([] if severity is Classification.AUTO else [severity]), (notes, caption)


def test_caption_grades_through_the_shared_loss_severity(monkeypatch) -> None:
    """The caption calls loss_severity rather than grading on its own: a stand-in rule
    decides its label (so the report and the caption cannot drift apart)."""
    import dsql_migrator.ui.schema_conversion as screen

    preview = _notes_preview(_one_note(Classification.AUTO, ConversionNoteKind.LOSS))
    assert _object_header_summary(preview, edited=False, applied=None) == "1 warning"
    monkeypatch.setattr(screen, "loss_severity", lambda notes: Classification.UNSUPPORTED)
    assert _object_header_summary(preview, edited=False, applied=None) == "Unsupported · 1 warning"


@pytest.mark.parametrize("source_type", [SourceType.MYSQL, SourceType.POSTGRES])
def test_effective_table_notes_follow_a_keep_pick_not_the_copied_default_notes(source_type) -> None:
    """F14 (preview side). A Keep source PK pick on an identity-default table: the stored
    script's applied conversion COPIES the default conversion's notes (it still says the
    key KEEPS its value generation), so a report must take effective_table_notes, which
    carry the Keep note -- the same notes generate_previews shows."""
    from dsql_migrator.ui.schema_conversion import build_keep_conversion, effective_table_notes

    table = _int_auto_inc_table()
    inventory = SourceInventory(tables=[table])
    converter = SchemaConverter(source_type=source_type)
    result = converter.convert(inventory)
    stored = render_target_ddl(build_keep_conversion(converter, table))
    applied = applied_table_conversions(result, {table.name: stored})[table.name]
    assert "KEEPS its value generation" in " ".join(w.message for w in applied.warnings)

    notes = effective_table_notes(
        table, result.tables[0].warnings, stored, source_type=source_type,
        index_names=result.index_renames.get(table.name),
    )
    text = " ".join(w.message for w in notes)
    assert "KEEPS its value generation" not in text
    assert "was kept as a plain integer" in text
    (preview,) = generate_previews(
        [TABLE_PREFIX + table.name], inventory, result, source_type=source_type,
        stored_ddl_of={table.name: stored}.get,
    )
    assert preview.warnings == tuple(notes)
    # Nothing stored, or a stored script of the default strategy: the notes as they are.
    default_notes = list(result.tables[0].warnings)
    assert effective_table_notes(table, default_notes, None, source_type=source_type) == default_notes
    default_script = render_target_ddl(result.tables[0])
    assert effective_table_notes(
        table, default_notes, default_script, source_type=source_type
    ) == default_notes


def test_generate_previews_shows_effective_table_notes(monkeypatch) -> None:
    """generate_previews takes a stored-script table's notes from effective_table_notes (a
    stand-in decides them), and never for a table with nothing stored."""
    import dsql_migrator.ui.schema_conversion as screen

    table = _int_auto_inc_table()
    inventory = SourceInventory(tables=[table, _inventory().tables[1]])
    result = SchemaConverter().convert(inventory)
    sentinel = _one_note(Classification.MANUAL, ConversionNoteKind.LOSS)
    calls: list[str] = []

    def stand_in(table, notes, stored, *, source_type, index_names, **_references):
        calls.append(table.name)
        return [sentinel]

    monkeypatch.setattr(screen, "effective_table_notes", stand_in)
    previews = generate_previews(
        [TABLE_PREFIX + table.name, TABLE_PREFIX + "customers"], inventory, result,
        stored_ddl_of={table.name: "CREATE TABLE orders (id int)"}.get,
    )
    assert [p.warnings for p in previews] == [(sentinel,), tuple(result.tables[1].warnings)]
    assert calls == [table.name]


def test_stored_strategy_notes_read_the_strategy_with_the_shared_reader(monkeypatch) -> None:
    """_stored_strategy_notes reads which strategy a stored script encodes through
    primary_key_strategy_from_ddl, the reader anything naming the strategy uses: a stand-in
    reading an identity script as Keep swaps in the Keep notes. None from the reader means
    no strategy, so nothing is swapped."""
    import dsql_migrator.ui.schema_conversion as screen
    from dsql_migrator.core.converter import PrimaryKeyStrategy
    from dsql_migrator.ui.schema_conversion import build_identity_conversion, stored_strategy_notes

    table = _int_auto_inc_table()
    converter = SchemaConverter()
    identity_script = render_target_ddl(build_identity_conversion(converter, table))
    screen._stored_strategy_notes.cache_clear()
    try:
        # The identity IS this table's default: nothing to swap.
        assert stored_strategy_notes(table, identity_script) is None
        screen._stored_strategy_notes.cache_clear()
        monkeypatch.setattr(
            screen, "primary_key_strategy_from_ddl",
            lambda table, ddl: PrimaryKeyStrategy.KEEP_INTEGER,
        )
        removed, added = stored_strategy_notes(table, identity_script)
        assert "KEEPS its value generation" in " ".join(w.message for w in removed)
        assert "was kept as a plain integer" in " ".join(w.message for w in added)
        screen._stored_strategy_notes.cache_clear()
        monkeypatch.setattr(screen, "primary_key_strategy_from_ddl", lambda table, ddl: None)
        keep_script = render_target_ddl(screen.build_keep_conversion(converter, table))
        assert stored_strategy_notes(table, keep_script) is None
    finally:
        screen._stored_strategy_notes.cache_clear()


def test_pk_picker_titles_come_from_the_strategy_labels(monkeypatch) -> None:
    """The picker's tile titles are PRIMARY_KEY_STRATEGY_LABELS' (a stand-in mapping
    renames them), so a report naming a strategy says what the operator chose it as."""
    import dsql_migrator.ui.schema_conversion as screen
    from dsql_migrator.core.converter import PrimaryKeyStrategy

    stand_in = {
        PrimaryKeyStrategy.KEEP_INTEGER: "Keep (stand-in)",
        PrimaryKeyStrategy.IDENTITY_WITH_CACHE: "Identity (stand-in)",
        PrimaryKeyStrategy.COMPOSITE_KEY: "Composite (stand-in)",
    }
    monkeypatch.setattr(screen, "PRIMARY_KEY_STRATEGY_LABELS", stand_in)
    ui = _PickerUi()
    _render_pk_strategy_picker(ui, _pk_table(), SchemaConversionState(), lambda: None)
    assert [text for text in ui.texts if text in stand_in.values()] == list(stand_in.values())


class _RaisingApplier:
    def __init__(self, exc: Exception) -> None:
        self.exc = exc

    def apply_object(self, object_name, ddls, on_conflict):
        raise self.exc


def test_every_apply_result_carries_its_unit_digest() -> None:
    """Each result run_schema_apply returns -- and hands to on_object_result -- records
    apply_unit_digest of the statements it is for, on every path: created, skipped by the
    target, failed (both kinds), an unconfirmed REPLACE, and an object with no applicable
    DDL. Never an empty digest: a unit with no statements records the sha256 of no text,
    so a stored script that later gives it a CREATE TABLE shows as changed since applied."""
    from dsql_migrator.ui.schema_conversion import StatementApplyResult, apply_unit_digest

    placeholder = ApplyObject(object_name="app.spatial", ddls=(), skip_reason="redesign it")
    # A skipped unit that does carry text is stamped too: the skip path leaves through the
    # same point as the others.
    commented = ApplyObject(
        object_name="app.spatial_b", ddls=("-- not converted",), skip_reason="redesign it"
    )
    objects = [*build_apply_objects(_converted()), placeholder, commented]
    ddls_of = {obj.object_name: obj.ddls for obj in objects}
    runs = [
        (_FakeApplier(ApplyOutcome.CREATED), ApplyMode.SKIP_IF_EXISTS, False),
        (_FakeApplier(ApplyOutcome.SKIPPED), ApplyMode.SKIP_IF_EXISTS, False),
        (
            _RaisingApplier(ObjectApplyError("orders", [StatementApplyResult(
                label="TABLE orders", status=ObjectApplyStatus.FAILED, detail="denied",
            )])),
            ApplyMode.SKIP_IF_EXISTS, False,
        ),
        (_RaisingApplier(RuntimeError("boom")), ApplyMode.SKIP_IF_EXISTS, False),
        (_FakeApplier(ApplyOutcome.CREATED), ApplyMode.REPLACE, False),
    ]
    statuses = set()
    for applier, mode, confirmed in runs:
        streamed: list[ObjectApplyResult] = []
        results = run_schema_apply(
            objects, applier=applier, mode=mode, confirmed=confirmed,
            on_object_result=streamed.append,
        )
        assert [r.ddl_digest for r in streamed] == [r.ddl_digest for r in results]
        for result in results:
            statuses.add(result.status)
            assert result.ddl_digest == apply_unit_digest(ddls_of[result.object_name])
            assert result.ddl_digest, result
    assert statuses == set(ObjectApplyStatus)


def test_ddl_digest_is_not_part_of_an_apply_results_value() -> None:
    """compare=False: results that say the same thing about an object stay equal (and hash
    alike) whatever DDL they were for, so every existing comparison is unchanged."""
    bare = ObjectApplyResult(object_name="orders", status=ObjectApplyStatus.CREATED)
    stamped = ObjectApplyResult(
        object_name="orders", status=ObjectApplyStatus.CREATED, ddl_digest="abc"
    )
    assert bare.ddl_digest == ""
    assert bare == stamped and hash(bare) == hash(stamped)
    assert bare != ObjectApplyResult(object_name="orders", status=ObjectApplyStatus.SKIPPED)


def test_apply_unit_digest_tells_an_edit_made_after_apply() -> None:
    """The digest is ddl_digest of the unit's statements in order; an edit to the table
    after it was applied changes its unit's digest, and re-applying the edited unit
    records the new one."""
    from dsql_migrator.core.overlay_ledger import ddl_digest
    from dsql_migrator.ui.schema_conversion import apply_unit_digest

    import hashlib

    # No statements (a table Apply skips) is a digest too: "" would read as "none recorded".
    assert apply_unit_digest(()) == hashlib.sha256(b"").hexdigest()
    assert apply_unit_digest(("a", "b")) == ddl_digest("a\n;\nb")
    assert apply_unit_digest(("a", "b")) != apply_unit_digest(("b", "a"))
    assert apply_unit_digest(("a b",)) != apply_unit_digest(("a", "b"))

    result = _converted()
    units = {u.object_name: u for u in override_apply_objects(build_apply_objects(result), {})}
    (applied,) = run_schema_apply(
        [units["customers"]], applier=_FakeApplier(), mode=ApplyMode.SKIP_IF_EXISTS,
        confirmed=False,
    )
    assert applied.ddl_digest == apply_unit_digest(units["customers"].ddls)
    edit = 'CREATE TABLE "customers" (\n  "id" INT NOT NULL,\n  "name" TEXT,\n  PRIMARY KEY ("id")\n);'
    edited = {
        u.object_name: u
        for u in override_apply_objects(
            build_apply_objects(result), {"customers": edit}, conversion=result
        )
    }
    assert apply_unit_digest(edited["customers"].ddls) != applied.ddl_digest
    (reapplied,) = run_schema_apply(
        [edited["customers"]], applier=_FakeApplier(), mode=ApplyMode.REPLACE, confirmed=True,
    )
    assert reapplied.ddl_digest == apply_unit_digest(edited["customers"].ddls)


# ---------------------------------------------------------------------------
# The conversion report on the screen: "Export report: HTML JSON" in the Generated DDL row,
# its disabled states, and a handler that takes copies on the UI thread and builds the
# report in run.io_bound.
# ---------------------------------------------------------------------------


class _ReportUi(_RecordingUi):
    """A whole-screen NiceGUI double that keeps each button as an object (label, click
    handler, disabled state, tooltips, props, the spinners drawn inside it), and records
    notifications, the ongoing notification's handle, every dialog and every
    ``ui.download.content`` call."""

    class _Dialog(_RecordingUi._El):
        """``ui.dialog()``: whether it is open or deleted; a close runs its value-change
        handlers, as NiceGUI's does."""

        def __init__(self) -> None:
            self.opened = False
            self.deleted = False
            self.handlers: list = []

        def open(self) -> "_ReportUi._Dialog":
            self.opened = True
            return self

        def close(self) -> "_ReportUi._Dialog":
            import types

            self.opened = False
            for handler in self.handlers:
                handler(types.SimpleNamespace(value=False))
            return self

        def on_value_change(self, callback) -> "_ReportUi._Dialog":
            self.handlers.append(callback)
            return self

        def delete(self) -> None:
            self.deleted = True

    class _Spinner(_RecordingUi._El):
        def __init__(self) -> None:
            self.visible = True

        def set_visibility(self, visible) -> "_ReportUi._Spinner":
            self.visible = bool(visible)
            return self

    class _Button(_RecordingUi._El):
        def __init__(self, text: str, click_cb, ui=None) -> None:
            self.text = text
            self.click_cb = click_cb
            self.disabled = False
            self.tooltips: list[str] = []
            self.props_seen: list[str] = []
            self.spinners: list = []
            self._ui = ui

        def __enter__(self):
            if self._ui is not None:
                self._ui.parents.append(self)
            return self

        def __exit__(self, *_exc):
            if self._ui is not None:
                self._ui.parents.pop()
            return False

        @property
        def busy(self) -> bool:
            """Disabled with a visible spinner inside it (its label stays)."""
            return self.disabled and any(s.visible for s in self.spinners)

        def props(self, spec="", *_a, **_k):
            self.props_seen.append(str(spec))
            if "disable" in str(spec).split():
                self.disabled = True
            return self

        def disable(self):
            self.disabled = True
            return self

        def enable(self):
            self.disabled = False
            return self

        def tooltip(self, text="", *_a, **_k):
            self.tooltips.append(str(text))
            return self

    class _Progress:
        def __init__(self, message: str, kwargs: dict) -> None:
            self.message = message
            self.kwargs = kwargs
            self.dismissed = False

        def dismiss(self) -> None:
            self.dismissed = True

    def __init__(self) -> None:
        import types

        super().__init__()
        self.buttons: list = []
        self.parents: list = []  # the buttons a ``with button:`` is inside
        self.render_starts: list[int] = []
        self.notified: list[tuple[str, dict]] = []
        self.progress: list = []
        self.dialogs: list = []
        self.downloads: list[tuple[str, str, str]] = []
        self.download = types.SimpleNamespace(
            content=lambda content, filename, media_type=None: self.downloads.append(
                (content, filename, media_type)
            )
        )

    def button(self, text="", on_click=None, *_a, **_k):
        self._record(text)
        button = self._Button(str(text), on_click, self)
        self.buttons.append(button)
        return button

    def spinner(self, *_a, **_k):
        spinner = self._Spinner()
        if self.parents:
            self.parents[-1].spinners.append(spinner)
        return spinner

    class _Tooltip(_RecordingUi._El):
        """``ui.tooltip(text)`` inside ``with button:``: its text is the button's tooltip
        (``set_text`` replaces it, as NiceGUI's does)."""

        def __init__(self, button, index: int) -> None:
            self.button, self.index = button, index

        def set_text(self, text) -> "_ReportUi._Tooltip":
            self.button.tooltips[self.index] = str(text)
            return self

    def tooltip(self, text="", *_a, **_k):
        if not self.parents:
            return _RecordingUi._El()
        button = self.parents[-1]
        button.tooltips.append(str(text))
        return self._Tooltip(button, len(button.tooltips) - 1)

    def notify(self, message="", *_a, **kwargs):
        self.notified.append((str(message), kwargs))

    def notification(self, message="", *_a, **kwargs):
        handle = self._Progress(str(message), kwargs)
        self.progress.append(handle)
        return handle

    def dialog(self, *_a, **_k):
        dialog = self._Dialog()
        self.dialogs.append(dialog)
        return dialog

    def dialog_button(self, text: str):
        """The latest dialog's button labelled ``text``."""
        return [b for b in self.buttons if b.text == text][-1]

    def export_buttons(self) -> list:
        """The latest render's HTML and JSON buttons."""
        start = self.render_starts[-1] if self.render_starts else 0
        return [b for b in self.buttons[start:] if b.text in ("HTML", "JSON")]


class _ReportClient:
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


def _inline_io_bound(record: list):
    async def io_bound(fn, *args, **kwargs):
        record.append(fn)
        return fn(*args, **kwargs)

    return io_bound


def _report_inventory() -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[
                    ColumnDef(name="id", mysql_type="int", nullable=False),
                    ColumnDef(
                        name="status", mysql_type="varchar(16)", nullable=True,
                        default="pending",
                    ),
                ],
                primary_key=["id"],
                indexes=[IndexDef(name="ix_status", columns=["status"], unique=False)],
                auto_increment_column="id",
            )
        ],
        views=[
            ViewDef(name="shop.v_orders", definition="select `id` AS `id` from `shop`.`orders`")
        ],
    )


def _report_screen(monkeypatch, *, io_bound=None, data_migration_state=None,
                   applier_factory=None):
    """Build and render the REAL Schema Conversion screen, generated over one table and one
    view, with the report double; returns a namespace with the double, the states, the
    export handler and the per-object apply handler the screen passed the render, and
    ``refresh`` (a re-render)."""
    import sys
    import types

    from dsql_migrator.core.assessor import AssessmentReport
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import SourceConnectionConfig
    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    ui = _ReportUi()
    built: list = []
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=io_bound or _inline_io_bound(built))  # type: ignore[attr-defined]
    fake.context = types.SimpleNamespace(client=_ReportClient())  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)

    store, eval_store, conv_store = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
    session = store.get_or_create("s1")
    session.set_source(
        SourceConnectionConfig(host="a.example", port=3306, database="shop"), None
    )
    session.set_target(
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1")
    )
    eval_store.get_or_create("s1").set_result(
        EvaluationResult(
            inventory=_report_inventory(),
            assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]),
            target_conflicts=[],
            source_label="MySQL 8.0.39 at a.example:3306/shop",
            target_endpoint="c.dsql.us-east-1.on.aws",
        )
    )
    conv_state = conv_store.get_or_create("s1")
    conv_state.ticked_node_ids = [f"{TABLE_PREFIX}shop.orders", f"{VIEW_PREFIX}shop.v_orders"]
    conv_state.generated_node_ids = list(conv_state.ticked_node_ids)

    captured: dict = {}
    real = sc._render_browser_and_preview

    def _spy(*a, **k):
        captured.update(k)
        return real(*a, **k)

    monkeypatch.setattr(sc, "_render_browser_and_preview", _spy)
    content, _runner = sc.build_schema_conversion_screen(
        store, "s1", job_manager=JobManager(), eval_store=eval_store, conv_store=conv_store,
        data_migration_state=data_migration_state, applier_factory=applier_factory,
    )

    def refresh() -> None:
        ui.render_starts.append(len(ui.buttons))
        content(refresh)

    refresh()
    return types.SimpleNamespace(
        ui=ui, session=session, conv_state=conv_state, built=built, refresh=refresh,
        handler=captured["on_export_report"], apply_object=captured["on_apply_object"],
    )


def test_export_report_buttons_sit_in_the_generated_ddl_row_left_of_expand_all(
    monkeypatch,
) -> None:
    """[label] [space] [Export report: HTML JSON] [Expand all], Evaluation's export look, and
    only after Generate: the report describes a reviewed scope."""
    from dsql_migrator.ui.schema_conversion import (
        _REPORT_HTML_TOOLTIP,
        _REPORT_JSON_TOOLTIP,
    )

    screen = _report_screen(monkeypatch)
    texts = screen.ui.texts
    row = [
        texts.index("Generated DDL (2 object(s))"),
        texts.index("Export report:"),
        texts.index("HTML"),
        texts.index("JSON"),
        texts.index("Expand all"),
    ]
    assert row == sorted(row), [texts[i] for i in row]
    html, json_ = screen.ui.export_buttons()
    assert (html.text, json_.text) == ("HTML", "JSON")
    assert html.props_seen == ["dense outline"] and json_.props_seen == ["dense outline"]
    assert html.tooltips == [_REPORT_HTML_TOOLTIP]
    assert json_.tooltips == [_REPORT_JSON_TOOLTIP]
    assert not html.disabled and not json_.disabled

    # Before Generate the row (and so the buttons) does not exist.
    screen.conv_state.generated_node_ids = None
    screen.refresh()
    assert screen.ui.export_buttons() == []
    assert screen.ui.texts.count("Export report:") == 1, "only the first render drew it"


def test_export_report_buttons_are_disabled_during_an_apply_and_while_building() -> None:
    """Disabled during an apply (the report would miss its results, so the tooltip says
    when it is available). A format asked for (being built or waiting its turn) is drawn
    busy -- disabled with a spinner after its label, never ``loading`` -- and the other
    format stays usable."""
    from dsql_migrator.ui.schema_conversion import (
        _REPORT_BUILDING,
        _REPORT_HTML_TOOLTIP,
        _REPORT_JSON_TOOLTIP,
        _REPORT_WAIT_FOR_APPLY,
        _render_report_export,
    )

    async def _handler(_fmt: str) -> None:
        return None

    def render(**flags) -> list:
        ui = _ReportUi()
        _render_report_export(ui, _handler, **flags)
        assert ui.texts[0] == "Export report:"
        return ui.export_buttons()

    idle = render(apply_in_progress=False)
    assert [b.disabled for b in idle] == [False, False]
    assert [b.busy for b in idle] == [False, False]
    assert [b.tooltips for b in idle] == [[_REPORT_HTML_TOOLTIP], [_REPORT_JSON_TOOLTIP]]
    applying = render(apply_in_progress=True)
    assert [b.disabled for b in applying] == [True, True]
    assert [b.busy for b in applying] == [False, False]
    assert [b.tooltips for b in applying] == [[_REPORT_WAIT_FOR_APPLY]] * 2
    assert "Available when the apply finishes" in _REPORT_WAIT_FOR_APPLY
    building = render(apply_in_progress=False, requested=("json",))
    assert [b.busy for b in building] == [False, True]
    assert [b.disabled for b in building] == [False, True], "HTML stays usable"
    assert [b.tooltips for b in building] == [[_REPORT_HTML_TOOLTIP], [_REPORT_BUILDING]]
    both = render(apply_in_progress=False, requested=("html", "json"))
    assert [b.busy for b in both] == [True, True]
    assert [b.tooltips for b in both] == [[_REPORT_BUILDING]] * 2
    for button in (*idle, *applying, *building, *both):
        assert button.text in ("HTML", "JSON")
        assert len(button.spinners) == 1, "one spinner, inside the button, after its label"
        assert not any("loading" in spec for spec in button.props_seen)


def test_the_report_is_built_in_the_worker_not_on_the_ui_thread(monkeypatch) -> None:
    """F12: the click takes copies only. The applied chain (applied_table_conversions /
    applied_view_ddls) first runs inside the injected run.io_bound, while the Data
    Migration state is resolved before it, on the UI thread."""
    import asyncio

    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui import schema_conversion_apply as sca
    from dsql_migrator.ui import schema_conversion_report as scr

    calls: list[str] = []

    def spy(name, real):
        def _spied(*a, **k):
            calls.append(name)
            return real(*a, **k)

        return _spied

    at_worker_start: list[list[str]] = []

    async def io_bound(fn, *args, **kwargs):
        at_worker_start.append(list(calls))
        calls.append("worker")
        return fn(*args, **kwargs)

    screen = _report_screen(
        monkeypatch, io_bound=io_bound,
        data_migration_state=lambda: calls.append("data_migration_state") or None,
    )
    for module in (sc, sca, scr):
        for name in ("applied_table_conversions", "applied_view_ddls"):
            monkeypatch.setattr(module, name, spy(name, getattr(module, name)))
    calls.clear()

    html, _json = screen.ui.export_buttons()
    asyncio.run(html.click_cb())

    assert at_worker_start == [["data_migration_state"]], at_worker_start
    worker_calls = calls[calls.index("worker") + 1:]
    assert "applied_table_conversions" in worker_calls, calls
    assert "applied_view_ddls" in worker_calls, calls
    assert len(screen.ui.downloads) == 1


def test_a_re_render_during_the_build_draws_the_requested_format_busy_until_it_ends(
    monkeypatch,
) -> None:
    """F13: a click turns its button busy in place and leaves the other usable; a re-render
    while the worker runs draws them the same from conv_state.report_requests; a second
    click on the format being built (a double click) builds nothing more; the final
    refresh draws both usable again."""
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        _REPORT_BUILDING,
        _REPORT_JSON_TOOLTIP,
    )

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()
        started: list = []

        async def io_bound(fn, *args, **kwargs):
            started.append(fn)
            if len(started) == 1:  # only the first build waits (a second one must not hang)
                entered.set()
                await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered.wait()

        assert html.busy and not json_.disabled, "only the clicked button turns busy"
        assert screen.conv_state.report_building is True
        assert screen.conv_state.report_formats == ("html",)
        await html.click_cb()  # the second click of a double click: nothing more is built
        assert len(started) == 1
        assert html.busy and not json_.disabled, "the repeat leaves JSON usable"
        screen.refresh()  # e.g. Expand all, while the worker runs
        redrawn = screen.ui.export_buttons()
        assert [b.busy for b in redrawn] == [True, False]
        assert [b.disabled for b in redrawn] == [True, False]
        assert [b.tooltips for b in redrawn] == [[_REPORT_BUILDING], [_REPORT_JSON_TOOLTIP]]
        await redrawn[0].click_cb()  # a click that slipped through: nothing more is built
        assert len(started) == 1

        release.set()
        await task
        assert screen.conv_state.report_building is False
        assert screen.conv_state.report_requests == []
        assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]
        assert len(screen.ui.downloads) == 1
        assert [p.dismissed for p in screen.ui.progress] == [True]

    asyncio.run(scenario())


def test_a_click_on_the_other_format_while_a_report_builds_is_queued_not_lost(
    monkeypatch,
) -> None:
    """JSON clicked while the HTML report builds: the click is kept, not ignored. Only the
    clicked button turns busy (disabled, a spinner after its label), so JSON stays usable
    during the HTML build; JSON's click turns it busy too and it is built right after
    HTML, from the state at ITS click, each with its own ongoing notification. HTML is
    downloaded; JSON, asked for before that download, is not downloaded unasked (a
    browser downloads one file per click: Chrome asks to allow "multiple files", or
    blocks it) but offered in a dialog whose Download click saves it, and the dialog is
    deleted once closed. The buttons are usable again at the end."""
    import asyncio
    import json

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()
        started: list = []

        async def io_bound(fn, *args, **kwargs):
            started.append(args[1])
            if len(started) == 1:
                entered.set()
                await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered.wait()

        assert html.busy and html.text == "HTML", "the clicked button shows it is working"
        assert not json_.disabled and not json_.busy, "the other format stays usable"
        await json_.click_cb()  # returns at once: the HTML build builds it next
        assert json_.busy and started == ["html"]
        # An edit after JSON's click is not in the JSON report (its state is the click's).
        screen.conv_state.set_edited_target_ddl(
            "shop.orders", 'CREATE TABLE "shop"."orders" ("id" SMALLINT PRIMARY KEY);'
        )

        release.set()
        await task
        assert started == ["html", "json"]
        ((_html_body, html_name, _),) = screen.ui.downloads
        assert html_name.endswith(".html")
        assert [p.dismissed for p in screen.ui.progress] == [True, True]
        assert [m for m, _k in screen.ui.notified] == [f"Conversion report ready: {html_name}"]
        (dialog,) = screen.ui.dialogs
        assert dialog.opened and not dialog.deleted
        assert "JSON conversion report ready" in screen.ui.texts
        after = screen.ui.export_buttons()
        assert [b.disabled for b in after] == [False, False]
        assert not any(b.busy for b in after)

        screen.ui.dialog_button("Download").click_cb()  # the click a download needs
        assert len(screen.ui.downloads) == 2
        json_body, json_name, _ = screen.ui.downloads[1]
        assert json_name.endswith(".json")
        assert any(json_name in text for text in screen.ui.texts), "the dialog names it"
        (orders,) = json.loads(json_body)["tables"]
        assert "SMALLINT" not in orders["ddl"]["create_table"]
        assert not dialog.opened and dialog.deleted, "closed and freed"

    asyncio.run(scenario())


def test_a_delivery_redraws_the_buttons_in_place_so_a_click_just_after_it_is_kept(
    monkeypatch,
) -> None:
    from dsql_migrator.ui.schema_conversion import _REPORT_HTML_TOOLTIP, _REPORT_JSON_TOOLTIP

    """Live: the HTML report built in about 20 ms and its delivery re-rendered the screen,
    which replaced both buttons; NiceGUI drops a click on a replaced button that is still on
    its way, so a JSON click 40-120 ms after HTML's was lost (no download, no dialog, no
    notice). A delivery now redraws the drawn buttons in place: no re-render, the same
    buttons, and a click on the other one builds its report."""
    import asyncio

    async def scenario() -> None:
        screen = _report_screen(monkeypatch)
        renders = len(screen.ui.render_starts)
        html, json_ = screen.ui.export_buttons()

        await html.click_cb()

        assert len(screen.ui.render_starts) == renders, "the delivery re-rendered the screen"
        assert screen.ui.export_buttons() == [html, json_], "the buttons were replaced"
        assert not html.disabled and not html.busy and not json_.disabled
        assert [html.tooltips, json_.tooltips] == [[_REPORT_HTML_TOOLTIP], [_REPORT_JSON_TOOLTIP]]
        await json_.click_cb()  # on the button the browser still has
        assert [d[1].rsplit(".", 1)[1] for d in screen.ui.downloads] == ["html", "json"]
        assert len(screen.ui.render_starts) == renders
        assert screen.conv_state.report_requests == []

    asyncio.run(scenario())


def test_a_delivery_during_an_apply_leaves_both_buttons_disabled_in_place(monkeypatch) -> None:
    from dsql_migrator.ui.schema_conversion import _REPORT_WAIT_FOR_APPLY

    """An object's Apply to target started while the report built: the delivery draws both
    buttons disabled (the apply's closing refresh enables them), without re-rendering,
    which would also draw that object's busy Apply button idle."""
    import asyncio

    async def scenario() -> None:
        async def io_bound(fn, *args, **kwargs):
            screen.conv_state.object_applies_in_progress += 1  # the apply starts meanwhile
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        renders = len(screen.ui.render_starts)
        html, json_ = screen.ui.export_buttons()
        await html.click_cb()
        assert len(screen.ui.downloads) == 1
        assert html.disabled and json_.disabled and not html.busy
        assert len(screen.ui.render_starts) == renders
        assert [html.tooltips, json_.tooltips] == [[_REPORT_WAIT_FOR_APPLY]] * 2

    asyncio.run(scenario())


def test_a_button_drawn_busy_gets_its_own_tooltip_back_when_its_report_is_delivered(
    monkeypatch,
) -> None:
    """A re-render during the build draws HTML busy with "Preparing the conversion report";
    the in-place delivery used to leave that tooltip on the usable button (the old full
    re-render had redrawn it)."""
    import asyncio

    from dsql_migrator.ui.schema_conversion import _REPORT_BUILDING, _REPORT_HTML_TOOLTIP

    async def scenario() -> None:
        async def io_bound(fn, *args, **kwargs):
            screen.refresh()  # e.g. Expand all while the report builds
            assert screen.ui.export_buttons()[0].tooltips == [_REPORT_BUILDING]
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, _json = screen.ui.export_buttons()
        await html.click_cb()
        redrawn = screen.ui.export_buttons()[0]
        assert not redrawn.disabled and redrawn.tooltips == [_REPORT_HTML_TOOLTIP]

    asyncio.run(scenario())


def test_a_delivery_re_renders_when_the_buttons_are_gone(monkeypatch) -> None:
    """The row the buttons sat in is gone (the screen left, or never drawn): the delivery
    falls back to a re-render, as before, so the next drawing reads the queue."""
    import asyncio

    async def scenario() -> None:
        async def io_bound(fn, *args, **kwargs):
            for button in screen.ui.export_buttons():
                button.is_deleted = True
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        renders = len(screen.ui.render_starts)
        html, _json = screen.ui.export_buttons()
        await html.click_cb()
        assert len(screen.ui.downloads) == 1
        assert len(screen.ui.render_starts) == renders + 1
        assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]

    asyncio.run(scenario())


def test_a_failed_build_still_builds_the_format_queued_behind_it(monkeypatch) -> None:
    """The HTML build fails while JSON waits: the failure is told and JSON is still built
    and delivered (each queued click gets its own build)."""
    import asyncio

    from dsql_migrator.ui import schema_conversion_report as scr

    real = scr.conversion_report_download

    def _html_fails(inputs, fmt):
        if fmt == "html":
            raise ValueError("boom")
        return real(inputs, fmt)

    monkeypatch.setattr(scr, "conversion_report_download", _html_fails)

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def io_bound(fn, *args, **kwargs):
            if args[1] == "html":
                entered.set()
                await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered.wait()
        await json_.click_cb()
        release.set()
        await task

        assert [name for _body, name, _type in screen.ui.downloads][0].endswith(".json")
        assert len(screen.ui.downloads) == 1
        messages = [m for m, _k in screen.ui.notified]
        assert messages[0].startswith("The conversion report could not be built (ValueError")
        assert messages[1].startswith("Conversion report ready: ")
        assert [p.dismissed for p in screen.ui.progress] == [True, True]
        assert screen.conv_state.report_requests == []

    asyncio.run(scenario())


def test_a_queued_report_goes_to_the_client_that_asked_for_it(monkeypatch) -> None:
    """The session's state is shared by its browser tabs: a format queued from another tab
    keeps that tab's client, so its download is delivered there, not to the tab whose
    build was running."""
    import asyncio
    import sys

    class _Client:
        def __init__(self, ui) -> None:
            self.ui = ui
            self.downloads: list = []

        def __enter__(self):
            self._before = len(self.ui.downloads)
            return self

        def __exit__(self, *_exc):
            self.downloads.extend(self.ui.downloads[self._before:])
            return False

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def io_bound(fn, *args, **kwargs):
            if args[1] == "html":
                entered.set()
                await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        first, second = _Client(screen.ui), _Client(screen.ui)
        context = sys.modules["nicegui"].context
        html, json_ = screen.ui.export_buttons()
        context.client = first
        task = asyncio.create_task(html.click_cb())
        await entered.wait()
        context.client = second
        await json_.click_cb()
        assert [r.client for r in screen.conv_state.report_requests] == [first, second]
        release.set()
        await task
        assert [name.rsplit(".", 1)[1] for _b, name, _t in first.downloads] == ["html"]
        assert [name.rsplit(".", 1)[1] for _b, name, _t in second.downloads] == ["json"]
        assert screen.ui.dialogs == [], "a download in ANOTHER tab does not hold this one"

    asyncio.run(scenario())


@pytest.mark.parametrize("save_json_first", [True, False])
def test_only_a_download_in_the_same_tab_after_the_click_holds_a_report_for_a_click(
    monkeypatch, save_json_first: bool
) -> None:
    """A browser downloads one file per click: a report is offered in a dialog exactly
    when a file was downloaded in its tab after its click, whether that file came on its
    own or from a dialog's Download. HTML, then JSON during its build (JSON waits for a
    click), then HTML again after the HTML download: that second HTML is downloaded on
    its own, unless the JSON dialog's Download saved a file after its click."""
    import asyncio

    async def scenario() -> None:
        started: list[str] = []
        entered = [asyncio.Event() for _ in range(3)]
        gates = [asyncio.Event() for _ in range(3)]

        async def io_bound(fn, *args, **kwargs):
            index = len(started)
            started.append(args[1])
            entered[index].set()
            await gates[index].wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered[0].wait()
        await json_.click_cb()  # asked for before the HTML download
        gates[0].set()
        await entered[1].wait()  # HTML downloaded; JSON building
        assert [n.rsplit(".", 1)[1] for _b, n, _t in screen.ui.downloads] == ["html"]
        await screen.ui.export_buttons()[0].click_cb()  # HTML again, after that download
        gates[1].set()
        await entered[2].wait()  # JSON built and offered; the second HTML building
        assert len(screen.ui.downloads) == 1
        (json_dialog,) = screen.ui.dialogs
        assert json_dialog.opened
        if save_json_first:
            screen.ui.dialog_button("Download").click_cb()
        else:
            screen.ui.dialog_button("Close").click_cb()
        assert json_dialog.deleted
        gates[2].set()
        await task

        assert started == ["html", "json", "html"]
        formats = [n.rsplit(".", 1)[1] for _b, n, _t in screen.ui.downloads]
        if save_json_first:
            assert formats == ["html", "json"]
            assert len(screen.ui.dialogs) == 2 and screen.ui.dialogs[1].opened
        else:
            assert formats == ["html", "html"]
            assert len(screen.ui.dialogs) == 1
        assert screen.conv_state.report_requests == []

    asyncio.run(scenario())


def test_start_over_during_a_build_delivers_nothing_and_raises_nothing(monkeypatch) -> None:
    """Start over (reset_in_place re-runs the state's __init__, so the queue is a NEW
    list) while HTML builds and JSON waits: the build loop keeps the list it started on,
    so it neither crashes on the new empty list nor delivers a report of the screen that
    was reset, and the reset state's queue stays empty."""
    import asyncio

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()
        started: list[str] = []

        async def io_bound(fn, *args, **kwargs):
            started.append(args[1])
            entered.set()
            await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered.wait()
        await json_.click_cb()
        screen.conv_state.__init__()  # Start over
        release.set()
        await task  # no IndexError

        assert started == ["html"], "what waited is not built"
        assert screen.ui.downloads == [] and screen.ui.dialogs == []
        assert [p.dismissed for p in screen.ui.progress] == [True]
        assert screen.conv_state.report_requests == []

    asyncio.run(scenario())


def test_a_build_from_before_start_over_leaves_the_new_queue_alone(monkeypatch) -> None:
    """Start over while HTML builds, then Generate and JSON: JSON starts its own build.
    When the old HTML build ends it does not take JSON off the new queue (JSON stays
    busy, so another click on it builds nothing more), it delivers nothing, and JSON's
    build delivers JSON and redraws the buttons usable."""
    import asyncio

    async def scenario() -> None:
        entered = {"html": asyncio.Event(), "json": asyncio.Event()}
        gates = {"html": asyncio.Event(), "json": asyncio.Event()}
        started: list[str] = []

        async def io_bound(fn, *args, **kwargs):
            started.append(args[1])
            entered[args[1]].set()
            await gates[args[1]].wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        state = screen.conv_state
        old = asyncio.create_task(screen.ui.export_buttons()[0].click_cb())
        await entered["html"].wait()
        state.__init__()  # Start over
        state.ticked_node_ids = [f"{TABLE_PREFIX}shop.orders", f"{VIEW_PREFIX}shop.v_orders"]
        state.generated_node_ids = list(state.ticked_node_ids)  # Generate again
        screen.refresh()
        json_ = screen.ui.export_buttons()[1]
        new = asyncio.create_task(json_.click_cb())
        await entered["json"].wait()
        assert state.report_formats == ("json",)

        gates["html"].set()
        await old
        assert state.report_formats == ("json",), "the old build left the new queue alone"
        assert screen.ui.downloads == []
        await json_.click_cb()  # still being built: nothing more is built
        assert started == ["html", "json"]

        gates["json"].set()
        await new
        assert [n.rsplit(".", 1)[1] for _b, n, _t in screen.ui.downloads] == ["json"]
        assert state.report_requests == []
        assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]

    asyncio.run(scenario())


def test_a_cancelled_build_drops_what_waits_and_leaves_the_buttons_usable(
    monkeypatch,
) -> None:
    """The running build is cancelled (the client went away): nothing is delivered, the
    format queued behind it is dropped rather than left blocking every later click, its
    progress is dismissed and the screen is redrawn usable."""
    import asyncio

    import pytest

    async def scenario() -> None:
        entered = asyncio.Event()

        async def io_bound(fn, *args, **kwargs):
            entered.set()
            await asyncio.Event().wait()  # never finishes on its own

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(html.click_cb())
        await entered.wait()
        await json_.click_cb()
        assert screen.conv_state.report_formats == ("html", "json")
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert screen.conv_state.report_requests == []
        assert screen.ui.downloads == []
        assert [p.dismissed for p in screen.ui.progress] == [True]
        assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]

    asyncio.run(scenario())


def test_a_report_that_cannot_be_prepared_queues_nothing(monkeypatch) -> None:
    """Taking the copies fails at the click: the failure is told, nothing is queued or
    built, and the screen is redrawn with both buttons usable."""
    import asyncio

    from dsql_migrator.ui import schema_conversion_report as scr

    def _boom(**_kwargs):
        raise RuntimeError("no copy")

    screen = _report_screen(monkeypatch)
    monkeypatch.setattr(scr, "ConversionReportInputs", _boom)
    asyncio.run(screen.ui.export_buttons()[1].click_cb())

    assert screen.ui.notified == [(
        "The conversion report could not be built (RuntimeError: no copy). Nothing on "
        "the source or target was changed. Try again; the server log has the details.",
        {"type": "negative"},
    )]
    assert screen.built == [] and screen.ui.progress == [] and screen.ui.downloads == []
    assert screen.conv_state.report_requests == []
    assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]


def test_export_report_downloads_html_and_json_under_the_report_stem(monkeypatch) -> None:
    """The download is the report of the generated scope, named
    schema_conversion_report_<database>_<stamp>, as text/html or application/json, with an
    ongoing notification that is dismissed and a positive one naming the file."""
    import asyncio
    import json
    import re

    screen = _report_screen(monkeypatch)
    for index, fmt in enumerate(("html", "json")):
        button = screen.ui.export_buttons()[index]
        asyncio.run(button.click_cb())
    (html_body, html_name, html_type), (json_body, json_name, json_type) = screen.ui.downloads
    assert re.fullmatch(r"schema_conversion_report_shop_\d{8}-\d{6}\.html", html_name)
    assert re.fullmatch(r"schema_conversion_report_shop_\d{8}-\d{6}\.json", json_name)
    assert (html_type, json_type) == ("text/html", "application/json")
    assert html_body.startswith("<!DOCTYPE html>") or "<html" in html_body[:200]
    report = json.loads(json_body)
    assert report["format"] == "dsql-migration-toolkit/schema-conversion-report"
    assert [t["source_name"] for t in report["tables"]] == ["shop.orders"]
    assert [v["source_name"] for v in report["views"]] == ["shop.v_orders"]
    assert report["target"]["connected"] == "c.dsql.us-east-1.on.aws"
    assert report["source"]["engine"] == "mysql"

    assert [p.message for p in screen.ui.progress] == [
        "Preparing the HTML conversion report for 1 table(s) and 1 view(s)",
        "Preparing the JSON conversion report for 1 table(s) and 1 view(s)",
    ]
    for progress in screen.ui.progress:
        assert progress.kwargs == {
            "type": "ongoing", "position": "top", "spinner": True, "timeout": None
        }
        assert progress.dismissed
    assert screen.ui.notified == [
        (f"Conversion report ready: {html_name}", {"type": "positive"}),
        (f"Conversion report ready: {json_name}", {"type": "positive"}),
    ]
    assert len(screen.built) == 2 and screen.conv_state.report_building is False


def test_the_report_describes_the_state_at_the_click(monkeypatch) -> None:
    """The screen's state is copied at the click: an edit made while the worker runs is
    not in the report (and the worker never reads the live dictionaries)."""
    import asyncio
    import json

    async def scenario() -> dict:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def io_bound(fn, *args, **kwargs):
            entered.set()
            await release.wait()
            return fn(*args, **kwargs)

        screen = _report_screen(monkeypatch, io_bound=io_bound)
        _html, json_ = screen.ui.export_buttons()
        task = asyncio.create_task(json_.click_cb())
        await entered.wait()
        screen.conv_state.set_edited_target_ddl(
            "shop.orders", 'CREATE TABLE "shop"."orders" ("id" SMALLINT PRIMARY KEY);'
        )
        screen.conv_state.generated_node_ids.append(f"{TABLE_PREFIX}shop.other")
        release.set()
        await task
        return json.loads(screen.ui.downloads[0][0])

    report = asyncio.run(scenario())
    (orders,) = report["tables"]
    assert "SMALLINT" not in orders["ddl"]["create_table"]
    assert orders["ddl_source"] == "GENERATED"
    assert report["scope"]["tables"] == 1


def test_a_failed_build_says_so_and_leaves_the_buttons_usable(monkeypatch) -> None:
    """A build error is a negative notification that says nothing was changed; the progress
    notification is dismissed, nothing is downloaded and the buttons are enabled again."""
    import asyncio

    from dsql_migrator.ui import schema_conversion_report as scr

    screen = _report_screen(monkeypatch)

    def _boom(_inputs, _fmt):
        raise ValueError("boom")

    monkeypatch.setattr(scr, "conversion_report_download", _boom)
    asyncio.run(screen.ui.export_buttons()[0].click_cb())

    assert screen.ui.notified == [(
        "The conversion report could not be built (ValueError: boom). Nothing on the "
        "source or target was changed. Try again; the server log has the details.",
        {"type": "negative"},
    )]
    assert screen.ui.downloads == []
    assert [p.dismissed for p in screen.ui.progress] == [True]
    assert screen.conv_state.report_building is False
    assert [b.disabled for b in screen.ui.export_buttons()] == [False, False]


def test_a_stale_click_without_a_scope_or_during_an_apply_builds_nothing(monkeypatch) -> None:
    """A click a stale render let through: with no generated scope it says to Generate
    first; during an apply it says when the report is available. Neither builds, and each
    redraws the screen (the click already disabled the buttons in place)."""
    import asyncio

    from dsql_migrator.ui.schema_conversion import (
        _REPORT_NEEDS_GENERATE,
        _REPORT_WAIT_FOR_APPLY,
    )
    from dsql_migrator.ui.workflow import WorkflowStep, with_status

    screen = _report_screen(monkeypatch)
    starts = len(screen.ui.render_starts)
    screen.conv_state.generated_node_ids = None
    screen.conv_state.refresh_view = screen.refresh
    asyncio.run(screen.handler("html"))
    assert screen.ui.notified == [(_REPORT_NEEDS_GENERATE, {"type": "warning"})]
    assert len(screen.ui.render_starts) == starts + 1

    screen.conv_state.generated_node_ids = [f"{TABLE_PREFIX}shop.orders"]
    screen.session.set_workflow(
        with_status(
            screen.session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS
        )
    )
    asyncio.run(screen.handler("json"))
    assert screen.ui.notified[-1] == (f"{_REPORT_WAIT_FOR_APPLY}.", {"type": "info"})
    assert screen.built == [] and screen.ui.downloads == [] and screen.ui.progress == []
    assert screen.conv_state.report_building is False


def test_the_report_waits_for_one_objects_apply_to_target_too(monkeypatch) -> None:
    """One object's Apply to target does not put the step IN_PROGRESS (only Apply all does),
    yet a report taken during it would miss the object's result and, on the Replace path,
    record Replace as the current setting. While it runs, a click builds nothing and says
    when the report is available, a re-render draws both buttons disabled with that
    tooltip, and once it ends the report includes the result."""
    import asyncio
    import json

    from dsql_migrator.ui.schema_conversion import _REPORT_WAIT_FOR_APPLY

    async def scenario() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()
        built: list = []

        async def io_bound(fn, *args, **kwargs):
            if fn.__name__ == "_apply_one":
                entered.set()
                await release.wait()
            else:
                built.append(fn)
            return fn(*args, **kwargs)

        screen = _report_screen(
            monkeypatch, io_bound=io_bound, applier_factory=lambda _cfg: _FakeApplier(),
        )
        screen.conv_state.refresh_view = screen.refresh
        task = asyncio.create_task(screen.apply_object("shop.orders"))
        await entered.wait()
        assert screen.conv_state.object_applies_in_progress == 1

        html, json_ = screen.ui.export_buttons()
        await json_.click_cb()  # the click a stale render let through
        assert built == [] and screen.ui.downloads == [] and screen.ui.progress == []
        assert (f"{_REPORT_WAIT_FOR_APPLY}.", {"type": "info"}) in screen.ui.notified
        assert html.disabled and json_.disabled, "left disabled until the apply ends"
        screen.refresh()  # any re-render meanwhile draws them disabled too
        redrawn = screen.ui.export_buttons()
        assert [b.disabled for b in redrawn] == [True, True]
        assert [b.tooltips for b in redrawn] == [[_REPORT_WAIT_FOR_APPLY]] * 2

        release.set()
        await task
        assert screen.conv_state.object_applies_in_progress == 0
        after = screen.ui.export_buttons()
        assert [b.disabled for b in after] == [False, False]
        await after[1].click_cb()
        report = json.loads(screen.ui.downloads[-1][0])
        (orders,) = report["tables"]
        assert orders["apply"]["status"] == "CREATED"
        assert report["options"]["apply_mode"] == "SKIP_IF_EXISTS"

    asyncio.run(scenario())


def test_the_report_lists_column_exclusions_only_when_given_the_migration_state(
    monkeypatch,
) -> None:
    """The builder's data_migration_state gives the report its exclusions section; without
    it the section is left out."""
    import asyncio
    import json

    from dsql_migrator.ui.data_migration import DataMigrationStore

    state = DataMigrationStore().get_or_create("s1")
    with_state = _report_screen(monkeypatch, data_migration_state=lambda: state)
    asyncio.run(with_state.ui.export_buttons()[1].click_cb())
    assert json.loads(with_state.ui.downloads[0][0])["column_exclusions"]["state"] == "NONE"

    without = _report_screen(monkeypatch)
    asyncio.run(without.ui.export_buttons()[1].click_cb())
    assert "column_exclusions" not in json.loads(without.ui.downloads[0][0])


def test_the_app_passes_the_sessions_data_migration_state_to_the_screen() -> None:
    """ui/app.py hands the screen the session's Data Migration state lazily, like
    cdc_active_check: ``lambda: DATA_MIGRATION_STORE.get_or_create(session_id)``."""
    import ast
    import inspect

    from dsql_migrator.ui import app

    calls = [
        node for node in ast.walk(ast.parse(inspect.getsource(app)))
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "build_schema_conversion_screen"
    ]
    assert len(calls) == 1
    (keyword,) = [k for k in calls[0].keywords if k.arg == "data_migration_state"]
    assert isinstance(keyword.value, ast.Lambda)
    assert ast.unparse(keyword.value.body) == "DATA_MIGRATION_STORE.get_or_create(session_id)"


def test_report_building_is_ui_only_and_never_persisted() -> None:
    """The report queue lives on the screen state only; the session snapshot has no such
    field."""
    from dsql_migrator.core.session_state_store import SessionSnapshot

    state = SchemaConversionState()
    assert state.report_building is False
    assert state.report_requests == [] and state.report_formats == ()
    assert not any(
        "building" in name or "report_request" in name
        for name in SessionSnapshot.model_fields
    )
