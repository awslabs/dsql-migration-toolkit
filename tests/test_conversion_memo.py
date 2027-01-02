# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The schema of a session is converted once, off the event loop when it is large.

Every screen after Evaluation needs the converted schema, and converting hundreds of tables
takes seconds. One conversion per session answers for all of them, a new one is made when
anything it depends on changes, and a large first one runs in a worker behind a notice.
"""

from __future__ import annotations

import asyncio
import sys
import threading
import types
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core import converter as converter_module
from dsql_migrator.core.converter import (
    PrimaryKeyStrategy,
    SchemaConverter,
    SchemaConvertOptions,
)
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    ForeignKeyDef,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    TableDef,
    TableValidationResult,
    TargetConnectionConfig,
    TargetInventory,
    ValidationMode,
    ValidationReport,
    ViewDef,
)
from dsql_migrator.ui import conversion_memo as cm
from dsql_migrator.ui.conversion_memo import (
    INLINE_CONVERSION_COLUMNS,
    ConversionMemo,
    conversion_pending,
    render_conversion_wait,
)
from dsql_migrator.ui.data_migration import (
    DataMigrationStore,
    MigrationType,
    build_data_migration_screen,
    session_applied_conversions,
)
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.schema_conversion import (
    SchemaConversionStore,
    build_schema_conversion_screen,
    store_key_strategy,
)
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.validation import (
    ValidationStore,
    build_cutover_screen,
    build_validation_screen,
)
from tests.test_ui_data_migration import _ScreenUi

MYSQL, PG = SourceType.MYSQL, SourceType.POSTGRES
WAITING = "Preparing the schema conversion"
_POSTGRES = SourceConnectionConfig(source_type=PG, host="h", database="app", username="u")


def _table(name, *columns, key="bigint unsigned", fks=(), identity=False) -> TableDef:
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type=key, nullable=False),
            *(ColumnDef(name=c, mysql_type=t) for c, t in columns),
        ],
        primary_key=["id"],
        auto_increment_column="id" if identity else None,
        foreign_keys=[
            ForeignKeyDef(name=f"fk_{column}", columns=[column], referenced_table=parent,
                          referenced_columns=["id"])
            for column, parent in fks
        ],
    )


def _small(key="bigint unsigned") -> SourceInventory:
    return SourceInventory(
        tables=[
            _table("app.users", ("active", "boolean"), key=key, identity=True),
            _table("app.orders", ("user_id", key), ("placed_at", "timestamp"), key=key,
                   fks=[("user_id", "app.users")]),
        ],
        views=[ViewDef(name="app.v", definition="select id from app.users")],
    )


def _large(key="bigint unsigned") -> SourceInventory:
    """The small schema and one table that is wide enough for a worker."""
    small = _small(key)
    wide = _table(
        "app.wide", *((f"c{i}", "int") for i in range(INLINE_CONVERSION_COLUMNS))
    )
    return small.model_copy(update={"tables": [*small.tables, wide]})


@pytest.fixture
def conversions(monkeypatch):
    """Every conversion the memo starts: ``(inventory, engine, on the main thread)``."""
    seen: list = []

    class _Counting(SchemaConverter):
        def __init__(self, *args, source_type=MYSQL, **kwargs):
            super().__init__(*args, source_type=source_type, **kwargs)
            self.engine = source_type

        def convert(self, inventory, *args, **kwargs):
            seen.append((inventory, self.engine,
                         threading.current_thread() is threading.main_thread()))
            return super().convert(inventory, *args, **kwargs)

    monkeypatch.setattr(cm, "SchemaConverter", _Counting)
    return seen


class _Ui(_ScreenUi):
    """The whole-screen double, with the timers a render arms."""

    def __init__(self) -> None:
        super().__init__()
        self.timers: list = []

    def timer(self, _interval, callback=None, *_a, **_k):
        self.timers.append(callback)
        return self._El(self)

    def button(self, *args, on_click=None, **kwargs):
        element = super().button(*args, on_click=on_click, **kwargs)
        if on_click is None:
            del element.on_click  # the screen registers it with .on_click(...)
        return element


class _Session:
    """One session with everything the steps read, and each step's screen."""

    def __init__(self, monkeypatch, inventory, *, mtype=MigrationType.FULL_LOAD_ONLY):
        self.ui = _Ui()
        nicegui = types.ModuleType("nicegui")
        nicegui.ui = self.ui
        nicegui.run = SimpleNamespace(io_bound=asyncio.to_thread)
        monkeypatch.setitem(sys.modules, "nicegui", nicegui)
        self.sessions, self.evals = SessionStore(), EvaluationStore()
        self.convs, self.migrations = SchemaConversionStore(), DataMigrationStore()
        self.validations, self.jobs = ValidationStore(), JobManager()
        session = self.session = self.sessions.get_or_create("s1")
        session.set_source(
            SourceConnectionConfig(host="h", database="app", username="u"), SecretValue("p")
        )
        session.set_target(
            TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1")
        )
        session.set_source_verified(True)
        session.set_target_verified(True)
        session.set_migration_type(mtype)
        self.inventory = inventory
        self.evaluate(inventory)
        self.conv = self.convs.get_or_create("s1")
        self.validation = self.validations.get_or_create("s1")
        self.validation.set_result(_report("app.users", "app.orders"))

    def evaluate(self, inventory) -> None:
        self.inventory = inventory
        self.evals.get_or_create("s1").set_result(
            EvaluationResult(
                inventory=inventory,
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(schemas=[]),
                target_conflicts=[],
            )
        )

    def screen(self, step):
        if step == "schema":
            return build_schema_conversion_screen(
                self.sessions, "s1", job_manager=self.jobs, eval_store=self.evals,
                conv_store=self.convs,
            )
        if step == "data":
            return build_data_migration_screen(
                self.sessions, "s1", job_manager=self.jobs, eval_store=self.evals,
                migration_store=self.migrations, conv_store=self.convs,
            )
        if step == "cutover":
            return build_cutover_screen(
                self.sessions, "s1", validation_store=self.validations, job_manager=self.jobs,
                eval_store=self.evals, conversion_store=self.convs,
                migration_store=self.migrations,
            )
        return build_validation_screen(
            self.sessions, "s1", job_manager=self.jobs, eval_store=self.evals,
            migration_store=self.migrations, validation_store=self.validations,
            conversion_store=self.convs, validator_factory=self._validator,
            overlay_facts_reader=lambda _names, _columns: {},
            target_trigger_reader=lambda _names: {},
        )

    def render(self, step) -> "list[str]":
        content, _runner = self.screen(step)
        self.ui.texts.clear()
        self.ui.timers.clear()
        content(lambda: None)
        return list(self.ui.texts)

    def _validator(self, inputs):
        self.compared = inputs
        raise RuntimeError("no database here")


def _report(*names) -> ValidationReport:
    return ValidationReport.build(
        mode=ValidationMode.CHECKSUM,
        items=[
            TableValidationResult(table=name, source_row_count=1, target_row_count=2,
                                  row_count_match=False, matched=False)
            for name in names
        ],
    )


def _applied(session: _Session):
    return session_applied_conversions(session.session, session.inventory, session.conv)[1]


# ---------------------------------------------------------------------------
# One conversion for every step
# ---------------------------------------------------------------------------


def test_every_step_reads_the_one_conversion_of_the_session(monkeypatch, conversions) -> None:
    s = _Session(monkeypatch, _small())
    for step in ("schema", "data", "data", "validation", "cutover", "cutover", "cutover"):
        assert WAITING not in s.render(step), step
    # The gates that start a run, too.
    assert set(s.migrations.get_or_create("s1").exclusion_inputs().applied) == {
        "app.users", "app.orders"
    }
    assert len(conversions) == 1
    assert conversions[0][0] is s.inventory


def test_data_migration_parses_no_ddl_in_a_render(monkeypatch) -> None:
    import sqlglot

    s = _Session(monkeypatch, _small())
    s.conv.generated_node_ids = ["table:app.users", "table:app.orders"]
    s.migrations.get_or_create("s1").active_substep = "full_load"
    for reader in (converter_module._primary_key, converter_module.parse_target_column_names):
        reader.cache_clear()  # another test may have read the same DDL
    s.conv.conversion_memo.conversion(s.inventory, MYSQL)
    parsed: list = []
    real = sqlglot.parse_one
    monkeypatch.setattr(
        sqlglot, "parse_one", lambda sql, *a, **k: parsed.append(sql) or real(sql, *a, **k)
    )
    s.render("data")
    s.render("data")
    assert parsed == []


def test_the_exclusion_rules_are_resolved_again_only_after_a_change(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration._models import popup_resolution

    s = _Session(monkeypatch, _small())
    s.render("data")
    state = s.migrations.get_or_create("s1")
    resolve = lambda: popup_resolution(  # noqa: E731
        state, s.inventory, "exclude app.orders.placed_at", inputs=state.exclusion_inputs(),
        source_type=MYSQL,
    )
    for change in (_foreign_key_toggle, _edited_ddl, _edited_view, _new_evaluation):
        first, before = resolve(), state.exclusion_inputs()
        assert before.applied is state.exclusion_inputs().applied
        assert before.view_ddls is state.exclusion_inputs().view_ddls
        assert resolve() is first
        change(s)
        after = state.exclusion_inputs()
        assert (after.applied, after.view_ddls) == s.conv.conversion_memo.applied(
            s.inventory, MYSQL, s.conv.edited_target_ddls,
            preserve_foreign_keys=s.conv.preserve_foreign_keys,
        )[1:]
        assert (after.applied, after.view_ddls) != (before.applied, before.view_ddls)
        assert resolve() is not first


@pytest.fixture
def no_target_catalog(monkeypatch):
    """The job reads which type an existing target has for a column that follows a key."""
    monkeypatch.setattr(
        "dsql_migrator.core.target_introspector.target_column_types", lambda *_a, **_k: {}
    )


def test_a_validation_run_converts_the_whole_schema_and_only_on_its_job(
    monkeypatch, conversions, no_target_catalog
) -> None:
    s = _Session(monkeypatch, _large("numeric(20,0)"))
    s.session.set_source(_POSTGRES, SecretValue("p"))
    # users.id is generated, so it is bigint on the target, and so is the column that
    # references it. A conversion of the compared table alone would call that one numeric.
    s.validation.table_exclude = {"app.users", "app.wide"}
    _content, runner = s.screen("validation")
    runner()
    assert s.jobs.wait(s.validation.job_id, timeout=30.0)
    assert [t.name for t in s.compared.inventory.tables] == ["app.orders"]
    assert set(s.compared.target_types) == {"app.orders"}
    assert s.compared.target_types["app.orders"]["user_id"] == "bigint"
    assert [(inv is s.inventory, main) for inv, _e, main in conversions] == [(True, False)]
    # The run did not put a conversion of its own scope in the place of the session's.
    s.render("cutover")
    assert len(conversions) == 1


def test_a_recheck_converts_only_on_its_job(
    monkeypatch, conversions, no_target_catalog
) -> None:
    s = _Session(monkeypatch, _large("numeric(20,0)"))
    s.session.set_source(_POSTGRES, SecretValue("p"))
    content, _runner = s.screen("validation")
    cells = dict(zip(content.__code__.co_freevars, content.__closure__ or ()))
    cells["_recheck"].cell_contents(["app.orders"])
    assert s.jobs.wait(s.validation.job_id, timeout=30.0)
    assert s.compared.target_types["app.orders"]["user_id"] == "bigint"
    assert [(inv is s.inventory, main) for inv, _e, main in conversions] == [(True, False)]


def test_an_edit_during_a_recheck_does_not_change_its_second_part(
    monkeypatch, no_target_catalog
) -> None:
    s = _Session(monkeypatch, _small())
    s.validation.set_result(
        _report("app.users", "app.orders").model_copy(update={"mode": ValidationMode.ROW_COUNT})
    )
    # A table with a dead-lettered change is compared by CHECKSUM: a part of its own, first.
    monkeypatch.setattr(
        "dsql_migrator.ui.validation.cdc_checksum_forced_tables", lambda _state: {"app.users"}
    )
    parts: list = []

    class _Compare:
        def __init__(self, inputs):
            parts.append(inputs)

        def validate(self, _source, _target, tables, *_a, **_k):
            if len(parts) == 1:
                _edited_ddl(s)
                s.migrations.get_or_create("s1").set_lob_exclusion("app.orders", "placed_at", True)
            return _report(*(t.name for t in tables))

    monkeypatch.setattr(s, "_validator", _Compare)
    content, _runner = s.screen("validation")
    cells = dict(zip(content.__code__.co_freevars, content.__closure__ or ()))
    cells["_recheck"].cell_contents(["app.users", "app.orders"])
    assert s.jobs.wait(s.validation.job_id, timeout=30.0)
    assert [[t.name for t in part.inventory.tables] for part in parts] == [
        ["app.users"], ["app.orders"]
    ]
    assert parts[1].target_types["app.orders"]["placed_at"] == "timestamptz"
    assert not parts[1].excluded_columns.get("app.orders")


# ---------------------------------------------------------------------------
# What the conversion depends on: a change of any of it is seen at once
# ---------------------------------------------------------------------------


def _new_evaluation(s: _Session) -> None:
    users, orders = _small().tables
    orders.columns.append(ColumnDef(name="note", mysql_type="varchar(10)"))
    s.evaluate(SourceInventory(tables=[users, orders]))


def _other_engine(s: _Session) -> None:
    s.session.set_source(_POSTGRES, SecretValue("p"))


def _edited_ddl(s: _Session) -> None:
    ddl = _applied(s)["app.orders"].target_ddl
    s.conv.set_edited_target_ddl(
        "app.orders", ddl.replace('"placed_at" TIMESTAMPTZ', '"placed_at" TIMESTAMP')
    )


def _edited_view(s: _Session) -> None:
    s.conv.set_edited_target_ddl("app.v", "CREATE VIEW app.v AS SELECT 1 AS id")


def _key_strategy(s: _Session) -> None:
    users, _orders = s.inventory.tables
    assert store_key_strategy(
        s.conv, users, PrimaryKeyStrategy.IDENTITY_WITH_CACHE, tables=s.inventory.tables
    ) is None


def _foreign_key_toggle(s: _Session) -> None:
    s.conv.preserve_foreign_keys = False


@pytest.mark.parametrize(
    "change, table",
    [
        (_new_evaluation, "app.orders"),
        (_other_engine, "app.orders"),
        (_edited_ddl, "app.orders"),
        (_key_strategy, "app.users"),
        (_key_strategy, "app.orders"),  # the column that references the key follows it
        (_foreign_key_toggle, "app.orders"),
    ],
)
def test_a_change_of_an_input_is_in_the_next_read(monkeypatch, change, table) -> None:
    s = _Session(monkeypatch, _small())
    before = _applied(s)[table]
    assert _applied(s)[table] == before
    change(s)
    after = _applied(s)[table]
    assert after != before
    # Exactly what a session without a kept conversion reads.
    fresh = _Session(monkeypatch, s.inventory)
    fresh.session.set_source(s.session.source_config, SecretValue("p"))
    fresh.conv.edited_target_ddls = dict(s.conv.edited_target_ddls)
    fresh.conv.preserve_foreign_keys = s.conv.preserve_foreign_keys
    assert _applied(fresh)[table] == after


@pytest.mark.parametrize("change", [_edited_ddl, _key_strategy, _foreign_key_toggle])
def test_undoing_a_change_is_in_the_next_read_too(monkeypatch, change, conversions) -> None:
    s = _Session(monkeypatch, _small())
    before = _applied(s)
    change(s)
    assert _applied(s) != before
    for name in list(s.conv.edited_target_ddls):
        s.conv.clear_edited_target_ddl(name)
    s.conv.preserve_foreign_keys = True
    assert _applied(s) == before
    assert len(conversions) == 1  # none of these needs the schema converted again


def test_an_edited_view_is_in_the_next_read(monkeypatch) -> None:
    s = _Session(monkeypatch, _small())
    memo = s.conv.conversion_memo
    assert memo.applied(s.inventory, MYSQL, {})[2] != {}
    edit = "CREATE VIEW app.v AS SELECT 1 AS id"
    s.conv.set_edited_target_ddl("app.v", edit)
    assert memo.applied(s.inventory, MYSQL, s.conv.edited_target_ddls)[2]["app.v"] == edit


def test_a_foreign_key_toggle_reaches_the_schema_conversion_screen_and_cut_over(
    monkeypatch, conversions
) -> None:
    from dsql_migrator.ui.cutover import _cutover_pending_foreign_keys

    s = _Session(monkeypatch, _small())
    pending = lambda: _cutover_pending_foreign_keys(  # noqa: E731
        s.session, s.evals, s.convs, "s1", migration_state=None
    )
    s.conv.generated_node_ids = ["table:app.orders"]
    s.conv.expanded_objects = {"app.orders"}
    shown = " ".join(s.render("schema"))
    section = "Foreign keys (read-only, applied after the load)"
    assert pending() == 1 and section in shown and "are preserved" in shown
    s.conv.preserve_foreign_keys = False
    assert pending() == 0
    shown = " ".join(s.render("schema"))
    assert section not in shown and "ADD CONSTRAINT" not in shown
    assert "removed at your request" in shown
    assert len(conversions) == 1


def test_a_column_exclusion_is_read_live_and_needs_no_new_conversion(
    monkeypatch, conversions
) -> None:
    from dsql_migrator.ui.data_migration import effective_lob_exclusions

    s = _Session(monkeypatch, _small())
    s.render("data")
    state = s.migrations.get_or_create("s1")
    effective = lambda: effective_lob_exclusions(state, s.inventory)  # noqa: E731
    assert not effective().get("app.orders")
    state.set_lob_exclusion("app.orders", "placed_at", True)
    assert list(effective()["app.orders"]) == ["placed_at"]
    state.set_lob_exclusion("app.orders", "placed_at", False)
    assert not effective().get("app.orders")
    assert len(conversions) == 1


def _with_every_foreign_key_note() -> SourceInventory:
    """Each clause the note of a preserved key names, a key that is not created, and two
    tables stored under one name (their conversion is a placeholder)."""
    child = _table("app.child", ("p", "int"), ("q", "int"), ("r", "int"))
    child.foreign_keys.extend(
        ForeignKeyDef(name=f"fk_{column}", columns=[column], referenced_table="app.users",
                      referenced_columns=["id"], **clauses)
        for column, clauses in (
            ("p", {"deferrable": True, "initially_deferred": True, "on_delete": "CASCADE"}),
            ("q", {"match_full": True, "on_delete": 'SET NULL ("q")'}),
            ("r", {"enforced": False}),
        )
    )
    long = "app." + "x" * 63
    twins = [
        _table(long + tail, ("user_id", "int"), fks=[("user_id", "app.users")]) for tail in "ab"
    ]
    small = _small()
    return small.model_copy(update={"tables": [*small.tables, child, *twins]})


@pytest.mark.parametrize("engine", [MYSQL, PG])
def test_without_the_foreign_keys_the_result_is_what_the_converter_makes(engine) -> None:
    inventory = _with_every_foreign_key_note()
    preserved = SchemaConverter(source_type=engine).convert(inventory)
    unchanged = preserved.model_copy(deep=True)
    stripped = SchemaConverter(source_type=engine).convert(
        inventory, SchemaConvertOptions(preserve_foreign_keys=False)
    )
    assert "removed at your request" in " ".join(w.message for w in stripped.warnings)
    memo = ConversionMemo()
    assert memo.conversion(inventory, engine) == preserved == unchanged
    assert memo.conversion(inventory, engine, preserve_foreign_keys=False) == stripped
    assert memo.conversion(inventory, engine) == unchanged  # the shared one is not changed


# ---------------------------------------------------------------------------
# The memo itself
# ---------------------------------------------------------------------------


def test_a_reader_that_changes_its_dict_does_not_change_the_next_readers() -> None:
    memo, inventory = ConversionMemo(), _small()
    _result, tables, views = memo.applied(inventory, MYSQL, {})
    tables.clear()
    views.clear()
    _result, tables, views = memo.applied(inventory, MYSQL, {})
    assert set(tables) == {"app.users", "app.orders"} and set(views) == {"app.v"}


def test_an_edit_stored_in_place_after_a_read_is_seen() -> None:
    memo, inventory, edits = ConversionMemo(), _small(), {}
    memo.applied(inventory, MYSQL, edits)
    edits["app.users"] = 'CREATE TABLE "app"."users" ("id" BIGINT PRIMARY KEY)'
    assert memo.applied(inventory, MYSQL, edits)[1]["app.users"].target_ddl == edits["app.users"]


def test_two_readers_at_once_start_one_conversion() -> None:
    started, release, calls = threading.Event(), threading.Event(), []

    class _Slow(SchemaConverter):
        def convert(self, inventory, *args, **kwargs):
            calls.append(1)
            started.set()
            assert release.wait(10)
            return super().convert(inventory, *args, **kwargs)

    memo, inventory, converter, results = ConversionMemo(), _small(), _Slow(), []
    readers = [
        threading.Thread(
            target=lambda: results.append(memo.conversion(inventory, MYSQL, converter=converter))
        )
        for _ in range(3)
    ]
    readers[0].start()
    assert started.wait(10)
    for reader in readers[1:]:
        reader.start()
    release.set()
    for reader in readers:
        reader.join(10)
    assert len(calls) == 1 and len(results) == 3
    assert all(result is results[0] for result in results)


def test_a_job_that_ends_after_a_new_evaluation_leaves_nothing_old_behind(monkeypatch) -> None:
    reading, release = threading.Event(), threading.Event()
    real = cm.applied_table_conversions

    def _slow(result, edits, **kwargs):
        if threading.current_thread() is not threading.main_thread():
            reading.set()
            assert release.wait(10)
        return real(result, edits, **kwargs)

    monkeypatch.setattr(cm, "applied_table_conversions", _slow)
    memo, old, new = ConversionMemo(), _small(), _large()
    job = threading.Thread(target=lambda: memo.applied(old, MYSQL, {}))
    job.start()
    assert reading.wait(10)
    memo.conversion(new, MYSQL)
    release.set()
    job.join(10)
    assert "app.wide" in memo.applied(new, MYSQL, {})[1]


def test_the_old_conversion_is_freed_before_the_next_one_starts() -> None:
    memo, old = ConversionMemo(), _small()
    memo.conversion(old, MYSQL)

    class _Checking(SchemaConverter):
        def convert(self, inventory, *args, **kwargs):
            assert not memo.holds(old, MYSQL)
            return super().convert(inventory, *args, **kwargs)

    memo.conversion(_small(), MYSQL, converter=_Checking())


def test_only_the_last_schema_is_held_and_start_over_frees_it(monkeypatch) -> None:
    s = _Session(monkeypatch, _small())
    memo, first = s.conv.conversion_memo, s.inventory
    _applied(s)
    _new_evaluation(s)
    _applied(s)
    assert memo.holds(s.inventory, MYSQL) and not memo.holds(first, MYSQL)
    s.convs.reset_in_place("s1")
    assert s.convs.get_or_create("s1") is s.conv
    assert s.conv.conversion_memo is not memo
    assert not s.conv.conversion_memo.holds(s.inventory, MYSQL)


def test_a_schema_that_cannot_be_converted_fails_each_read_and_converts_once(
    monkeypatch,
) -> None:
    calls: list = []

    class _Broken:
        def convert(self, *_a, **_k):
            calls.append(1)
            raise ValueError("this schema cannot be converted")

    memo, inventory, broken = ConversionMemo(), _large(), _Broken()
    for _ in range(3):
        with pytest.raises(ValueError, match="cannot be converted"):
            memo.conversion(inventory, MYSQL, converter=broken)
    assert calls == [1]
    # The screen that waited for it goes on and meets the error; it does not wait again.
    conv = SimpleNamespace(conversion_memo=memo)
    assert not conversion_pending(conv, inventory, MYSQL, broken)


# ---------------------------------------------------------------------------
# The first conversion of a large schema
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("step", ["schema", "data", "cutover"])
def test_a_large_schema_is_converted_in_a_worker_behind_a_notice(
    monkeypatch, conversions, step
) -> None:
    s = _Session(monkeypatch, _large())
    texts = s.render(step)
    assert WAITING in texts
    assert "3 tables and 1 views" in " ".join(texts)
    assert conversions == []  # nothing ran in the render
    (convert,) = [t for t in s.ui.timers if asyncio.iscoroutinefunction(t)]
    asyncio.run(convert())
    assert [main for _inv, _e, main in conversions] == [False]
    assert WAITING not in s.render(step)
    assert len(conversions) == 1


def _run_timers(ui) -> None:
    for timer in list(ui.timers):
        if asyncio.iscoroutinefunction(timer):
            asyncio.run(timer())


def test_the_validation_screen_needs_no_conversion(monkeypatch, conversions) -> None:
    s = _Session(monkeypatch, _large())
    s.screen("data")  # the page builds every screen
    assert WAITING not in s.render("validation")
    _run_timers(s.ui)
    assert conversions == []


@pytest.mark.parametrize("engine", [MYSQL, PG])
def test_the_validation_screen_of_a_cdc_migration_waits_for_the_conversion(
    monkeypatch, conversions, engine
) -> None:
    # Its two re-checks of the source read the applied schema: the first one converted it on
    # the event loop (PostgreSQL in the render, MySQL in the timer).
    import dsql_migrator.ui.cdc_catalog_drift_gate as drift

    async def _no_read(*_a, **_k) -> None:
        return None

    monkeypatch.setattr(drift, "_probe_and_land", _no_read)
    monkeypatch.setattr(  # reads CloudWatch, not the conversion
        "dsql_migrator.ui.validation.schedule_cdc_dlq_check", lambda *_a, **_k: None)
    s = _Session(
        monkeypatch, _large("bigint" if engine is PG else "bigint unsigned"),
        mtype=MigrationType.FULL_LOAD_AND_CDC,
    )
    if engine is PG:
        s.session.set_source(_POSTGRES, SecretValue("p"))
    state = s.migrations.get_or_create("s1")
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.cdc_connector_names = ["source", "sink"]
    state.cdc_ops_window_start = datetime.now(timezone.utc)
    s.screen("data")
    assert WAITING in s.render("validation")
    assert conversions == []
    (convert,) = [t for t in s.ui.timers if asyncio.iscoroutinefunction(t)]
    asyncio.run(convert())
    assert WAITING not in s.render("validation")
    _run_timers(s.ui)
    assert [main for _inv, _e, main in conversions] == [False]


def test_a_running_validation_shows_its_progress_and_not_the_wait(monkeypatch) -> None:
    from dsql_migrator.core.models import StepStatus
    from dsql_migrator.ui.workflow import WorkflowStep, with_status

    s = _Session(monkeypatch, _large(), mtype=MigrationType.FULL_LOAD_AND_CDC)
    s.migrations.get_or_create("s1").cdc_connector_names = ["source", "sink"]
    s.screen("data")
    release = threading.Event()
    s.validation.job_id = s.jobs.submit(lambda _handle: release.wait(10))
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.IN_PROGRESS)
    )
    try:
        assert WAITING not in s.render("validation")
    finally:
        release.set()


@pytest.mark.parametrize("step", ["schema", "data", "cutover"])
def test_a_small_schema_never_shows_the_notice(monkeypatch, step) -> None:
    s = _Session(monkeypatch, _small())
    assert WAITING not in s.render(step)


def test_a_large_schema_shows_the_notice_again_only_when_it_is_converted_again(
    monkeypatch,
) -> None:
    s = _Session(monkeypatch, _large())
    _applied(s)
    pending = lambda: conversion_pending(s.conv, s.inventory, MYSQL)  # noqa: E731
    assert not pending()
    s.conv.preserve_foreign_keys = False
    s.conv.set_edited_target_ddl("app.v", "CREATE VIEW app.v AS SELECT 1 AS id")
    assert not pending()
    s.evaluate(_large())
    assert pending()


def _grouped_views(count: int) -> SourceInventory:
    """``count`` views with a GROUP BY on the key of app.users, and one on that of app.orders."""
    body = "select `app`.`{0}`.`id` AS `id`,`app`.`{0}`.`{1}` AS `n` from `app`.`{0}` group by `app`.`{0}`.`id`"
    return _small().model_copy(update={"views": [
        *(ViewDef(name=f"app.v{i:02d}", definition=body.format("users", "active")) for i in range(count)),
        ViewDef(name="app.w", definition=body.format("orders", "placed_at")),
    ]})


def _wider_key(table: str) -> str:
    return f'CREATE TABLE "app"."{table}" ("active" boolean, "id" bigint, PRIMARY KEY ("active", "id"))'


@pytest.fixture
def judged(monkeypatch):
    """``(the view, on the main thread)`` of each view converted again for a changed key."""
    seen: list = []
    real = SchemaConverter.with_primary_keys

    def with_primary_keys(self, *args):
        convert = self.convert_view
        self.convert_view = lambda view, **kwargs: seen.append(
            (view.name, threading.current_thread() is threading.main_thread())
        ) or convert(view, **kwargs)
        return real(self, *args)

    monkeypatch.setattr(SchemaConverter, "with_primary_keys", with_primary_keys)
    return seen


def _noted(s: _Session) -> "list[str]":
    result = s.conv.conversion_memo.conversion(s.inventory, MYSQL, edits=s.conv.edited_target_ddls)
    return [view.view for view in result.views if view.warnings]


def test_many_views_of_a_table_with_a_changed_key_are_judged_in_a_worker(
    monkeypatch, conversions, judged
) -> None:
    s = _Session(monkeypatch, _grouped_views(21))
    s.conv.conversion_memo.conversion(s.inventory, MYSQL)
    s.conv.generated_node_ids = ["view:app.v00"]
    assert WAITING not in s.render("schema")
    s.conv.set_edited_target_ddl("app.users", _wider_key("users"))
    texts = s.render("schema")
    assert WAITING in texts and "checking 21 views with a GROUP BY" in " ".join(texts)
    assert conversion_pending(s.conv, s.inventory, MYSQL, edits=s.conv.edited_target_ddls)
    assert judged == []  # nothing ran in the render
    # The later steps read no view's note.
    assert WAITING not in s.render("data") and WAITING not in s.render("cutover")
    s.render("schema")
    _run_timers(s.ui)
    assert judged == [(f"app.v{i:02d}", False) for i in range(21)]
    s.conv.preserve_foreign_keys = False
    assert WAITING not in s.render("schema")
    # An edit of another table waits for none of them, and judges its own view only.
    s.conv.set_edited_target_ddl("app.orders", _wider_key("orders").replace('"active"', '"placed_at"'))
    assert WAITING not in s.render("schema")
    assert judged[21:] == [("app.w", True)]
    assert _noted(s) == [view.name for view in s.inventory.views]
    assert len(conversions) == 1


def test_a_restored_key_change_is_judged_in_the_worker_of_the_first_conversion(monkeypatch, judged) -> None:
    s = _Session(monkeypatch, _grouped_views(60))
    s.conv.set_edited_target_ddl("app.users", _wider_key("users"))
    assert WAITING in s.render("schema")
    _run_timers(s.ui)
    assert len(judged) == 60 and not any(main for _view, main in judged)
    assert WAITING not in s.render("schema") and len(judged) == 60


def test_an_apply_does_not_wait_for_the_notes_of_a_key_just_typed(monkeypatch, judged) -> None:
    s = _Session(monkeypatch, _grouped_views(21))
    s.conv.conversion_memo.conversion(s.inventory, MYSQL)
    content, _runner = s.screen("schema")
    cells = dict(zip(content.__code__.co_freevars, content.__closure__ or ()))
    s.conv.set_edited_target_ddl("app.users", _wider_key("users"))
    conversion = cells["_conversion"].cell_contents
    assert [t.table for t in conversion(s.inventory).tables] == ["app.users", "app.orders"]
    assert judged == []
    assert conversion(s.inventory, noted=True).views[0].warnings and judged


def test_views_that_cannot_be_judged_again_keep_their_notes(monkeypatch) -> None:
    def fails(*_args, **_kwargs):
        raise ValueError("no")

    s = _Session(monkeypatch, _grouped_views(21))
    s.conv.conversion_memo.conversion(s.inventory, MYSQL)
    monkeypatch.setattr(SchemaConverter, "with_primary_keys", fails)
    s.conv.set_edited_target_ddl("app.users", _wider_key("users"))
    assert WAITING in s.render("schema")
    _run_timers(s.ui)
    assert WAITING not in s.render("schema") and _noted(s) == []


def test_a_failed_conversion_is_not_waited_for_again_with_a_changed_key(monkeypatch) -> None:
    def fails(*_args, **_kwargs):
        raise ValueError("this schema cannot be converted")

    s = _Session(monkeypatch, _grouped_views(60))
    s.conv.set_edited_target_ddl("app.users", _wider_key("users"))
    monkeypatch.setattr(SchemaConverter, "convert", fails)
    assert WAITING in s.render("schema")
    _run_timers(s.ui)
    assert not conversion_pending(s.conv, s.inventory, MYSQL, edits=s.conv.edited_target_ddls)


def test_a_small_schema_waits_behind_the_notice_while_another_conversion_runs() -> None:
    conv, small = SimpleNamespace(conversion_memo=ConversionMemo()), _small()
    assert not conversion_pending(conv, small, MYSQL)
    with conv.conversion_memo._lock:  # as a conversion of the previous, large schema holds it
        assert conversion_pending(conv, small, MYSQL)
    assert not conversion_pending(conv, small, MYSQL)


def test_the_screen_is_drawn_again_also_when_the_conversion_fails(monkeypatch) -> None:
    s = _Session(monkeypatch, _large())
    refreshed: list = []

    class _Broken:
        def convert(self, *_a, **_k):
            raise ValueError("this schema cannot be converted")

    broken = _Broken()
    args = (s.ui, lambda: refreshed.append(1), s.conv, s.inventory, MYSQL, broken)
    s.ui.timers.clear()
    assert render_conversion_wait(*args) is True
    asyncio.run(s.ui.timers[0]())
    assert refreshed == [1]
    assert render_conversion_wait(*args) is False


class _Held(SchemaConverter):
    """A converter that runs until ``release`` is set."""

    def __init__(self) -> None:
        super().__init__(source_type=MYSQL)
        self.started, self.release = threading.Event(), threading.Event()

    def convert(self, inventory, *args, **kwargs):
        self.started.set()
        assert self.release.wait(10)
        return super().convert(inventory, *args, **kwargs)


def test_a_later_visit_takes_no_worker_while_the_conversion_runs(monkeypatch) -> None:
    s = _Session(monkeypatch, _large())
    held, workers, refreshed = _Held(), [], []

    async def io_bound(callback, *args, **kwargs):
        workers.append(callback)
        return await asyncio.to_thread(callback, *args, **kwargs)

    sys.modules["nicegui"].run.io_bound = io_bound
    s.ui.timers.clear()
    for visit in range(4):
        assert render_conversion_wait(
            s.ui, lambda visit=visit: refreshed.append(visit), s.conv, s.inventory, MYSQL, held
        )

    async def main() -> None:
        first = asyncio.create_task(s.ui.timers[0]())
        try:
            assert await asyncio.to_thread(held.started.wait, 10)
            later = [asyncio.create_task(visit()) for visit in s.ui.timers[1:]]
            await asyncio.sleep(0.05)
            assert len(workers) == 1 and refreshed == []
        finally:
            held.release.set()
        await asyncio.wait_for(asyncio.gather(first, *later), 10)

    asyncio.run(main())
    assert sorted(refreshed) == [0, 1, 2, 3]  # each screen still shows its content


def test_a_screen_that_was_left_is_not_drawn_again(monkeypatch) -> None:
    s = _Session(monkeypatch, _large())
    refreshed: list = []
    timer = SimpleNamespace(is_deleted=False)
    monkeypatch.setattr(s.ui, "timer", lambda _i, cb, **_k: s.ui.timers.append(cb) or timer)

    async def left(*_a, **_k):
        # Deleting the timer cancels its task, and NiceGUI's io_bound returns None for that.
        timer.is_deleted = True

    sys.modules["nicegui"].run.io_bound = left
    s.ui.timers.clear()
    assert render_conversion_wait(
        s.ui, lambda: refreshed.append(1), s.conv, s.inventory, MYSQL
    )
    asyncio.run(s.ui.timers[0]())
    assert refreshed == []


def test_views_count_toward_a_large_schema() -> None:
    views = [ViewDef(name=f"app.v{i}", definition="select 1") for i in range(100)]
    conv = SimpleNamespace(conversion_memo=ConversionMemo())
    assert conversion_pending(conv, SourceInventory(tables=[], views=views), MYSQL)
    assert not conversion_pending(conv, SourceInventory(tables=[], views=views[:3]), MYSQL)
    assert not conversion_pending(conv, None, MYSQL)


def test_the_run_buttons_wait_for_the_conversion(monkeypatch, conversions) -> None:
    from tests.test_ai_panel import _Ui as _PageUi

    nicegui = types.ModuleType("nicegui")
    nicegui.ui = _PageUi()
    nicegui.run = SimpleNamespace(io_bound=None, cpu_bound=None)
    monkeypatch.setitem(sys.modules, "nicegui", nicegui)
    from dsql_migrator.ui import app as app_module
    from dsql_migrator.ui.workflow import WorkflowStep

    guards: dict = {}
    monkeypatch.setattr(
        app_module, "build_workflow_sidebar", lambda *_a, **kw: guards.update(kw)
    )
    for name, store in (
        ("SESSION_STORE", SessionStore()), ("EVALUATION_STORE", EvaluationStore()),
        ("SCHEMA_CONVERSION_STORE", SchemaConversionStore()),
        ("DATA_MIGRATION_STORE", DataMigrationStore()), ("VALIDATION_STORE", ValidationStore()),
    ):
        monkeypatch.setattr(app_module, name, store)
    app_module.build_page(app_module.AppConfig(), "s1")
    inventory = _large()
    app_module.EVALUATION_STORE.get_or_create("s1").set_result(
        EvaluationResult(
            inventory=inventory, assessment=AssessmentReport.from_items([]),
            target_inventory=TargetInventory(schemas=[]), target_conflicts=[],
        )
    )
    conv = app_module.SCHEMA_CONVERSION_STORE.get_or_create("s1")
    conv.ticked_node_ids = ["table:app.users"]
    conv.selection_touched = True  # the user ticked it
    guard = guards["run_guards"]
    schema, data = guard[WorkflowStep.SCHEMA_CONVERSION], guard[WorkflowStep.FULL_LOAD]
    assert schema() == data() == cm.CONVERSION_PREPARING_REASON
    assert conversions == []
    conv.conversion_memo.conversion(inventory, MYSQL)
    assert schema() is None
    assert data() != cm.CONVERSION_PREPARING_REASON
    # Selected because the page was opened, not by the user: Run would apply DDL nobody saw.
    conv.selection_touched = False
    first = (
        "Select the objects in the Object browser and choose "
        '"Generate DDL for selected" first.'
    )
    assert schema() == first
    conv.generated_node_ids = ["table:app.users"]
    assert schema() is None
    # The header is drawn before the step below it selects everything: the same sentence.
    conv.generated_node_ids, conv.ticked_node_ids = None, []
    assert schema() == first
    conv.selection_touched = True  # the user unticked everything
    assert schema().startswith("Select one or more objects")
