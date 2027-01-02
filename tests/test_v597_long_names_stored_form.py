# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 2: a name over 63 bytes is matched in the form Aurora DSQL stores it.

A MySQL database, table or column name can be 64 characters (a 22-syllable Hangul name is
66 bytes); Aurora DSQL, like PostgreSQL, stores it cut to 63 bytes, and every DDL or DML
that names the long form reaches the cut one. The catalog answers with the stored form, so
comparing it with the source's full name made the Full Load and CDC checks read "Target
table does not exist." (Run stayed disabled) and named a NOT NULL column the source has as
one it cannot fill; Start CDC refused a table whose GENERATED column name is over 63 bytes.

Doubles only: the fake catalog answers as the server does (a bound name is cut to 63 bytes,
the rows come back stored), no database or AWS is reached.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    ColumnDef,
    ConnectionResult,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteStatus,
    TableDef,
    TargetConnectionConfig,
)
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.prerequisites import (
    PrerequisiteChecker,
    check_target_columns_loadable,
    check_target_schema_ready,
)
from dsql_migrator.core.target_introspector import (
    REQUIRED_COLUMNS_QUERY,
    TargetIntrospector,
    target_column_types,
)

# 64 ASCII characters each (MySQL's limit), and 22 Hangul syllables = 66 bytes.
LT = "order_line_items_with_a_very_long_descriptive_name_for_testing_x"
LS = "legacy_application_database_with_a_long_descriptive_name_for_x_y"
LC = "customer_reference_identifier_with_a_long_descriptive_name_for_z"
LG = "generated_total_amount_column_with_a_very_long_descriptive_name_"
LK = ("주문상세항목테이블아주긴한국어이름입니다요" * 2)[:22]
# Another 64-character table whose first 63 bytes differ from LT's.
OTHER = "order_line_items_with_a_very_long_descriptive_name_for_testinq_x"


def test_the_fixture_names_are_over_63_bytes() -> None:
    for name in (LT, LS, LC, LG, OTHER):
        assert len(name) == 64 and len(name.encode()) == 64
    assert len(LK) == 22 and len(LK.encode()) == 66
    assert len(pg_stored_name(LK).encode()) == 63  # 21 syllables, cut on a boundary
    assert pg_stored_name(OTHER) != pg_stored_name(LT)


class _Catalog:
    """An Aurora DSQL catalog holding the stored (cut) names: ``tables`` is
    ``{(schema, table): {column: (data_type, not_null)}}`` with full names, stored cut."""

    def __init__(self, tables) -> None:
        self.tables = {
            (pg_stored_name(s), pg_stored_name(t)): {
                pg_stored_name(c): spec for c, spec in columns.items()
            }
            for (s, t), columns in tables.items()
        }
        self.executed: list = []

    def connect(self):
        return SimpleNamespace(cursor=lambda: _CatalogCursor(self), close=lambda: None)

    def test_connection(self) -> ConnectionResult:
        return ConnectionResult(success=True)


class _CatalogCursor:
    def __init__(self, catalog: _Catalog) -> None:
        self._catalog, self._rows = catalog, []

    def execute(self, statement: str, params=None) -> None:
        self._catalog.executed.append((statement, params))
        tables = self._catalog.tables
        # The server infers an untyped str parameter compared with a name column as `name`,
        # which cuts it to 63 bytes (live on Aurora DSQL, v0.1.597's probe).
        cut = {k: pg_stored_name(v) for k, v in (params or {}).items() if isinstance(v, str)}
        if "information_schema.tables" in statement:
            self._rows = [(s, t, "BASE TABLE") for s, t in tables]
        elif "information_schema.columns" in statement and "ANY(" in statement:
            wanted = {k: {pg_stored_name(x) for x in v} for k, v in params.items()}
            self._rows = [
                (s, t, c, spec[0], None)
                for (s, t), columns in tables.items()
                for c, spec in columns.items()
                if s in wanted["schemas"] and t in wanted["tables"] and c in wanted["columns"]
            ]
        elif "information_schema.columns" in statement:
            self._rows = [
                (s, t, c, spec[0], "NO" if spec[1] else "YES")
                for (s, t), columns in tables.items()
                for c, spec in columns.items()
            ]
        elif "pg_catalog.pg_index" in statement or "pg_namespace WHERE" in statement:
            self._rows = []
        elif statement.startswith("SELECT 1 FROM pg_catalog.pg_class"):
            self._rows = [(1,)] if (cut["schema"], cut["table"]) in tables else []
        elif statement == REQUIRED_COLUMNS_QUERY:
            wanted = {k: {pg_stored_name(x) for x in v} for k, v in params.items()}
            self._rows = [
                (s, t, c)
                for (s, t), columns in tables.items()
                if s in wanted["schemas"] and t in wanted["tables"]
                for c in [c for c, spec in columns.items() if spec[1]] or [None]
            ]
        else:
            raise AssertionError(f"unexpected statement: {statement}")

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self) -> None:
        pass


def _catalog() -> _Catalog:
    return _Catalog(
        {
            ("app", LT): {"id": ("bigint", True), LC: ("text", True)},
            ("app", LK): {"id": ("bigint", True)},
            (LS, "orders"): {"id": ("bigint", True)},
        }
    )


def _browsed(catalog: _Catalog) -> TargetIntrospector:
    introspector = TargetIntrospector(connector_factory=lambda _config: catalog)
    introspector.browse(_target_config())
    return introspector


def _target_config() -> TargetConnectionConfig:
    return TargetConnectionConfig(
        cluster_endpoint="example.dsql.us-east-1.on.aws",
        region="us-east-1",
        database="postgres",
        username="admin",
    )


# -- P3-1: the relation lookup ---------------------------------------------------------------


@pytest.mark.parametrize(
    "name", [f"app.{LT}", f"app.{LK}", f"{LS}.orders", LT, f"APP.{LT.upper()}"]
)
def test_a_long_table_or_database_name_is_found_in_its_stored_form(name) -> None:
    assert _browsed(_catalog()).object_exists(name) is True


@pytest.mark.parametrize("name", [f"app.{OTHER}", "app.missing_table", f"{LS}.missing"])
def test_a_name_whose_stored_form_differs_is_still_absent(name) -> None:
    assert _browsed(_catalog()).object_exists(name) is False


def _session_probe(catalog: _Catalog):
    from dsql_migrator.ui.prerequisite_probes import SessionTargetProbe

    probe = SessionTargetProbe(_target_config())
    probe._connector = catalog  # the seams the probe reads through (no DSQL connect)
    probe._introspector = TargetIntrospector(connector_factory=lambda _config: catalog)
    return probe


def _long_table(*, with_column: bool = True) -> TableDef:
    columns = [ColumnDef(name="id", mysql_type="bigint", nullable=False)]
    if with_column:
        columns.append(ColumnDef(name=LC, mysql_type="varchar(40)", nullable=False))
    return TableDef(name=f"app.{LT}", columns=columns, primary_key=["id"])


def test_the_session_probe_finds_a_long_table_so_target_schema_ready_passes() -> None:
    probe = _session_probe(_catalog())
    result = check_target_schema_ready(_long_table(), probe.relation_exists(f"app.{LT}"))
    assert result.status is PrerequisiteStatus.PASS, result.detail
    assert probe.relation_exists("app.missing_table") is False


# -- P3-2: the NOT NULL column the source fills ----------------------------------------------


def test_a_long_not_null_column_the_source_has_is_loadable() -> None:
    result = check_target_columns_loadable(_long_table(), [pg_stored_name(LC)])
    assert result.status is PrerequisiteStatus.PASS, result.detail


def test_a_long_column_the_overlay_makes_nullable_is_loadable() -> None:
    result = check_target_columns_loadable(
        _long_table(with_column=False), [pg_stored_name(LC)], overlay_nullable=[LC]
    )
    assert result.status is PrerequisiteStatus.PASS, result.detail
    assert pg_stored_name(LC) in result.detail


def test_a_long_column_the_source_lacks_still_fails() -> None:
    result = check_target_columns_loadable(_long_table(with_column=False), [pg_stored_name(LC)])
    assert result.status is PrerequisiteStatus.FAIL
    assert pg_stored_name(LC) in result.detail


# -- P3-3: the column-type read --------------------------------------------------------------


def test_target_column_types_is_keyed_by_the_names_asked_for() -> None:
    catalog = _catalog()
    found = target_column_types({f"app.{LT}": [LC, "id"]}, connection_factory=catalog.connect)
    assert found == {f"app.{LT}": {LC: "text", "id": "bigint"}}
    assert target_column_types(
        {f"app.{OTHER}": [LC]}, connection_factory=catalog.connect
    ) == {}


# -- end to end: the Full Load and CDC gate --------------------------------------------------


class _Source:
    def reachable(self) -> ConnectionResult:
        return ConnectionResult(success=True)

    def grants(self) -> list:
        return ["GRANT ALL PRIVILEGES ON *.*"]

    def variables(self) -> dict:
        return {}

    def cdc_prerequisites(self, *_a, **_k):
        return None


def test_the_full_load_gate_lets_a_long_named_table_run() -> None:
    report = PrerequisiteChecker(
        source_probe=_Source(), target_probe=_session_probe(_catalog())
    ).check(
        PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=[f"app.{LT}"]),
        tables=[_long_table()],
    )
    by_id = {r.check_id: r for r in report.results}
    assert by_id[PrerequisiteCheckId.TARGET_SCHEMA_READY].status is PrerequisiteStatus.PASS
    assert by_id[PrerequisiteCheckId.TARGET_COLUMNS_LOADABLE].status is PrerequisiteStatus.PASS
    assert report.can_proceed is True


# -- the Data Migration picker: a table already on the target ---------------------------------


def test_the_picker_lists_a_long_named_table_already_on_the_target() -> None:
    """With no Step 2 scope this session (the sidebar Run without "Generate DDL for
    selected", a reset scope, a schema applied earlier), the picker lists the tables the
    target already has; the browsed catalog holds the stored names, so a table whose
    database or table name is over 63 bytes was left out without a word."""
    from dsql_migrator.core.models import (
        SourceInventory,
        TargetInventory,
        TargetObjectKind,
        TargetRelation,
        TargetSchemaNode,
    )
    from dsql_migrator.ui.data_migration import migratable_table_names

    def table(name: str) -> TableDef:
        return TableDef(
            name=name,
            columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
            primary_key=["id"],
        )

    def schema(name: str, *tables: str) -> TargetSchemaNode:
        stored = pg_stored_name(name)
        return TargetSchemaNode(
            name=stored,
            tables=[
                TargetRelation(
                    schema_name=stored, name=pg_stored_name(t), kind=TargetObjectKind.TABLE
                )
                for t in tables
            ],
        )

    names = [f"app.{LT}", f"app.{LK}", f"{LS}.orders", "app.short", f"app.{OTHER}"]
    inventory = SourceInventory(tables=[table(n) for n in names])
    target = TargetInventory(schemas=[schema("app", LT, LK, "short"), schema(LS, "orders")])
    expected = [f"app.{LT}", f"app.{LK}", f"{LS}.orders", "app.short"]
    assert migratable_table_names(inventory, None, target) == expected
    assert migratable_table_names(inventory, [], target) == expected
    # A bare name (single-database introspection) is matched the same way.
    bare = SourceInventory(tables=[table(LT), table(OTHER)])
    assert migratable_table_names(bare, None, target) == [LT]


# -- Q2/R2: Start CDC's generated-column check -----------------------------------------------


def test_start_cdc_maps_a_long_generated_column_through_its_stored_name(monkeypatch) -> None:
    """Start CDC refused the table ("differ from Schema Conversion") whatever the load mode:
    the target computes the column under its stored name, which never matched the source's
    full one, so a Drop & reload could not clear it."""
    import dsql_migrator.ui.data_migration._cdc_ui as cdc_ui

    orders = TableDef(
        name="app.orders",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="qty", mysql_type="int"),
            ColumnDef(name=LG, mysql_type="int", generated=True),
        ],
        primary_key=["id"],
    )
    ddl = (
        f'CREATE TABLE "app"."orders" ("id" INT NOT NULL, "qty" INT, "{LG}" INT '
        'GENERATED ALWAYS AS ((qty * 2)) STORED, PRIMARY KEY ("id"))'
    )
    state = SimpleNamespace(
        applied_conversions=lambda: ({"app.orders": SimpleNamespace(target_ddl=ddl)}, True)
    )
    catalog = {"id": "", "qty": "", pg_stored_name(LG): "s"}

    class _Cursor:
        def execute(self, _sql, params):
            assert (params["schema"], params["table"]) == ("app", "orders")
            self.rows = list(catalog.items())

        def fetchall(self):
            return self.rows

        def close(self):
            pass

    connection = SimpleNamespace(cursor=_Cursor, close=lambda: None)
    monkeypatch.setattr(cdc_ui, "_cdc_tables_for_config", lambda *_a: [orders])
    monkeypatch.setattr(cdc_ui, "_cdc_fk_connection_factory", lambda _s: lambda: connection)
    assert cdc_ui._probe_cdc_generated_mismatch(state, object(), None, None) == []
    # Still refused when the target does not compute it (an ordinary column there).
    catalog[pg_stored_name(LG)] = ""
    assert cdc_ui._probe_cdc_generated_mismatch(state, object(), None, None) == [
        ("app.orders", [LG], [])
    ]
