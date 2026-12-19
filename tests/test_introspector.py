# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit and property tests for the read-only source introspector.

Covers:
- ``test_connection`` success, failure-reason, and credential non-exposure
  (Requirements 1.1, 1.4, 9.2 / Property 7).
- ``introspect`` reflection assembly and ``information_schema`` enrichment
  (Requirements 1.2, 1.3).
- Read-only guarantee: no write/DDL statement reaches the source (Property 1 /
  Requirement 1.5).
"""

from __future__ import annotations

from typing import Optional

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

from dsql_migrator.config import SecretValue
from dsql_migrator.core.introspector import (
    ReadOnlySourceError,
    SourceIntrospector,
    collect_routines,
    collect_triggers,
    collect_events,
    enrich_columns,
    enrich_index_types,
    enrich_partitions,
    install_read_only_guard,
    is_write_or_ddl,
)
from dsql_migrator.core.models import (
    ColumnDef,
    IndexDef,
    ObjectType,
    SourceConnectionConfig,
    SourceType,
    TableDef,
)
from dsql_migrator.core.source_dialect import dialect_for


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


def _build_sqlite_schema(engine: Engine) -> None:
    """Create a small schema used to exercise dialect-agnostic reflection."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE customers ("
                "id INTEGER PRIMARY KEY, "
                "name VARCHAR(100) NOT NULL"
                ")"
            )
        )
        connection.execute(
            text(
                "CREATE TABLE orders ("
                "id INTEGER PRIMARY KEY, "
                "customer_id INTEGER NOT NULL, "
                "total NUMERIC, "
                "FOREIGN KEY (customer_id) REFERENCES customers (id)"
                ")"
            )
        )
        connection.execute(text("CREATE INDEX idx_orders_total ON orders (total)"))
        connection.execute(
            text("CREATE VIEW active_orders AS SELECT id FROM orders")
        )


def _sqlite_factory(record: Optional[list[str]] = None):
    """Return an engine factory backed by a fresh in-memory SQLite database.

    The same engine instance is reused across calls so a schema created on first
    use remains visible. When ``record`` is provided, every executed statement is
    appended to it for read-only assertions.
    """
    engine = create_engine("sqlite://")
    _build_sqlite_schema(engine)
    install_read_only_guard(engine)

    if record is not None:

        @event.listens_for(engine, "before_cursor_execute")
        def _capture(  # noqa: ANN001 - SQLAlchemy event signature
            conn, cursor, statement, parameters, context, executemany
        ) -> None:
            record.append(statement)

    def factory(_conn: SourceConnectionConfig) -> Engine:
        return engine

    return factory


class _FakeResult:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def __iter__(self):
        return iter(self._rows)


class _FakeConnection:
    """A minimal connection that returns canned rows for enrichment queries."""

    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows
        self.executed: list[str] = []

    def execute(self, statement, parameters=None):  # noqa: ANN001, ANN201
        self.executed.append(str(statement))
        return _FakeResult(self._rows)


def _source_config() -> SourceConnectionConfig:
    return SourceConnectionConfig(host="db.example.com", database="app")


class _DefEngine:
    """Fake engine whose connection returns a canned definition-query result.

    ``mysql``: ``.execute(text).mappings().first()`` -> a column mapping.
    ``pg``:    ``.execute(text, params).first()`` -> a 1-tuple row.
    """

    def __init__(self, *, mysql=None, pg=None):
        self._mysql, self._pg = mysql, pg

    def connect(self):
        engine = self

        class _Res:
            def __init__(self, mapping=None, row=None):
                self._mapping, self._row = mapping, row

            def mappings(self):
                return self

            def first(self):
                return self._mapping if self._mapping is not None else self._row

        class _Conn:
            def __enter__(self_):
                return self_

            def __exit__(self_, *a):
                return False

            def execute(self_, statement, parameters=None):
                sql = str(statement)
                if engine._mysql and sql.startswith("SHOW CREATE") and any(
                    k in sql for k in engine._mysql
                ):
                    col, val = next(
                        (c, v) for k, (c, v) in engine._mysql.items() if k in sql
                    )
                    return _Res(mapping={col: val})
                if engine._pg and any(fn in sql for fn in engine._pg):
                    fn = next(f for f in engine._pg if f in sql)
                    return _Res(row=(engine._pg[fn],))
                return _Res(mapping=None, row=None)

        return _Conn()

    def dispose(self):
        pass


def test_fetch_object_definition_mysql_show_create_procedure() -> None:
    from dsql_migrator.core.models import ObjectType, SourceType

    body = "CREATE DEFINER=`root`@`%` PROCEDURE `app`.`sp_x`() BEGIN SELECT 1; END"
    intro = SourceIntrospector(
        engine_factory=lambda _c: _DefEngine(
            mysql={"PROCEDURE": ("Create Procedure", body)}
        )
    )
    conn = SourceConnectionConfig(host="h", database="app", source_type=SourceType.MYSQL)
    assert intro.fetch_object_definition(conn, "app.sp_x", ObjectType.PROCEDURE) == body


def test_fetch_object_definition_postgres_functiondef() -> None:
    from dsql_migrator.core.models import ObjectType, SourceType

    body = "CREATE OR REPLACE FUNCTION app.fn_x() RETURNS integer AS $$ ... $$;"
    intro = SourceIntrospector(
        engine_factory=lambda _c: _DefEngine(pg={"pg_get_functiondef": body})
    )
    conn = SourceConnectionConfig(
        host="h", database="app", source_type=SourceType.POSTGRES
    )
    assert intro.fetch_object_definition(conn, "app.fn_x", ObjectType.FUNCTION) == body


def test_fetch_object_definition_is_best_effort_and_identifier_safe() -> None:
    from dsql_migrator.core.introspector import _quote_mysql_identifier
    from dsql_migrator.core.models import ObjectType, SourceType

    # Injection-proof identifier quoting.
    assert _quote_mysql_identifier("sp_x") == "`sp_x`"
    assert _quote_mysql_identifier("app.sp_x") == "`app`.`sp_x`"
    assert _quote_mysql_identifier("bad`name") is None
    assert _quote_mysql_identifier("x; DROP TABLE y") is None
    assert _quote_mysql_identifier("a.b.c") is None

    # Missing object / empty result -> None (caller falls back to name-only).
    intro = SourceIntrospector(engine_factory=lambda _c: _DefEngine(mysql={}))
    conn = SourceConnectionConfig(host="h", database="app", source_type=SourceType.MYSQL)
    assert intro.fetch_object_definition(conn, "app.gone", ObjectType.PROCEDURE) is None


# ---------------------------------------------------------------------------
# Statement classifier
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "  select * from t",
        "SHOW TRIGGERS",
        "DESCRIBE orders",
        "EXPLAIN SELECT 1",
        "SET SESSION TRANSACTION READ ONLY",
        "PRAGMA table_info('orders')",
        "/* comment */ SELECT 1",
        "-- lead comment\nSELECT 1",
        "(SELECT 1)",
        "COMMIT",
        "ROLLBACK",
    ],
)
def test_read_statements_are_not_flagged(sql: str) -> None:
    assert is_write_or_ddl(sql) is False


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "REPLACE INTO t VALUES (1)",
        "CREATE TABLE t (id INT)",
        "ALTER TABLE t ADD COLUMN c INT",
        "DROP TABLE t",
        "TRUNCATE TABLE t",
        "RENAME TABLE a TO b",
        "GRANT SELECT ON t TO u",
        "REVOKE SELECT ON t FROM u",
        "LOAD DATA INFILE 'x' INTO TABLE t",
        "CALL my_proc()",
        "LOCK TABLES t WRITE",
        "/* c */ DROP TABLE t",
    ],
)
def test_write_and_ddl_statements_are_flagged(sql: str) -> None:
    assert is_write_or_ddl(sql) is True


# ---------------------------------------------------------------------------
# test_connection
# ---------------------------------------------------------------------------


def test_test_connection_success() -> None:
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    result = introspector.test_connection(_source_config())
    assert result.success is True
    assert "successful" in result.detail.lower()


def test_test_connection_failure_returns_reason() -> None:
    def failing_factory(_conn: SourceConnectionConfig) -> Engine:
        raise RuntimeError("could not reach host db.example.com:3306")

    introspector = SourceIntrospector(engine_factory=failing_factory)
    result = introspector.test_connection(_source_config())
    assert result.success is False
    assert "Connection failed" in result.detail
    assert "could not reach host" in result.detail


def test_test_connection_does_not_expose_credentials() -> None:
    # The caller hands over the password its engine factory connects with (the Connect
    # screen's check_source_connection does): it is the value redacted from the reason.
    secret_password = "super-secret-password"

    def leaky_factory(_conn: SourceConnectionConfig) -> Engine:
        # Simulate a driver error that echoes the password in its message.
        raise RuntimeError(
            f"access denied using password {secret_password} for db.example.com"
        )

    config = SourceConnectionConfig(
        host="db.example.com", database="app", username="app_user"
    )
    introspector = SourceIntrospector(engine_factory=leaky_factory)

    result = introspector.test_connection(config, redact=SecretValue(secret_password))

    assert result.success is False
    assert secret_password not in result.detail
    assert "access denied using password *** for db.example.com" in result.detail
    # Never kept on the introspector (Property 7: the credential lives with its caller).
    assert secret_password not in repr(vars(introspector))


# ---------------------------------------------------------------------------
# introspect — reflection assembly
# ---------------------------------------------------------------------------


def test_introspect_collects_tables_columns_pk_and_fk() -> None:
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    inventory = introspector.introspect(_source_config())

    table_names = {table.name for table in inventory.tables}
    # Names are qualified with the source database (single-DB mode qualifies too).
    assert {"app.customers", "app.orders"} <= table_names

    orders = next(table for table in inventory.tables if table.name == "app.orders")
    assert orders.primary_key == ["id"]
    column_names = {column.name for column in orders.columns}
    assert {"id", "customer_id", "total"} == column_names

    assert len(orders.foreign_keys) == 1
    fk = orders.foreign_keys[0]
    assert fk.columns == ["customer_id"]
    # The FK PARENT is qualified together with the child: a bare parent would resolve
    # through the target's default search_path ('"$user", public') -- skipping the FK
    # (42P01 in the orphan pre-gate) or silently binding a stale public.customers.
    assert fk.referenced_table == "app.customers"
    assert fk.referenced_columns == ["id"]
    assert fk.name  # a name is always present (synthesized when missing)


def test_introspect_collects_indexes_and_views() -> None:
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    inventory = introspector.introspect(_source_config())

    orders = next(table for table in inventory.tables if table.name == "app.orders")
    assert any(index.name == "idx_orders_total" for index in orders.indexes)

    view_names = {view.name for view in inventory.views}
    assert "app.active_orders" in view_names   # views are qualified too


def test_introspect_result_is_serializable() -> None:
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    inventory = introspector.introspect(_source_config())
    # Round-trips through the Pydantic model without loss.
    assert inventory == type(inventory).model_validate(inventory.model_dump())


# ---------------------------------------------------------------------------
# information_schema enrichment (mocked MySQL metadata)
# ---------------------------------------------------------------------------


def test_collect_triggers_maps_rows_to_object_refs() -> None:
    connection = _FakeConnection([("trg_audit",), ("trg_updated_at",)])
    triggers = collect_triggers(connection, "app")
    assert [t.name for t in triggers] == ["trg_audit", "trg_updated_at"]
    assert all(t.object_type is ObjectType.TRIGGER for t in triggers)


def test_collect_routines_distinguishes_procedures_and_functions() -> None:
    connection = _FakeConnection(
        [("sp_recalc", "PROCEDURE"), ("fn_total", "FUNCTION")]
    )
    routines = collect_routines(connection, "app")
    by_name = {r.name: r.object_type for r in routines}
    assert by_name["sp_recalc"] is ObjectType.PROCEDURE
    assert by_name["fn_total"] is ObjectType.FUNCTION


def test_collect_events_maps_rows_to_object_refs() -> None:
    connection = _FakeConnection([("evt_nightly",), ("evt_cleanup",)])
    events = collect_events(connection, "app")
    assert [e.name for e in events] == ["evt_nightly", "evt_cleanup"]
    assert all(e.object_type is ObjectType.EVENT for e in events)


def test_enrich_columns_sets_collation_and_auto_increment() -> None:
    tables = [
        TableDef(
            name="orders",
            columns=[
                ColumnDef(name="id", mysql_type="INT"),
                ColumnDef(name="code", mysql_type="VARCHAR(20)"),
            ],
        )
    ]
    rows = [
        # (TABLE_NAME, COLUMN_NAME, COLLATION_NAME, EXTRA, COLUMN_TYPE, COLUMN_DEFAULT)
        ("orders", "id", None, "auto_increment", "int unsigned", None),
        ("orders", "code", "utf8mb4_general_ci", "", "varchar(20)", "AB"),
    ]
    enrich_columns(_FakeConnection(rows), "app", tables)

    table = tables[0]
    assert table.auto_increment_column == "id"
    code_column = next(c for c in table.columns if c.name == "code")
    assert code_column.collation == "utf8mb4_general_ci"
    # COLUMN_TYPE overrides the (lossy) reflected mysql_type, preserving unsigned.
    id_column = next(c for c in table.columns if c.name == "id")
    assert id_column.mysql_type == "int unsigned"
    # COLUMN_DEFAULT is the authoritative default source (see the test below for why),
    # and it arrives UNQUOTED -- "AB", not "'AB'".
    assert code_column.default == "AB"
    assert id_column.default is None


def test_enrich_columns_restores_unsigned_and_tinyint1_from_column_type() -> None:
    # SQLAlchemy's reflected str(type) is lossy: it drops ``unsigned`` and the
    # ``tinyint(1)`` display width, which under-sizes the DSQL target (an unsigned
    # column overflows the signed mapping) and loses the boolean convention. The
    # enrichment must overwrite mysql_type with information_schema.COLUMN_TYPE.
    tables = [
        TableDef(
            name="t",
            columns=[
                ColumnDef(name="flag", mysql_type="TINYINT"),       # really tinyint(1)
                ColumnDef(name="qty", mysql_type="SMALLINT"),       # really smallint unsigned
                ColumnDef(name="big", mysql_type="INTEGER"),        # really int unsigned
            ],
        )
    ]
    rows = [
        # (TABLE_NAME, COLUMN_NAME, COLLATION_NAME, EXTRA, COLUMN_TYPE, COLUMN_DEFAULT)
        ("t", "flag", None, "", "tinyint(1)", "1"),
        ("t", "qty", None, "", "smallint unsigned", "0"),
        ("t", "big", None, "", "int unsigned", None),
    ]
    enrich_columns(_FakeConnection(rows), "app", tables)
    by_name = {c.name: c for c in tables[0].columns}
    assert by_name["flag"].mysql_type == "tinyint(1)"
    assert by_name["qty"].mysql_type == "smallint unsigned"
    assert by_name["big"].mysql_type == "int unsigned"


def test_enrich_columns_marks_generated_and_on_update_columns() -> None:
    tables = [
        TableDef(
            name="orders",
            columns=[
                ColumnDef(name="id", mysql_type="INT"),
                ColumnDef(name="total", mysql_type="DECIMAL(10,2)"),
                ColumnDef(name="updated_at", mysql_type="TIMESTAMP"),
                ColumnDef(name="created_at", mysql_type="TIMESTAMP"),
            ],
        )
    ]
    rows = [
        # (TABLE_NAME, COLUMN_NAME, COLLATION_NAME, EXTRA, COLUMN_TYPE, COLUMN_DEFAULT)
        ("orders", "id", None, "auto_increment", "int", None),
        ("orders", "total", None, "STORED GENERATED", "decimal(10,2)", None),
        # Note what information_schema gives us here that SHOW CREATE TABLE does not:
        # the ON UPDATE clause stays in EXTRA, so COLUMN_DEFAULT is just the default.
        ("orders", "updated_at", None,
         "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", "timestamp",
         "CURRENT_TIMESTAMP"),
        # DEFAULT_GENERATED alone (expression default) must NOT be a generated col.
        ("orders", "created_at", None, "DEFAULT_GENERATED", "timestamp",
         "CURRENT_TIMESTAMP"),
    ]
    enrich_columns(_FakeConnection(rows), "app", tables)

    by_name = {c.name: c for c in tables[0].columns}
    assert by_name["total"].generated is True
    # The kind is kept: what CDC carries depends on it (a STORED value is in the row).
    assert by_name["total"].generated_kind == "STORED"
    assert by_name["created_at"].generated_kind is None
    assert by_name["updated_at"].auto_update_timestamp is True
    assert by_name["created_at"].generated is False
    assert by_name["created_at"].auto_update_timestamp is False
    # DEFAULT_GENERATED marks the default as an EXPRESSION, which is what tells a bare
    # CURRENT_TIMESTAMP apart from the literal string "CURRENT_TIMESTAMP" now that
    # COLUMN_DEFAULT arrives unquoted.
    assert by_name["created_at"].default_is_expression is True
    assert by_name["created_at"].default == "CURRENT_TIMESTAMP"
    assert by_name["total"].default_is_expression is False
    # And the ON UPDATE half is NOT folded into the default -- emitting it verbatim
    # would be a target syntax error.
    assert by_name["updated_at"].default == "CURRENT_TIMESTAMP"
    assert "ON UPDATE" not in (by_name["updated_at"].default or "")


def test_enrich_columns_classifies_temporal_function_default_on_mysql_57() -> None:
    """MySQL < 8.0.13 (e.g. 5.7) has no ``DEFAULT_GENERATED`` flag in EXTRA.

    A temporal FUNCTION default must still be classified as an expression -- otherwise
    the converter quotes it and the target CREATE fails ("invalid input syntax for type
    timestamp: 'CURRENT_TIMESTAMP(6)'"). The classification is scoped to temporal columns
    so a genuine VARCHAR literal that merely reads like a function is NOT misclassified.
    """
    tables = [
        TableDef(
            name="t",
            columns=[
                ColumnDef(name="created", mysql_type="datetime(6)"),
                ColumnDef(name="ts", mysql_type="timestamp"),
                ColumnDef(name="label", mysql_type="varchar(50)"),
            ],
        )
    ]
    rows = [
        # (TABLE_NAME, COLUMN_NAME, COLLATION_NAME, EXTRA, COLUMN_TYPE, COLUMN_DEFAULT)
        # 5.7: EXTRA is empty (the 8.0.13+ DEFAULT_GENERATED flag does not exist).
        ("t", "created", None, "", "datetime(6)", "CURRENT_TIMESTAMP(6)"),
        ("t", "ts", None, "", "timestamp", "CURRENT_TIMESTAMP"),
        # A VARCHAR literal that happens to read like a function must stay a literal.
        ("t", "label", "utf8mb4_general_ci", "", "varchar(50)", "NOW()"),
    ]
    enrich_columns(_FakeConnection(rows), "app", tables)

    by = {c.name: c for c in tables[0].columns}
    assert by["created"].default_is_expression is True
    assert by["created"].default == "CURRENT_TIMESTAMP(6)"
    assert by["ts"].default_is_expression is True
    assert by["label"].default_is_expression is False  # temporal-scoped: literal untouched


def test_enrich_index_types_records_index_type() -> None:
    tables = [
        TableDef(
            name="articles",
            columns=[ColumnDef(name="id", mysql_type="INT")],
            indexes=[
                IndexDef(name="ft_body", columns=["body"]),
                IndexDef(name="ix_name", columns=["name"]),
            ],
        )
    ]
    rows = [
        ("articles", "ft_body", "FULLTEXT"),
        ("articles", "ix_name", "BTREE"),
    ]
    enrich_index_types(_FakeConnection(rows), "app", tables)

    by_name = {i.name: i for i in tables[0].indexes}
    assert by_name["ft_body"].index_type == "FULLTEXT"
    assert by_name["ix_name"].index_type == "BTREE"


def test_enrich_index_types_flags_mixed_expression_index() -> None:
    """A composite index mixing a plain column with an EXPRESSION key-part reflects
    with only its plain column(s) (SQLAlchemy drops the expression part). Emitting that
    narrower index would be WRONG -- for a UNIQUE index it changes uniqueness semantics.
    ``enrich_index_types`` catches it by comparing the reflected column count to the true
    key-part count from information_schema.STATISTICS and flags it like an all-expression
    index. A normal single-/multi-column index must NOT be falsely flagged.
    """
    tables = [
        TableDef(
            name="accounts",
            columns=[ColumnDef(name="id", mysql_type="INT")],
            indexes=[
                # KEY (tenant_id, (lower(email))) reflects with just ['tenant_id'];
                # STATISTICS still has 2 key-part rows for it.
                IndexDef(
                    name="uq_tenant_email", columns=["tenant_id"], unique=True
                ),
                # A plain single-column index: 1 reflected column, 1 STATISTICS row.
                IndexDef(name="ix_name", columns=["name"]),
            ],
        )
    ]
    rows = [
        # (TABLE_NAME, INDEX_NAME, INDEX_TYPE) -- one row per key-part on 8.0.13+.
        ("accounts", "uq_tenant_email", "BTREE"),  # key-part 1: tenant_id
        ("accounts", "uq_tenant_email", "BTREE"),  # key-part 2: (lower(email)) expr
        ("accounts", "ix_name", "BTREE"),
    ]
    enrich_index_types(_FakeConnection(rows), "app", tables)

    table = tables[0]
    # The mixed index is flagged (treated like an all-expression index)...
    assert "uq_tenant_email" in table.expression_indexes
    # ...and the plain index is NOT falsely flagged (its counts match).
    assert "ix_name" not in table.expression_indexes


def test_enrich_partitions_marks_partitioned_tables() -> None:
    tables = [
        TableDef(name="metrics", columns=[ColumnDef(name="id", mysql_type="INT")]),
        TableDef(name="settings", columns=[ColumnDef(name="id", mysql_type="INT")]),
    ]
    enrich_partitions(_FakeConnection([("metrics",)]), "app", tables)

    metrics = next(t for t in tables if t.name == "metrics")
    settings = next(t for t in tables if t.name == "settings")
    assert metrics.partitioned is True
    assert settings.partitioned is False


# ---------------------------------------------------------------------------
# Cluster-wide introspection (no database selected) — multi-schema assembly
# ---------------------------------------------------------------------------


class _FakeInspector:
    """A minimal inspector over an in-memory multi-schema catalog for tests.

    ``catalog`` maps schema name -> {"tables": {name: {...}}, "views": {name: def}}.
    Only the methods :func:`_assemble_inventory` uses are implemented, each
    accepting the ``schema`` keyword like a real SQLAlchemy inspector.
    """

    def __init__(self, catalog: dict) -> None:
        self._catalog = catalog

    def get_schema_names(self):
        return list(self._catalog.keys())

    def get_table_names(self, schema=None):
        return list(self._catalog.get(schema, {}).get("tables", {}).keys())

    def get_columns(self, table_name, schema=None):
        table = self._catalog[schema]["tables"][table_name]
        return table.get("columns", [{"name": "id", "type": "INTEGER", "nullable": False}])

    def get_pk_constraint(self, table_name, schema=None):
        table = self._catalog[schema]["tables"][table_name]
        return {"constrained_columns": table.get("primary_key", ["id"])}

    def get_indexes(self, table_name, schema=None):
        return []

    def get_foreign_keys(self, table_name, schema=None):
        table = self._catalog[schema]["tables"][table_name]
        return list(table.get("foreign_keys", []))

    def get_view_names(self, schema=None):
        return list(self._catalog.get(schema, {}).get("views", {}).keys())

    def get_view_definition(self, view_name, schema=None):
        return self._catalog[schema]["views"][view_name]


class _NonMysqlConnection:
    """A connection whose dialect is not MySQL (skips information_schema enrich).

    ``schemas`` (optional) is what the PostgreSQL dialect's ``list_schemas`` catalog
    query returns via ``execute(...).mappings()`` -- so the PG reflection path (which no
    longer trusts SQLAlchemy's over-filtering ``get_schema_names()``) can be exercised.
    """

    class _Dialect:
        name = "sqlite"

    dialect = _Dialect()

    def __init__(self, schemas=None) -> None:  # noqa: ANN001
        self._schemas = schemas

    def execute(self, statement, parameters=None):  # noqa: ANN001, ANN201
        rows = [{"nspname": s} for s in (self._schemas or [])]

        class _R:
            def mappings(self_):  # noqa: ANN001, ANN202, N805
                return rows

        return _R()


def test_cluster_wide_introspection_qualifies_names_across_schemas() -> None:
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        "information_schema": {"tables": {"FILES": {}}},  # system schema -> skipped
        "mysql": {"tables": {"user": {}}},  # system schema -> skipped
        "shop": {
            "tables": {"orders": {}, "customers": {}},
            "views": {"active": "SELECT 1"},
        },
        "billing": {"tables": {"invoices": {}}},
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), None, dialect=dialect_for(SourceType.MYSQL)
    )

    table_names = {table.name for table in inventory.tables}
    # Names are qualified with their schema and system schemas are excluded.
    assert table_names == {"shop.orders", "shop.customers", "billing.invoices"}
    assert {view.name for view in inventory.views} == {"shop.active"}
    assert "mysql.user" not in table_names


def test_postgres_reflects_all_schemas_even_with_database_set() -> None:
    # A PostgreSQL source's `database` is the connection, not a schema (database_is_schema
    # is False), so _assemble_inventory must reflect ALL non-system schemas, qualified --
    # never just `public`. Regression: a set database used to reflect only the default
    # schema, silently dropping a non-public schema (e.g. `app`).
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        "pg_catalog": {"tables": {"pg_class": {}}},  # system -> skipped
        "information_schema": {"tables": {"tables": {}}},  # system -> skipped
        "public": {"tables": {"docs": {}}},
        "app": {"tables": {"orders": {}, "items": {}}},
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog),
        # PG lists schemas from the connection (pg_namespace), not the inspector.
        _NonMysqlConnection(schemas=list(catalog.keys())),
        "mydb",  # database SET -- for PG this is the connection, not a single schema
        dialect=dialect_for(SourceType.POSTGRES),
    )
    table_names = {table.name for table in inventory.tables}
    # Every non-system schema reflected AND schema-qualified (app not dropped).
    assert table_names == {"public.docs", "app.orders", "app.items"}


def test_cluster_wide_introspection_qualifies_cross_schema_fk_target() -> None:
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        "shop": {
            "tables": {
                "orders": {
                    "foreign_keys": [
                        {
                            "name": "fk_cust",
                            "constrained_columns": ["customer_id"],
                            "referred_schema": "billing",
                            "referred_table": "customers",
                            "referred_columns": ["id"],
                        }
                    ]
                },
            },
        },
        "billing": {"tables": {"customers": {}}},
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), None, dialect=dialect_for(SourceType.MYSQL)
    )
    orders = next(t for t in inventory.tables if t.name == "shop.orders")
    # Cross-schema FK target is qualified with the FK's referred_schema, matching
    # how the child table name is qualified in cluster-wide mode (was unqualified
    # "customers", which resolved against the search_path / a wrong same-named table).
    assert orders.foreign_keys[0].referenced_table == "billing.customers"


def test_cluster_wide_same_schema_fk_qualified_with_reflected_schema() -> None:
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        "shop": {
            "tables": {
                "orders": {
                    "foreign_keys": [
                        {
                            "name": "fk_self",
                            "constrained_columns": ["parent_id"],
                            "referred_table": "orders",
                            "referred_columns": ["id"],
                            # No referred_schema -> same schema as the child table.
                        }
                    ]
                },
            },
        },
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), None, dialect=dialect_for(SourceType.MYSQL)
    )
    orders = next(t for t in inventory.tables if t.name == "shop.orders")
    assert orders.foreign_keys[0].referenced_table == "shop.orders"


def test_single_database_introspection_qualifies_names_with_the_database() -> None:
    """Single-database mode must qualify, exactly like cluster-wide mode.

    A bare name has no schema, so the conversion emits no CREATE SCHEMA and the table
    lands in the target's default ``public`` -- losing the database name, colliding any
    two source databases that share a table name, breaking an application that queries
    ``shop.orders``, and disagreeing with the CDC sink, which always derives its target as
    ``<source db>.<table>``. The connection's default schema is still what gets reflected
    (``schema=None``); only the NAMES are qualified afterwards.
    """
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {None: {"tables": {"orders": {}, "customers": {}}, "views": {}}}
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), "shop", dialect=dialect_for(SourceType.MYSQL)
    )

    assert {table.name for table in inventory.tables} == {"shop.orders", "shop.customers"}


# ---------------------------------------------------------------------------
# View reflection is best-effort (one broken view must not abort the inventory)
# ---------------------------------------------------------------------------


class _BrokenViewInspector:
    """Inspector where one view's ``get_view_definition`` raises (a broken view)."""

    def get_view_names(self, schema=None):  # noqa: ANN001, ANN201
        return ["good_view", "broken_view"]

    def get_view_definition(self, view_name, schema=None):  # noqa: ANN001, ANN201
        if view_name == "broken_view":
            # A view whose underlying table was dropped, or a per-view privilege error.
            raise RuntimeError("View 'app.broken_view' references an invalid table")
        return "SELECT id FROM orders"


def test_reflect_views_skips_a_view_that_cannot_be_shown() -> None:
    # One un-SHOW-CREATE-able view must be SKIPPED (empty definition, name kept), not
    # abort reflection of the other views.
    from dsql_migrator.core.introspector import _reflect_views

    views = _reflect_views(_BrokenViewInspector())
    by_name = {v.name: v.definition for v in views}
    assert by_name["good_view"] == "SELECT id FROM orders"
    assert by_name["broken_view"] == ""  # skipped, not fatal


def test_reflect_views_does_not_swallow_read_only_guard() -> None:
    # The read-only guard sentinel must never be masked as a "bad view" (Property 1).
    from dsql_migrator.core.introspector import _reflect_views

    class _GuardTrippingInspector:
        def get_view_names(self, schema=None):  # noqa: ANN001, ANN201
            return ["v"]

        def get_view_definition(self, view_name, schema=None):  # noqa: ANN001, ANN201
            raise ReadOnlySourceError("refused non-read statement on read-only source")

    with pytest.raises(ReadOnlySourceError):
        _reflect_views(_GuardTrippingInspector())


# ---------------------------------------------------------------------------
# Property 1 — read-only source
# ---------------------------------------------------------------------------


def test_introspect_issues_no_write_or_ddl_statements() -> None:
    """Property 1: introspection must never issue a write/DDL to the source."""
    executed: list[str] = []
    introspector = SourceIntrospector(engine_factory=_sqlite_factory(record=executed))

    introspector.introspect(_source_config())

    assert executed  # statements were actually run
    offending = [sql for sql in executed if is_write_or_ddl(sql)]
    assert offending == [], f"read-only source issued write/DDL: {offending}"


def test_test_connection_issues_no_write_or_ddl_statements() -> None:
    """Property 1: the connection check must never issue a write/DDL."""
    executed: list[str] = []
    introspector = SourceIntrospector(engine_factory=_sqlite_factory(record=executed))

    introspector.test_connection(_source_config())

    offending = [sql for sql in executed if is_write_or_ddl(sql)]
    assert offending == []


def test_read_only_guard_blocks_write_attempt() -> None:
    """The guard refuses any write at the cursor level, enforcing Property 1."""
    engine = create_engine("sqlite://")
    install_read_only_guard(engine)
    with engine.connect() as connection:
        with pytest.raises(ReadOnlySourceError):
            connection.execute(text("CREATE TABLE evil (id INT)"))
        with pytest.raises(ReadOnlySourceError):
            connection.execute(text("INSERT INTO evil VALUES (1)"))


# ---------------------------------------------------------------------------
# test_connection captures the source server version (for the overview diagram)
# ---------------------------------------------------------------------------


class _VersionConn:
    """A fake connection returning a server version for ``SELECT VERSION()``."""

    def __enter__(self):  # noqa: ANN204
        return self

    def __exit__(self, *_args):  # noqa: ANN204
        return False

    def execute(self, statement, parameters=None):  # noqa: ANN001, ANN201
        sql = str(statement).strip().upper()

        class _R:
            def __init__(self, rows):  # noqa: ANN001
                self._rows = rows

            def first(self):  # noqa: ANN201
                return self._rows[0] if self._rows else None

        if "VERSION()" in sql:
            return _R([("8.0.mysql_aurora.3.04.0",)])
        if "AURORA_VERSION" in sql:
            return _R([("3.04.0",)])
        if "INNODB_VERSION" in sql:
            return _R([("8.0.42",)])
        return _R([(1,)])


class _VersionEngine:
    def connect(self):  # noqa: ANN201
        return _VersionConn()

    def dispose(self) -> None:
        pass


def test_test_connection_captures_server_version() -> None:
    introspector = SourceIntrospector(engine_factory=lambda _conn: _VersionEngine())
    result = introspector.test_connection(_source_config())
    assert result.success is True
    assert result.server_version == "8.0.mysql_aurora.3.04.0"
    assert result.engine_version == "8.0.42"  # community engine version
    assert result.aurora_version == "3.04.0"  # from @@aurora_version


def test_test_connection_version_is_optional_when_unavailable() -> None:
    # The real sqlite test engine has no VERSION() function; the probe is best
    # effort, so the test still succeeds with no version captured.
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    result = introspector.test_connection(_source_config())
    assert result.success is True
    assert result.server_version is None
    assert result.engine_version is None


# ---------------------------------------------------------------------------
# Source transient-error classification (Aurora failover mid-Full-Load)
# ---------------------------------------------------------------------------


def _pymysql_operational(code: int, message: str) -> Exception:
    """A stand-in for PyMySQL's OperationalError(code, message) shape."""

    class OperationalError(Exception):
        pass

    return OperationalError(code, message)


def test_source_transient_error_recognizes_failover_error_codes() -> None:
    # An Aurora failover closes every open connection; the driver reports one of
    # these codes. Each must be recognized so the table is RE-READ, not failed.
    from dsql_migrator.core.introspector import is_source_transient_error

    assert is_source_transient_error(
        _pymysql_operational(2013, "Lost connection to MySQL server during query")
    )
    assert is_source_transient_error(
        _pymysql_operational(2006, "MySQL server has gone away")
    )
    assert is_source_transient_error(
        _pymysql_operational(2003, "Can't connect to MySQL server on 'host'")
    )
    assert is_source_transient_error(
        _pymysql_operational(1053, "Server shutdown in progress")
    )
    assert is_source_transient_error(
        _pymysql_operational(1927, "Connection was killed")
    )


def test_source_transient_error_unwraps_sqlalchemy_and_cause() -> None:
    # SQLAlchemy wraps the driver error; the code lives on .orig. A re-raised error
    # may only carry __cause__. Both must still classify.
    from dsql_migrator.core.introspector import is_source_transient_error

    class DBAPIError(Exception):
        def __init__(self, orig):
            super().__init__("(pymysql.err.OperationalError) wrapped")
            self.orig = orig

    wrapped = DBAPIError(_pymysql_operational(2013, "Lost connection"))
    assert is_source_transient_error(wrapped) is True

    chained = RuntimeError("export failed")
    chained.__cause__ = _pymysql_operational(2006, "gone away")
    assert is_source_transient_error(chained) is True


def test_source_transient_error_recognizes_socket_timeout() -> None:
    # A failover can stall the socket rather than reset it; the bounded read_timeout
    # then raises a timeout, which carries no MySQL error code.
    import socket

    from dsql_migrator.core.introspector import is_source_transient_error

    assert is_source_transient_error(socket.timeout("timed out")) is True
    assert is_source_transient_error(TimeoutError("read timed out")) is True


def test_source_transient_error_rejects_data_and_schema_errors() -> None:
    # A data/schema error fails identically forever, so retrying it would only add
    # delay before the same failure. These must NOT be classified as transient.
    from dsql_migrator.core.introspector import is_source_transient_error

    assert is_source_transient_error(
        _pymysql_operational(1054, "Unknown column 'x' in 'field list'")
    ) is False
    assert is_source_transient_error(
        _pymysql_operational(1146, "Table 'db.t' doesn't exist")
    ) is False
    assert is_source_transient_error(ValueError("bad value for column id")) is False
    assert is_source_transient_error(KeyError("missing_key")) is False
    # A permission error is a real configuration problem, not a blip.
    assert is_source_transient_error(
        _pymysql_operational(1045, "Access denied for user")
    ) is False


def test_source_error_hint_explains_failover_and_reassures() -> None:
    # Part A: the raw driver text tells the operator nothing, so a dropped source
    # connection gets a what-happened / what-to-do-next explanation.
    from dsql_migrator.core.introspector import is_source_transient_error, source_error_hint

    hint = source_error_hint(
        _pymysql_operational(2013, "Lost connection to MySQL server during query")
    )
    assert hint is not None
    assert "failover" in hint.lower()
    # It must state the two things the user needs to trust a re-run.
    assert "idempotent" in hint.lower()
    assert "never duplicates" in hint.lower() or "no duplicates" in hint.lower()
    # And that the source was not modified (the load only reads it).
    assert "only reads" in hint.lower() or "was changed" in hint.lower()

    # No hint invented for an unrelated error (it would be misleading).
    assert source_error_hint(_pymysql_operational(1054, "Unknown column")) is None
    assert is_source_transient_error(_pymysql_operational(1054, "Unknown column")) is False


class _PgErr(Exception):
    """A psycopg-shaped error carrying a string ``.sqlstate``."""

    def __init__(self, sqlstate: str, message: str = "") -> None:
        super().__init__(message or sqlstate)
        self.sqlstate = sqlstate


def test_is_source_transient_error_dispatches_by_source_type() -> None:
    from dsql_migrator.core.introspector import is_source_transient_error
    from dsql_migrator.core.models import SourceType

    failover = _PgErr("57P03", "cannot connect now, the DB is starting up")
    # Under PostgreSQL dispatch a PG failover SQLSTATE is transient (auto-retried)...
    assert is_source_transient_error(failover, SourceType.POSTGRES) is True
    # ...but the default (MySQL) classifier never fires for a string SQLSTATE -- which is
    # exactly the bug this dispatch fixes (a PG failover would otherwise not auto-retry).
    assert is_source_transient_error(failover) is False
    assert is_source_transient_error(failover, SourceType.MYSQL) is False
    # A PG data error is NOT transient under PG dispatch.
    assert is_source_transient_error(_PgErr("23505", "dup key"), SourceType.POSTGRES) is False


def test_source_error_hint_is_worded_for_the_source_engine() -> None:
    from dsql_migrator.core.introspector import (
        SOURCE_CONNECTION_LOST_HINT_TEMPLATE,
        source_error_hint,
    )
    from dsql_migrator.core.models import SourceType

    # PostgreSQL: the dropped-connection hint names PostgreSQL, not MySQL.
    pg_hint = source_error_hint(_PgErr("08006", "connection failure"), SourceType.POSTGRES)
    assert pg_hint is not None
    assert "PostgreSQL" in pg_hint and "MySQL" not in pg_hint
    assert "idempotent" in pg_hint.lower()
    # PostgreSQL too-many-connections (53300) gets the connection-limit hint, PG-worded.
    pg_toomany = source_error_hint(
        _PgErr("53300", "too many clients already"), SourceType.POSTGRES
    )
    assert pg_toomany is not None
    assert "PostgreSQL" in pg_toomany and "connection" in pg_toomany.lower()
    # The template rendered for MySQL is unchanged and the default dispatch still
    # words the hint for MySQL.
    assert SOURCE_CONNECTION_LOST_HINT_TEMPLATE.format(engine="MySQL").startswith(
        "The source MySQL connection dropped"
    )
    mysql_hint = source_error_hint(_pymysql_operational(2013, "Lost connection"))
    assert mysql_hint is not None and "MySQL" in mysql_hint and "PostgreSQL" not in mysql_hint


def test_single_database_mode_qualifies_the_fk_parent_with_the_database() -> None:
    """The FK PARENT must be qualified together with the child, or FKs break.

    Single-DB mode reflects with ``schema=None``, and SQLAlchemy's MySQL dialect leaves
    ``referred_schema`` empty for a same-database FK -- so the parent arrives BARE while
    the child is qualified. Every consumer then resolves that parent through the target's
    default search_path (``"$user", public``): the orphan pre-gate raises 42P01 and the
    foreign key is SKIPPED, or -- on a cluster still holding tables from an earlier
    bare-name run -- it silently binds a stale ``public.customers`` and enforces
    referential integrity against dead data.
    """
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        None: {
            "tables": {
                "orders": {
                    "foreign_keys": [
                        {
                            "name": "fk_cust",
                            "constrained_columns": ["customer_id"],
                            # Same-database FK: MySQL reports no referred_schema.
                            "referred_table": "customers",
                            "referred_columns": ["id"],
                        }
                    ]
                },
                "customers": {},
            },
            "views": {},
        }
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), "shop",
        dialect=dialect_for(SourceType.MYSQL),
    )
    orders = next(t for t in inventory.tables if t.name == "shop.orders")
    assert orders.foreign_keys[0].referenced_table == "shop.customers"


def test_single_database_mode_leaves_a_cross_schema_fk_parent_alone() -> None:
    # A parent that already carries its own schema must NOT be re-prefixed
    # (shop.billing.customers would be nonsense).
    from dsql_migrator.core.introspector import _assemble_inventory

    catalog = {
        None: {
            "tables": {
                "orders": {
                    "foreign_keys": [
                        {
                            "name": "fk_cust",
                            "constrained_columns": ["customer_id"],
                            "referred_schema": "billing",
                            "referred_table": "customers",
                            "referred_columns": ["id"],
                        }
                    ]
                },
            },
            "views": {},
        }
    }
    inventory = _assemble_inventory(
        _FakeInspector(catalog), _NonMysqlConnection(), "shop",
        dialect=dialect_for(SourceType.MYSQL),
    )
    orders = next(t for t in inventory.tables if t.name == "shop.orders")
    assert orders.foreign_keys[0].referenced_table == "billing.customers"


def test_pg_routine_definition_matches_the_signature_bearing_name() -> None:
    """R-2: v0.1.493 put the identity ARGUMENTS into a routine's inventory name so overloads
    are distinguishable, but the definition lookup still matched ``proname = :name`` -- so
    ``order_count()`` could never match and EVERY PostgreSQL routine's body came back empty,
    with the caller blaming a dropped object or a missing privilege. Splitting on "." was
    wrong for a second reason: a schema-qualified ARGUMENT type has three parts."""
    from dsql_migrator.core.introspector import _pg_object_definition
    from dsql_migrator.core.models import ObjectType

    asked: list[dict] = []

    class _Row:
        def __init__(self, value):
            self._value = value

        def __getitem__(self, index):
            return self._value

    class _Result:
        def __init__(self, value):
            self._value = value

        def first(self):
            return _Row(self._value) if self._value else None

    class _Conn:
        """Answers only when the bound parameter is one of the four real renderings."""

        def execute(self, statement, parameters=None):  # noqa: ANN001, ANN201
            params = parameters or {}
            asked.append(params)
            known = {
                "order_count",
                "app.order_count",
                "order_count()",
                "app.order_count()",
            }
            return _Result(
                "CREATE FUNCTION app.order_count() ..."
                if params.get("full") in known
                else None
            )

    for name in ("app.order_count()", "order_count()", "app.order_count"):
        assert _pg_object_definition(_Conn(), name, ObjectType.FUNCTION), name
    # The whole string is bound -- never a dot-split fragment, which is what broke a
    # schema-qualified argument type.
    assert all("name" not in p for p in asked)
    assert asked[0]["full"] == "app.order_count()"


def test_postgres_introspection_reads_a_materialized_views_defining_query() -> None:
    """The matview arrived as a bare name, so the UNSUPPORTED finding had no query to quote.

    ``extra_relations`` captured only ``relname``/``relkind``, leaving ``ViewDef.definition``
    at "" -- yet ``pg_get_viewdef`` is one column in the same catalog scan, and without it
    "reimplement it as a plain table" names nothing to reimplement from. A foreign table
    correctly has no definition (its shape is an external server, not a query).
    """
    from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect

    class _Dialect:
        name = "postgresql"

    class _Result:
        def __init__(self, rows: list) -> None:
            self._rows = rows

        def mappings(self) -> list:
            return self._rows

    class _Connection:
        """Answers the catalog query, and records the SQL the dialect asked for."""

        dialect = _Dialect()

        def __init__(self) -> None:
            self.sql = ""

        def execute(self, statement: object, params: dict) -> _Result:
            self.sql = str(statement)
            assert params == {"nsp": "ecommerce"}, params
            # What the real catalog returns: the matview gets a viewdef, the foreign
            # table gets NULL (it has no defining query).
            return _Result(
                [
                    {
                        "name": "mv_monthly_revenue",
                        "relkind": "m",
                        "defn": " SELECT sum(total_amount) AS total_revenue\n"
                        "   FROM ecommerce.orders;",
                    },
                    {"name": "ext_customers", "relkind": "f", "defn": None},
                ]
            )

    connection = _Connection()
    relations = PostgresSourceDialect().extra_relations(connection, "ecommerce")

    assert "pg_get_viewdef" in connection.sql, connection.sql
    by_name = {v.name: v for v in relations}
    matview = by_name["mv_monthly_revenue"]
    assert matview.unsupported_kind == "materialized view"
    assert "sum(total_amount) AS total_revenue" in matview.definition
    # A NULL viewdef must become "", never the string "None" (which would be quoted
    # verbatim into the finding as if it were the query).
    foreign = by_name["ext_customers"]
    assert foreign.unsupported_kind == "foreign table"
    assert foreign.definition == "", foreign.definition


def test_postgres_introspection_keeps_the_generated_column_KIND() -> None:
    """Aurora DSQL supports STORED and REJECTS VIRTUAL, so the kind decides the outcome.

    ``attgenerated`` was read, tested against ``('s','v')`` and then collapsed into a
    boolean -- the same discard that ``identity_generation`` was added to fix. With both
    kinds looking identical, the converter treated the SUPPORTED one as unsupported.
    """
    from dsql_migrator.core.converter import pg_preserved_generated_columns
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.core.source_dialect.postgres import _pg_enrich_columns

    class _Result:
        def __init__(self, rows):
            self._rows = rows

        def mappings(self):
            return self._rows

    class _Connection:
        """Answers the enrich query with what the real catalog returns."""

        def execute(self, statement, params):  # noqa: ANN001, ANN201
            assert params["nsp"] == "ecommerce", params
            return _Result(
                [
                    {"col": "id", "typ": "bigint", "gen": "", "ident": ""},
                    {
                        "col": "stored_col",
                        "typ": "numeric(12,2)",
                        "gen": "s",
                        "ident": "",
                        "gen_expr": "((quantity)::numeric * unit_price)",
                    },
                    {
                        "col": "virtual_col",
                        "typ": "integer",
                        "gen": "v",
                        "ident": "",
                        "gen_expr": "(quantity + 1)",
                    },
                ]
            )

    table = TableDef(
        name="ecommerce.order_items",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="stored_col", mysql_type="numeric"),
            ColumnDef(name="virtual_col", mysql_type="integer"),
        ],
        primary_key=["id"],
    )
    _pg_enrich_columns(_Connection(), "ecommerce", [table])

    by_name = {c.name: c for c in table.columns}
    assert by_name["stored_col"].generated_kind == "STORED"
    assert by_name["virtual_col"].generated_kind == "VIRTUAL"
    assert by_name["id"].generated_kind is None
    assert by_name["stored_col"].generated_expression == (
        "((quantity)::numeric * unit_price)"
    )
    # ... and the kind is what decides preservation: only STORED survives.
    assert [c.name for c in pg_preserved_generated_columns(table)] == ["stored_col"]


def test_postgres_introspection_keeps_the_user_defined_TYPE_KIND_and_enum_labels() -> None:
    """`format_type` returns only a user-defined type's NAME, which is why every message
    about `ecommerce.order_status` had to hedge across enum / composite / domain.

    `pg_type.typtype` and `pg_enum` were never read, so the tool could not say "enum", could
    not show the labels the operator needs to remodel the column, and reported a DOMAIN as
    unsupported even though Aurora DSQL supports CREATE DOMAIN.
    """
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.core.source_dialect.postgres import _pg_enrich_columns

    class _Result:
        def __init__(self, rows):
            self._rows = rows

        def mappings(self):
            return self._rows

    class _Connection:
        def execute(self, statement, params):  # noqa: ANN001, ANN201
            self.sql = str(statement)
            return _Result(
                [
                    {"col": "id", "typ": "bigint", "gen": "", "ident": ""},
                    {
                        "col": "status",
                        "typ": "ecommerce.order_status",
                        "gen": "",
                        "ident": "",
                        "typkind": "e",
                        "enum_labels": ["pending", "shipped", "cancelled"],
                    },
                    {
                        "col": "addr",
                        "typ": "ecommerce.addr_type",
                        "gen": "",
                        "ident": "",
                        "typkind": "c",
                    },
                    {
                        "col": "email",
                        "typ": "ecommerce.email_address",
                        "gen": "",
                        "ident": "",
                        "typkind": "d",
                        "base_typ": "text",
                    },
                    {"col": "note", "typ": "text", "gen": "", "ident": "", "typkind": None},
                ]
            )

    connection = _Connection()
    table = TableDef(
        name="ecommerce.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="status", mysql_type="x"),
            ColumnDef(name="addr", mysql_type="x"),
            ColumnDef(name="email", mysql_type="x"),
            ColumnDef(name="note", mysql_type="x"),
        ],
        primary_key=["id"],
    )
    _pg_enrich_columns(connection, "ecommerce", [table])

    by_name = {c.name: c for c in table.columns}
    assert by_name["status"].type_kind == "enum"
    # The ORDER is the type's own sort order, not alphabetical -- it is what ORDER BY on an
    # enum column follows, so it must survive introspection unsorted.
    assert by_name["status"].enum_labels == ("pending", "shipped", "cancelled")
    assert by_name["addr"].type_kind == "composite"
    assert by_name["addr"].enum_labels == ()
    assert by_name["email"].type_kind == "domain"
    assert by_name["email"].base_type == "text"
    # A BUILT-IN type carries no kind, so the user-defined-type wording cannot leak onto it.
    # The query NULLIFs typtype='b' for exactly this reason -- passing 'b' through would put
    # "(a user-defined b type)" next to every ordinary column in the finding.
    assert by_name["note"].type_kind is None
    assert "NULLIF(t.typtype, 'b')" in connection.sql, connection.sql


def test_a_domains_base_type_is_read_with_the_domains_own_modifier() -> None:
    """v0.1.593 step 4 review: a domain-typed column's ``atttypmod`` is always -1 (the
    modifier is the domain's, ``pg_type.typtypmod``, as information_schema's
    _pg_truetypmod and the CDC probe read it), so ``format_type(typbasetype, atttypmod)``
    gave a domain over varchar(20) the base ``character varying``. Its key was then sized
    as unbounded: a false "about 1025 bytes" note on Schema Conversion, and the column
    refused as a composite key's leader."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
    from dsql_migrator.core.source_dialect.postgres import _pg_enrich_columns
    from dsql_migrator.ui.schema_conversion_apply import composite_leading_candidates

    class _Result:
        def __init__(self, rows):
            self._rows = rows

        def mappings(self):
            return self._rows

    class _Connection:
        def execute(self, statement, params):  # noqa: ANN001, ANN201
            self.sql = " ".join(str(statement).split())
            # What PostgreSQL returns for the query as written: format_type over the
            # domain's typtypmod spells the base type's length.
            return _Result(
                [
                    {"col": "id", "typ": "bigint", "gen": "", "ident": ""},
                    {"col": "code", "typ": "app.code", "gen": "", "ident": "",
                     "typkind": "d", "base_typ": "character varying(20)"},
                    {"col": "tenant", "typ": "app.tenant", "gen": "", "ident": "",
                     "typkind": "d", "base_typ": "character varying(20)"},
                ]
            )

    connection = _Connection()
    keyed = TableDef(
        name="app.t",
        columns=[ColumnDef(name="code", mysql_type="x", nullable=False),
                 ColumnDef(name="v", mysql_type="bigint")],
        primary_key=["code"],
    )
    _pg_enrich_columns(connection, "app", [keyed])
    # v0.1.594: the base is read through a domain chain (test_v594_domains_varchar), each
    # level with the domain's own modifier, and the deepest level's is what format_type
    # spells the base with.
    assert "SELECT t.typbasetype, t.typtypmod, 1," in connection.sql, connection.sql
    assert "SELECT d.typbasetype, d.typtypmod, chain.depth + 1," in connection.sql
    assert "format_type(base_oid, typmod) AS base_typ" in connection.sql
    assert "atttypmod" not in connection.sql.split("LEFT JOIN LATERAL", 1)[1].split(
        ") dom ON true", 1
    )[0]
    assert "format_type(t.typbasetype, a.atttypmod)" not in connection.sql
    assert keyed.columns[0].base_type == "character varying(20)"
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(keyed)
    assert not any("1024" in w.message for w in result.warnings), result.warnings

    by_id = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                 ColumnDef(name="tenant", mysql_type="x", nullable=False)],
        primary_key=["id"],
    )
    _pg_enrich_columns(connection, "app", [by_id])
    assert composite_leading_candidates(by_id, is_postgres=True) == ["tenant"]


def test_a_pending_rollback_error_is_judged_by_the_disconnect_behind_it():
    # SQLAlchemy raises PendingRollbackError on a connection an earlier disconnect
    # invalidated; it is transient exactly when that earlier error was.
    from sqlalchemy.exc import PendingRollbackError

    from dsql_migrator.core.introspector import is_source_transient_error

    after_drop = PendingRollbackError("Can't reconnect until invalid transaction is rolled back.")
    after_drop.__context__ = _pymysql_operational(2013, "Lost connection to MySQL server during query")
    assert is_source_transient_error(after_drop) is True
    after_bad_sql = PendingRollbackError("Can't reconnect until invalid transaction is rolled back.")
    after_bad_sql.__context__ = _pymysql_operational(1054, "Unknown column 'x'")
    assert is_source_transient_error(after_bad_sql) is False
    # Only PendingRollbackError looks behind itself: any other error with a transient
    # context stays non-transient (a data error raised while handling a drop).
    other = ValueError("bad value")
    other.__context__ = _pymysql_operational(2013, "Lost connection")
    assert is_source_transient_error(other) is False


def test_mysql8_text_expression_default_flows_from_information_schema_to_target_default() -> None:
    """End to end over the live I_S shape (Aurora MySQL 8.0.42: DEFAULT ('none') on a
    MEDIUMTEXT reports COLUMN_DEFAULT _utf8mb4\\'none\\' + DEFAULT_GENERATED): the target
    column keeps the DEFAULT instead of losing it (a NOT NULL TEXT column then rejected
    every insert that omitted it)."""
    from dsql_migrator.core.converter import SchemaConverter

    tables = [TableDef(name="t", columns=[ColumnDef(name="id", mysql_type="int", nullable=False),
                                          ColumnDef(name="bio", mysql_type="mediumtext", nullable=False)],
                       primary_key=["id"])]
    rows = [("t", "id", None, "", "int", None),
            ("t", "bio", "utf8mb4_0900_ai_ci", "DEFAULT_GENERATED", "mediumtext", "_utf8mb4\\'none\\'")]
    enrich_columns(_FakeConnection(rows), "app", tables)
    bio = next(c for c in tables[0].columns if c.name == "bio")
    assert bio.default_is_expression is True and bio.default == "_utf8mb4\\'none\\'"
    result = SchemaConverter().convert_table(tables[0])
    assert '"bio" TEXT NOT NULL DEFAULT \'none\'' in result.target_ddl, result.target_ddl
    assert not [w for w in result.warnings if "bio" in w.message and "no Aurora DSQL equivalent" in w.message]


def test_enrich_columns_restores_a_binary_default_information_schema_cut_short() -> None:
    """Review round 4 (live MySQL 8.0.42): information_schema hex-encodes a BINARY/VARBINARY
    default only up to its first 0x00 byte -- VARBINARY 0x610062 reads "0x61", BINARY(4)
    0x61006200 reads "0x61" -- so the converter silently emitted 1 byte or zero padding.
    SHOW CREATE TABLE prints the full value (hex, or a quoted string with escapes); it is
    read once per table that has such a default, and only an EXTENSION of what
    information_schema reported is trusted."""
    from dsql_migrator.core.introspector import enrich_columns

    create = (
        "CREATE TABLE `t` (\n"
        "  `id` bigint NOT NULL,\n"
        "  `vb` varbinary(8) NOT NULL DEFAULT 'a\\0b',\n"
        "  `bn` binary(4) DEFAULT 0x61006200,\n"
        "  `full` binary(2) DEFAULT 0x0A0B,\n"
        "  `odd` varbinary(4) DEFAULT 0xFF00,\n"
        "  `lie` varbinary(4) DEFAULT 0x7700,\n"
        "  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"
    )

    class _Conn:
        def __init__(self):
            self.executed = []

        def execute(self, statement, parameters=None):
            sql = str(statement)
            self.executed.append(sql)
            if sql.startswith("SHOW CREATE TABLE"):
                class _R:
                    def first(self_inner):
                        return ("t", create)
                return _R()
            return _FakeResult([
                ("t", "id", None, "", "bigint", None),
                ("t", "vb", None, "", "varbinary(8)", "0x61"),
                ("t", "bn", None, "", "binary(4)", "0x61"),
                ("t", "full", None, "", "binary(2)", "0x0A0B"),
                ("t", "odd", None, "", "varbinary(4)", "0x"),
                ("t", "lie", None, "", "varbinary(4)", "0x01"),  # SHOW CREATE disagrees: distrust
            ])

    names = ("id", "vb", "bn", "full", "odd", "lie")
    tables = [TableDef(name="t", columns=[ColumnDef(name=n, mysql_type="x") for n in names])]
    conn = _Conn()
    enrich_columns(conn, "app", tables)
    got = {c.name: c.default for c in tables[0].columns}
    assert got["vb"] == "x'610062'"
    assert got["bn"] == "x'61006200'"
    assert got["full"] == "0x0A0B"  # already exact: kept as reported
    assert got["odd"] == "x'FF00'"
    assert got["lie"] == "0x01"
    assert [s for s in conn.executed if s.startswith("SHOW CREATE")] == ["SHOW CREATE TABLE `app`.`t`"]

    # no binary default that could be cut -> no extra statement at all
    plain = [TableDef(name="t", columns=[ColumnDef(name="full", mysql_type="x")])]

    class _Plain(_Conn):
        def execute(self, statement, parameters=None):
            self.executed.append(str(statement))
            return _FakeResult([("t", "full", None, "", "binary(2)", "0x0A0B")])

    quiet = _Plain()
    enrich_columns(quiet, "app", plain)
    assert not [s for s in quiet.executed if s.startswith("SHOW CREATE")]

    # a failing SHOW CREATE keeps the reported value
    class _Fails(_Conn):
        def execute(self, statement, parameters=None):
            if str(statement).startswith("SHOW CREATE"):
                raise RuntimeError("denied")
            return super().execute(statement, parameters)

    kept = [TableDef(name="t", columns=[ColumnDef(name=n, mysql_type="x") for n in names])]
    enrich_columns(_Fails(), "app", kept)
    assert {c.name: c.default for c in kept[0].columns}["vb"] == "0x61"



def test_binary_default_restore_handles_odd_names_quoting_modes_and_line_separators() -> None:
    """Review round 5: a hyphenated database (quoted by doubling backticks, not refused),
    ANSI_QUOTES / unquoted SHOW CREATE output, a form feed inside the literal (no
    splitlines()), MySQL 5.7 raw-byte defaults (never restored -- its SHOW CREATE turns
    invalid utf8 into '?'), and a lost connection (propagated, not swallowed)."""
    import pytest

    from dsql_migrator.core.introspector import _restore_cut_binary_defaults

    class _Conn:
        def __init__(self, create, fail=None):
            self.create, self.fail, self.executed, self.invalidated = create, fail, [], False

        def execute(self, statement, parameters=None):
            self.executed.append(str(statement))
            if self.fail is not None:
                raise self.fail

            class _R:
                def first(inner):
                    return ("t", self.create)
            return _R()

    def table(default, mysql_type="varbinary(8)", name="vb"):
        return TableDef(name="t", columns=[ColumnDef(name=name, mysql_type=mysql_type, default=default)])

    t1 = table("0x01")
    conn = _Conn('CREATE TABLE "t" (\n  "vb" varbinary(8) DEFAULT 0x0100\n)')
    _restore_cut_binary_defaults(conn, "my-app", [t1])
    assert conn.executed == ["SHOW CREATE TABLE `my-app`.`t`"]
    assert t1.columns[0].default == "x'0100'"
    t2 = table("0x01")
    _restore_cut_binary_defaults(_Conn("CREATE TABLE t (\n  vb varbinary(8) DEFAULT 0x01000C\n)"), "app", [t2])
    assert t2.columns[0].default == "x'01000C'"
    t3 = table("0x01")
    _restore_cut_binary_defaults(_Conn("CREATE TABLE `t` (\n  `vb` varbinary(8) DEFAULT '\x01\\0\x0c'\n)"), "app", [t3])
    assert t3.columns[0].default == "x'01000C'"
    t4 = table("caf\u00e9")  # MySQL 5.7 raw bytes: never restored
    quiet = _Conn("CREATE TABLE `t` (\n  `vb` varbinary(8) DEFAULT 'caf?'\n)")
    _restore_cut_binary_defaults(quiet, "app", [t4])
    assert t4.columns[0].default == "caf\u00e9" and not quiet.executed
    lost = _Conn("", fail=ConnectionError("Lost connection to MySQL server during query"))
    lost.invalidated = True
    with pytest.raises(ConnectionError):
        _restore_cut_binary_defaults(lost, "app", [table("0x01")])
    denied = _Conn("", fail=RuntimeError("(1142) SELECT command denied"))
    t5 = table("0x01")
    _restore_cut_binary_defaults(denied, "app", [t5])
    assert t5.columns[0].default == "0x01"


def test_introspection_reports_each_table_and_reads_in_autocommit() -> None:
    """One implicit transaction held a PostgreSQL source's view share locks (and a MySQL
    source's metadata locks) until the whole read ended; a long read was also one silent
    span the 900 s watchdog reaped."""
    levels: list[str] = []
    calls: list[tuple[int, int]] = []
    factory = _sqlite_factory()
    engine = factory(SourceConnectionConfig(host="x", database=None))

    @event.listens_for(engine, "before_cursor_execute")
    def _isolation(conn, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        levels.append(conn.get_execution_options().get("isolation_level"))

    introspector = SourceIntrospector(engine_factory=lambda _c: engine)
    inventory = introspector.introspect(
        SourceConnectionConfig(host="x", database=None),
        progress=lambda read, total: calls.append((read, total)),
    )
    assert {t.name.split(".")[-1] for t in inventory.tables} == {"customers", "orders"}
    assert (1, 2) in calls and (2, 2) in calls
    assert levels and set(levels) == {"AUTOCOMMIT"}


def test_a_lock_another_session_holds_fails_fast_with_what_to_do() -> None:
    import pytest

    from dsql_migrator.core.introspector import SourceLockTimeoutError, _is_lock_timeout

    class _PgLock(Exception):
        sqlstate = "55P03"

    class _Wrapped(Exception):
        def __init__(self, orig):
            super().__init__("wrapped")
            self.orig = orig

    assert _is_lock_timeout(_Wrapped(_PgLock()))
    assert _is_lock_timeout(_Wrapped(Exception(1205, "Lock wait timeout exceeded")))
    assert not _is_lock_timeout(_Wrapped(Exception(1146, "no such table")))

    factory = _sqlite_factory()
    engine = factory(SourceConnectionConfig(host="x", database=None))

    @event.listens_for(engine, "before_cursor_execute")
    def _locked(conn, cursor, statement, parameters, context, executemany):  # noqa: ANN001
        if "orders" in statement:
            raise _Wrapped(_PgLock())

    with pytest.raises(SourceLockTimeoutError, match="another session holds a lock"):
        SourceIntrospector(engine_factory=lambda _c: engine).introspect(
            SourceConnectionConfig(host="x", database=None)
        )


def test_a_relation_gone_during_the_read_is_looked_for_again_then_reported(monkeypatch) -> None:
    """Skipped silently, a table replaced mid-read (DROP + CREATE AS, a rename swap) left
    the whole migration without it; a view gone the same way read as 'unreadable'."""
    from sqlalchemy.engine.reflection import Inspector
    from sqlalchemy.exc import NoSuchTableError

    calls: dict[str, int] = {}
    real_columns = Inspector.get_columns
    real_view = Inspector.get_view_definition

    def get_columns(self, table_name, schema=None, **kw):
        calls[table_name] = calls.get(table_name, 0) + 1
        if table_name == "orders" and calls[table_name] == 1:
            raise NoSuchTableError(table_name)  # mid-replace: back on the second look
        if table_name == "customers":
            raise NoSuchTableError(table_name)  # dropped for good
        return real_columns(self, table_name, schema=schema, **kw)

    def get_view_definition(self, view_name, schema=None, **kw):
        raise NoSuchTableError(view_name)

    monkeypatch.setattr(Inspector, "get_columns", get_columns)
    monkeypatch.setattr(Inspector, "get_view_definition", get_view_definition)
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    inventory = introspector.introspect(_source_config())
    names = {t.name.split(".")[-1] for t in inventory.tables}
    assert "orders" in names and "customers" not in names
    assert not inventory.views  # not an "unreadable" view
    gone = {n.split(".")[-1] for n in introspector.last_vanished}
    assert gone == {"customers", "active_orders"}
    monkeypatch.setattr(Inspector, "get_view_definition", real_view)


def test_evaluation_names_what_disappeared_during_the_read() -> None:
    from dsql_migrator.core.assessor import catalog_changed_items

    (item,) = catalog_changed_items(["shop.daily_summary"])
    assert item.rule_id == "CATALOG_CHANGED_DURING_READ" and "shop.daily_summary" in item.risk
    assert catalog_changed_items([]) == []


def test_the_second_look_reads_a_relation_as_what_it_is_now(monkeypatch) -> None:
    """A table replaced by a same-named view was re-read as a TABLE beside the view (a
    phantom no-PK table and a false name collision); a partition dropped by retention was
    reported as a lost table though partitions never migrate on their own."""
    from sqlalchemy.engine.reflection import Inspector
    from sqlalchemy.exc import NoSuchTableError

    from dsql_migrator.core.source_dialect.base import SourceDialect

    real_columns = Inspector.get_columns
    real_tables = Inspector.get_table_names
    real_views = Inspector.get_view_names
    real_view_def = Inspector.get_view_definition
    listings = {"tables": 0, "views": 0}

    def get_columns(self, table_name, schema=None, **kw):
        if table_name in ("orders", "customers"):
            raise NoSuchTableError(table_name)
        return real_columns(self, table_name, schema=schema, **kw)

    def get_table_names(self, schema=None, **kw):
        listings["tables"] += 1
        names = real_tables(self, schema=schema, **kw)
        # The second listing: orders is a view now, customers is gone.
        return names if listings["tables"] == 1 else [n for n in names if n not in ("orders", "customers")]

    def get_view_names(self, schema=None, **kw):
        listings["views"] += 1
        names = real_views(self, schema=schema, **kw)
        return names if listings["views"] == 1 else [*names, "orders"]

    def get_view_definition(self, view_name, schema=None, **kw):
        if view_name == "orders":
            return "SELECT 1 AS id"
        return real_view_def(self, view_name, schema=schema, **kw)

    monkeypatch.setattr(Inspector, "get_columns", get_columns)
    monkeypatch.setattr(Inspector, "get_table_names", get_table_names)
    monkeypatch.setattr(Inspector, "get_view_names", get_view_names)
    monkeypatch.setattr(Inspector, "get_view_definition", get_view_definition)
    monkeypatch.setattr(SourceDialect, "partition_children", lambda self, c, s: {"customers"})
    introspector = SourceIntrospector(engine_factory=_sqlite_factory())
    inventory = introspector.introspect(_source_config())
    assert "orders" not in {t.name.split(".")[-1] for t in inventory.tables}
    assert "orders" in {v.name.split(".")[-1] for v in inventory.views}
    # customers was a partition child: no "disappeared" item for it.
    assert introspector.last_vanished == []


def test_a_target_refresh_keeps_the_catalog_changed_item_and_a_source_reread_replaces_it() -> None:
    """Generate, the target refresh and every restore went through with_refreshed_catalogs,
    which dropped the item: the table stayed out of the migration with no word."""
    from dsql_migrator.core.assessor import catalog_changed_items
    from dsql_migrator.core.models import AssessmentReport, SourceInventory, TargetInventory
    from dsql_migrator.ui.evaluation import EvaluationResult, with_refreshed_catalogs

    inventory = SourceInventory(tables=[])
    result = EvaluationResult(
        inventory=inventory,
        assessment=AssessmentReport.from_items(catalog_changed_items(["shop.daily"])),
        target_inventory=TargetInventory(schemas=[]),
        target_conflicts=[],
    )

    def changed(r):
        return [i.risk for i in r.assessment.items if i.rule_id == "CATALOG_CHANGED_DURING_READ"]

    kept = with_refreshed_catalogs(result, inventory=inventory, target_inventory=TargetInventory(schemas=[]), target_endpoint=None)
    assert changed(kept) and "shop.daily" in changed(kept)[0]
    reread = with_refreshed_catalogs(
        result, inventory=SourceInventory(tables=[]), target_inventory=TargetInventory(schemas=[]),
        target_endpoint=None, vanished=["shop.weekly"],
    )
    assert len(changed(reread)) == 1 and "shop.weekly" in changed(reread)[0]
    clean = with_refreshed_catalogs(
        result, inventory=SourceInventory(tables=[]), target_inventory=TargetInventory(schemas=[]),
        target_endpoint=None, vanished=[],
    )
    assert changed(clean) == []
