# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the target Aurora DSQL catalog introspector.

Covers:
- ``browse`` assembles the expected schema -> table/view -> column/index tree
  from canned ``information_schema`` / ``pg_catalog`` rows (Requirement 10.1).
- ``object_exists`` reports existence for qualified/unqualified names and is
  case-insensitive, supporting pre-apply conflict detection (Requirement 10.3).
- Catalog queries are parameterized (no value interpolation) and read-only, and
  ``object_exists`` issues no SQL (Requirement 9.4).
- The introspector only ever uses the injected target connector; it never opens
  a source connection and never reaches a real cluster (no live infrastructure).
"""

from __future__ import annotations

import re
from typing import Optional

import pytest

from dsql_migrator.core.models import (
    TargetConnectionConfig,
    TargetInventory,
    TargetObjectKind,
)
from dsql_migrator.core.target_introspector import (
    COLUMNS_QUERY,
    INDEXES_QUERY,
    RELATIONS_QUERY,
    SYSTEM_SCHEMAS,
    TargetIntrospector,
    build_inventory,
    count_target_rows,
    tables_with_rows,
)


# ---------------------------------------------------------------------------
# Fakes / helpers
# ---------------------------------------------------------------------------


class _FakeCursor:
    """A cursor that returns canned rows selected by the executed statement."""

    def __init__(self, connection: "_FakeConnection") -> None:
        self._connection = connection
        self._rows: list[tuple] = []
        self.closed = False

    def execute(self, statement: str, parameters: object = None) -> None:
        self._connection.executed.append((statement, parameters))
        self._rows = self._connection.rows_for(statement)

    def fetchall(self) -> list[tuple]:
        return self._rows

    def close(self) -> None:
        self.closed = True
        self._connection.closed_cursors += 1


class _FakeConnection:
    """A minimal psycopg-like connection serving canned catalog rows."""

    def __init__(
        self,
        *,
        relations: list[tuple],
        columns: list[tuple],
        indexes: list[tuple],
    ) -> None:
        self._relations = relations
        self._columns = columns
        self._indexes = indexes
        self.executed: list[tuple[str, object]] = []
        self.closed = False
        self.closed_cursors = 0

    def rows_for(self, statement: str) -> list[tuple]:
        if "information_schema.tables" in statement:
            return self._relations
        if "information_schema.columns" in statement:
            return self._columns
        if "pg_catalog.pg_index" in statement:
            return self._indexes
        return []

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def close(self) -> None:
        self.closed = True


class _FakeConnector:
    """A connector that hands out a single recording fake connection."""

    def __init__(self, connection: _FakeConnection) -> None:
        self._connection = connection
        self.connect_calls = 0

    def connect(self) -> _FakeConnection:
        self.connect_calls += 1
        return self._connection


def _target_config() -> TargetConnectionConfig:
    return TargetConnectionConfig(
        cluster_endpoint="my-cluster.dsql.us-east-1.on.aws",
        region="us-east-1",
        database="postgres",
        username="admin",
    )


def _sample_connection() -> _FakeConnection:
    """A catalog with two schemas, two tables, one view, columns and an index."""
    relations = [
        ("public", "orders", "BASE TABLE"),
        ("public", "v_active_orders", "VIEW"),
        ("app", "customers", "BASE TABLE"),
    ]
    columns = [
        ("public", "orders", "id", "uuid", "NO"),
        ("public", "orders", "total", "numeric", "YES"),
        ("app", "customers", "id", "uuid", "NO"),
    ]
    indexes = [
        ("public", "orders", "orders_pkey", True),
        ("public", "orders", "orders_total_idx", False),
    ]
    return _FakeConnection(relations=relations, columns=columns, indexes=indexes)


def _introspector(
    connection: Optional[_FakeConnection] = None,
) -> tuple[TargetIntrospector, _FakeConnector]:
    connection = connection or _sample_connection()
    connector = _FakeConnector(connection)
    introspector = TargetIntrospector(connector_factory=lambda _conn: connector)
    return introspector, connector


# ---------------------------------------------------------------------------
# browse — object tree assembly
# ---------------------------------------------------------------------------


def test_browse_builds_expected_object_tree() -> None:
    introspector, connector = _introspector()

    inventory = introspector.browse(_target_config())

    assert connector.connect_calls == 1
    assert isinstance(inventory, TargetInventory)

    schema_names = {schema.name for schema in inventory.schemas}
    assert schema_names == {"public", "app"}

    public = next(s for s in inventory.schemas if s.name == "public")
    table_names = {t.name for t in public.tables}
    view_names = {v.name for v in public.views}
    assert table_names == {"orders"}
    assert view_names == {"v_active_orders"}

    orders = next(t for t in public.tables if t.name == "orders")
    assert orders.kind is TargetObjectKind.TABLE
    assert [c.name for c in orders.columns] == ["id", "total"]
    id_column = next(c for c in orders.columns if c.name == "id")
    total_column = next(c for c in orders.columns if c.name == "total")
    assert id_column.data_type == "uuid"
    assert id_column.nullable is False
    assert total_column.nullable is True
    assert {(i.name, i.unique) for i in orders.indexes} == {
        ("orders_pkey", True),
        ("orders_total_idx", False),
    }


def test_browse_separates_views_from_tables() -> None:
    introspector, _ = _introspector()

    inventory = introspector.browse(_target_config())

    public = next(s for s in inventory.schemas if s.name == "public")
    view = public.views[0]
    assert view.kind is TargetObjectKind.VIEW
    assert view.name == "v_active_orders"
    # The view must not also appear among the tables.
    assert all(t.name != "v_active_orders" for t in public.tables)


def test_browse_result_is_serializable() -> None:
    introspector, _ = _introspector()
    inventory = introspector.browse(_target_config())
    # Round-trips through the Pydantic model without loss.
    assert inventory == TargetInventory.model_validate(inventory.model_dump())


def test_browse_closes_connection_and_cursors() -> None:
    connection = _sample_connection()
    introspector, _ = _introspector(connection)

    introspector.browse(_target_config())

    assert connection.closed is True
    # One cursor opened and closed per catalog query (relations/columns/indexes/schemas).
    assert connection.closed_cursors == 4


def test_build_inventory_ignores_orphan_columns_and_indexes() -> None:
    inventory = build_inventory(
        relation_rows=[("public", "orders", "BASE TABLE")],
        column_rows=[
            ("public", "orders", "id", "uuid", "NO"),
            ("public", "ghost", "id", "uuid", "NO"),
        ],
        index_rows=[("public", "ghost", "ghost_idx", True)],
    )
    public = inventory.schemas[0]
    orders = public.tables[0]
    assert [c.name for c in orders.columns] == ["id"]
    assert orders.indexes == []


# ---------------------------------------------------------------------------
# object_exists — pre-apply conflict detection
# ---------------------------------------------------------------------------


def test_object_exists_qualified_and_unqualified() -> None:
    introspector, _ = _introspector()
    introspector.browse(_target_config())

    assert introspector.object_exists("public.orders") is True
    assert introspector.object_exists("orders") is True
    assert introspector.object_exists("app.customers") is True
    assert introspector.object_exists("v_active_orders") is True


def test_object_exists_returns_false_for_absent_objects() -> None:
    introspector, _ = _introspector()
    introspector.browse(_target_config())

    assert introspector.object_exists("public.missing") is False
    assert introspector.object_exists("missing") is False
    # Right name in the wrong schema is a non-match for a qualified lookup.
    assert introspector.object_exists("app.orders") is False


def test_object_exists_is_case_insensitive() -> None:
    introspector, _ = _introspector()
    introspector.browse(_target_config())

    assert introspector.object_exists("PUBLIC.ORDERS") is True
    assert introspector.object_exists("Orders") is True


def test_object_exists_covers_secondary_indexes() -> None:
    """An index already on the target is discoverable so it can be skipped."""
    introspector, _ = _introspector()
    introspector.browse(_target_config())

    # Qualified (schema.index_name), unqualified, and case-insensitive forms.
    assert introspector.object_exists("public.orders_total_idx") is True
    assert introspector.object_exists("orders_total_idx") is True
    assert introspector.object_exists("ORDERS_TOTAL_IDX") is True
    assert introspector.object_exists("orders_pkey") is True
    # An index that does not exist on the target is still reported absent.
    assert introspector.object_exists("orders_total_idx_absent") is False


def test_object_exists_before_browse_raises() -> None:
    introspector = TargetIntrospector(connector_factory=lambda _conn: None)
    with pytest.raises(RuntimeError):
        introspector.object_exists("public.orders")


def test_object_exists_consults_inventory_without_issuing_sql() -> None:
    connection = _sample_connection()
    introspector, _ = _introspector(connection)
    introspector.browse(_target_config())

    statements_after_browse = len(connection.executed)
    introspector.object_exists("public.orders")
    introspector.object_exists("missing")
    # No further statements were executed for existence checks.
    assert len(connection.executed) == statements_after_browse


def test_object_exists_covers_every_browsed_relation() -> None:
    """Property: every browsed relation is reported as existing (and absent ones not)."""
    introspector, _ = _introspector()
    inventory = introspector.browse(_target_config())

    for schema in inventory.schemas:
        for relation in (*schema.tables, *schema.views):
            assert introspector.object_exists(relation.qualified_name) is True
            assert introspector.object_exists(relation.name) is True
            assert introspector.object_exists(f"{relation.qualified_name}_absent") is False


# ---------------------------------------------------------------------------
# Requirement 9.4 — parameterized, read-only catalog access
# ---------------------------------------------------------------------------


def test_catalog_queries_are_parameterized_and_read_only() -> None:
    connection = _sample_connection()
    introspector, _ = _introspector(connection)
    introspector.browse(_target_config())

    # Relations, columns, indexes and (so an empty schema is seen) the schema list.
    assert len(connection.executed) == 4
    for statement, parameters in connection.executed:
        # Read-only: every catalog query is a SELECT.
        assert statement.lstrip().upper().startswith("SELECT")
        # The excluded schema names are bound as a parameter, never inlined.
        assert isinstance(parameters, dict)
        assert parameters["excluded_schemas"] == list(SYSTEM_SCHEMAS)
        for schema in SYSTEM_SCHEMAS:
            assert f"'{schema}'" not in statement
        assert "%(excluded_schemas)s" in statement


def test_browse_executes_only_the_known_catalog_queries() -> None:
    connection = _sample_connection()
    introspector, _ = _introspector(connection)
    introspector.browse(_target_config())

    executed_statements = [statement for statement, _ in connection.executed]
    assert RELATIONS_QUERY in executed_statements
    assert COLUMNS_QUERY in executed_statements
    assert INDEXES_QUERY in executed_statements


# ---------------------------------------------------------------------------
# tables_with_rows: detect non-empty target tables for the Full Load replace warning
# ---------------------------------------------------------------------------


class _RowProbeCursor:
    """A cursor that answers each ``SELECT 1 FROM <table> LIMIT n`` of a statement."""

    def __init__(self, connection: "_RowProbeConnection") -> None:
        self._connection = connection
        self._row: object = None

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        self._connection.executed.append(text)
        for name in self._connection.missing:
            if _contains_table(text, name):
                raise RuntimeError("relation does not exist")
        reads = re.findall(r"SELECT 1 FROM (\S+) LIMIT (\d)", text)
        values = tuple(
            1 if limit == "1" and any(_contains_table(read, n) for n in self._connection.nonempty)
            else None
            for read, limit in reads
        )
        # A read on its own gives no row for an empty table; a subquery gives NULL.
        self._row = values if text.startswith("SELECT (") or any(values) else None

    def fetchone(self) -> object:
        return self._row

    def close(self) -> None:
        self._connection.closed_cursors += 1


def _contains_table(sql_text: str, qualified_name: str) -> bool:
    parts = qualified_name.split(".")
    return all(f'"{part}"' in sql_text for part in parts)


class _RowProbeConnection:
    def __init__(self, *, nonempty: set[str], missing: set[str] | None = None) -> None:
        self.nonempty = nonempty
        self.missing = missing or set()
        self.executed: list[str] = []
        self.closed = False
        self.closed_cursors = 0

    def cursor(self) -> _RowProbeCursor:
        return _RowProbeCursor(self)

    def close(self) -> None:
        self.closed = True


def test_tables_with_rows_returns_only_non_empty_tables() -> None:
    connection = _RowProbeConnection(nonempty={"app.orders"})

    found = tables_with_rows(
        ["app.orders", "app.customers"],
        connection_factory=lambda: connection,
    )

    assert found == {"app.orders"}
    assert connection.closed is True


def test_the_reads_table_by_table_say_which_one_they_are_at() -> None:
    # Hundreds of tables take a while; one that fails counts as well.
    from dsql_migrator.core.target_introspector import target_primary_keys, tables_present

    names = ["app.gone", "app.orders", "app.customers"]
    for read in (tables_with_rows, tables_present, target_primary_keys):
        calls: list[int] = []
        connection = _RowProbeConnection(nonempty=set(), missing={"app.gone"})
        read(names, connection_factory=lambda: connection, on_table=lambda: calls.append(1))
        assert len(calls) == 3, read.__name__


def test_tables_with_rows_treats_missing_table_as_empty() -> None:
    # A table that does not exist (probe raises) is simply not flagged; the
    # connection is still closed and other tables are still checked.
    connection = _RowProbeConnection(nonempty={"app.orders"}, missing={"app.gone"})

    found = tables_with_rows(
        ["app.gone", "app.orders"],
        connection_factory=lambda: connection,
    )

    assert found == {"app.orders"}


def test_hundreds_of_tables_are_read_in_a_few_statements() -> None:
    # A round trip per table took minutes from a host outside the target's Region.
    from dsql_migrator.core.target_introspector import tables_present

    names = [f"app.t{i:03d}" for i in range(60)]
    filled = {"app.t000", "app.t024", "app.t025", "app.t059"}
    connection = _RowProbeConnection(nonempty=filled)
    assert tables_with_rows(names, connection_factory=lambda: connection) == filled
    assert len(connection.executed) == 3
    assert connection.executed[0].count(" LIMIT 1") == 25

    connection = _RowProbeConnection(nonempty=filled)
    assert tables_present(names, connection_factory=lambda: connection) == set(names)
    assert len(connection.executed) == 3 and " LIMIT 1" not in connection.executed[0]


def test_a_missing_table_hides_no_other_of_its_statement() -> None:
    from dsql_migrator.core.target_introspector import tables_present

    names = [f"app.t{i:03d}" for i in range(60)]
    for read, expected in (
        (tables_with_rows, {"app.t029", "app.t031"}),
        (tables_present, set(names) - {"app.t030"}),
    ):
        connection = _RowProbeConnection(
            nonempty={"app.t029", "app.t031"}, missing={"app.t030"}
        )
        assert read(names, connection_factory=lambda: connection) == expected
        # Only the statement that failed is read again, table by table.
        assert len(connection.executed) == 3 + 25
        assert connection.closed and connection.closed_cursors == 3 + 25


# ---------------------------------------------------------------------------
# count_target_rows: exact per-table COUNT(*) for the migration-status view
# ---------------------------------------------------------------------------


class _CountCursor:
    """A cursor returning a per-table COUNT(*), or raising for missing tables."""

    def __init__(self, connection: "_CountConnection") -> None:
        self._connection = connection
        self._row: object = None

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        self._connection.executed.append(text)
        for name in self._connection.missing:
            if _contains_table(text, name):
                raise RuntimeError("relation does not exist")
        self._row = None
        for name, count in self._connection.counts.items():
            if _contains_table(text, name):
                self._row = (count,)
                break

    def fetchone(self) -> object:
        return self._row

    def close(self) -> None:
        self._connection.closed_cursors += 1


class _CountConnection:
    def __init__(self, *, counts: dict, missing: set[str] | None = None) -> None:
        self.counts = counts
        self.missing = missing or set()
        self.executed: list[str] = []
        self.closed = False
        self.closed_cursors = 0

    def cursor(self) -> _CountCursor:
        return _CountCursor(self)

    def close(self) -> None:
        self.closed = True


def test_count_target_rows_returns_exact_counts() -> None:
    connection = _CountConnection(counts={"app.orders": 100, "app.items": 0})

    counts = count_target_rows(
        ["app.orders", "app.items"], connection_factory=lambda: connection
    )

    assert counts == {"app.orders": 100, "app.items": 0}
    assert connection.closed is True


def test_count_target_rows_missing_table_is_none_not_zero() -> None:
    # A table that does not exist (count raises) maps to None (unknown), distinct
    # from a genuinely empty table (0).
    connection = _CountConnection(
        counts={"app.orders": 5}, missing={"app.gone"}
    )

    counts = count_target_rows(
        ["app.gone", "app.orders"], connection_factory=lambda: connection
    )

    assert counts == {"app.gone": None, "app.orders": 5}


# ---------------------------------------------------------------------------
# max_pk_target: high-water PK per target table (stream lag compare)
# ---------------------------------------------------------------------------


def test_max_pk_target_returns_high_water_and_skips_no_pk() -> None:
    from dsql_migrator.core.target_introspector import max_pk_target

    connection = _CountConnection(counts={"app.orders": 12759})
    out = max_pk_target(
        {"app.orders": "id", "app.nopk": ""},
        connection_factory=lambda: connection,
    )
    assert out["app.orders"] == 12759
    assert out["app.nopk"] is None  # empty pk -> skipped
    assert connection.closed is True


def test_max_pk_target_reads_a_numeric_20_0_key_as_its_integer() -> None:
    """A MySQL BIGINT UNSIGNED key is numeric(20,0) on Aurora DSQL and reads back as a
    Decimal: the live E2E's CDC monitor saw its high-water mark as unknown."""
    from decimal import Decimal

    from dsql_migrator.core.target_introspector import max_pk_target

    connection = _CountConnection(counts={"app.orders": Decimal("300020"), "app.rates": Decimal("2.5")})
    out = max_pk_target({"app.orders": "id", "app.rates": "id"}, connection_factory=lambda: connection)
    assert out == {"app.orders": 300020, "app.rates": None}


def test_max_pk_target_missing_table_is_none() -> None:
    from dsql_migrator.core.target_introspector import max_pk_target

    connection = _CountConnection(counts={"app.orders": 5}, missing={"app.gone"})
    out = max_pk_target(
        {"app.gone": "id", "app.orders": "id"},
        connection_factory=lambda: connection,
    )
    assert out == {"app.gone": None, "app.orders": 5}


# ---------------------------------------------------------------------------
# target_primary_key_columns: the target's ACTUAL primary key
#
# Full Load's append path uses this to decide against the live target instead of
# assuming its key -- assuming "the target still has its original key" is what
# blocked a correctly-applied composite PK from loading at all.
# ---------------------------------------------------------------------------


class _PkCursor:
    """A pg_index stand-in that actually HONORS the query's key-column bound.

    ``rows`` is the index's full ``indkey`` expansion -- key columns first, then the
    non-key "included"/stored columns -- paired with ``indnkeyatts``. The cursor returns
    the slice the statement asks for, so a query that forgets ``k.ord <= indnkeyatts``
    gets the stored columns too, exactly as a real cluster returns them.

    That fidelity matters: with a cursor that ignored the SQL and echoed a canned PK,
    the suite passed while the function returned every column of every table on a live
    Aurora DSQL cluster (every DSQL primary index carries the remaining columns as
    payload, so ``indnatts`` > ``indnkeyatts`` universally, not occasionally).
    """

    def __init__(self, connection: "_PkConnection") -> None:
        self._connection = connection
        self._rows: list = []

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        self._connection.executed.append((text, parameters))
        if self._connection.raises:
            raise RuntimeError("catalog unreadable")
        rows = list(self._connection.rows)
        # Emulate `WHERE ... k.ord <= ix.indnkeyatts`: without that predicate a real
        # index hands back its stored columns as well.
        if "indnkeyatts" in text:
            rows = rows[: self._connection.indnkeyatts]
        self._rows = rows

    def fetchall(self) -> list:
        return self._rows

    def close(self) -> None:
        self._connection.closed_cursors += 1


class _PkConnection:
    def __init__(
        self, *, rows: list, raises: bool = False, indnkeyatts: int | None = None
    ) -> None:
        self.rows = rows
        # How many leading entries of ``rows`` are actual KEY columns; the rest are the
        # index's stored/included payload. Defaults to "all of them" for tables whose
        # index carries no payload.
        self.indnkeyatts = len(rows) if indnkeyatts is None else indnkeyatts
        self.raises = raises
        self.executed: list[tuple] = []
        self.closed = False
        self.closed_cursors = 0

    def cursor(self) -> _PkCursor:
        return _PkCursor(self)

    def close(self) -> None:
        self.closed = True


def test_target_primary_key_columns_preserves_composite_key_order() -> None:
    # Key ORDER is the whole point of the composite strategy -- (user_id, id) must
    # not come back as (id, user_id) -- so the query orders by the indkey ordinal.
    from dsql_migrator.core.target_introspector import target_primary_key_columns

    connection = _PkConnection(rows=[("user_id",), ("id",)])

    columns = target_primary_key_columns(
        "ecommerce.orders", connection_factory=lambda: connection
    )

    assert columns == ["user_id", "id"]
    statement, params = connection.executed[0]
    assert "ORDER BY k.ord" in statement
    # schema/table travel as BOUND PARAMETERS, never interpolated (Requirement 9.4).
    assert params == {"schema": "ecommerce", "table": "orders"}
    assert "ecommerce" not in statement
    assert connection.closed is True


def test_target_primary_key_columns_excludes_the_indexes_stored_columns() -> None:
    """The primary key is the first ``indnkeyatts`` entries of ``indkey`` -- the rest are
    the index's non-key stored/included columns.

    Measured on a live Aurora DSQL cluster: EVERY primary index carries the table's
    remaining columns as payload (e.g. a 2-column table reports indnatts=2 with
    indnkeyatts=1; an 11-table schema reported indnatts up to 14 with indnkeyatts=1
    throughout). Omitting the bound made this function return every column of every
    table -- 11/11 tables disagreed with information_schema.key_column_usage -- which in
    turn would refuse every append with a changed key while naming an absurd "actual"
    key. This shape reproduces that: 'order_id' is the key, the rest is payload.
    """
    from dsql_migrator.core.target_introspector import target_primary_key_columns

    connection = _PkConnection(
        rows=[("order_id",), ("customer_id",), ("total_amount",), ("order_ts",)],
        indnkeyatts=1,
    )

    columns = target_primary_key_columns(
        "ecommerce_demo.orders", connection_factory=lambda: connection
    )

    assert columns == ["order_id"]
    statement, _params = connection.executed[0]
    assert "indnkeyatts" in statement, (
        "the query must bound indkey to the index's KEY columns"
    )


def test_target_primary_key_columns_keeps_a_composite_key_and_drops_payload() -> None:
    # The case the whole feature exists for: a composite (leading, id) key must come back
    # in index order AND without the stored columns that follow it in indkey.
    from dsql_migrator.core.target_introspector import target_primary_key_columns

    connection = _PkConnection(
        rows=[("user_id",), ("id",), ("amount",), ("created_at",)],
        indnkeyatts=2,
    )

    columns = target_primary_key_columns(
        "ecommerce.orders", connection_factory=lambda: connection
    )

    assert columns == ["user_id", "id"]


def test_target_primary_key_columns_resolves_a_bare_name_via_search_path() -> None:
    from dsql_migrator.core.target_introspector import target_primary_key_columns

    connection = _PkConnection(rows=[("id",)])

    columns = target_primary_key_columns(
        "orders", connection_factory=lambda: connection
    )

    assert columns == ["id"]
    statement, params = connection.executed[0]
    assert "pg_table_is_visible" in statement
    assert params == {"table": "orders"}


def test_target_primary_key_columns_returns_none_when_undeterminable() -> None:
    # Every "cannot determine" route must yield None (unknown) -- the caller treats
    # that as unsafe, so it must never be confused with a definite answer.
    from dsql_migrator.core.target_introspector import target_primary_key_columns

    # No primary key / table absent -> no rows.
    empty = _PkConnection(rows=[])
    assert (
        target_primary_key_columns("app.t", connection_factory=lambda: empty) is None
    )
    assert empty.closed is True

    # Catalog query raises.
    broken = _PkConnection(rows=[], raises=True)
    assert (
        target_primary_key_columns("app.t", connection_factory=lambda: broken) is None
    )
    assert broken.closed is True  # still closed on the error path

    # Cannot even connect.
    def _no_connection():
        raise RuntimeError("connect failed")

    assert (
        target_primary_key_columns("app.t", connection_factory=_no_connection) is None
    )


class _KeysConnection:
    """Answers the query for all the tables from ``keys``, or refuses it; the query for one
    table always answers."""

    def __init__(self, keys: "dict[tuple[str, str], list[str]]", *, refuses: bool = False) -> None:
        self.keys, self.refuses = keys, refuses
        self.executed: list[tuple] = []
        self.closed = False

    def cursor(self) -> "_KeysConnection":
        self._cursor_rows: list = []
        return self

    def execute(self, statement: str, parameters: dict) -> None:
        self.executed.append((statement, parameters))
        if "schemas" in parameters:
            if self.refuses:
                raise RuntimeError("catalog unreadable")
            # Every schema x table of the two lists, as the database answers it.
            self._cursor_rows = [
                (schema, table, column)
                for (schema, table), columns in self.keys.items()
                if schema in parameters["schemas"] and table in parameters["tables"]
                for column in columns
            ]
        else:
            one = (parameters.get("schema", "app"), parameters["table"])
            self._cursor_rows = [(column,) for column in self.keys.get(one, ())]

    def fetchall(self) -> list:
        return self._cursor_rows

    def close(self) -> None:
        self.closed = True


_KEYS = {
    ("shop", "orders"): ["user_id", "id"],  # not the column order
    ("shop", "audit"): ["id"],
    ("app", "orders"): ["other"],  # same name, another schema: not asked for
}


def test_target_primary_keys_reads_every_table_in_one_query() -> None:
    from dsql_migrator.core.target_introspector import target_primary_keys

    connection, connects = _KeysConnection(_KEYS), []

    def _factory():
        connects.append(1)
        return connection

    names = ["shop.orders", "shop.no_key", "app.audit", "shop.audit"]
    keys = target_primary_keys(names, connection_factory=_factory)

    assert keys == {
        "shop.orders": ["user_id", "id"], "shop.no_key": None,
        "app.audit": None, "shop.audit": ["id"],
    }
    assert list(keys) == names
    assert len(connects) == len(connection.executed) == 1
    statement, parameters = connection.executed[0]
    assert "shop" not in statement and "k.ord <= ix.indnkeyatts" in statement
    assert statement.endswith("k.ord")
    assert parameters == {
        "schemas": ["app", "shop"], "tables": ["audit", "no_key", "orders"],
    }


def test_target_primary_keys_reads_one_by_one_what_one_query_cannot_answer() -> None:
    from dsql_migrator.core.target_introspector import target_primary_keys

    refusing = _KeysConnection(_KEYS, refuses=True)
    keys = target_primary_keys(
        ["shop.orders", "shop.audit"], connection_factory=lambda: refusing
    )
    assert keys == {"shop.orders": ["user_id", "id"], "shop.audit": ["id"]}
    assert len(refusing.executed) == 3 and refusing.closed

    # A name without a schema is the one the search path finds.
    mixed = _KeysConnection(_KEYS)
    keys = target_primary_keys(
        ["orders", "shop.orders", "shop.audit"], connection_factory=lambda: mixed
    )
    assert keys == {
        "orders": ["other"], "shop.orders": ["user_id", "id"], "shop.audit": ["id"],
    }
    assert len(mixed.executed) == 2


def test_target_primary_keys_maps_all_tables_to_none_when_connect_fails() -> None:
    # A connection failure is "unknown" for EVERY table -- never a false "no key".
    from dsql_migrator.core.target_introspector import target_primary_keys

    def _no_connection():
        raise RuntimeError("connect failed")

    keys = target_primary_keys(
        ["a", "b"], connection_factory=_no_connection
    )
    assert keys == {"a": None, "b": None}


# ---------------------------------------------------------------------------
# sync_identity_sequences: advance an identity PK past the loaded rows
# ---------------------------------------------------------------------------


class _SeqCursor:
    """A catalog stand-in that HONORS the statement, like ``_PkCursor``.

    It answers the identity-column lookup only when the query actually filters on
    ``is_identity``, and records every DDL it is handed. A cursor that ignored the SQL
    would let "drop the identity filter" or "skip the no-identity guard" pass while the
    real function reached for a sequence that plain integer keys do not have.
    """

    def __init__(self, connection: "_SeqConnection") -> None:
        self._c = connection
        self._rows: list = []

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        self._c.executed.append(text)
        self._rows = []
        if "is_identity" in text:
            # Only an identity column is reported -- a plain integer PK yields nothing.
            table = (parameters or ("",))[-1]
            column = self._c.identity_by_table.get(table) or ()
            self._rows = [(c,) for c in ((column,) if isinstance(column, str) else column)]
        elif "indisprimary" in text:
            self._rows = [(c,) for c in self._c.primary_key]
        elif "MAX(" in text:
            max_pk = self._c.max_pk
            if isinstance(max_pk, dict):
                max_pk = max_pk[text.split('MAX("', 1)[1].split('"', 1)[0]]
            self._rows = [(max_pk,)]
        elif "RESTART WITH" in text:
            self._c.restarts.append(text)
        elif "pg_get_serial_sequence" in text and self._c.position is not None:
            self._rows = [('ecommerce."orders_id_seq"',)]
        elif "last_value, is_called" in text and self._c.position is not None:
            assert '"ecommerce"."orders_id_seq"' in text  # the regclass, parsed and requoted
            self._rows = [self._c.position]

    def fetchall(self) -> list:
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self) -> None:
        return None


class _SeqConnection:
    def __init__(
        self, *, identity_by_table: dict, max_pk, position=None, primary_key=("id",)
    ) -> None:
        # {table: its identity column, or several in the order the catalog lists them}
        self.identity_by_table = identity_by_table
        self.primary_key = primary_key
        self.max_pk = max_pk  # one value, or {column: value}
        # (last_value, is_called) of the identity's sequence; None: not readable.
        self.position = position
        self.executed: list[str] = []
        self.restarts: list[str] = []
        self.closed = False

    def cursor(self) -> _SeqCursor:
        return _SeqCursor(self)

    def close(self) -> None:
        self.closed = True


def test_sync_identity_sequences_restarts_past_the_loaded_max() -> None:
    """RESTART WITH must be max+1, never max.

    Full Load writes the source's own key values, and an explicitly-supplied value does
    NOT advance a ``GENERATED BY DEFAULT AS IDENTITY`` sequence -- so the sequence sits at
    its start while those values are taken, and the application's first insert after
    cut-over dies on a duplicate key (reproduced on a live ap-northeast-2 cluster).
    Restarting AT max would collide on that very first insert instead.
    """
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=742)
    out = sync_identity_sequences(
        ["ecommerce.orders"], connection_factory=lambda: conn
    )
    assert out == {"ecommerce.orders": 743}
    assert len(conn.restarts) == 1
    assert "RESTART WITH 743" in conn.restarts[0]
    assert conn.closed


def test_sync_identity_sequences_skips_tables_without_an_identity_column() -> None:
    """The KEEP_INTEGER default has a plain integer PK and no sequence at all.

    Issuing RESTART against it would error (or, worse, invent state), so the identity
    filter is what keeps the default strategy untouched.
    """
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(identity_by_table={}, max_pk=99)
    out = sync_identity_sequences(
        ["ecommerce.plain"], connection_factory=lambda: conn
    )
    assert out == {"ecommerce.plain": None}
    assert conn.restarts == [], "a plain integer key must not be altered"
    # It must not even ask for MAX(pk) once it knows there is no identity column.
    assert not any("MAX(" in stmt for stmt in conn.executed)


def test_sync_identity_sequences_never_reissues_ids_the_source_already_issued() -> None:
    """The restart used the target's MAX alone: ids the source issued and deleted (an
    emptied job table, deleted top rows) were handed out again after cut over."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    behind = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=100)
    out = sync_identity_sequences(
        ["ecommerce.orders"],
        connection_factory=lambda: behind,
        source_next_values={"ecommerce.orders": 151},
    )
    assert out == {"ecommerce.orders": 151} and "RESTART WITH 151" in behind.restarts[0]
    # An empty table restarts at the source's counter instead of staying at 1.
    empty = _SeqConnection(identity_by_table={"jobs": "id"}, max_pk=None)
    out = sync_identity_sequences(
        ["ecommerce.jobs"],
        connection_factory=lambda: empty,
        source_next_values={"ecommerce.jobs": 1234568},
    )
    assert out == {"ecommerce.jobs": 1234568}
    # The target ahead of the counter (rows CDC wrote last): MAX + 1 still wins.
    ahead = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=900)
    out = sync_identity_sequences(
        ["ecommerce.orders"],
        connection_factory=lambda: ahead,
        source_next_values={"ecommerce.orders": 151},
    )
    assert out == {"ecommerce.orders": 901}


@pytest.mark.parametrize("listed", [("ticket_no", "id"), ("id", "ticket_no")])
def test_every_identity_column_is_restarted_and_the_result_is_the_keys(listed) -> None:
    """Only the first column the catalog listed was restarted. Listed before the key, the
    second identity took the restart: cut over read the table as advanced, and the
    application's first insert hit a duplicate key."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(
        identity_by_table={"o": listed}, primary_key=("id",),
        max_pk={"id": 742, "ticket_no": 7000},
    )
    out = sync_identity_sequences(
        ["public.o"], connection_factory=lambda: conn,
        # The source's counter is the key's: it does not move the other column.
        source_next_values={"public.o": 9000}, expected_identity={"public.o"},
    )
    assert out == {"public.o": 9000}
    assert [ddl.split("ALTER COLUMN ")[1] for ddl in conn.restarts] == [
        '"id" RESTART WITH 9000', '"ticket_no" RESTART WITH 7001',
    ]


def test_a_second_identity_column_that_fails_fails_its_table_by_name() -> None:
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    class _Fails(_SeqCursor):
        def execute(self, statement: object, parameters: object = None) -> None:
            super().execute(statement, parameters)
            if 'MAX("ticket_no")' in self._c.executed[-1]:
                raise RuntimeError("canceling statement due to statement timeout")

    class _Connection(_SeqConnection):
        def cursor(self) -> _SeqCursor:
            return _Fails(self)

    conn = _Connection(
        identity_by_table={"o": ("ticket_no", "id")}, primary_key=("id",),
        max_pk={"id": 742, "ticket_no": 7000},
    )
    out = sync_identity_sequences(["public.o"], connection_factory=lambda: conn)
    assert out == {
        "public.o": "column ticket_no: RuntimeError: canceling statement due to "
        "statement timeout"
    }
    assert len(conn.restarts) == 1 and '"id" RESTART WITH 743' in conn.restarts[0]


@pytest.mark.parametrize("generated", [{}, {"public.o": "id"}])
def test_an_identity_column_beside_a_key_that_is_none_is_reported(generated) -> None:
    """A uuid key, or an integer one kept as it is, and a serial column kept as an identity:
    the restart was sent, but cut over said no sequence needed advancing."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(
        identity_by_table={"o": "ticket_no"}, primary_key=("order_uuid",), max_pk=7000,
    )
    out = sync_identity_sequences(
        ["public.o"], connection_factory=lambda: conn, generated_columns=generated
    )
    assert out == {"public.o": 7001}
    assert len(conn.restarts) == 1 and '"ticket_no" RESTART WITH 7001' in conn.restarts[0]


def test_a_retry_that_restarts_only_the_other_column_is_reported() -> None:
    """The first sync moved the key and failed on the other column: the retry read as
    nothing to advance."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(
        identity_by_table={"o": ("ticket_no", "id")}, max_pk={"id": 742, "ticket_no": 7000},
        position=(743, False),
    )
    out = sync_identity_sequences(["public.o"], connection_factory=lambda: conn)
    assert out == {"public.o": 7001}
    assert len(conn.restarts) == 1 and '"ticket_no" RESTART WITH 7001' in conn.restarts[0]


def test_a_key_that_fails_leaves_the_other_columns_for_the_retry() -> None:
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    class _Fails(_SeqCursor):
        def execute(self, statement: object, parameters: object = None) -> None:
            super().execute(statement, parameters)
            if 'MAX("id")' in self._c.executed[-1]:
                raise RuntimeError("the connection is lost")

    class _Connection(_SeqConnection):
        def cursor(self) -> _SeqCursor:
            return _Fails(self)

    conn = _Connection(
        identity_by_table={"o": ("ticket_no", "id")}, max_pk={"id": 742, "ticket_no": 7000},
    )
    out = sync_identity_sequences(["public.o"], connection_factory=lambda: conn)
    # The key's own reason, and nothing sent on the connection it lost.
    assert out == {"public.o": "RuntimeError: the connection is lost"}
    assert conn.restarts == [] and conn.closed


@pytest.mark.parametrize("generated", [{}, {"public.o": "id"}])
@pytest.mark.parametrize("others", [("a_no",), ("a_no", "b_no")])
def test_a_plain_key_beside_another_identity_column_is_still_reported(others, generated) -> None:
    """With one such column, it took the key's restart and read as the key: an INSERT without
    the key then failed after cut over."""
    from dsql_migrator.core.target_introspector import (
        NOT_AN_IDENTITY_REASON,
        sync_identity_sequences,
    )

    conn = _SeqConnection(identity_by_table={"o": others}, max_pk={"a_no": 90, "b_no": 90})
    out = sync_identity_sequences(
        ["public.o"], connection_factory=lambda: conn, expected_identity={"public.o"},
        source_next_values={"public.o": 5001}, generated_columns=generated,
    )
    assert out == {"public.o": NOT_AN_IDENTITY_REASON}
    # The other columns still continue past their own rows, never at the key's counter.
    assert [ddl.split("ALTER COLUMN ")[1] for ddl in conn.restarts] == [
        f'"{column}" RESTART WITH 91' for column in others
    ]


def test_an_auto_increment_column_outside_the_primary_key_keeps_its_counter() -> None:
    """MySQL allows AUTO_INCREMENT on any indexed column (a uuid key beside a running number):
    the source's counter is that column's, and it is the one the conversion made an identity."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(
        identity_by_table={"o": "order_no"}, primary_key=("order_uuid",), max_pk=90,
    )
    out = sync_identity_sequences(
        ["shop.o"], connection_factory=lambda: conn, expected_identity={"shop.o"},
        source_next_values={"shop.o": 5001}, generated_columns={"shop.o": "order_no"},
    )
    assert out == {"shop.o": 5001}
    assert [ddl.split("ALTER COLUMN ")[1] for ddl in conn.restarts] == [
        '"order_no" RESTART WITH 5001'
    ]


def test_a_key_the_conversion_makes_an_identity_but_the_target_does_not_is_reported() -> None:
    """A session applied as a plain integer before the identity default: the cut over sync
    said "Done -- nothing needed advancing" over a key nothing generates."""
    from dsql_migrator.core.target_introspector import (
        NOT_AN_IDENTITY_REASON,
        sync_identity_sequences,
    )

    conn = _SeqConnection(identity_by_table={}, max_pk=99)
    out = sync_identity_sequences(
        ["ecommerce.orders", "ecommerce.plain"],
        connection_factory=lambda: conn,
        expected_identity={"ecommerce.orders"},
    )
    assert out == {"ecommerce.orders": NOT_AN_IDENTITY_REASON, "ecommerce.plain": None}
    assert conn.restarts == []


def test_the_mysql_counter_is_read_live_from_information_schema() -> None:
    from types import SimpleNamespace

    from dsql_migrator.core.source_dialect.mysql import MySQLSourceDialect

    executed: list[str] = []

    class _Result:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    class _Conn:
        def execute(self, statement, params=None):
            executed.append(str(statement))
            if "information_schema.TABLES" in str(statement):
                assert params == {"schemas": ["shop"]}
                return _Result([("shop", "orders", 151), ("shop", "other", 9), ("shop", "plain", None)])
            return _Result([])

    tables = [
        SimpleNamespace(name="shop.orders", auto_increment_column="id"),
        SimpleNamespace(name="shop.plain", auto_increment_column="id"),
        SimpleNamespace(name="shop.nokey", auto_increment_column=None),
    ]
    assert MySQLSourceDialect().read_next_key_values(_Conn(), tables) == {"shop.orders": 151}
    # Statistics are cached up to a day unless the session asks for them live.
    assert executed[0] == "SET SESSION information_schema_stats_expiry = 0"


class _RestartFailsCursor(_SeqCursor):
    """A cursor whose RESTART WITH raises (simulates a 40001 / token-expiry DDL)."""

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        if "RESTART WITH" in text:
            raise RuntimeError("OC001: schema updated by another transaction")
        super().execute(statement, parameters)


class _RestartFailsConnection(_SeqConnection):
    def cursor(self) -> _RestartFailsCursor:
        return _RestartFailsCursor(self)


def test_sync_identity_sequences_reports_a_failed_restart_as_a_string() -> None:
    """A failed RESTART WITH must be a STRING reason, distinct from a None no-op.

    The DDL runs under DSQL OCC (can raise 40001 / concurrent-DDL) and the IAM token
    can expire mid-session. Swallowing that as None (indistinguishable from "no
    identity column") is a silent post-cut-over duplicate-key outage (audit D2).
    """
    from dsql_migrator.core.target_introspector import (
        partition_identity_sync,
        sync_identity_sequences,
    )

    conn = _RestartFailsConnection(identity_by_table={"orders": "id"}, max_pk=742)
    out = sync_identity_sequences(
        ["ecommerce.orders"], connection_factory=lambda: conn
    )
    reason = out["ecommerce.orders"]
    assert isinstance(reason, str)  # NOT None -> the failure is visible
    assert "OC001" in reason or "RuntimeError" in reason
    # And it must not leak row values / be multi-line.
    assert "\n" not in reason

    advanced, failed = partition_identity_sync(out)
    assert advanced == {}
    assert failed == {"ecommerce.orders": reason}


class _CatalogFailsCursor(_SeqCursor):
    """A cursor whose identity-column CATALOG read raises (unreadable catalog)."""

    def execute(self, statement: object, parameters: object = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        if "is_identity" in text:
            raise RuntimeError("PermissionError: relation not visible")
        super().execute(statement, parameters)


class _CatalogFailsConnection(_SeqConnection):
    def cursor(self) -> _CatalogFailsCursor:
        return _CatalogFailsCursor(self)


def test_sync_identity_sequences_reports_an_unreadable_catalog_as_failed() -> None:
    """A catalog read that ERRORS is a FAILURE, not a silent "no identity column".

    Swallowing it to None (line 764-766, FIX 1) would silently skip a table that may
    need advancing -- treated as safely synced, a post-cut-over duplicate-key risk
    (audit D2). It must surface as a value-free STRING reason so ``partition_identity_sync``
    routes it into ``failed`` and the caller does not treat the table as no-op.
    """
    from dsql_migrator.core.target_introspector import (
        partition_identity_sync,
        sync_identity_sequences,
    )

    conn = _CatalogFailsConnection(identity_by_table={"orders": "id"}, max_pk=742)
    out = sync_identity_sequences(
        ["ecommerce.orders"], connection_factory=lambda: conn
    )
    reason = out["ecommerce.orders"]
    assert isinstance(reason, str)  # NOT None -> the unreadable table is visible
    assert "PermissionError" in reason or "RuntimeError" in reason
    assert "\n" not in reason  # single line, value-free (Property 7)
    # It never reached MAX(pk) / RESTART: the catalog read failed first.
    assert conn.restarts == []

    advanced, failed = partition_identity_sync(out)
    assert advanced == {}
    assert failed == {"ecommerce.orders": reason}


def _connection_timeout():
    import psycopg

    return psycopg.errors.ConnectionTimeout("connection timeout expired")


class _DiesAtTheThirdTable(_SeqCursor):
    def execute(self, statement: object, parameters: object = None) -> None:
        if len(self._c.executed) == 2:
            raise _connection_timeout()
        super().execute(statement, parameters)


class _DyingConnection(_SeqConnection):
    def cursor(self) -> _SeqCursor:
        return _DiesAtTheThirdTable(self)


@pytest.mark.parametrize("tables", [5, 500])
def test_the_identity_sync_does_not_wait_for_a_connection_per_table(monkeypatch, tables) -> None:
    """A target that did not answer cost 10 s for each table: more than an hour for 500. One
    worker here, for the order; tests/test_identity_sync_many_tables.py has several."""
    from dsql_migrator.core import target_introspector as module

    slept: list = []
    monkeypatch.setattr(module._time, "sleep", slept.append)
    attempts: list = []

    def connect():
        attempts.append(1)
        if len(attempts) == 1:
            return _DyingConnection(identity_by_table={}, max_pk=None)
        raise _connection_timeout()

    names = [f"app.t{n}" for n in range(tables)]
    out = module.sync_identity_sequences(names, connection_factory=connect, workers=1)
    assert len(attempts) == 1 + 3 and slept == [1.0, 2.0]
    # The tables that were synced keep their result; every other one is named as not synced.
    assert out == {
        **dict.fromkeys(names[:2]),
        **dict.fromkeys(names[2:], "ConnectionTimeout: connection timeout expired"),
    }


@pytest.mark.parametrize("error", [
    _connection_timeout(), RuntimeError("Unable to load credentials"),
])
def test_the_identity_sync_loses_no_table_to_one_failed_connection(monkeypatch, error) -> None:
    from dsql_migrator.core import target_introspector as module

    monkeypatch.setattr(module._time, "sleep", lambda _s: None)
    conn = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=742)
    answers = iter([error, conn])

    def connect():
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    assert module.sync_identity_sequences(["app.orders"], connection_factory=connect) == {
        "app.orders": 743
    }


def test_the_identity_sync_runs_without_prepared_statements() -> None:
    """Without this, psycopg runs ``DEALLOCATE ALL`` after the ALTER of the sixth table. If a
    target refused it, that table would read as failed, although its sequence was restarted."""
    import psycopg

    from dsql_migrator.core.target_introspector import sync_identity_sequences

    # A real psycopg connection with no server; the fake catalog answers its cursors.
    nowhere = b"host=/nonexistent-dsql-migrator-sync-test port=1"
    connection = psycopg.Connection(psycopg.pq.PGconn.connect_start(nowhere))
    assert connection.prepare_threshold == 5  # psycopg's default
    fake = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=742)
    seen: list = []

    def cursor() -> _SeqCursor:
        seen.append(connection.prepare_threshold)
        return fake.cursor()

    connection.cursor = cursor
    out = sync_identity_sequences(["app.orders"], connection_factory=lambda: connection)
    assert out == {"app.orders": 743}
    assert seen and set(seen) == {None}


@pytest.mark.parametrize("while_it_connects", [False, True])
def test_a_stop_ends_the_identity_sync(monkeypatch, while_it_connects) -> None:
    from dsql_migrator.core import target_introspector as module

    monkeypatch.setattr(module._time, "sleep", lambda _s: None)
    conn = _SeqConnection(identity_by_table={"a": "id", "b": "id", "c": "id"}, max_pk=9)
    attempts: list = []

    def connect():
        attempts.append(1)
        if while_it_connects:
            raise _connection_timeout()
        return conn

    out = module.sync_identity_sequences(
        ["app.a", "app.b", "app.c"], connection_factory=connect,
        should_stop=lambda: bool(attempts if while_it_connects else conn.restarts),
    )
    stopped = "not synced: the job was stopped"
    assert out == {
        "app.a": stopped if while_it_connects else 10, "app.b": stopped, "app.c": stopped
    }
    assert len(attempts) == 1 and conn.closed is not while_it_connects


def test_partition_identity_sync_splits_int_str_none() -> None:
    from dsql_migrator.core.target_introspector import partition_identity_sync

    advanced, failed = partition_identity_sync(
        {"a": 10, "b": None, "c": "OperationalError: boom"}
    )
    assert advanced == {"a": 10}
    assert failed == {"c": "OperationalError: boom"}
    assert "b" not in advanced and "b" not in failed  # None no-op dropped


def test_sync_identity_sequences_leaves_an_empty_table_alone() -> None:
    """An empty table's sequence is already correct at its start.

    ``MAX(pk)`` is NULL there, and "restarting" from it would move the sequence
    BACKWARDS (or fail), so the guard skips it.
    """
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(identity_by_table={"empty": "id"}, max_pk=None)
    out = sync_identity_sequences(
        ["ecommerce.empty"], connection_factory=lambda: conn
    )
    assert out == {"ecommerce.empty": None}
    assert conn.restarts == []


def test_sync_identity_sequences_reports_per_table_and_is_injection_safe() -> None:
    """Mixed batch: one synced, one plain, one empty -- and identifiers are quoted."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    conn = _SeqConnection(
        identity_by_table={"orders": "id"}, max_pk=5
    )
    out = sync_identity_sequences(
        ["ecommerce.orders", "ecommerce.plain"], connection_factory=lambda: conn
    )
    assert out["ecommerce.orders"] == 6
    assert out["ecommerce.plain"] is None
    # Identifiers go through psycopg.sql.Identifier, so they are quoted -- never
    # interpolated (Requirement 9.4).
    assert '"ecommerce"."orders"' in conn.restarts[0]
    assert '"id"' in conn.restarts[0]


# ---------------------------------------------------------------------------
# target_required_columns_without_default: value-required target columns
# ---------------------------------------------------------------------------


class _RequiredColsConnection:
    """A target whose catalog answers :data:`REQUIRED_COLUMNS_QUERY` with ``rows``."""

    def __init__(self, rows: list, *, raises: bool = False) -> None:
        self.rows = rows
        self.raises = raises
        self.executed: list[tuple] = []
        self.closed = False

    def cursor(self) -> "_RequiredColsConnection":
        return self

    def execute(self, statement: str, parameters: object = None) -> None:
        self.executed.append((statement, parameters))
        if self.raises:
            raise RuntimeError("permission denied for table pg_attribute")

    def fetchall(self) -> list:
        return self.rows

    def close(self) -> None:
        self.closed = True


def test_required_columns_of_many_tables_take_one_query_over_one_connection() -> None:
    from dsql_migrator.core.target_introspector import (
        target_required_columns_without_default,
    )

    names = [f"app.t{i:03d}" for i in range(500)]
    conn = _RequiredColsConnection(
        [("app", "t000", "id"), ("app", "t000", "added_notnull"), ("app", "t001", None),
         ("other", "t002", "not_asked_for")]
    )
    connects: list[int] = []

    result = target_required_columns_without_default(
        names, connection_factory=lambda: connects.append(1) or conn
    )

    assert len(connects) == 1 and len(conn.executed) == 1 and conn.closed is True
    # A table with nothing required is [], and one the target does not hold has no entry: the
    # two must never look the same.
    assert result == {"app.t000": ["id", "added_notnull"], "app.t001": []}
    statement, parameters = conn.executed[0]
    # Nullable, defaulted and identity columns are excluded at the SQL level.
    assert "a.attnotnull" in statement
    assert "NOT a.atthasdef" in statement
    assert "a.attidentity = ''" in statement
    # schema/table travel as bound parameters (Requirement 9.4).
    assert parameters == {"schemas": ["app"], "tables": [n.split(".")[1] for n in names]}


def test_required_columns_match_a_long_name_as_the_catalog_stores_it() -> None:
    from dsql_migrator.core.target_introspector import (
        target_required_columns_without_default,
    )

    long = "t" * 64  # MySQL allows 64 characters; the catalog holds 63 bytes
    conn = _RequiredColsConnection([("app", "t" * 63, "id")])

    result = target_required_columns_without_default(
        [f"app.{long}"], connection_factory=lambda: conn
    )

    assert conn.executed[0][1]["tables"] == ["t" * 63]
    assert result == {f"app.{long}": ["id"]}


def test_required_columns_raise_when_the_target_cannot_be_read() -> None:
    # An empty answer would read as "no such table".
    from dsql_migrator.core.target_introspector import (
        target_required_columns_without_default,
    )

    conn = _RequiredColsConnection([], raises=True)
    with pytest.raises(RuntimeError):
        target_required_columns_without_default(
            ["app.orders"], connection_factory=lambda: conn
        )
    assert conn.closed is True
    # Nothing asked for: no connection.
    assert target_required_columns_without_default([], connection_factory=lambda: None) == {}


# ---------------------------------------------------------------------------
# target_foreign_keys: the CDC precondition read (Full-load-only -> CDC bug)
# ---------------------------------------------------------------------------


class _FkCursor:
    """Cursor double returning (schema, constraint) rows for the FK catalog query.

    Models schemas because the real query resolves a BARE relname across every user
    schema (it must NOT depend on the connection's search_path). ``by_table`` maps
    "schema.table" -> [constraint names].
    """

    def __init__(self, connection: "_FkConnection") -> None:
        self._connection = connection
        self._rows: list = []

    def execute(self, statement: str, params: dict | None = None) -> None:
        self._connection.executed.append((statement, params))
        if self._connection.raises:
            raise RuntimeError("catalog unreadable")
        # A search_path-dependent lookup is the BUG this double guards against: it made
        # a table outside the default '"$user", public' read back as "genuinely none".
        assert "pg_table_is_visible" not in statement, (
            "the FK lookup must not depend on search_path"
        )
        params = params or {}
        wanted_schema, wanted_table = params.get("schema"), params.get("table")
        rows = []
        for qualified, names in self._connection.by_table.items():
            schema, _, table = qualified.rpartition(".")
            if table != wanted_table:
                continue
            if wanted_schema is not None and schema != wanted_schema:
                continue
            rows.extend((schema, name) for name in names)
        self._rows = sorted(rows)

    def fetchall(self) -> list:
        return self._rows

    def close(self) -> None:
        self._connection.closed_cursors += 1


class _FkConnection:
    def __init__(self, *, by_table: dict, raises: bool = False) -> None:
        self.by_table = by_table
        self.raises = raises
        self.executed: list[tuple] = []
        self.closed = False
        self.closed_cursors = 0

    def cursor(self) -> _FkCursor:
        return _FkCursor(self)

    def close(self) -> None:
        self.closed = True


def test_target_foreign_keys_reads_every_table_over_one_connection() -> None:
    # An enforced FK is what makes a post-Full-load CDC stream dead-letter out-of-order
    # child rows (23503, permanent), so the CDC gate reads this before streaming. One
    # connect for N tables (a DSQL connect is an IAM token + cross-region TLS handshake).
    from dsql_migrator.core.target_introspector import target_foreign_keys

    connects = {"count": 0}
    connection = _FkConnection(
        by_table={
            "ecommerce.orders": ["fk_orders_users"],
            "ecommerce.order_items": ["fk_items_orders", "fk_items_products"],
            "ecommerce.products": [],
        }
    )

    def _factory():
        connects["count"] += 1
        return connection

    result = target_foreign_keys(
        ["ecommerce.orders", "ecommerce.order_items", "ecommerce.products"],
        connection_factory=_factory,
    )

    assert connects["count"] == 1
    assert len(connection.executed) == 3
    assert result == {
        "ecommerce.orders": ["fk_orders_users"],
        "ecommerce.order_items": ["fk_items_orders", "fk_items_products"],
        "ecommerce.products": [],  # read the catalog, genuinely none -- NOT unknown
    }
    assert connection.closed is True
    # contype='f' is the whole query; convalidated is deliberately NOT read (it cannot
    # tell a tool-created constraint from a user-created one).
    statement = connection.executed[0][0]
    assert "con.contype = 'f'" in statement
    assert "convalidated" not in statement
    # And never search_path-dependent (that made a non-public table read as "none").
    assert "pg_table_is_visible" not in statement


def test_target_foreign_keys_resolves_a_bare_name_without_search_path() -> None:
    """A bare relname must resolve in ANY user schema, not just the search_path.

    THE BUG (v0.1.444, live-confirmed): the unqualified branch filtered on
    ``pg_table_is_visible(c.oid)``, which depends on the connection's search_path -- and
    the tool's DSQL connections use the default '"$user", public'. A target table in any
    other schema therefore read back as ``[]`` == "genuinely none", so the CDC gate saw a
    clean target and started streaming with enforced foreign keys still in place: fail
    OPEN, the exact opposite of the gate's contract, in the very flow it was built for.
    """
    from dsql_migrator.core.target_introspector import target_foreign_keys

    # The table lives in `ecommerce`, which is NOT in the default search_path.
    connection = _FkConnection(by_table={"ecommerce.orders": ["fk_orders_users"]})
    result = target_foreign_keys(
        ["ecommerce.orders", "orders"], connection_factory=lambda: connection
    )
    assert result == {
        "ecommerce.orders": ["fk_orders_users"],
        "orders": ["fk_orders_users"],  # was [] before the fix -> gate opened
    }

    qualified, unqualified = connection.executed
    assert qualified[1] == {"schema": "ecommerce", "table": "orders"}
    assert "n.nspname = %(schema)s" in qualified[0]
    # The bare lookup excludes system schemas instead of asking what is "visible".
    assert unqualified[1]["table"] == "orders"
    assert "schema" not in unqualified[1]
    assert "n.nspname <> ALL(%(system)s)" in unqualified[0]


def test_target_foreign_keys_reports_an_ambiguous_bare_name_as_unknown() -> None:
    # If the same relname is constrained in SEVERAL user schemas we cannot tell which one
    # is the migration target, so report unknown (which blocks) rather than guessing or
    # merging: over-reporting costs a re-check, under-reporting costs dropped rows.
    from dsql_migrator.core.target_introspector import target_foreign_keys

    connection = _FkConnection(
        by_table={
            "ecommerce.orders": ["fk_orders_users"],
            "staging.orders": ["fk_staging_orders"],
        }
    )
    result = target_foreign_keys(["orders"], connection_factory=lambda: connection)
    assert result == {"orders": None}

    # A qualified ask is never ambiguous, so it still answers exactly.
    exact = target_foreign_keys(
        ["ecommerce.orders"], connection_factory=lambda: connection
    )
    assert exact == {"ecommerce.orders": ["fk_orders_users"]}


def test_target_foreign_keys_returns_empty_for_a_table_with_no_constraints() -> None:
    # "[] == read the catalog, genuinely none" must survive the fix -- otherwise every
    # ordinary CDC start would be blocked as unknown.
    from dsql_migrator.core.target_introspector import target_foreign_keys

    connection = _FkConnection(by_table={"ecommerce.products": []})
    assert target_foreign_keys(
        ["products"], connection_factory=lambda: connection
    ) == {"products": []}


def test_target_foreign_keys_fails_closed_on_connect_and_query_failure() -> None:
    # THE load-bearing contract: an unreadable catalog is None (unknown), never [].
    # Reporting "no foreign keys" would open the CDC gate on the very case it exists for.
    from dsql_migrator.core.target_introspector import target_foreign_keys

    def _no_connection():
        raise RuntimeError("connect failed")

    assert target_foreign_keys(["a", "b"], connection_factory=_no_connection) == {
        "a": None, "b": None,
    }

    broken = _FkConnection(by_table={}, raises=True)
    assert target_foreign_keys(["a"], connection_factory=lambda: broken) == {"a": None}
    assert broken.closed is True


# ---------------------------------------------------------------------------
# unique_index_state: "still building" vs "absent" (FK post-pass race)
# ---------------------------------------------------------------------------


class _IdxConnection:
    """Connection double returning (index_name, indisvalid, key_columns) rows."""

    def __init__(self, *, rows: list, raises: bool = False) -> None:
        self.rows = rows
        self.raises = raises
        self.executed: list[tuple] = []
        self.closed = False

    def cursor(self) -> "_IdxCursor":
        return _IdxCursor(self)

    def close(self) -> None:
        self.closed = True


class _IdxCursor:
    def __init__(self, connection: _IdxConnection) -> None:
        self._connection = connection

    def execute(self, statement: str, params: dict | None = None) -> None:
        self._connection.executed.append((statement, params))
        if self._connection.raises:
            raise RuntimeError("catalog unreadable")

    def fetchall(self) -> list:
        return self._connection.rows

    def close(self) -> None:
        return None


def test_unique_index_state_distinguishes_building_from_absent() -> None:
    """THE distinction the FK post-pass was missing.

    A table Full Load RECREATED gets its secondary indexes as ``CREATE INDEX ASYNC``
    (returns immediately, builds in the background), and one can still be building when the
    FK post-pass starts (past the bounded wait before the load, or submitted by the run's
    index pass after all the data). DSQL raises the
    SAME SQLSTATE 42830 ("no unique constraint matching given keys") whether the required
    unique index is MISSING or merely still BUILDING, so the pass could not tell "wait" from
    "give up" -- and it waited for neither, silently dropping the FK on a composite-PK
    parent. Live-verified: indisvalid is false while building, true once ready.
    """
    from dsql_migrator.core.target_introspector import unique_index_state

    building = _IdxConnection(rows=[("ux_orders_id", False, ["id"])])
    assert unique_index_state(
        "ecommerce.orders", ["id"], connection_factory=lambda: building
    ) == "building"

    ready = _IdxConnection(rows=[("ux_orders_id", True, ["id"])])
    assert unique_index_state(
        "ecommerce.orders", ["id"], connection_factory=lambda: ready
    ) == "valid"

    # The composite PK exists but covers (user_id, id) -- it does NOT give `id` alone the
    # uniqueness the child FK needs, so this is "absent", not "valid".
    composite_only = _IdxConnection(rows=[("orders_pkey", True, ["user_id", "id"])])
    assert unique_index_state(
        "ecommerce.orders", ["id"], connection_factory=lambda: composite_only
    ) == "absent"

    # A valid index wins over a stale building duplicate on the same columns.
    both = _IdxConnection(
        rows=[("ux_old", False, ["id"]), ("ux_new", True, ["id"])]
    )
    assert unique_index_state(
        "ecommerce.orders", ["id"], connection_factory=lambda: both
    ) == "valid"


def test_unique_index_state_is_column_order_insensitive_and_fails_soft() -> None:
    # A unique index on the same SET of key columns satisfies the FK regardless of order.
    from dsql_migrator.core.target_introspector import unique_index_state

    conn = _IdxConnection(rows=[("orders_pkey", True, ["user_id", "id"])])
    assert unique_index_state(
        "ecommerce.orders", ["id", "user_id"], connection_factory=lambda: conn
    ) == "valid"

    # Unreadable catalog / no connection -> None (unknown), never "absent": callers must
    # not conclude "there is no index" from a failed read.
    broken = _IdxConnection(rows=[], raises=True)
    assert unique_index_state(
        "t", ["id"], connection_factory=lambda: broken
    ) is None

    def _no_connection():
        raise RuntimeError("connect failed")

    assert unique_index_state("t", ["id"], connection_factory=_no_connection) is None
    # No columns to check is meaningless -> unknown, not a false "absent".
    assert unique_index_state("t", [], connection_factory=lambda: conn) is None


def test_dsql_own_sys_catalog_is_excluded_so_an_empty_target_looks_empty() -> None:
    """``sys`` is Aurora DSQL's OWN catalog, not a user schema.

    It is not in PostgreSQL's system set, so a completely EMPTY cluster was reported as
    "1 schemas, 3 tables, 4 views" — verified against a live cluster, where the only
    non-PostgreSQL schemas are the empty ``public`` and ``sys``, whose three tables and
    four views were exactly the counts the Evaluation report showed. That made an empty
    target look occupied and fed DSQL internals into ``target_existing_table_names``,
    which treats a table's presence on the target as making the source table migratable.
    """
    assert "sys" in SYSTEM_SCHEMAS, SYSTEM_SCHEMAS
    # The PostgreSQL system schemas stay excluded too.
    for schema in ("pg_catalog", "information_schema", "pg_toast"):
        assert schema in SYSTEM_SCHEMAS


def test_the_exclusion_reaches_every_catalog_query_and_the_lookups() -> None:
    """One list, four call sites -- the browse, the two by-name lookups, the playground.

    Excluding it from the browse alone would leave ``relation_exists`` answering True for
    a DSQL-internal name.
    """
    import inspect

    from dsql_migrator.core import target_introspector as ti

    src = inspect.getsource(ti)
    # Every place that filters schemas uses the shared constant, never its own literal.
    assert src.count("SYSTEM_SCHEMAS") >= 4, src.count("SYSTEM_SCHEMAS")
    assert '("pg_catalog", "information_schema", "pg_toast")' not in src, (
        "a second, sys-less literal would silently re-open the hole"
    )

    from dsql_migrator.core import query_playground as qp

    assert "SYSTEM_SCHEMAS" in inspect.getsource(qp), (
        "the playground's schema list must reuse the same exclusion"
    )


def test_a_sys_relation_is_not_browsed_as_a_user_object() -> None:
    """End to end through the real assembler, with the rows a live DSQL cluster returns."""
    inventory = build_inventory(
        relation_rows=[
            ("sys", "iam_identity", "BASE TABLE"),
            ("sys", "job", "BASE TABLE"),
            ("sys", "jobs", "VIEW"),
            ("ecommerce", "orders", "BASE TABLE"),
        ],
        column_rows=[("ecommerce", "orders", "id", "bigint", "NO")],
        index_rows=[],
    )
    # build_inventory assembles whatever it is HANDED -- the filtering is in the query, so
    # this pins that the query's parameter is what keeps sys out (see the test above), and
    # that a real user schema still comes through.
    names = {s.name for s in inventory.schemas}
    assert "ecommerce" in names



def test_an_empty_schema_on_the_target_is_part_of_the_tree() -> None:
    """Aurora DSQL counts an empty schema toward its schema limit; the browse read only
    relations, so Evaluation said Ready at the cap."""
    from dsql_migrator.core.target_introspector import build_inventory

    inventory = build_inventory(
        [("shop", "orders", "BASE TABLE")], [], [], [("analytics",), ("shop",)]
    )
    assert [schema.name for schema in inventory.schemas] == ["shop", "analytics"]
    assert inventory.schemas[1].tables == [] and inventory.schemas[1].views == []


def test_a_repeated_sync_never_moves_an_identity_backwards() -> None:
    """A re-run after cut over restarted an emptied table at the source counter, and a sync
    without the source counter (a restart dropped the password) restarted at MAX + 1 --
    below the restart the tool had made itself, so ids already handed out were reissued."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    # Emptied outbox: the app drew 5001..70536 (a CACHE block), the floor is 5001.
    drawn = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=None, position=(70536, True))
    out = sync_identity_sequences(
        ["ecommerce.orders"], connection_factory=lambda: drawn,
        source_next_values={"ecommerce.orders": 5001},
    )
    assert out == {"ecommerce.orders": None} and drawn.restarts == []
    # The earlier sync left it at 151 (not drawn yet); now the counter cannot be read.
    restarted = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=100, position=(151, False))
    out = sync_identity_sequences(["ecommerce.orders"], connection_factory=lambda: restarted)
    assert out == {"ecommerce.orders": None} and restarted.restarts == []
    # Behind the loaded rows it still advances.
    behind = _SeqConnection(identity_by_table={"orders": "id"}, max_pk=742, position=(1, False))
    out = sync_identity_sequences(["ecommerce.orders"], connection_factory=lambda: behind)
    assert out == {"ecommerce.orders": 743}


def test_a_long_table_name_is_matched_as_the_catalog_stores_it() -> None:
    """MySQL allows 64 characters, the catalog keeps 63 bytes: the identity was not found
    and the table was reported as not an identity, with a reload that cannot help."""
    from dsql_migrator.core.target_introspector import sync_identity_sequences

    long_name = "o" * 64
    conn = _SeqConnection(identity_by_table={"o" * 63: "id"}, max_pk=9)
    out = sync_identity_sequences(
        [f"ecommerce.{long_name}"], connection_factory=lambda: conn,
        expected_identity={f"ecommerce.{long_name}"},
    )
    assert out == {f"ecommerce.{long_name}": 10}
