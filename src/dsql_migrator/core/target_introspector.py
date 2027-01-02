# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Target Aurora DSQL catalog introspection (browsing + conflict detection).

The :class:`TargetIntrospector` queries the target's PostgreSQL system catalog
(``information_schema`` / ``pg_catalog``) over a ``psycopg`` connection and
assembles a :class:`~dsql_migrator.core.models.TargetInventory` object tree
(schemas -> tables/views -> columns/indexes). The tree powers the browsable
object view (Requirement 10.1) and the pre-apply existence/conflict check
(Requirement 10.3) used by the Schema Applier.

Scope: this module only ever touches the *target*; it does not access the source
database. Its catalog reads (the :class:`TargetIntrospector` and the ``target_*`` /
``read_*`` functions) are read-only. The one exception WRITES:
:func:`sync_identity_sequences` runs ``ALTER TABLE ... ALTER COLUMN ... RESTART WITH``
on each identity column after a load (Full Load, Validation and Cut over call it).
Applying converted DDL is the Schema Applier's responsibility.

Design seams:

- The connection is obtained through an injectable ``connector_factory`` that
  defaults to building a :class:`~dsql_migrator.core.target_connection.DsqlConnector`
  for the supplied config. Tests inject a fake connector that returns canned
  catalog rows, so no live DSQL cluster (and no AWS call) is required.
- All catalog queries use static SQL with parameterized predicates (no string
  interpolation of values), in line with the untrusted-input handling rule
  (Requirement 9.4). ``object_exists`` resolves purely against the in-memory
  inventory and issues no SQL, so the looked-up name never reaches the database.
"""

from __future__ import annotations

import re
import time as _time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from decimal import Decimal
from threading import Lock
from typing import Any, Callable, Collection, Mapping, Optional, Protocol, Sequence, Union

from dsql_migrator.core.models import (
    TargetColumnDef,
    TargetConnectionConfig,
    TargetIndexDef,
    TargetInventory,
    TargetObjectKind,
    TargetRelation,
    TargetSchemaNode,
)
from dsql_migrator.core.pg_names import (  # noqa: F401 - re-exported (harness, scripts)
    _PG_NAME_MAX_BYTES,
    pg_fold_unquoted,
    pg_stored_name,
    pg_stored_names,
)

# System schemas that are never part of the user object tree.
#
# ``sys`` is Aurora DSQL's OWN catalog (iam_identity, job, address_map, the jobs/roles
# views, ...), not a user schema -- and it is not in PostgreSQL's system set, so a
# completely EMPTY DSQL cluster was reported as "1 schemas, 3 tables, 4 views". Verified
# against a live cluster: the only non-PostgreSQL schemas are the empty ``public`` and
# ``sys``, whose three tables and four views are exactly the counts the Evaluation report
# was showing. That made an empty target look occupied on the Evaluation summary and in
# Schema Conversion's object browser, and fed DSQL internals into
# ``target_existing_table_names`` (which treats a table's presence on the target as making
# the source table migratable). DSQL owns the name -- ``sys`` already exists on every
# cluster, so no user schema can take it -- and the MySQL source introspector likewise
# excludes its own ``sys`` (``MYSQL_SYSTEM_SCHEMAS``), so this is the symmetric rule.
SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast", "sys")

# Every user schema, so an EMPTY one is seen: Aurora DSQL counts it toward its schema limit
# (core/dsql_limits.py), and a schema holding no table or view never appears in RELATIONS_QUERY.
SCHEMAS_QUERY = (
    "SELECT nspname FROM pg_catalog.pg_namespace "
    "WHERE nspname <> ALL(%(excluded_schemas)s) AND nspname NOT LIKE 'pg\\_%%' "
    "ORDER BY nspname"
)

# Tables and views, with their type so views can be separated from tables.
RELATIONS_QUERY = (
    "SELECT table_schema, table_name, table_type "
    "FROM information_schema.tables "
    "WHERE table_schema <> ALL(%(excluded_schemas)s) "
    "ORDER BY table_schema, table_name"
)

# Columns of every user relation, ordered by their position within the table.
COLUMNS_QUERY = (
    "SELECT table_schema, table_name, column_name, data_type, is_nullable "
    "FROM information_schema.columns "
    "WHERE table_schema <> ALL(%(excluded_schemas)s) "
    "ORDER BY table_schema, table_name, ordinal_position"
)

# Indexes of every user relation, with their uniqueness flag.
INDEXES_QUERY = (
    "SELECT n.nspname AS schema_name, t.relname AS table_name, "
    "i.relname AS index_name, ix.indisunique AS is_unique "
    "FROM pg_catalog.pg_index ix "
    "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
    "JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace "
    "WHERE n.nspname <> ALL(%(excluded_schemas)s) "
    "ORDER BY n.nspname, t.relname, i.relname"
)


class _Cursor(Protocol):
    """Minimal psycopg cursor contract used by the catalog queries."""

    def execute(self, statement: str, parameters: object = ...) -> object: ...

    def fetchall(self) -> list: ...

    def close(self) -> None: ...


class _Connection(Protocol):
    """Minimal connection contract: yields cursors and can be closed."""

    def cursor(self) -> _Cursor: ...

    def close(self) -> None: ...


class _Connector(Protocol):
    """A factory of target connections (e.g. :class:`DsqlConnector`)."""

    def connect(self) -> _Connection: ...


# A connector factory builds a connector from a target connection config. It is
# injectable so unit tests can supply a fake that never reaches a real cluster.
ConnectorFactory = Callable[[TargetConnectionConfig], _Connector]


def _default_connector_factory(conn: TargetConnectionConfig) -> _Connector:
    """Build the default DSQL-backed connector for ``conn``.

    Imported lazily so importing this module does not pull in the target
    connection layer (and its ``boto3``/``psycopg`` dependencies) until used.
    """
    from dsql_migrator.core.target_connection import DsqlConnector

    return DsqlConnector(conn)


def _table_identifier(name: str):
    """A psycopg identifier for a ``schema.table`` name, splitting on the FIRST dot only.

    ``sql.Identifier(*name.split("."))`` splits on EVERY dot, so a table whose bare name
    contains one (``app."orders.2024"``) became a three-part identifier and every statement
    built from it addressed a relation that does not exist. The catalog reads in this module
    already use ``split(".", 1)``, so the two disagreed -- and the callers that swallowed the
    resulting error reported a silent no-op. One helper keeps every call site consistent.
    """
    from psycopg import sql

    schema_name, _, bare = name.partition(".")
    return sql.Identifier(schema_name, bare) if bare else sql.Identifier(name)


# target_connection's _safe_close, kept here: importing this module does not load the target
# connection layer (_default_connector_factory imports it lazily).
def _safe_close(closeable: Any) -> None:
    """Close a cursor/connection, swallowing any error during cleanup."""
    try:
        closeable.close()
    except Exception:  # noqa: BLE001 - cleanup must not raise  # pylint: disable=broad-except
        pass


def _query(connection: _Connection, statement: str) -> list[tuple]:
    """Run a catalog query with the parameterized system-schema exclusion.

    The excluded schema names are passed as a bound parameter (never inlined),
    keeping the query injection-safe (Requirement 9.4).
    """
    cursor = connection.cursor()
    try:
        cursor.execute(statement, {"excluded_schemas": list(SYSTEM_SCHEMAS)})
        return list(cursor.fetchall())
    finally:
        _safe_close(cursor)


def _is_view(table_type: object) -> bool:
    """Return ``True`` when an ``information_schema`` table_type denotes a view."""
    return str(table_type or "").upper() == "VIEW"


def _to_nullable(is_nullable: object) -> bool:
    """Normalize an ``information_schema`` ``is_nullable`` value to a bool."""
    return str(is_nullable or "").upper() == "YES"


def build_inventory(
    relation_rows: list[tuple],
    column_rows: list[tuple],
    index_rows: list[tuple],
    schema_rows: "Sequence[tuple]" = (),
) -> TargetInventory:
    """Assemble a :class:`TargetInventory` tree from raw catalog rows.

    ``relation_rows`` are ``(schema, name, table_type)``; ``column_rows`` are
    ``(schema, table, column, data_type, is_nullable)``; ``index_rows`` are
    ``(schema, table, index_name, is_unique)``; ``schema_rows`` are ``(schema,)`` for
    every user schema, so one holding no relation is still in the tree (after the others).
    Columns/indexes that reference an unknown relation are ignored so a partial catalog
    read still yields a valid tree.
    """
    relations: dict[tuple[str, str], TargetRelation] = {}
    schema_order: list[str] = []
    relation_order: list[tuple[str, str]] = []

    for schema_name, table_name, table_type in relation_rows:
        key = (schema_name, table_name)
        if key in relations:
            continue
        if schema_name not in schema_order:
            schema_order.append(schema_name)
        relation_order.append(key)
        relations[key] = TargetRelation(
            schema_name=schema_name,
            name=table_name,
            kind=TargetObjectKind.VIEW if _is_view(table_type) else TargetObjectKind.TABLE,
        )

    for schema_name, table_name, column_name, data_type, is_nullable in column_rows:
        relation = relations.get((schema_name, table_name))
        if relation is None:
            continue
        relation.columns.append(
            TargetColumnDef(
                name=column_name,
                data_type=str(data_type),
                nullable=_to_nullable(is_nullable),
            )
        )

    for schema_name, table_name, index_name, is_unique in index_rows:
        relation = relations.get((schema_name, table_name))
        if relation is None:
            continue
        relation.indexes.append(
            TargetIndexDef(name=index_name, unique=bool(is_unique))
        )

    for row in schema_rows:
        if row and row[0] not in schema_order:
            schema_order.append(row[0])
    schema_nodes: dict[str, TargetSchemaNode] = {
        name: TargetSchemaNode(name=name) for name in schema_order
    }
    for key in relation_order:
        relation = relations[key]
        node = schema_nodes[relation.schema_name]
        if relation.kind is TargetObjectKind.VIEW:
            node.views.append(relation)
        else:
            node.tables.append(relation)

    return TargetInventory(schemas=[schema_nodes[name] for name in schema_order])


class TargetIntrospector:
    """Browses the target DSQL catalog and answers object-existence queries.

    ``browse`` reads the catalog and returns the object tree, also caching a name
    index so that ``object_exists`` can answer pre-apply conflict checks without
    issuing any further SQL. The introspector is target-only and read-only.
    """

    def __init__(
        self, connector_factory: Optional[ConnectorFactory] = None
    ) -> None:
        """Create an introspector.

        ``connector_factory`` builds a target connector from a connection config;
        the default uses :class:`DsqlConnector`. Tests inject a factory that
        returns a fake connection so no real cluster or AWS call is needed.
        """
        self._connector_factory = connector_factory or _default_connector_factory
        self._qualified_names: Optional[set[str]] = None
        self._unqualified_names: Optional[set[str]] = None
        self._holders: dict[str, tuple[str, Optional[str]]] = {}

    def browse(self, conn: TargetConnectionConfig) -> TargetInventory:
        """Read the target catalog and return the object tree (Requirement 10.1).

        Opens a connection via the connector, runs the three read-only catalog
        queries, assembles the tree, and caches a name index for
        :meth:`object_exists`. The connection is always closed before returning.
        """
        connector = self._connector_factory(conn)
        connection = connector.connect()
        try:
            relation_rows = _query(connection, RELATIONS_QUERY)
            column_rows = _query(connection, COLUMNS_QUERY)
            index_rows = _query(connection, INDEXES_QUERY)
            try:
                schema_rows = _query(connection, SCHEMAS_QUERY)
            except Exception:  # noqa: BLE001 - extra, best effort: the tree stands without it
                schema_rows = []
        finally:
            _safe_close(connection)

        inventory = build_inventory(relation_rows, column_rows, index_rows, schema_rows)
        self._index_inventory(inventory)
        return inventory

    def object_exists(self, name: str) -> bool:
        """Report whether a target object already exists (Requirement 10.3).

        ``name`` may be qualified (``schema.name``) or unqualified (``name``);
        an unqualified name matches a relation in any schema. Tables, views, and
        secondary indexes are all covered, so a ``CREATE INDEX`` whose index
        already exists on the target is detected and can be skipped. Each name part
        is matched in its stored form (:func:`pg_stored_name`: a name over 63 bytes is
        stored cut, and every statement naming it reaches it that way), and matching
        is case-insensitive to mirror PostgreSQL identifier folding. This consults
        the inventory cached by the most recent :meth:`browse` and issues no SQL,
        so the looked-up name never reaches the database. :meth:`browse` must be
        called first; otherwise a clear error is raised rather than returning a
        misleading ``False``.
        """
        if self._qualified_names is None or self._unqualified_names is None:
            raise RuntimeError("browse() must be called before object_exists().")

        # Cut first, then lower: the index holds each catalog name (stored) lowered.
        schema, dot, rest = name.strip().partition(".")
        if dot:
            qualified = f"{pg_stored_name(schema)}.{pg_stored_name(rest)}".lower()
            return qualified in self._qualified_names
        return pg_stored_name(schema).lower() in self._unqualified_names

    def relation_holder(self, name: str) -> "Optional[tuple[str, Optional[str]]]":
        """What holds the schema-qualified ``name`` on the target, from the last browse.

        ``("TABLE" | "VIEW", None)`` for a table or view, ``("INDEX", "<schema>.<table>")``
        for an index (with the table it is on), or ``None`` when unknown -- an unqualified
        name, or one the browse did not see. Lets the applier tell "this object is already
        there" apart from "another relation holds this name": Aurora DSQL keeps a schema's
        tables, views and indexes in one namespace. EXACT, unlike :meth:`object_exists`:
        ``name`` is matched as the catalog stores it (case included, see
        :func:`pg_stored_name`), so ``"Currency"`` and ``currency`` are two names, as they
        are on the target. Issues no SQL.
        """
        return self._holders.get(name)

    def _index_inventory(self, inventory: TargetInventory) -> None:
        """Build the case-insensitive name index used by :meth:`object_exists`.

        Tables, views, and their secondary indexes are all registered. In
        PostgreSQL/DSQL an index is itself a relation sharing the table/view
        namespace, so an index that already exists on the target must be
        discoverable here; otherwise the Schema Applier cannot honor
        ``SKIP_IF_EXISTS`` for a ``CREATE INDEX`` statement and the apply fails
        with ``relation "..." already exists`` (Requirement 10.3). An index's
        qualified name is ``schema.index_name`` (indexes live in the schema, not
        under the table); the unqualified form is the bare index name. The holder map
        behind :meth:`relation_holder` is keyed by the exact stored names instead.
        """
        qualified: set[str] = set()
        unqualified: set[str] = set()
        holders: dict[str, tuple[str, Optional[str]]] = {}
        for schema in inventory.schemas:
            for relation in (*schema.tables, *schema.views):
                qualified.add(relation.qualified_name.lower())
                unqualified.add(relation.name.lower())
                holders.setdefault(relation.qualified_name, (relation.kind.value, None))
                for index in relation.indexes:
                    qualified.add(f"{schema.name}.{index.name}".lower())
                    unqualified.add(index.name.lower())
                    holders.setdefault(
                        f"{schema.name}.{index.name}", ("INDEX", relation.qualified_name)
                    )
        self._qualified_names = qualified
        self._unqualified_names = unqualified
        self._holders = holders


# What holds one stored name in one schema now: its kind and, for an index, the table it is
# on. Bound parameters only (no identifier in the SQL text).
_HOLDER_QUERY = (
    "SELECT c.relkind, tn.nspname, t.relname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid "
    "LEFT JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid "
    "LEFT JOIN pg_catalog.pg_namespace tn ON tn.oid = t.relnamespace "
    "WHERE n.nspname = %s AND c.relname = %s"
)
_HOLDER_KINDS = {
    "r": "TABLE",
    "p": "TABLE",
    "v": "VIEW",
    "m": "MATERIALIZED VIEW",
    "i": "INDEX",
    "I": "INDEX",
    "S": "SEQUENCE",
}


def live_relation_holder(
    connection: Any, schema: str, name: str
) -> "Optional[tuple[str, Optional[str]]]":
    """What holds ``schema.name`` on the target NOW, shaped like
    :meth:`TargetIntrospector.relation_holder`; ``None`` when the name is free. RAISES.

    Both names are matched as the catalog stores them (:func:`pg_stored_name`). The browse
    behind ``relation_holder`` is a snapshot: an earlier REPLACE of the same run can have
    dropped the holder, or the user removed a leftover since. A holder that is neither a
    table, a view nor an index (a sequence, say) has the kind ``SEQUENCE`` or ``RELATION``.
    """
    cursor = connection.cursor()
    try:
        cursor.execute(_HOLDER_QUERY, (pg_stored_name(schema), pg_stored_name(name)))
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)
    if not rows:
        return None
    relkind, on_schema, on_table = rows[0][0], rows[0][1], rows[0][2]
    kind = _HOLDER_KINDS.get(str(relkind), "RELATION")
    if kind == "INDEX" and on_schema and on_table:
        return kind, f"{on_schema}.{on_table}"
    return kind, None


def _target_holders(target: TargetInventory) -> "dict[tuple[str, str], tuple[str, Optional[str]]]":
    """(schema, stored name) -> what holds it on the target, shaped like
    :meth:`TargetIntrospector.relation_holder`: tables, views AND indexes (one namespace)."""
    holders: dict[tuple[str, str], tuple[str, Optional[str]]] = {}
    for schema in target.schemas:
        for relation in (*schema.tables, *schema.views):
            holders.setdefault((schema.name, relation.name), (relation.kind.value, None))
            for index in relation.indexes:
                holders.setdefault(
                    (schema.name, index.name), ("INDEX", relation.qualified_name)
                )
    return holders


def _stored_qualified(name: str) -> "Optional[tuple[str, str]]":
    schema, _, rest = name.partition(".")
    return (pg_stored_name(schema), pg_stored_name(rest)) if schema and rest else None


# What to do about the held names Evaluation lists (on screen and in the HTML export):
# the summary of :meth:`TargetNames.held_advice`. The copy an earlier version made of an
# index the conversion renames goes only after its table is applied -- dropping it first
# leaves the table without that index.
BLOCKED_NAMES_ADVICE = (
    "Drop or rename that object on the target, then apply -- except the copy an earlier "
    "version made of an index: apply that index's table first (it creates the index under "
    "its new name; a Replace of it also drops the copy), then drop the copy if it is still "
    "there."
)


class TargetNames:
    """The browsed target's names, matched the way Schema Apply matches them -- one rule
    for Evaluation (conflicts, limit counts, blocked names) and Schema Conversion (labels,
    the Replace/Skip prompt, the REPLACE confirmation), so the two steps cannot disagree.

    A qualified source name (``database.table`` / ``schema.table``, split on the first dot)
    is matched EXACTLY on stored names (the converter quotes every name, each part cut to
    63 bytes: :func:`pg_stored_name`), and only an object of the SAME kind counts
    (``views``: the source's view names); an unqualified one is matched case-insensitively
    against bare names in any schema. ``legacy_indexes`` (:class:`ConvertedNames`) names
    the copies an earlier version made of the indexes the conversion renames."""

    def __init__(
        self,
        target: TargetInventory,
        *,
        views: "Collection[str]" = (),
        legacy_indexes: "Optional[Mapping]" = None,
    ) -> None:
        self._holders = _target_holders(target)
        self._legacy_indexes = dict(legacy_indexes or {})
        self._unqualified = {
            relation.name.lower()
            for schema in target.schemas
            for relation in (*schema.tables, *schema.views)
        }
        self._views = set(views)
        self._own_views = {_stored_qualified(name) for name in self._views} - {None}

    def _kind(self, name: str) -> str:
        return "VIEW" if name in self._views else "TABLE"

    def exists(self, name: str) -> bool:
        """Whether the source relation ``name`` is already on the target."""
        stored = _stored_qualified(name)
        if stored is None:
            return name.strip().lower() in self._unqualified
        return self._holders.get(stored) == (self._kind(name), None)

    def _blocker(self, name: str) -> "Optional[tuple[tuple[str, str], str, Optional[str]]]":
        stored = _stored_qualified(name)
        holder = self._holders.get(stored) if stored is not None else None
        if holder is None or holder == (self._kind(name), None):
            return None
        return stored, holder[0], holder[1]  # type: ignore[return-value]

    def _index_copy(self, stored: "tuple[str, str]", owner: "Optional[str]") -> "Optional[str]":
        """The index the conversion now creates (on ``owner``) of which the index holding
        ``stored`` is an earlier version's copy, else ``None``."""
        copy_of = self._legacy_indexes.get(stored)
        return copy_of[1] if copy_of is not None and copy_of[0] == owner else None

    def blocked_by(self, name: str) -> "Optional[str]":
        """What ANOTHER kind of object holding ``name``'s stored name is (``"a view"``,
        ``"an index on s.t"``): Schema Apply refuses it in both modes. ``None`` otherwise."""
        blocker = self._blocker(name)
        if blocker is None:
            return None
        stored, kind, owner = blocker
        if kind != "INDEX":
            return f"a {kind.lower()}"
        renamed = self._index_copy(stored, owner)
        if renamed is not None:
            return f"the copy an earlier version made of index {renamed} on {owner}"
        return f"an index on {owner}"

    def held_advice(self, name: str) -> "Optional[str]":
        """What to do about the object :meth:`blocked_by` names (``None``: there is none).
        Drop or rename it -- unless it is an earlier version's copy of an index the
        conversion renames, which goes only once the renamed index is there: dropping it
        first leaves the table without that index (a UNIQUE one unenforced) until the
        table is applied again. The order Schema Apply itself gives."""
        blocker = self._blocker(name)
        if blocker is None:
            return None
        stored, kind, owner = blocker
        renamed = self._index_copy(stored, owner) if kind == "INDEX" else None
        if renamed is None:
            return "Drop or rename that object on the target, then apply."
        from dsql_migrator.core.schema_applier import _quoted_name

        drop = f"DROP INDEX {_quoted_name(*stored)}"
        if self._holders.get((stored[0], pg_stored_name(renamed))) == ("INDEX", owner):
            return f"{renamed} is already there, so drop the copy ({drop}), then apply."
        return (
            f"Apply {owner} first (it creates {renamed}; a Replace of it also drops the "
            f"copy), then drop the copy ({drop}) if it is still there, and apply."
        )

    def old_view_copy(self, name: str) -> "Optional[str]":
        """For a source view: the lower-case copy an earlier version created (unquoted)
        that a REPLACE drops with it (``schema.name``), else ``None``."""
        if name not in self._views:
            return None
        stored = _stored_qualified(name)
        if stored is None:
            return None
        folded = (pg_fold_unquoted(stored[0]), pg_fold_unquoted(stored[1]))
        if folded == stored or folded in self._own_views:
            return None
        if self._holders.get(folded) != ("VIEW", None):
            return None
        return f"{folded[0]}.{folded[1]}"


def relations_existing_on_target(
    names: "Sequence[str]",
    target: TargetInventory,
    *,
    views: "Collection[str]" = (),
) -> list[str]:
    """Return the ``names`` (source tables/views) that already exist on the target. Pure.

    The one matching rule for "this source relation is already there" (:class:`TargetNames`),
    shared by the Evaluation name-conflict list, the per-database limit counts (a relation
    that is already on the target adds nothing to them) and Schema Conversion. A name
    another kind of object holds is :func:`relations_blocked_on_target` instead. Input
    order is preserved.
    """
    matcher = TargetNames(target, views=views)
    return [name for name in names if matcher.exists(name)]


def relations_blocked_on_target(
    names: "Sequence[str]",
    target: TargetInventory,
    *,
    views: "Collection[str]" = (),
) -> "list[tuple[str, str]]":
    """``(name, what holds it)`` for each source table/view whose stored name ANOTHER kind
    of object holds on the target -- a view where a table goes, or an index (an earlier
    apply may have left one under a table's name). Schema Apply cannot create those in
    either mode until that object is dropped or renamed. Pure; input order is preserved."""
    matcher = TargetNames(target, views=views)
    blocked: list[tuple[str, str]] = []
    for name in names:
        holder = matcher.blocked_by(name)
        if holder is not None:
            blocked.append((name, holder))
    return blocked


# How many tables one check of tables_with_rows / tables_present reads. A round trip per table
# took minutes for hundreds of tables from a host that is not in the target's Region.
_TABLES_PER_CHECK = 25


def _check_tables(
    table_names: Sequence[str],
    *,
    limit: int,
    passed: Callable[[object], bool],
    connection_factory: Callable[[], Any],
    on_table: Optional[Callable[[], None]],
) -> set[str]:
    """The ``table_names`` whose ``SELECT 1 FROM <table> LIMIT <limit>`` runs and gives a
    first value that ``passed`` accepts (``None``: no row). One connection, read-only.

    :data:`_TABLES_PER_CHECK` tables are read in one statement, each in its own scalar
    subquery. A statement that fails names no table, so its tables are then read one by one:
    a table that is missing or cannot be read is left out, and never hides another.
    """
    from psycopg import sql

    def _first_row(names: "Sequence[str]") -> "Sequence[object]":
        reads = [
            sql.SQL("SELECT 1 FROM {table} LIMIT {limit}").format(
                table=_table_identifier(name), limit=sql.Literal(limit)
            )
            for name in names
        ]
        statement = reads[0] if len(reads) == 1 else sql.SQL("SELECT {reads}").format(
            reads=sql.SQL(", ").join(sql.SQL("({read})").format(read=read) for read in reads)
        )
        cursor = connection.cursor()
        try:
            cursor.execute(statement)
            row = cursor.fetchone()
        except Exception:
            # A failed statement can leave the transaction aborted, and every later one would
            # then fail as well. Harmless on an autocommit connection.
            try:
                connection.rollback()
            except Exception:  # noqa: BLE001 - best effort
                pass
            raise
        finally:
            _safe_close(cursor)
        if row is None and len(names) == 1:
            return (None,)
        if row is None or len(row) != len(names):
            raise ValueError("one value a table was expected")
        return row

    found: set[str] = set()
    names = list(table_names)
    connection = connection_factory()
    try:
        for start in range(0, len(names), _TABLES_PER_CHECK):
            group = names[start : start + _TABLES_PER_CHECK]
            if on_table is not None:
                for _name in group:
                    on_table()
            try:
                values = list(_first_row(group))
            except Exception:  # noqa: BLE001 - read one by one below
                if len(group) == 1:
                    continue
                values = []
            if values:
                found.update(name for name, value in zip(group, values) if passed(value))
                continue
            for name in group:
                try:
                    if passed(_first_row([name])[0]):
                        found.add(name)
                except Exception:  # noqa: BLE001 - missing or unreadable: left out
                    pass
    finally:
        _safe_close(connection)
    return found


def tables_with_rows(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
    on_table: Optional[Callable[[], None]] = None,
) -> set[str]:
    """Return which of ``table_names`` currently hold at least one row on target.

    Read-only: a cheap ``SELECT 1 FROM <table> LIMIT 1`` for each table, several tables in a
    statement (:func:`_check_tables`), over a single connection. Used by the Full Load
    "replace existing data" warning to tell the user exactly which selected target tables
    already contain data and would be dropped and recreated. A schema-qualified name
    (``schema.table``) is quoted with :class:`psycopg.sql.Identifier` (never interpolated). A
    table that does not exist or errors is treated as empty (it just will not be flagged).
    ``on_table`` is called once a table, before it is read, for a caller that shows how far
    it is.
    """
    return _check_tables(
        table_names, limit=1, passed=lambda value: value is not None,
        connection_factory=connection_factory, on_table=on_table,
    )


def tables_present(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
    on_table: Optional[Callable[[], None]] = None,
) -> set[str]:
    """Return which of ``table_names`` EXIST on the target (regardless of row count).

    Distinct from :func:`tables_with_rows`, which treats a missing table as "empty"
    (it only cares whether a table HAS rows): this tells "missing" apart from "empty",
    so the Full Load confirm can warn that an **append** into a non-existent target
    table will fail (a table deleted / never created by Schema Conversion). Read-only:
    ``SELECT 1 FROM <table> LIMIT 0`` for each table (:func:`_check_tables`), with the SAME
    identifier quoting the load uses (so it resolves the table exactly as the load
    would). A table that errors (does not exist) is simply absent from the result.
    ``on_table``: as in :func:`tables_with_rows`.
    """
    return _check_tables(
        table_names, limit=0, passed=lambda _value: True,
        connection_factory=connection_factory, on_table=on_table,
    )


def count_target_rows(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
) -> dict[str, Optional[int]]:
    """Return an exact ``COUNT(*)`` per target table (read-only).

    Used by the CDC/Full Load per-table progress view to show how many rows have
    actually landed on the target, so the operator can see Full Load completion
    and CDC replication converge table by table (MSK Connect does not publish a
    per-table replicated-row metric, so the only honest source is a direct count).
    A schema-qualified ``schema.table`` is quoted with :class:`psycopg.sql.
    Identifier` (never interpolated). A table that does not exist or errors maps to
    ``None`` (unknown) rather than 0, so "not created yet" is distinguishable from
    "empty". All counts run over one connection.
    """
    from psycopg import sql

    counts: dict[str, Optional[int]] = {}
    connection = connection_factory()
    try:
        for name in table_names:
            identifier = _table_identifier(name)
            statement = sql.SQL("SELECT COUNT(*) FROM {table}").format(
                table=identifier
            )
            cursor = connection.cursor()
            try:
                cursor.execute(statement)
                row = cursor.fetchone()
                counts[name] = int(row[0]) if row is not None else None
            except Exception:  # noqa: BLE001 - missing table/error -> unknown
                counts[name] = None
            finally:
                _safe_close(cursor)
    finally:
        _safe_close(connection)
    return counts


# The live primary key of one table, its columns in key order. Resolved through
# :func:`_relation_predicate` (``{where}``), so both halves of ``schema.table`` are BOUND
# PARAMETERS (never interpolated) and a bare name is matched against the current search
# path via pg_table_is_visible, mirroring how an unqualified INSERT would resolve.
#
# ``indkey`` is ordered by key position, so unnesting WITH ORDINALITY and ordering by it
# preserves the real key order -- (user_id, id) must not come back as (id, user_id), since
# the leading column is the whole point of the composite-key strategy.
#
# ``k.ord <= ix.indnkeyatts`` is REQUIRED, not a refinement. ``indkey`` lists the index's
# KEY columns followed by its non-key "included"/stored columns, and only the first
# ``indnkeyatts`` of them form the constraint. Aurora DSQL's primary indexes routinely carry
# the remaining columns as stored payload (verified on a live cluster: a 2-column table
# reported indnatts=2 with indnkeyatts=1, and an 11-table schema reported EVERY column for
# EVERY table). Without this bound the full column list came back, which then never equals
# the applied composite key -- so every append with a changed key would be refused with a
# message naming an absurd "actual" key. Cross-checked against
# information_schema.key_column_usage on the same cluster: 11/11 tables now agree.
_PRIMARY_KEY_COLUMNS_SQL = (
    "SELECT a.attname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid AND ix.indisprimary "
    "JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON TRUE "
    "JOIN pg_catalog.pg_attribute a "
    "  ON a.attrelid = c.oid AND a.attnum = k.attnum "
    "WHERE {where} AND k.ord <= ix.indnkeyatts "
    "ORDER BY k.ord"
)


def read_target_primary_key(connection: Any, table_name: str) -> "tuple[str, ...]":
    """The LIVE table's primary-key columns in key order, on an open connection. RAISES.

    ``()`` when the catalog shows no primary key: the table has none, or there is no such
    table (whose own reads then fail loudly). Validation pages a target table only by the
    key it enforces as unique, so it reads this once per table (G138); a read that fails
    raises, so the caller fails closed instead of assuming the source's key.
    """
    where, params = _relation_predicate(table_name)
    cursor = connection.cursor()
    try:
        cursor.execute(_PRIMARY_KEY_COLUMNS_SQL.format(where=where), params)
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)
    return tuple(str(row[0]) for row in rows or () if row and row[0])


# P4d: the stored name of the index that enforces a table's primary key -- the name a unique
# violation OF THE KEY carries (a PRIMARY KEY constraint and its index share their name).
_PRIMARY_KEY_INDEX_SQL = (
    "SELECT i.relname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid AND ix.indisprimary "
    "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
    "WHERE {where}"
)


def read_primary_key_index_name(connection: Any, table_name: str) -> Optional[str]:
    """The stored name of the LIVE table's primary-key index, on an open connection. RAISES.

    P4d: the Full Load tells a duplicate of a row's KEY (another writer inserted it first)
    from a duplicate under a secondary UNIQUE index (a data error) by the index a unique
    violation names. ``table_name`` resolves as the loader's INSERT does
    (:func:`_relation_predicate`). ``None`` when the catalog shows no primary key, or not
    exactly one. One read-only catalog query; a read that fails raises.
    """
    where, params = _relation_predicate(table_name)
    cursor = connection.cursor()
    try:
        cursor.execute(_PRIMARY_KEY_INDEX_SQL.format(where=where), params)
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)
    names = {str(row[0]) for row in rows or () if row and row[0]}
    return next(iter(names)) if len(names) == 1 else None


# What each column of one LIVE table can hold -- the read the CDC sink's value-fit guard makes
# (ValueFit.CATALOG_SQL) plus the character length -- for naming the column of a row Aurora
# DSQL refused with 22003 / 22001 (core.value_range).
_COLUMN_VALUE_LIMITS_SQL = (
    "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
    "numeric_scale FROM information_schema.columns WHERE {where}"
)


def _columns_predicate(table_name: str) -> "tuple[str, dict[str, object]]":
    """The ``information_schema.columns`` rows of ``table_name``: ``(WHERE, parameters)``."""
    schema, _, relname = table_name.partition(".")
    if relname:
        return (
            "table_schema = %(schema)s AND table_name = %(table)s",
            {"schema": schema, "table": relname},
        )
    return "table_schema = current_schema() AND table_name = %(table)s", {"table": table_name}


def read_column_value_limits(
    connection: Any, table_name: str
) -> "dict[str, tuple[str, Optional[int], Optional[int], Optional[int]]]":
    """``{stored column name: (data_type, character_maximum_length, numeric_precision,
    numeric_scale)}`` of the LIVE table, on an open connection. RAISES.

    ``schema.table`` is split on the FIRST dot, as the loader's INSERT names it; a bare name
    is looked up in ``current_schema()``. One read-only catalog query, names bound as
    parameters.
    """
    where, params = _columns_predicate(table_name)
    cursor = connection.cursor()
    try:
        cursor.execute(_COLUMN_VALUE_LIMITS_SQL.format(where=where), params)
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)

    def _int(value: object) -> Optional[int]:
        return None if value is None else int(value)  # type: ignore[arg-type]

    return {
        str(row[0]): (str(row[1] or ""), _int(row[2]), _int(row[3]), _int(row[4]))
        for row in rows or ()
        if row and row[0] is not None
    }


_COLUMN_TYPES_SQL = (
    "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
    "numeric_scale, datetime_precision FROM information_schema.columns WHERE {where}"
)


def _declared_type(
    data_type: str,
    length: Optional[int],
    precision: Optional[int],
    scale: Optional[int],
    time_precision: Optional[int],
) -> str:
    """One ``information_schema.columns`` type as a DDL writes it: ``varchar(5)``,
    ``numeric(20,4)``, ``timestamp(0)``."""
    name = {"character varying": "varchar", "character": "char"}.get(data_type, data_type)
    if length is not None:
        return f"{name}({length})"
    if name == "numeric" and precision is not None:
        return f"{name}({precision},{scale or 0})"
    if time_precision is not None and name.startswith("time"):
        head, _, zone = name.partition(" ")
        return f"{head}({time_precision}){' ' + zone if zone == 'with time zone' else ''}"
    return name


def read_declared_column_types(connection: Any, table_name: str) -> "dict[str, str]":
    """``{stored column name: declared type}`` of the LIVE table, on an open connection.
    RAISES. ``table_name`` resolves as in :func:`read_column_value_limits`; one read-only
    catalog query."""
    where, params = _columns_predicate(table_name)
    cursor = connection.cursor()
    try:
        cursor.execute(_COLUMN_TYPES_SQL.format(where=where), params)
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)
    return {
        str(row[0]): _declared_type(
            str(row[1]).lower(), *(None if v is None else int(v) for v in row[2:6])
        )
        for row in rows or ()
    }


def target_primary_key_columns(
    table_name: str,
    *,
    connection_factory: Callable[[], Any],
) -> Optional[list[str]]:
    """Return the target table's ACTUAL primary-key columns, in key order (read-only).

    The ground truth for "what key does the live target really have", read from
    ``pg_index``/``pg_attribute`` rather than inferred from the DDL the tool believes
    it applied. Full Load needs this on the append path: the applied conversion may
    ask for a composite ``(leading, id)`` key, and whether the target already has it
    decides between keying the idempotent load on those columns and refusing the load.
    Guessing either way is wrong -- assuming the target still has the source key
    blocks a correctly-migrated table, and assuming it has the new key could
    skip-wrong.

    ``table_name`` is ``schema.table`` (or bare, resolved against the search path); see
    :func:`read_target_primary_key`. Returns ``None`` when the key cannot be determined
    (table missing, no primary key, or any error), which callers MUST treat as "unknown"
    and not as "no key": an inability to read the catalog must never be mistaken for a
    definite answer.
    """
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> unknown
        return None
    try:
        return list(read_target_primary_key(connection, table_name)) or None
    except Exception:  # noqa: BLE001 - unreadable catalog -> unknown, never a guess
        return None
    finally:
        _safe_close(connection)


def target_unique_keys(
    table_name: str,
    *,
    connection_factory: Callable[[], Any],
) -> "Optional[list[list[str]]]":
    """Every unique index of the LIVE target table, as its key columns (read-only), or None.

    One ``pg_index`` read (G137): the Full Load's reader-shard guard needs the unique keys
    an APPEND target really enforces, which the applied DDL cannot be trusted to describe
    (an index added by hand, an edit applied since). The primary key's index is one of
    them; a partial, an invalid or a still-building unique index counts too -- each checks
    new writes. ``None`` (UNKNOWN, which the caller treats as a refusal) when the catalog
    cannot be read, the table has no unique index (it is missing, or has no primary key,
    which the tool requires: Full Load pages by it, CDC applies by it) or an index holds
    an expression (fewer named key columns than ``indnkeyatts``).
    """
    parts = table_name.split(".", 1)
    if len(parts) == 2:
        where_relation = "n.nspname = %(schema)s AND c.relname = %(table)s"
        params: dict[str, object] = {"schema": parts[0], "table": parts[1]}
    else:
        where_relation = (
            "c.relname = %(table)s AND pg_catalog.pg_table_is_visible(c.oid)"
        )
        params = {"table": parts[0]}
    statement = (
        "SELECT ix.indnkeyatts, "
        "  ARRAY(SELECT a.attname FROM pg_catalog.pg_attribute a "
        "        JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) "
        "          ON a.attnum = k.attnum "
        "        WHERE a.attrelid = c.oid AND k.ord <= ix.indnkeyatts "
        "        ORDER BY k.ord) AS key_columns "
        "FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid AND ix.indisunique "
        f"WHERE {where_relation}"
    )
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> unknown
        return None
    cursor = None
    try:
        cursor = connection.cursor()
        cursor.execute(statement, params)
        rows = cursor.fetchall()
    except Exception:  # noqa: BLE001 - unreadable catalog -> unknown, never a guess
        return None
    finally:
        if cursor is not None:
            _safe_close(cursor)
        _safe_close(connection)
    keys: list[list[str]] = []
    for row in rows or ():
        columns = [str(c) for c in (row[1] or ()) if c]
        if not columns or len(columns) != int(row[0] or 0):
            return None  # an expression key column (attnum 0) names no attribute
        keys.append(columns)
    return keys or None


def target_generated_columns(
    table_name: str,
    *,
    connection_factory: Callable[[], Any],
) -> "Optional[set[str]]":
    """Return the target table's ACTUAL generated columns (read-only), or ``None``.

    The ground truth for "does the live target compute this column", read from
    ``pg_attribute.attgenerated`` rather than inferred from the DDL the tool believes it
    applied -- the same two-signal split Full Load already uses for the primary key
    (:func:`target_primary_key_columns` on the append path vs
    :func:`~dsql_migrator.core.converter.parse_target_primary_key` on the recreate path).

    It matters because the applied DDL is NOT authoritative on the append path: a target
    created by an older build (which stripped the clause), by the customer's own DDL, or by
    an edited-then-reverted script can have an ORDINARY column where this run's conversion
    says GENERATED. Trusting the DDL there would drop the column from the INSERT and write
    NULL into every row -- silently, with no error and no quarantine.

    ``None`` means UNKNOWN (table missing, unreadable catalog, any error) and callers MUST
    NOT read it as "no generated columns": sending a value to a generated column fails the
    whole batch (428C9), and omitting one from an ordinary column nulls the data, so the
    only safe response to unknown is to refuse.

    Verified against a live Aurora DSQL cluster: a ``GENERATED ALWAYS AS (...) STORED``
    column reports ``attgenerated = 's'``.
    """
    parts = table_name.split(".", 1)
    if len(parts) == 2:
        schema, relname = parts
        where_relation = "n.nspname = %(schema)s AND c.relname = %(table)s"
        params: dict[str, object] = {"schema": schema, "table": relname}
    else:
        where_relation = (
            "c.relname = %(table)s AND pg_catalog.pg_table_is_visible(c.oid)"
        )
        params = {"table": parts[0]}
    statement = (
        "SELECT a.attname "
        "FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
        f"WHERE {where_relation} "
        "  AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated <> ''"
    )
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> unknown
        return None
    cursor = None
    try:
        cursor = connection.cursor()
        # Confirm the table EXISTS before reading "no generated columns" off an empty
        # result: a missing table would otherwise look identical to a plain one.
        cursor.execute(
            "SELECT 1 FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE {where_relation}",
            params,
        )
        if cursor.fetchone() is None:
            return None
        cursor.execute(statement, params)
        return {str(row[0]) for row in cursor.fetchall() if row and row[0]}
    except Exception:  # noqa: BLE001 - unreadable catalog -> unknown, never a guess
        return None
    finally:
        if cursor is not None:
            _safe_close(cursor)
        _safe_close(connection)


@dataclass(frozen=True)
class GeneratedColumnsRead:
    """What :func:`target_generated_columns_of` read: each existing table's generated
    columns, the tables that do not exist, and those whose catalog could not be read."""

    columns: "dict[str, set[str]]"
    missing: "tuple[str, ...]" = ()
    unreadable: "tuple[str, ...]" = ()
    # Every column of each existing table, generated or not.
    names: "dict[str, set[str]]" = field(default_factory=dict)


def target_generated_columns_of(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
) -> GeneratedColumnsRead:
    """The bulk twin of :func:`target_generated_columns`, over ONE connection: a DSQL
    connect mints an IAM token and does a TLS handshake, and Start CDC read every captured
    table this way. A missing table is told apart from an unreadable one (a connection
    failure makes every table unreadable)."""
    columns: dict[str, set[str]] = {}
    names: dict[str, set[str]] = {}
    missing: list[str] = []
    unreadable: list[str] = []
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every table unreadable
        return GeneratedColumnsRead(columns={}, unreadable=tuple(table_names))
    try:
        for table_name in table_names:
            parts = table_name.split(".", 1)
            if len(parts) == 2:
                where_relation = "n.nspname = %(schema)s AND c.relname = %(table)s"
                params: dict[str, object] = {"schema": parts[0], "table": parts[1]}
            else:
                where_relation = "c.relname = %(table)s AND pg_catalog.pg_table_is_visible(c.oid)"
                params = {"table": parts[0]}
            cursor = None
            try:
                cursor = connection.cursor()
                cursor.execute(
                    "SELECT a.attname, a.attgenerated "
                    "FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
                    "  AND a.attnum > 0 AND NOT a.attisdropped "
                    f"WHERE {where_relation}",
                    params,
                )
                rows = cursor.fetchall()
                if not rows:
                    missing.append(table_name)
                    continue
                columns[table_name] = {
                    str(row[0]) for row in rows if row and row[0] and row[1] not in (None, "")
                }
                names[table_name] = {str(row[0]) for row in rows if row and row[0]}
            except Exception:  # noqa: BLE001 - unreadable catalog -> unknown for this one
                unreadable.append(table_name)
            finally:
                if cursor is not None:
                    _safe_close(cursor)
    finally:
        _safe_close(connection)
    return GeneratedColumnsRead(
        columns=columns, missing=tuple(missing), unreadable=tuple(unreadable), names=names
    )


# The columns of every user table whose type is one a CDC sink plugin older than v58 binds as
# varchar (core.cdc NETWORK_COLUMN_TYPES, bound as %(types)s), as information_schema spells
# data_type -- the same catalog Evaluation's COLUMNS_QUERY reads.
NETWORK_COLUMNS_QUERY = (
    "SELECT table_schema, table_name, column_name, data_type "
    "FROM information_schema.columns "
    "WHERE table_schema <> ALL(%(excluded_schemas)s) AND data_type = ANY(%(types)s)"
)


def target_network_columns(
    *, connection_factory: Callable[[], Any]
) -> "dict[str, dict[str, str]]":
    """``{schema.table: {column: data_type}}`` of every user table column Aurora DSQL holds
    as inet, cidr, macaddr or macaddr8 (core.cdc ``NETWORK_COLUMN_TYPES``), read now (read-
    only). ONE catalog query over one connection, bounded by the number of such columns.

    Start CDC's check that the deployed sink plugin can stream every captured table reads it
    (``_cdc_ui._live_network_type_context``): the catalog Evaluation read may predate a
    reload that re-created a table from Schema Conversion's DDL. Raises when the target
    cannot be read -- never ``{}``, which would read as "none"."""
    from dsql_migrator.core.cdc import NETWORK_COLUMN_TYPES

    connection = connection_factory()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(
                NETWORK_COLUMNS_QUERY,
                {
                    "excluded_schemas": list(SYSTEM_SCHEMAS),
                    "types": sorted(NETWORK_COLUMN_TYPES),
                },
            )
            rows = list(cursor.fetchall())
        finally:
            _safe_close(cursor)
    finally:
        _safe_close(connection)
    found: dict[str, dict[str, str]] = {}
    for schema, table, column, data_type in rows:
        found.setdefault(f"{schema}.{table}", {})[str(column)] = str(data_type)
    return found


# The data types of the columns asked for (target_column_types), as information_schema spells
# data_type -- the same catalog Evaluation's COLUMNS_QUERY reads (a domain column reads as its
# base type, one over another domain as USER-DEFINED). Bound to the schemas, table names and column names asked for; the exact
# (schema, table, column) triples are kept from the rows.
COLUMN_TYPES_QUERY = (
    "SELECT table_schema, table_name, column_name, data_type, datetime_precision "
    "FROM information_schema.columns "
    "WHERE table_schema = ANY(%(schemas)s) AND table_name = ANY(%(tables)s) "
    "AND column_name = ANY(%(columns)s)"
)


def target_column_types(
    columns: "Mapping[str, Sequence[str]]",
    *,
    connection_factory: Callable[[], Any],
    with_precision: bool = False,
) -> "dict[str, dict[str, str]]":
    """``{schema.table: {column: data_type}}`` of the ``columns`` asked for (``{schema.table:
    [column, ...]}``, a name split at its first '.') that Aurora DSQL holds, read now (read-
    only); a table or column it does not hold is absent, and a name without a schema is not
    read. ONE catalog query over one connection (none when nothing is asked for), bounded by
    the columns so named. Each name is matched in its stored form (:func:`pg_stored_name`)
    and the answer is keyed by the names asked for. ``with_precision`` adds the digits of a second
    that a type keeps: ``timestamp without time zone(0)``.

    Start CDC's inet-key warning reads it (``_cdc_ui._live_inet_text_key_notice``): the
    catalog Evaluation read may predate a Drop & reload that re-created a table from Schema
    Conversion's DDL. Raises when the target cannot be read: an empty answer would read as
    "no such table"."""
    # (stored schema, stored table) -> {stored column: [(asked table, asked column), ...]}
    wanted: dict[tuple[str, str], dict[str, list[tuple[str, str]]]] = {}
    for name, names in columns.items():
        schema, dot, table = str(name).partition(".")
        if dot and names:
            stored = wanted.setdefault((pg_stored_name(schema), pg_stored_name(table)), {})
            for column in map(str, names):
                asked = stored.setdefault(pg_stored_name(column), [])
                if (f"{schema}.{table}", column) not in asked:
                    asked.append((f"{schema}.{table}", column))
    if not wanted:
        return {}
    connection = connection_factory()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(
                COLUMN_TYPES_QUERY,
                {
                    "schemas": sorted({schema for schema, _table in wanted}),
                    "tables": sorted({table for _schema, table in wanted}),
                    "columns": sorted({c for stored in wanted.values() for c in stored}),
                },
            )
            rows = list(cursor.fetchall())
        finally:
            _safe_close(cursor)
    finally:
        _safe_close(connection)
    found: dict[str, dict[str, str]] = {}
    for schema, table, column, data_type, precision in rows:
        kept = f"({precision})" if with_precision and precision is not None else ""
        for asked_table, asked_column in wanted.get((str(schema), str(table)), {}).get(
            str(column), ()
        ):
            found.setdefault(asked_table, {})[asked_column] = f"{data_type}{kept}"
    return found


# Every user trigger on a table in the schemas asked for (target_user_triggers), whatever its
# state: the callers filter on tgenabled ('O' enabled, 'A' always, 'D' disabled, 'R' replica
# only; TargetTrigger.fires) and on the events in tgtype (TargetTrigger.fires_on_load /
# fires_on_cdc), so the query has no tgenabled predicate. NOT t.tgisinternal leaves out the
# triggers PostgreSQL makes for a constraint. pg_get_triggerdef is the CREATE TRIGGER a
# dropped trigger is re-created from (it carries no enable state). relkind tells a view's
# trigger from a table's of the same name. Bounded by the number of user triggers in those
# schemas.
TARGET_TRIGGERS_QUERY = (
    "SELECT n.nspname, c.relname, t.tgname, t.tgenabled, t.tgtype, "
    "pg_catalog.pg_get_triggerdef(t.oid), c.relkind "
    "FROM pg_catalog.pg_trigger t "
    "JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "WHERE NOT t.tgisinternal AND n.nspname = ANY(%(schemas)s) "
    "ORDER BY n.nspname, c.relname, t.tgname"
)

# The names of the functions and procedures in the schemas asked for (target_routine_names):
# overloads share a name, so one row each is enough to say a routine exists under it.
TARGET_ROUTINES_QUERY = (
    "SELECT n.nspname, p.proname "
    "FROM pg_catalog.pg_proc p "
    "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
    "WHERE n.nspname = ANY(%(schemas)s)"
)


# The event bits of pg_trigger.tgtype (PostgreSQL's TRIGGER_TYPE_* in catalog/pg_trigger.h).
_TRIGGER_TYPE_INSERT = 1 << 2
_TRIGGER_TYPE_DELETE = 1 << 3
_TRIGGER_TYPE_UPDATE = 1 << 4


@dataclass(frozen=True)
class TargetTrigger:
    """One user trigger Aurora DSQL holds, as :data:`TARGET_TRIGGERS_QUERY` reads it. Its
    schema, table and name are as the catalog stores them (:func:`pg_stored_name`)."""

    schema: str
    table: str
    name: str
    # pg_trigger.tgenabled: 'O' (enabled), 'A' (always), 'D' (disabled), 'R' (replica only).
    enabled: str
    # pg_get_triggerdef: the CREATE TRIGGER statement, without a trailing ';'.
    definition: str
    # pg_trigger.tgtype: the events it fires on (and its timing and level). One built without
    # it counts as firing on INSERT, UPDATE and DELETE, every event the tool writes.
    tgtype: int = _TRIGGER_TYPE_INSERT | _TRIGGER_TYPE_DELETE | _TRIGGER_TYPE_UPDATE
    # pg_class.relkind of what it is on: 'r' (table), 'v' (view); None when not read.
    relkind: Optional[str] = None

    @property
    def qualified_table(self) -> str:
        return f"{self.schema}.{self.table}"

    @property
    def fires(self) -> bool:
        """Whether it is in a state that fires. An 'R' (ENABLE REPLICA) trigger never fires
        on Aurora DSQL: a session cannot set session_replication_role (0A000), so every
        session runs as 'origin' (verified live)."""
        return self.enabled in ("O", "A")

    @property
    def fires_on_load(self) -> bool:
        """Whether Full Load's writes fire it: :attr:`fires`, on INSERT. The load only
        inserts: a plain INSERT into a table it recreates, and for an appended one a plain
        INSERT of the keys the target lacks (never ``ON CONFLICT DO UPDATE``), so an UPDATE-,
        DELETE- or TRUNCATE-only trigger never fires during it."""
        return self.fires and bool(self.tgtype & _TRIGGER_TYPE_INSERT)

    @property
    def fires_on_upsert(self) -> bool:
        """Whether the CDC sink's upsert (``INSERT … ON CONFLICT DO UPDATE``) fires it:
        :attr:`fires`, on INSERT or UPDATE."""
        return self.fires and bool(self.tgtype & (_TRIGGER_TYPE_INSERT | _TRIGGER_TYPE_UPDATE))

    @property
    def fires_on_delete(self) -> bool:
        """Whether the CDC sink's DELETE (a source row's delete) fires it: :attr:`fires`, on
        DELETE."""
        return self.fires and bool(self.tgtype & _TRIGGER_TYPE_DELETE)

    @property
    def fires_on_cdc(self) -> bool:
        """Whether CDC's writes fire it: its upsert (:attr:`fires_on_upsert`) or its DELETE
        (:attr:`fires_on_delete`); a source TRUNCATE is dead-lettered, never applied."""
        return self.fires_on_upsert or self.fires_on_delete


def _schemas_bound(schemas: "Collection[str]") -> "list[str]":
    # The catalog holds a name cut to 63 bytes (a 64-character MySQL name migrates
    # shortened), so each schema is bound in that stored form.
    return sorted({pg_stored_name(str(schema)) for schema in schemas if schema})


def _read_by_schemas(
    statement: str, schemas: "list[str]", connection_factory: Callable[[], Any]
) -> "list[tuple]":
    """The rows of ``statement`` bound to ``{"schemas": schemas}``, over one connection that
    is closed whatever happens. Raises when the target cannot be read."""
    connection = connection_factory()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(statement, {"schemas": schemas})
            return list(cursor.fetchall())
        finally:
            _safe_close(cursor)
    finally:
        _safe_close(connection)


def target_user_triggers(
    schemas: "Collection[str]", *, connection_factory: Callable[[], Any]
) -> "tuple[TargetTrigger, ...]":
    """Every user trigger on a table in ``schemas`` that Aurora DSQL holds, read now (read-
    only), enabled or not, with its events and definition. Each schema is matched in its
    stored form (:func:`pg_stored_name`), and the triggers carry the stored names. ONE
    catalog query over one connection, none when no schema is asked for, bounded by the user
    triggers in those schemas.

    Raises when the target cannot be read: an empty answer would read as "no trigger"."""
    bound = _schemas_bound(schemas)
    if not bound:
        return ()
    rows = _read_by_schemas(TARGET_TRIGGERS_QUERY, bound, connection_factory)
    return tuple(
        TargetTrigger(
            schema=str(schema),
            table=str(table),
            name=str(name),
            enabled=str(enabled),
            definition="" if definition is None else str(definition),
            tgtype=int(tgtype),
            relkind=str(relkind),
        )
        for schema, table, name, enabled, tgtype, definition, relkind in rows
    )


def target_triggers(
    table_names: "Collection[str]", *, connection_factory: Callable[[], Any]
) -> "dict[str, tuple[TargetTrigger, ...]]":
    """``{schema.table: (trigger, ...)}`` of the user triggers on the tables asked for (each
    name split at its first '.'), enabled or not, read now (read-only), keyed by the name
    asked for. A table with no trigger, or one Aurora DSQL does not hold, is absent, and a
    name without a schema is not read. ONE catalog query (:func:`target_user_triggers` over
    the tables' schemas; none when nothing is asked for); only the exact (schema, table)
    pairs asked for are kept, each matched in its stored form (:func:`pg_stored_name`: a
    name over 63 bytes is stored cut, and the load's statements reach the table that way).

    Raises when the target cannot be read: an empty answer would read as "no trigger"."""
    wanted: dict[tuple[str, str], list[str]] = {}
    for name in table_names:
        schema, dot, table = str(name).partition(".")
        if dot and schema and table:
            asked = wanted.setdefault((pg_stored_name(schema), pg_stored_name(table)), [])
            if f"{schema}.{table}" not in asked:
                asked.append(f"{schema}.{table}")
    if not wanted:
        return {}
    found: dict[str, list[TargetTrigger]] = {}
    for trigger in target_user_triggers(
        {schema for schema, _table in wanted}, connection_factory=connection_factory
    ):
        for key in wanted.get((trigger.schema, trigger.table), ()):
            found.setdefault(key, []).append(trigger)
    return {key: tuple(triggers) for key, triggers in found.items()}


def target_routine_names(
    schemas: "Collection[str]", *, connection_factory: Callable[[], Any]
) -> "set[tuple[str, str]]":
    """``{(schema, name)}`` of the functions and procedures in ``schemas`` that Aurora DSQL
    holds, read now (read-only); overloads share one entry. Each schema is matched in its
    stored form (:func:`pg_stored_name`), and the names returned are the stored ones. ONE
    catalog query over one connection, none when no schema is asked for.

    Raises when the target cannot be read: an empty answer would read as "none there"."""
    bound = _schemas_bound(schemas)
    if not bound:
        return set()
    rows = _read_by_schemas(TARGET_ROUTINES_QUERY, bound, connection_factory)
    return {(str(schema), str(name)) for schema, name in rows}


# The live primary keys of many tables: _PRIMARY_KEY_COLUMNS_SQL for two lists of names.
_PRIMARY_KEYS_SQL = (
    "SELECT n.nspname, c.relname, a.attname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid AND ix.indisprimary "
    "JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON TRUE "
    "JOIN pg_catalog.pg_attribute a "
    "  ON a.attrelid = c.oid AND a.attnum = k.attnum "
    "WHERE n.nspname = ANY(%(schemas)s) AND c.relname = ANY(%(tables)s) "
    "AND k.ord <= ix.indnkeyatts "
    "ORDER BY n.nspname, c.relname, k.ord"
)


def _read_primary_keys(
    connection: Any, names: "Sequence[str]"
) -> "Optional[dict[tuple[str, str], list[str]]]":
    """``{(schema, table): key columns in key order}`` of the ``schema.table`` ``names`` that
    have a primary key, or ``None`` when the query failed."""
    pairs = [name.partition(".")[::2] for name in names]
    found: "dict[tuple[str, str], list[str]]" = {}
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(
                _PRIMARY_KEYS_SQL,
                {
                    "schemas": sorted({schema for schema, _table in pairs}),
                    "tables": sorted({table for _schema, table in pairs}),
                },
            )
            for schema, table, column in cursor.fetchall():
                found.setdefault((str(schema), str(table)), []).append(str(column))
        finally:
            _safe_close(cursor)
    except Exception:  # noqa: BLE001 - the caller reads the tables one by one
        try:
            connection.rollback()
        except Exception:  # noqa: BLE001 - best effort
            pass
        return None
    return found


def target_primary_keys(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
    on_table: Optional[Callable[[], None]] = None,
) -> dict[str, Optional[list[str]]]:
    """Return each table's ACTUAL primary-key columns, over ONE connection.

    The bulk twin of :func:`target_primary_key_columns`, with identical semantics (``None``
    == unknown / unreadable, never a guess): the ``schema.table`` names are read in ONE
    catalog query (:data:`_PRIMARY_KEYS_SQL`) on one connection. A connect mints an IAM
    token and does a TLS handshake, and a round trip per table took minutes for hundreds of
    tables from a host outside the target's Region.

    A connection failure maps every table to ``None`` (all unknown). When the one query
    fails, and for a name without a schema, the table is read on its own, so one bad
    relation never hides the rest. ``on_table``: as in :func:`tables_with_rows`.
    """
    result: dict[str, Optional[list[str]]] = {}
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every table unknown
        return {name: None for name in table_names}
    try:
        asked = {name for name in table_names if all(name.partition(".")[::2])}
        together: "Optional[dict[tuple[str, str], list[str]]]" = None
        if len(asked) > 1:
            together = _read_primary_keys(connection, sorted(asked))
        for table_name in table_names:
            if on_table is not None:
                on_table()
            if together is not None and table_name in asked:
                schema, _dot, relname = table_name.partition(".")
                result[table_name] = together.get((schema, relname)) or None
                continue
            parts = table_name.split(".", 1)
            if len(parts) == 2:
                schema, relname = parts
                where_relation = "n.nspname = %(schema)s AND c.relname = %(table)s"
                params: dict[str, object] = {"schema": schema, "table": relname}
            else:
                where_relation = (
                    "c.relname = %(table)s AND pg_catalog.pg_table_is_visible(c.oid)"
                )
                params = {"table": parts[0]}
            statement = (
                "SELECT a.attname "
                "FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid AND ix.indisprimary "
                "JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON TRUE "
                "JOIN pg_catalog.pg_attribute a "
                "  ON a.attrelid = c.oid AND a.attnum = k.attnum "
                f"WHERE {where_relation} AND k.ord <= ix.indnkeyatts "
                "ORDER BY k.ord"
            )
            cursor = None
            try:
                cursor = connection.cursor()
                cursor.execute(statement, params)
                columns = [str(row[0]) for row in cursor.fetchall() if row and row[0]]
                result[table_name] = columns or None
            except Exception:  # noqa: BLE001 - unreadable catalog -> unknown for this one
                result[table_name] = None
            finally:
                if cursor is not None:
                    _safe_close(cursor)
    finally:
        _safe_close(connection)
    return result


@dataclass(frozen=True)
class ColumnNullFacts:
    """One live target column as the exclusion overlay sees it.

    ``default_expr`` is ``pg_get_expr`` of its DEFAULT, verbatim (P0 F4: it round-trips
    through DROP/SET DEFAULT), and always ``None`` for a GENERATED column, whose
    ``pg_attrdef`` entry is the generation expression, not a DEFAULT.
    """

    not_null: bool
    default_expr: Optional[str]
    identity: bool = False
    generated: bool = False

    @property
    def computed(self) -> bool:
        """Aurora DSQL computes the value (identity / generated): never overlaid."""
        return self.identity or self.generated


@dataclass(frozen=True)
class TableOverlayFacts:
    """A live target table's overlay facts.

    ``has_rows`` is ``None`` when the row probe was not requested; ``primary_key`` is
    ``None`` when not requested and ``()`` when requested for a table without one. A
    column mapped to ``None`` is absent live.
    """

    exists: bool
    has_rows: Optional[bool]
    primary_key: "Optional[tuple[str, ...]]"
    columns: "Mapping[str, Optional[ColumnNullFacts]]"


def _relation_predicate(table_name: str) -> "tuple[str, dict[str, object]]":
    """The WHERE clause that resolves ``table_name`` exactly as the loader's INSERT does.

    ``schema.table`` (split on the FIRST dot, as :func:`_table_identifier`) names that
    relation; a bare name resolves through the search_path (``pg_table_is_visible``) --
    the same relation an unqualified INSERT or ALTER addresses. NOT the all-user-schemas
    rule of :func:`target_foreign_keys`, which could describe a different relation.
    """
    schema, _, relname = table_name.partition(".")
    if relname:
        return "n.nspname = %(schema)s AND c.relname = %(table)s", {
            "schema": schema,
            "table": relname,
        }
    return "c.relname = %(table)s AND pg_catalog.pg_table_is_visible(c.oid)", {
        "table": table_name
    }


def read_overlay_column_facts(
    connection: Any, table_name: str, columns: Sequence[str]
) -> "tuple[bool, dict[str, Optional[ColumnNullFacts]]]":
    """``(table exists, {column: facts or None})`` in ONE catalog statement. RAISES.

    Bound parameters only (no identifier in the SQL text). The result is keyed by the
    names ASKED for, each matched EXACTLY against its stored form (:func:`pg_stored_name`:
    a name over 63 bytes is stored cut, and the loader's INSERT and the ALTER reach it
    that way); two asked names that the catalog would store as one raise. It raises on
    any error on purpose: the overlay unit needs the exception to retry a 40001 and to
    replay a lost connection (``core.exclusion_overlay.apply_exclusion_overlay``).
    """
    by_stored: dict[str, str] = {}
    for column in columns:
        stored = pg_stored_name(column)
        if by_stored.setdefault(stored, column) != column:
            raise ValueError(
                f"{table_name}: columns {by_stored[stored]!r} and {column!r} are the same "
                "column on Aurora DSQL (identifiers are cut to 63 bytes)"
            )
    where, params = _relation_predicate(table_name)
    params = {**params, "columns": list(by_stored)}
    statement = (
        "SELECT a.attname, a.attnotnull, a.attidentity, a.attgenerated, "
        "pg_catalog.pg_get_expr(d.adbin, d.adrelid) "
        "FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 "
        "AND NOT a.attisdropped AND a.attname = ANY(%(columns)s) "
        "LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum "
        f"WHERE {where}"
    )
    cursor = connection.cursor()
    try:
        cursor.execute(statement, params)
        rows = cursor.fetchall()
    finally:
        _safe_close(cursor)
    facts: dict[str, Optional[ColumnNullFacts]] = {column: None for column in columns}
    if not rows:
        return False, facts
    for attname, notnull, identity, generated, default_expr in rows:
        asked = None if attname is None else by_stored.get(str(attname))
        if asked is None:
            continue  # the table exists; none of the asked columns does
        is_generated = bool(generated) and str(generated) != ""
        facts[asked] = ColumnNullFacts(
            not_null=bool(notnull),
            default_expr=None if is_generated else (
                None if default_expr is None else str(default_expr)
            ),
            identity=str(identity or "") in ("a", "d"),
            generated=is_generated,
        )
    return True, facts


# One OC001 on a connection used before a DDL (P0 F6) or a dropped socket must not make a
# table "unknown" (its load would then fail closed for nothing): each table's reads retry a
# 40001 or an XX000 (Aurora DSQL's temporary server unavailable) on the same connection, and
# a lost connection is replaced a bounded number of times.
_FACTS_OCC_ATTEMPTS = 3
_FACTS_RECONNECTS = 2


def target_overlay_facts(
    table_names: Sequence[str],
    columns_by_table: "Mapping[str, Sequence[str]]",
    *,
    connection_factory: Callable[[], Any],
    probe_rows: bool = True,
    primary_key_tables: "Collection[str]" = frozenset(),
    sleep: Callable[[float], None] = _time.sleep,
) -> "dict[str, Optional[TableOverlayFacts]]":
    """Each table's overlay facts over ONE connection; ``None`` = unknown.

    Every read is idempotent: a 40001 or an XX000 is retried on the same connection, and a
    transient connection loss reconnects (at most twice per call) and re-reads that table. A
    table whose reads still fail -- or any non-transient error, e.g. 42501 -- is unknown
    (best-effort rollback, then the next table); a connection that cannot be restored makes that
    table and every later one unknown, as a connect failure makes every table unknown. An
    absent table is ``exists=False`` with every column ``None``. ``probe_rows`` adds one
    ``SELECT 1 ... LIMIT 1`` per existing table; ``primary_key_tables`` adds one key read
    each. The connection is closed in a ``finally`` and never reused after an ALTER (P0 F6).
    """
    from psycopg import sql

    from dsql_migrator.core.occ import is_occ_conflict, with_occ_retry
    from dsql_migrator.core.target_connection import (
        is_server_unavailable,
        is_transient_connection_error,
    )

    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every table unknown
        return {name: None for name in table_names}

    wanted_pk = set(primary_key_tables)

    def _read_table(conn: Any, name: str) -> TableOverlayFacts:
        exists, columns = read_overlay_column_facts(
            conn, name, list(columns_by_table.get(name, ()))
        )
        if not exists:
            return TableOverlayFacts(False, False, None, columns)
        has_rows: Optional[bool] = None
        if probe_rows:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    sql.SQL("SELECT 1 FROM {table} LIMIT 1").format(
                        table=_table_identifier(name)
                    )
                )
                has_rows = cursor.fetchone() is not None
            finally:
                _safe_close(cursor)
        primary_key: Optional[tuple[str, ...]] = None
        if name in wanted_pk:
            where, params = _relation_predicate(name)
            cursor = conn.cursor()
            try:
                cursor.execute(
                    "SELECT a.attname FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    "JOIN pg_catalog.pg_index ix ON ix.indrelid = c.oid "
                    "AND ix.indisprimary "
                    "JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) "
                    "ON TRUE JOIN pg_catalog.pg_attribute a "
                    "ON a.attrelid = c.oid AND a.attnum = k.attnum "
                    f"WHERE {where} AND k.ord <= ix.indnkeyatts ORDER BY k.ord",
                    params,
                )
                primary_key = tuple(
                    str(row[0]) for row in cursor.fetchall() if row and row[0]
                )
            finally:
                _safe_close(cursor)
        return TableOverlayFacts(True, has_rows, primary_key, columns)

    def _rollback(conn: Any) -> None:
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001 - best effort
            pass

    def _attempt(conn: Any, name: str) -> TableOverlayFacts:
        try:
            return _read_table(conn, name)
        except Exception:
            _rollback(conn)
            raise

    retrying = with_occ_retry(
        max_attempts=_FACTS_OCC_ATTEMPTS,
        base_delay=0.05,
        sleep=sleep,
        retryable=lambda exc: is_occ_conflict(exc) or is_server_unavailable(exc),
    )(_attempt)
    result: dict[str, Optional[TableOverlayFacts]] = {}
    reconnects = 0
    try:
        for name in table_names:
            while True:
                if connection is None:  # lost for good: every later table is unknown
                    result[name] = None
                    break
                try:
                    result[name] = retrying(connection, name)
                    break
                except Exception as exc:  # noqa: BLE001 - classify, then this table unknown
                    if not is_transient_connection_error(exc):
                        result[name] = None
                        break
                    _safe_close(connection)
                    connection = None
                    if reconnects >= _FACTS_RECONNECTS:
                        continue
                    reconnects += 1
                    try:
                        connection = connection_factory()
                    except Exception:  # noqa: BLE001 - cannot reconnect
                        connection = None
    finally:
        if connection is not None:
            _safe_close(connection)
    return result


def target_foreign_keys(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
) -> dict[str, Optional[list[str]]]:
    """Return each table's ENFORCED foreign-key constraint names, over ONE connection.

    Aurora DSQL enforces foreign keys, and an enforced FK is incompatible with CDC: the
    sink applies change records across several tasks with no parent-before-child
    ordering, so a child row can arrive first and be rejected with SQLSTATE 23503 --
    which the sink classifies as a poison row and dead-letters permanently (no retry).
    The CDC-start precondition uses this to detect FKs left on the target (e.g. by a
    preceding ``Full load only`` run, whose post-load pass applies and validates them)
    BEFORE any streaming begins.

    Mirrors :func:`target_primary_keys`: one reused connection (a DSQL connect mints an
    IAM token + full TLS handshake, so N+1 handshakes would stall the confirm dialog),
    and the SAME "``None`` == unknown / unreadable, never a guess" contract. That
    contract is load-bearing here and the detection must FAIL CLOSED: reporting an
    unreadable catalog as "no foreign keys" would open the gate on exactly the case the
    gate exists for, so a connection failure maps EVERY table to ``None`` and a
    per-table query error maps just that table to ``None`` (never to ``[]``).

    ``[]`` therefore means "read the catalog, this table genuinely has none".

    Accepts qualified (``schema.table``) and unqualified (``table``) names, because the
    tool spells target tables both ways -- a single-database MySQL source yields
    unqualified names, while a cluster-wide MySQL or any PostgreSQL source yields
    ``schema.table`` (see ``core/introspector.py``). A bare name is resolved across every
    USER schema, deliberately NOT via ``pg_table_is_visible`` (which the sibling readers
    use): that depends on the connection's search_path -- the default
    ``"$user", public`` for the tool's DSQL connections -- so a target table in any other
    schema read back as ``[]`` and this gate opened with foreign keys still enforced.
    Those siblings are unaffected because a miss maps them to ``None`` (unknown); only
    here did it become a positive "there are none". If a bare name is constrained in
    SEVERAL user schemas the answer is ``None`` (ambiguous), never a guess.
    """
    result: dict[str, Optional[list[str]]] = {}
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every table UNKNOWN (never [])
        return {name: None for name in table_names}
    try:
        for table_name in table_names:
            parts = table_name.split(".", 1)
            if len(parts) == 2:
                schema, relname = parts
                where_relation = "n.nspname = %(schema)s AND c.relname = %(table)s"
                params: dict[str, object] = {"schema": schema, "table": relname}
            else:
                # Deliberately NOT pg_table_is_visible(): that depends on the
                # connection's search_path, which for the tool's DSQL connections is the
                # default '"$user", public'. A target table in any other schema (the
                # normal case for a schema-qualified conversion) then read back as [] ==
                # "genuinely none", so the CDC gate opened with enforced foreign keys
                # still in place -- fail OPEN, the exact opposite of its contract
                # (live-confirmed). Resolve the bare relname across every USER schema
                # instead, so the answer never depends on session state.
                where_relation = (
                    "c.relname = %(table)s AND n.nspname <> ALL(%(system)s)"
                )
                params = {"table": parts[0], "system": list(SYSTEM_SCHEMAS)}
            # contype='f' == foreign key. conrelid is the CHILD (referencing) table, so
            # this lists the constraints that would reject an out-of-order child row.
            # NB convalidated is deliberately NOT read: it is False right after
            # ADD ... NOT VALID and True after the async VALIDATE, so it says nothing
            # about who created the constraint -- name+table matching is the only safe
            # ownership test.
            # n.nspname is selected so an AMBIGUOUS bare name (same relname in several
            # user schemas) can be detected rather than silently merged.
            statement = (
                "SELECT n.nspname, con.conname "
                "FROM pg_catalog.pg_constraint con "
                "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE con.contype = 'f' AND {where_relation} "
                "ORDER BY n.nspname, con.conname"
            )
            cursor = None
            try:
                cursor = connection.cursor()
                cursor.execute(statement, params)
                rows = [
                    (str(row[0]), str(row[1]))
                    for row in cursor.fetchall()
                    if row and row[1]
                ]
                schemas = {schema for schema, _name in rows}
                if len(schemas) > 1:
                    # The bare name matched constrained tables in more than one schema,
                    # so we cannot tell WHICH one is the migration target. Report unknown
                    # (blocking) rather than guessing or merging: over-reporting here
                    # costs a re-check, under-reporting costs silently dropped rows.
                    result[table_name] = None
                else:
                    result[table_name] = [name for _schema, name in rows]
            except Exception:  # noqa: BLE001 - unreadable catalog -> UNKNOWN, not "none"
                result[table_name] = None
            finally:
                if cursor is not None:
                    _safe_close(cursor)
    finally:
        _safe_close(connection)
    return result


@dataclass(frozen=True)
class ForeignKeyValidationRead:
    """One preserved foreign key as Aurora DSQL reports it (G142).

    ``present``: ``pg_constraint`` holds the constraint on its child table; ``validated``:
    its ``convalidated`` -- true only once an ``ALTER TABLE ASYNC ... VALIDATE CONSTRAINT``
    succeeded (``ADD ... NOT VALID`` leaves it false). ``job_status`` / ``job_details``:
    the ``sys.jobs`` row of the validation job id the tool recorded for it, ``None`` when
    there is no id or Aurora DSQL has no such row (it drops a finished job after about 30
    minutes). ``jobs_read`` is False when ``sys.jobs`` could not be read at all.
    """

    present: bool
    validated: bool
    job_status: Optional[str] = None
    job_details: Optional[str] = None
    jobs_read: bool = True


def _fk_relation_where(table_name: str) -> "tuple[str, dict[str, object]]":
    """The child-table predicate of :func:`target_foreign_keys`: a ``schema.table`` names
    that relation, a bare name is looked up across every USER schema (never through the
    connection's search_path)."""
    parts = table_name.split(".", 1)
    if len(parts) == 2:
        return "n.nspname = %(schema)s AND c.relname = %(table)s", {
            "schema": parts[0],
            "table": parts[1],
        }
    return "c.relname = %(table)s AND n.nspname <> ALL(%(system)s)", {
        "table": parts[0],
        "system": list(SYSTEM_SCHEMAS),
    }


def foreign_key_validation_states(
    keys: "Sequence[tuple[str, str]]",
    job_ids: "Optional[Mapping[tuple[str, str], str]]" = None,
    *,
    connection_factory: Callable[[], Any],
    sleep: Callable[[float], None] = _time.sleep,
) -> "dict[tuple[str, str], Optional[ForeignKeyValidationRead]]":
    """Each ``(child table, constraint)`` key's validation state on Aurora DSQL, over ONE
    connection; ``None`` = unknown (G142).

    The verdict on the rows already in a child table is Aurora DSQL's own: the async
    ``VALIDATE CONSTRAINT`` job either succeeds -- ``pg_constraint.convalidated`` turns
    true -- or fails, which ``sys.jobs`` shows with its ``details`` (live-verified; the
    statement itself never raises for it). So this reads, per child table, its foreign
    keys and their ``convalidated`` (names matched as the catalog stores them,
    :func:`pg_stored_name`; a bare table name across every user schema, and one found in
    several is unknown), and ``sys.jobs`` BY the job ids the tool recorded -- never by
    name, and never through ``sys.wait_for_job``, which blocks for as long as an id it
    does not know stays unknown. Read-only. A 40001 or an XX000 is read again on the same
    connection; a table whose read still fails is unknown, and ``sys.jobs`` that cannot be
    read leaves each key's job fields empty (``jobs_read`` False) rather than unknown.
    """
    from dsql_migrator.core.occ import is_occ_conflict, with_occ_retry
    from dsql_migrator.core.target_connection import is_server_unavailable

    ordered = list(dict.fromkeys(keys))
    result: "dict[tuple[str, str], Optional[ForeignKeyValidationRead]]" = {
        key: None for key in ordered
    }
    if not ordered:
        return result
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every key unknown
        return result

    def _rows(conn: Any, statement: str, params: Mapping[str, object]) -> list:
        cursor = conn.cursor()
        try:
            cursor.execute(statement, params)
            return list(cursor.fetchall() or ())
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 - best effort
                pass
            raise
        finally:
            _safe_close(cursor)

    read = with_occ_retry(
        max_attempts=_FACTS_OCC_ATTEMPTS,
        base_delay=0.05,
        sleep=sleep,
        retryable=lambda exc: is_occ_conflict(exc) or is_server_unavailable(exc),
    )(_rows)
    # Per key READ: None = no such constraint on the child, else its convalidated. A key
    # missing here could not be read (unknown).
    found: "dict[tuple[str, str], Optional[bool]]" = {}
    try:
        constraints: "dict[str, list[str]]" = {}
        for table_name, constraint in ordered:
            constraints.setdefault(table_name, []).append(constraint)
        for table_name, names in constraints.items():
            where, params = _fk_relation_where(table_name)
            try:
                rows = read(
                    connection,
                    "SELECT n.nspname, con.conname, con.convalidated "
                    "FROM pg_catalog.pg_constraint con "
                    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    f"WHERE con.contype = 'f' AND {where}",
                    params,
                )
            except Exception:  # noqa: BLE001 - unreadable -> this table's keys unknown
                continue
            if len({str(row[0]) for row in rows if row}) > 1:
                continue  # an ambiguous bare name: unknown, never a guess
            stored = {str(row[1]): bool(row[2]) for row in rows if row and row[1]}
            for constraint in names:
                found[(table_name, constraint)] = stored.get(pg_stored_name(constraint))
        recorded = {
            key: str(job)
            for key, job in (job_ids or {}).items()
            if key in found and job
        }
        jobs: "dict[str, tuple[Optional[str], Optional[str]]]" = {}
        jobs_read = True
        if recorded:
            try:
                for row in read(
                    connection,
                    "SELECT job_id, status, details FROM sys.jobs "
                    "WHERE job_id = ANY(%(ids)s)",
                    {"ids": sorted(set(recorded.values()))},
                ):
                    if row and row[0] is not None:
                        jobs[str(row[0])] = (
                            str(row[1]).lower() if row[1] is not None else None,
                            str(row[2]) if row[2] else None,
                        )
            except Exception:  # noqa: BLE001 - the catalog still answers convalidated
                jobs_read = False
        for key, validated in found.items():
            status, details = jobs.get(recorded.get(key, ""), (None, None))
            result[key] = ForeignKeyValidationRead(
                present=validated is not None,
                validated=bool(validated),
                job_status=status,
                job_details=details,
                jobs_read=jobs_read,
            )
    finally:
        _safe_close(connection)
    return result


def unique_index_state(
    table_name: str,
    columns: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
) -> Optional[str]:
    """Return ``"valid"`` / ``"building"`` / ``"absent"`` for a unique index on ``columns``.

    Why this exists: an ``ADD CONSTRAINT ... FOREIGN KEY`` needs a UNIQUE index covering
    exactly the referenced columns, and DSQL raises the SAME error (SQLSTATE 42830,
    ``there is no unique constraint matching given keys for referenced table``) whether
    that index is MISSING or merely still BUILDING. The distinction decides what to do:

    * ``building`` -- its ``CREATE INDEX ASYNC`` has not finished, so the ADD
      will succeed shortly. WAIT. (Live-verified on DSQL: right after
      ``CREATE UNIQUE INDEX ASYNC`` the index row exists with ``indisvalid = false`` and
      the ADD fails 42830; once ``indisvalid`` flips true the same ADD succeeds.)
    * ``absent`` -- no such index at all, so waiting is pointless. Fail fast with an
      actionable message.
    * ``valid`` -- ready; a 42830 then means something else is wrong.

    ``None`` means the catalog could not be read (unknown) -- callers must not treat that
    as ``absent``. Column ORDER need not match: a unique index on the same SET of key
    columns satisfies the foreign key. They are matched as the catalog stores them
    (:func:`pg_stored_names`).
    """
    wanted = pg_stored_names(columns)
    if not wanted:
        return None
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> unknown, never "absent"
        return None
    parts = table_name.split(".", 1)
    if len(parts) == 2:
        where_relation = "n.nspname = %(schema)s AND t.relname = %(table)s"
        params: dict[str, object] = {"schema": parts[0], "table": parts[1]}
    else:
        # Bare name: resolve across every USER schema rather than via the connection's
        # search_path (the default '"$user", public', which would miss the target).
        where_relation = "t.relname = %(table)s AND n.nspname <> ALL(%(system)s)"
        params = {"table": parts[0], "system": list(SYSTEM_SCHEMAS)}
    statement = (
        "SELECT i.relname, ix.indisvalid, "
        "  ARRAY(SELECT a.attname FROM pg_catalog.pg_attribute a "
        "        JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) "
        "          ON a.attnum = k.attnum "
        "        WHERE a.attrelid = t.oid AND k.ord <= ix.indnkeyatts "
        "        ORDER BY k.ord) AS key_columns "
        "FROM pg_catalog.pg_index ix "
        "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
        "JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace "
        # A partial unique index (Schema Conversion carries PostgreSQL's) is unique only
        # within its predicate, so it is no key for the stream.
        f"WHERE ix.indisunique AND ix.indpred IS NULL AND {where_relation}"
    )
    cursor = None
    try:
        cursor = connection.cursor()
        cursor.execute(statement, params)
        rows = cursor.fetchall()
    except Exception:  # noqa: BLE001 - unreadable catalog -> unknown
        return None
    finally:
        if cursor is not None:
            _safe_close(cursor)
        _safe_close(connection)
    building = False
    for row in rows or ():
        key_columns = [str(c) for c in (row[2] or ())]
        if set(key_columns) != set(wanted):
            continue
        if row[1]:
            return "valid"
        building = True
    return "building" if building else "absent"


def target_index_names(
    table_name: str,
    *,
    connection_factory: Callable[[], Any],
    sleep: Callable[[float], None] = _time.sleep,
) -> "Optional[set[str]]":
    """The stored names of the indexes ON ``table_name`` on Aurora DSQL (read-only), or None.

    P4a: a retry that submits a loaded table's secondary indexes without reloading it
    skips each one that already exists -- the run that ended may have submitted it -- and
    an index name is per schema, so the check is by the relation the index is on, never
    by the name alone. ``table_name`` is ``schema.table``, or a bare name looked up across
    every user schema (one found in several schemas is unknown). Its primary key's index is
    among them; a still-building or invalid index counts too (it exists). One catalog read;
    a 40001 or an XX000 is read again on the same connection. ``None`` (unknown: the caller
    submits every DDL) when it still fails or Aurora DSQL cannot be reached; an empty set
    when the relation has no index, or there is no such relation.
    """
    from dsql_migrator.core.occ import is_occ_conflict, with_occ_retry
    from dsql_migrator.core.target_connection import is_server_unavailable

    where, params = _fk_relation_where(table_name)
    statement = (
        "SELECT n.nspname, i.relname "
        "FROM pg_catalog.pg_index ix "
        "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
        "JOIN pg_catalog.pg_class c ON c.oid = ix.indrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE {where}"
    )
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> unknown
        return None

    def _rows(conn: Any) -> list:
        cursor = conn.cursor()
        try:
            cursor.execute(statement, params)
            return list(cursor.fetchall() or ())
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 - best effort
                pass
            raise
        finally:
            _safe_close(cursor)

    read = with_occ_retry(
        max_attempts=_FACTS_OCC_ATTEMPTS,
        base_delay=0.05,
        sleep=sleep,
        retryable=lambda exc: is_occ_conflict(exc) or is_server_unavailable(exc),
    )(_rows)
    try:
        rows = read(connection)
    except Exception:  # noqa: BLE001 - unreadable catalog -> unknown, never "none exist"
        return None
    finally:
        _safe_close(connection)
    if len({str(row[0]) for row in rows if row}) > 1:
        return None  # an ambiguous bare name: unknown, never a guess
    return {str(row[1]) for row in rows if row and row[1]}


# P4b: a sys.jobs status that ends an index build. Any other status still listed (submitted,
# processing) is a build Aurora DSQL has not finished.
_BUILD_COMPLETED = frozenset({"completed"})
_BUILD_FAILED = frozenset({"failed", "cancelled", "canceled"})
# The reason recorded for a build whose job Aurora DSQL no longer lists while its index is
# not valid (or not there): the job ended, and not with a usable index.
INDEX_BUILD_UNLISTED_DETAILS = "no longer listed by Aurora DSQL and the index is not valid"


@dataclass(frozen=True)
class IndexBuildRead:
    """One secondary-index build as Aurora DSQL reports it (P4b).

    ``status`` is ``"building"``, ``"completed"`` or ``"failed"``. ``details``: a failed
    build's reason as ``sys.jobs`` holds it -- RAW, it may name a key value, so a caller
    sanitizes it before it is kept or shown (Property 7). ``unlisted``: this "failed" is the
    inference for a job id ``sys.jobs`` does not list while the index is not valid, which
    holds only once the job can have aged out (about 30 minutes after it ended) -- the
    caller weighs it against the submission time (``fold_index_build_reads``).
    """

    status: str
    details: Optional[str] = None
    unlisted: bool = False


# A UNIQUE index's state on Aurora DSQL (target_unique_indexes).
INDEX_VALID = "valid"
INDEX_BUILDING = "building"
INDEX_NOT_VALID = "not valid"


def target_unique_indexes(
    table_names: "Collection[str]",
    *,
    connection_factory: Callable[[], Any],
    sleep: Callable[[float], None] = _time.sleep,
) -> "dict[str, dict[str, str]]":
    """``{table: {index: state}}`` of the UNIQUE indexes, the primary keys' left out, that
    Aurora DSQL has on each of ``table_names`` (``schema.table``; a name without a schema is
    not read): :data:`INDEX_VALID`, :data:`INDEX_BUILDING` (not valid yet, its ``CREATE``
    still listed as running) or :data:`INDEX_NOT_VALID` (a build that ended without it).
    Index names are the stored ones; a table with none is absent.

    One connection, two catalog reads bounded by the schemas' indexes. ``sys.jobs`` is read
    first: read after ``pg_index``, a build that finished in between would be neither
    running nor valid. A 40001 or an XX000 is read again. Raises when the target cannot be
    read: an empty answer would read as "no unique index"."""
    from dsql_migrator.core.occ import is_occ_conflict, with_occ_retry
    from dsql_migrator.core.target_connection import is_server_unavailable

    wanted: "dict[tuple[str, str], str]" = {}
    for name in table_names:
        schema, dot, table = str(name).partition(".")
        if dot and schema and table:
            wanted[(pg_stored_name(schema), pg_stored_name(table))] = str(name)
    if not wanted:
        return {}
    connection = connection_factory()

    def _rows(statement: str, params: Mapping[str, object]) -> list:
        cursor = connection.cursor()
        try:
            cursor.execute(statement, params)
            return list(cursor.fetchall() or ())
        except Exception:
            try:
                connection.rollback()
            except Exception:  # noqa: BLE001 - best effort
                pass
            raise
        finally:
            _safe_close(cursor)

    read = with_occ_retry(
        max_attempts=_FACTS_OCC_ATTEMPTS,
        base_delay=0.05,
        sleep=sleep,
        retryable=lambda exc: is_occ_conflict(exc) or is_server_unavailable(exc),
    )(_rows)
    try:
        # "schema.index", as Aurora DSQL lists it.
        running = {
            str(row[0]).replace('"', "")
            for row in read(
                "SELECT object_name FROM sys.jobs "
                "WHERE job_type = 'INDEX_BUILD' AND status IN ('submitted', 'processing')",
                {},
            )
            if row and row[0]
        }
        rows = read(
            "SELECT n.nspname, c.relname, i.relname, ix.indisvalid "
            "FROM pg_catalog.pg_index ix "
            "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
            "JOIN pg_catalog.pg_class c ON c.oid = ix.indrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE ix.indisunique AND NOT ix.indisprimary AND n.nspname = ANY(%(schemas)s)",
            {"schemas": sorted({schema for schema, _table in wanted})},
        )
    finally:
        _safe_close(connection)
    found: "dict[str, dict[str, str]]" = {}
    for schema, table, index, valid in rows:
        name = wanted.get((str(schema), str(table)))
        if name is None:
            continue
        found.setdefault(name, {})[str(index)] = (
            INDEX_VALID
            if valid
            else INDEX_BUILDING
            if f"{schema}.{index}".replace('"', "") in running
            else INDEX_NOT_VALID
        )
    return found


def index_build_states(
    builds: Sequence[Any],
    *,
    connection_factory: Callable[[], Any],
    sleep: Callable[[float], None] = _time.sleep,
) -> "dict[tuple[str, str], Optional[IndexBuildRead]]":
    """Each recorded build's state on Aurora DSQL over ONE connection, keyed ``(table,
    index)``; ``None`` = unknown (read again at the next poll).

    ``builds`` carry ``table``, ``index`` (the stored name) and ``job_id`` (``IndexBuild``).
    First ``sys.jobs`` BY the job ids the tool recorded -- never by name or type (a drained
    cluster also waits for DROP and ANALYZE jobs), and never through ``sys.wait_for_job``,
    which blocks for as long as an id is unknown to it: ``submitted`` / ``processing`` (any
    status still listed that did not end it) is building, ``completed`` completed,
    ``failed`` / ``cancelled`` failed with its raw details. Then, for a build with no job id
    or whose id ``sys.jobs`` no longer lists (Aurora DSQL drops a finished job about 30
    minutes after it ends), one ``pg_index`` read per relation (``schema.table``, or a bare
    name across the user schemas; one found in several is unknown): a valid index is built;
    one that is not valid or not there did not build when it had a job id
    (:data:`INDEX_BUILD_UNLISTED_DETAILS`, marked ``unlisted``: the caller decides it only
    once the job can have aged out) and is still building when it had none.

    Read-only. A 40001 or an XX000 is read again on the same connection. A relation that
    still cannot be read, or no connection at all, leaves its builds unknown; so does a
    ``sys.jobs`` that cannot be read, for a build with an id whose index is not valid yet.
    """
    from dsql_migrator.core.occ import is_occ_conflict, with_occ_retry
    from dsql_migrator.core.target_connection import is_server_unavailable

    result: "dict[tuple[str, str], Optional[IndexBuildRead]]" = {}
    ids: "dict[tuple[str, str], str]" = {}
    for build in builds or ():
        key = (str(getattr(build, "table", "")), str(getattr(build, "index", "")))
        result.setdefault(key, None)
        job_id = getattr(build, "job_id", None)
        if job_id and key not in ids:
            ids[key] = str(job_id)
    ordered = list(result)
    if not ordered:
        return result
    try:
        connection = connection_factory()
    except Exception:  # noqa: BLE001 - cannot connect -> every build unknown
        return result

    def _rows(conn: Any, statement: str, params: Mapping[str, object]) -> list:
        cursor = conn.cursor()
        try:
            cursor.execute(statement, params)
            return list(cursor.fetchall() or ())
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 - best effort
                pass
            raise
        finally:
            _safe_close(cursor)

    read = with_occ_retry(
        max_attempts=_FACTS_OCC_ATTEMPTS,
        base_delay=0.05,
        sleep=sleep,
        retryable=lambda exc: is_occ_conflict(exc) or is_server_unavailable(exc),
    )(_rows)
    try:
        listed: "dict[str, tuple[str, Optional[str]]]" = {}
        jobs_read = True
        if ids:
            try:
                for row in read(
                    connection,
                    "SELECT job_id, status, details FROM sys.jobs "
                    "WHERE job_id = ANY(%(ids)s)",
                    {"ids": sorted(set(ids.values()))},
                ):
                    if row and row[0] is not None:
                        listed[str(row[0])] = (
                            str(row[1] or "").strip().lower(),
                            str(row[2]) if row[2] else None,
                        )
            except Exception:  # noqa: BLE001 - pg_index still says which ones are built
                jobs_read = False
        by_relation: "dict[str, list[tuple[str, str]]]" = {}
        for key in ordered:
            job = listed.get(ids.get(key, ""))
            if job is None:
                by_relation.setdefault(key[0], []).append(key)
            elif job[0] in _BUILD_COMPLETED:
                result[key] = IndexBuildRead("completed")
            elif job[0] in _BUILD_FAILED:
                result[key] = IndexBuildRead("failed", job[1])
            else:
                result[key] = IndexBuildRead("building")
        for table_name, keys in by_relation.items():
            where, params = _fk_relation_where(table_name)
            try:
                rows = read(
                    connection,
                    "SELECT n.nspname, i.relname, ix.indisvalid "
                    "FROM pg_catalog.pg_index ix "
                    "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
                    "JOIN pg_catalog.pg_class c ON c.oid = ix.indrelid "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    f"WHERE {where}",
                    params,
                )
            except Exception:  # noqa: BLE001 - unreadable -> this relation's builds unknown
                continue
            if len({str(row[0]) for row in rows if row}) > 1:
                continue  # an ambiguous bare name: unknown, never a guess
            valid = {str(row[1]): bool(row[2]) for row in rows if row and row[1]}
            for key in keys:
                if valid.get(pg_stored_name(key[1])):
                    result[key] = IndexBuildRead("completed")
                elif key not in ids:
                    result[key] = IndexBuildRead("building")
                elif jobs_read:
                    result[key] = IndexBuildRead(
                        "failed", INDEX_BUILD_UNLISTED_DETAILS, unlisted=True
                    )
                # else: sys.jobs could not be read -- its job may still run: unknown
    finally:
        _safe_close(connection)
    return result


# The value-required columns of the tables asked for (target_required_columns_without_default):
# one row per column, and one with a NULL column for a table that has none, so a table Aurora
# DSQL does not hold is told apart from one with nothing required.
REQUIRED_COLUMNS_QUERY = (
    "SELECT n.nspname, c.relname, a.attname "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
    "AND a.attnum > 0 AND NOT a.attisdropped "
    "AND a.attnotnull AND NOT a.atthasdef AND a.attidentity = '' "
    "WHERE n.nspname = ANY(%(schemas)s) AND c.relname = ANY(%(tables)s) "
    "ORDER BY n.nspname, c.relname, a.attnum"
)


def target_required_columns_without_default(
    table_names: Sequence[str],
    *,
    connection_factory: Callable[[], Any],
) -> "dict[str, list[str]]":
    """``{schema.table: [column, ...]}`` of the target columns that MUST be given a value on
    INSERT, for the ``table_names`` that Aurora DSQL holds (read-only).

    Full Load builds its INSERT column list from the SOURCE table, so any column
    present only on the target is left out of every INSERT. That is fine when the
    column can take an absent value -- it is nullable, or has a DEFAULT (including a
    generated/identity column, which supplies its own value). It is NOT fine for a
    ``NOT NULL`` column with no default: the row has nothing to put there and the
    load fails with a not-null violation partway through (verified on a live DSQL
    cluster). This lists exactly those columns so the prerequisite check can compare
    them against the source and fail before the load starts rather than mid-run.

    A column is EXCLUDED (can take an absent value) when any of these holds:
    ``NOT attnotnull`` (nullable), ``atthasdef`` (an explicit ``DEFAULT``), or
    ``attidentity <> ''`` (a ``GENERATED``/identity column). The last is not
    redundant: verified on a live DSQL cluster, an identity column reports
    ``atthasdef = false`` -- DSQL records identity in ``attidentity``, not
    ``pg_attrdef`` -- so an ``atthasdef``-only test wrongly flags every identity
    column as value-required. ``attnum > 0`` skips system columns and
    ``NOT attisdropped`` skips dropped ones.

    ONE catalog query over one connection for all the tables (none when nothing is asked
    for): each connect mints an IAM token and does a TLS handshake, so one per table took
    minutes for hundreds of them. The names are bound parameters, each matched in its stored
    form (:func:`pg_stored_name`), and the answer is keyed by the names asked for.

    A table that is missing, or a name without a schema, is absent from the answer: unlike
    ``[]`` ("the table exists and every extra column can take an absent value") that is
    "unknown". Raises when the target cannot be read, so it never reads as "no such table"."""
    wanted: dict[tuple[str, str], list[str]] = {}
    for name in table_names:
        stored = _stored_qualified(name)
        if stored is not None:
            wanted.setdefault(stored, []).append(name)
    if not wanted:
        return {}
    connection = connection_factory()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(
                REQUIRED_COLUMNS_QUERY,
                {
                    "schemas": sorted({schema for schema, _table in wanted}),
                    "tables": sorted({table for _schema, table in wanted}),
                },
            )
            rows = list(cursor.fetchall())
        finally:
            _safe_close(cursor)
    finally:
        _safe_close(connection)
    found: dict[str, list[str]] = {}
    for schema, table, column in rows:
        for name in wanted.get((str(schema), str(table)), ()):
            columns = found.setdefault(name, [])
            if column is not None:
                columns.append(str(column))
    return found


def max_pk_target(
    pk_by_table: dict[str, str],
    *,
    connection_factory: Callable[[], Any],
) -> dict[str, Optional[int]]:
    """Return ``MAX(pk)`` per target table for a single-column integer PK (read-only).

    ``pk_by_table`` maps a qualified ``schema.table`` to its single PK column name.
    Used by the CDC consistency view to compare the target's high-water PK against
    the source's: an equal max means the stream's leading edge has caught up (no
    lag) even if the row COUNTs differ (a mid-stream gap). A numeric(20,0) key -- a
    MySQL BIGINT UNSIGNED the conversion keeps whole -- reads back as a Decimal and is
    that integer. Returns ``None`` for a table whose PK is not a single integer
    column, is missing/empty, or errors. All reads run over one connection.
    """
    from psycopg import sql

    out: dict[str, Optional[int]] = {}
    connection = connection_factory()
    try:
        for name, pk in pk_by_table.items():
            if not pk:
                out[name] = None
                continue
            table_id = _table_identifier(name)
            col_id = sql.Identifier(pk)
            statement = sql.SQL("SELECT MAX({col}) FROM {table}").format(
                col=col_id, table=table_id
            )
            cursor = connection.cursor()
            try:
                cursor.execute(statement)
                row = cursor.fetchone()
                val = row[0] if row is not None else None
                if isinstance(val, Decimal) and val == val.to_integral_value():
                    val = int(val)
                out[name] = int(val) if isinstance(val, int) else None
            except Exception:  # noqa: BLE001 - missing/non-integer/error -> unknown
                out[name] = None
            finally:
                _safe_close(cursor)
    finally:
        _safe_close(connection)
    return out


# The reason a table the conversion makes an identity has none on the target (applied as a
# plain integer -- with Keep source PK, or by a version that defaulted to it): reported as a
# FAILED sync so cut over says so instead of "Done -- nothing needed advancing".
NOT_AN_IDENTITY_REASON = (
    "the target key is not an identity column (it was applied as a plain integer, with "
    "Keep source PK or by an earlier version that defaulted to it), so nothing generates "
    "it: the application must supply ids, or re-apply the table with Replace and reload it"
)


# The outcome of every table a stop left out of the sync.
IDENTITY_SYNC_STOPPED_REASON = "not synced: the job was stopped"


class IdentityUnread(str):
    """The reason of a table whose identity columns were never read: it may have none."""


def split_not_identity(failed: "Mapping[str, str]") -> "tuple[dict[str, str], list[str]]":
    """``(real failures, tables whose target key is no identity)``: the second is no failed
    RESTART -- there is no sequence to retry or advance -- and needs other advice."""
    real = {name: reason for name, reason in failed.items() if reason != NOT_AN_IDENTITY_REASON}
    plain = sorted(name for name, reason in failed.items() if reason == NOT_AN_IDENTITY_REASON)
    return real, plain


def not_identity_detail(tables: "Sequence[str]") -> str:
    """The activity-log detail for :func:`split_not_identity`'s second list."""
    return (
        f"{len(tables)} table(s) whose conversion makes the key an identity hold it as a "
        f"plain integer on the target ({', '.join(tables)}), so nothing generates it and an "
        "INSERT that omits the key fails after cut over. If the application supplies the "
        "ids, choose 'Keep source PK' for them in Schema Conversion; otherwise re-apply "
        "each table with Replace and reload it, so it gets the identity."
    )


# The waits before the second and the third try to open the connection of
# sync_identity_sequences. A target that then gives none is not asked again for each table:
# one that does not answer costs 10 seconds a try, and there can be hundreds of tables.
_SYNC_CONNECT_WAITS = (1.0, 2.0)
# How many tables sync_identity_sequences updates at the same time, each over its own
# connection. One after the other, hundreds of tables took minutes: each needs several round
# trips and a DDL statement. More of them win little: Aurora DSQL refuses a statement that
# meets another table's DDL (40001), and it is run again.
_SYNC_WORKERS = 8


class _SyncStopped(Exception):
    """The job that runs :func:`sync_identity_sequences` was stopped."""


def _connect_for_sync(connect: Callable[[], Any], stop_here: Callable[[], None]) -> Any:
    """``connect()``, tried again after any error (the credentials' too, read for each new
    connection). ``stop_here`` raises on a stop.

    Prepared statements are off on the connection. psycopg prepares a query it has run 5
    times, and after an ALTER it drops the prepared ones with ``DEALLOCATE ALL``, inside the
    call that ran the ALTER. Aurora DSQL takes that statement but does not document it, and a
    refusal would make a restart that worked look like a failed one.
    """
    from dsql_migrator.core.batched_import import _disable_prepared_statements

    for wait in (*_SYNC_CONNECT_WAITS, None):
        stop_here()
        try:
            connection = connect()
            _disable_prepared_statements(connection)
            return connection
        except Exception:  # noqa: BLE001 - the last one is raised
            stop_here()
            if wait is None:
                raise
            _time.sleep(wait)


def sync_identity_sequences(
    table_names: "Sequence[str]",
    *,
    connection_factory: Callable[[], Any],
    source_next_values: "Optional[Mapping[str, int]]" = None,
    expected_identity: "Collection[str]" = (),
    generated_columns: "Optional[Mapping[str, str]]" = None,
    heartbeat: "Optional[Callable[[], None]]" = None,
    should_stop: "Optional[Callable[[], bool]]" = None,
    workers: int = _SYNC_WORKERS,
) -> dict[str, "Union[int, str, None]"]:
    """Advance each target identity sequence past the loaded rows, ``workers`` tables at a time.

    ``source_next_values`` (table -> the next value the SOURCE would generate: MySQL's
    AUTO_INCREMENT counter, a PostgreSQL sequence's next value) is a floor: ids the source
    issued and then deleted stay issued, so a sequence restarted at the target's
    ``MAX + 1`` alone handed them out again after cut over (an empty table restarted at 1),
    and anything still holding such an id -- an audit row, an outside system -- silently
    pointed at the new row. ``expected_identity`` names the tables whose conversion makes
    the key an identity: one whose target key is NOT an identity is reported as a FAILED
    sync (:data:`NOT_AN_IDENTITY_REASON`) instead of a quiet no-op. ``heartbeat`` (a job's
    liveness reporter) is called as each table starts, never twice at once: the pass is the
    tail of a job, four statements and a DDL per table, and hundreds of tables were one
    silence the job manager's stall watchdog reaps. ``should_stop`` (the job's stop) is asked
    before each table and around each try to connect. After a stop, or once Aurora DSQL gives
    no worker a connection, every table that is left is a FAILED sync for that reason: none
    reads as synced.

    Every identity column of the table is restarted, the generated key's first. The key is the
    one ``generated_columns`` (table -> the source's generated column) names: the counters and
    ``expected_identity`` are about that column, and MySQL allows AUTO_INCREMENT outside the
    primary key. For a table it does not name, the key is the target's primary key. Any other
    identity column continues past its own rows only.

    Per-table result value (the key's; another identity column's only when the key had
    nothing to restart):
    - ``int`` -- the ``RESTART WITH`` value actually applied (the sequence advanced);
    - ``None`` -- nothing to do (no identity column / empty table / all already right);
    - ``str`` -- the sync **FAILED** for this table, carrying a short value-free reason.
      Either the identity-column catalog read errored (an unreadable table is NOT the
      same as "no identity column" -- treating it as the latter silently skips a table
      that may need advancing) or the ``RESTART WITH`` itself failed. It names the column
      when it is not the key's.

    The ``str`` case is why the value is not just ``Optional[int]``: a failed ALTER MUST
    be distinguishable from a no-op, or the caller paints a swallowed failure green.
    :func:`partition_identity_sync` splits the result into advanced / failed for callers.

    WHY THIS IS REQUIRED, not a nicety. The converter's ``IDENTITY_WITH_CACHE`` strategy
    emits ``GENERATED BY DEFAULT AS IDENTITY``, and ``BY DEFAULT`` is what lets Full Load
    write the source's own key values. But an explicitly-supplied value does NOT advance
    the underlying sequence -- so after a load the sequence still sits at its start while
    those values are already taken, and the application's FIRST insert after cut-over
    fails with a duplicate-key error. Verified on a live ap-northeast-2 cluster: load ids
    1..3, then an id-less insert raised
    ``duplicate key value violates unique constraint``.

    That is the worst shape a migration failure can take: row counts and checksums MATCH,
    so Validation passes clean, and it only surfaces after cut-over -- once the source has
    been frozen. Leaving it to a manual runbook step would make a silent, post-cut-over
    outage depend on someone remembering; the tool can read ``MAX(pk)`` and fix it.

    ``ALTER TABLE ... ALTER COLUMN ... RESTART WITH`` is used (also verified live: the next
    generated id became exactly the requested value, and subsequent ids continued from it
    despite ``CACHE 65536``). Every statement is built with ``psycopg.sql.Identifier`` --
    never interpolated (Requirement 9.4).

    Best-effort per table: a table with no identity column is skipped (``None``), and any
    error leaves that table untouched rather than failing the load -- but the caller MUST
    surface the outcome, because an unrepaired sequence is a post-cut-over failure.
    """
    floors = dict(source_next_values or {})
    expected = set(expected_identity or ())
    generated = dict(generated_columns or {})
    names = list(table_names)
    left = deque(names)
    out: "dict[str, Union[int, str, None]]" = {}
    # Why a worker ended before the tables did.
    ended: list[str] = []
    lock = Lock()

    def stop_here() -> None:
        if should_stop is not None and should_stop():
            raise _SyncStopped

    def next_table() -> Optional[str]:
        with lock:
            if not left:
                return None
            if heartbeat is not None:
                heartbeat()
            return left.popleft()

    def work() -> None:
        # A new connection after each failed table, and a table's failure never discards what
        # is already recorded. This pass runs at the END of a load that can have taken hours,
        # so its connection is the most likely in the tool to be dead: a DSQL IAM token is
        # short-lived and a dropped backend used to make the whole function RAISE -- losing
        # every table after the failure AND the successes already in ``out``.
        # Live-reproduced: killing the backend after the first table left 5 of 6 tables at
        # nextval=1 with max(id)=11 and reported nothing, which is the silent post-cut-over
        # duplicate-key outage this function's own docstring calls the worst shape a
        # migration failure can take.
        connection = None
        try:
            while left:
                # Connected BEFORE it takes a table: one that gets no connection leaves the
                # tables to the workers that have one.
                try:
                    stop_here()
                    if connection is None:
                        connection = _connect_for_sync(connection_factory, stop_here)
                except Exception as exc:  # noqa: BLE001 - this worker can sync nothing more
                    ended.append(
                        IDENTITY_SYNC_STOPPED_REASON
                        if isinstance(exc, _SyncStopped)
                        else _first_error_line(exc)
                    )
                    return
                name = next_table()
                if name is None:
                    return
                out[name], usable = _sync_table_identity(
                    connection, name,
                    floor=floors.get(name),
                    expected=name in expected,
                    generated=generated.get(name),
                )
                if not usable:
                    # A dead backend or an expired token fails every later table too.
                    _safe_close(connection)
                    connection = None
        finally:
            if connection is not None:
                _safe_close(connection)

    size = min(max(1, workers), len(names))
    if size <= 1:
        work()
    else:
        with ThreadPoolExecutor(size, thread_name_prefix="identity-sync") as pool:
            for running in [pool.submit(work) for _ in range(size)]:
                running.result()
    if left:
        stopped = IDENTITY_SYNC_STOPPED_REASON in ended
        reason = IdentityUnread(IDENTITY_SYNC_STOPPED_REASON if stopped else ended[-1])
        out.update(dict.fromkeys(left, reason))
    return {name: out[name] for name in names}


def _sync_table_identity(
    connection: Any, name: str, *, floor: Optional[int], expected: bool, generated: Optional[str]
) -> "tuple[Union[int, str, None], bool]":
    """One table of :func:`sync_identity_sequences`: its result, and whether ``connection``
    may be used for the next one. Never raises.

    Each step runs again on a 40001: Aurora DSQL refuses a statement, a plain read too, that
    meets a DDL of another table (OC001). Each reads the sequence's state anew."""
    from dsql_migrator.core.occ import with_occ_retry

    again = with_occ_retry()
    schema_name, bare = name.split(".", 1) if "." in name else (None, name)
    try:
        columns, key_columns = again(_read_identity_columns)(
            connection, name, schema_name, bare, generated
        )
    except Exception as exc:  # noqa: BLE001 - unreadable catalog is a FAILURE
        # A catalog read that ERRORED is not "no identity column" (a silent skip): surface it
        # as a FAILED entry (value-free reason, Property 7) so the caller never treats an
        # unreadable table as safely synced (audit finding D2).
        return IdentityUnread(_first_error_line(exc)), False
    result: "Union[int, str, None]" = None
    if expected and not key_columns.intersection(columns):
        result = NOT_AN_IDENTITY_REASON
    for column in sorted(columns, key=lambda c: (c not in key_columns, c)):
        is_key = column in key_columns
        try:
            restarted = again(_restart_identity)(
                connection, schema_name, bare, column, floor=floor if is_key else None
            )
        except Exception as exc:  # noqa: BLE001
            # Record the FAILURE as a string, distinct from a None no-op, so the caller can
            # surface it instead of reporting the sync as clean: a swallowed one is a silent
            # post-cut-over duplicate-key outage (counts and checksums MATCH, Validation
            # passes). Any cause lands here: an expired DSQL IAM token, a conflict that
            # outlasted its retries, a reset connection. First line + type name only (no row
            # values; Property 7). The table's other columns wait for the retry its failure
            # asks for.
            reason = _first_error_line(exc)
            return (reason if is_key else f"column {column}: {reason}"), False
        # The key comes first, so its value or its reason stands.
        if restarted is not None and result is None:
            result = restarted
    return result, True


def _read_identity_columns(
    connection: Any, name: str, schema_name: Optional[str], bare: str, generated: Optional[str]
) -> "tuple[list[str], set[str]]":
    """The identity columns of a target table, and the columns of its generated key. RAISES."""
    cursor = connection.cursor()
    try:
        # Identity columns only: ``is_identity`` is the catalog's own answer, so a plain
        # integer key (a Keep source PK table) is correctly skipped rather than having a
        # sequence invented for it. Bound parameters throughout. The catalog holds a name cut
        # to 63 bytes (a 64-character MySQL name migrates shortened), so it is matched that
        # way; the other statements name the full form, which PostgreSQL cuts itself.
        if schema_name is not None:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s "
                "AND is_identity = 'YES'",
                (pg_stored_name(schema_name), pg_stored_name(bare)),
            )
        else:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = %s AND is_identity = 'YES' "
                "AND table_schema = ANY (current_schemas(false))",
                (pg_stored_name(bare),),
            )
        columns = [str(row[0]) for row in cursor.fetchall() or []]
    finally:
        _safe_close(cursor)
    # Which one is the key's, even when there is only one: it can belong to a sequence-fed
    # non-key column, beside a key applied as a plain integer.
    if generated:
        return columns, {pg_stored_name(generated)}
    return columns, set(read_target_primary_key(connection, name)) if columns else set()


def _first_error_line(exc: BaseException) -> str:
    """``Type: first line`` of an error (value-free, Property 7)."""
    head = (str(exc).strip().splitlines() or [""])[0].strip()
    return f"{type(exc).__name__}: {head}" if head else type(exc).__name__


def _restart_identity(
    connection: Any, schema_name: "Optional[str]", bare: str, column: str,
    *, floor: Optional[int],
) -> Optional[int]:
    """Restart one identity column past the loaded rows and ``floor``: the ``RESTART WITH``
    value applied, or ``None`` when its sequence is already right. RAISES."""
    from psycopg import sql

    # Split the SAME way the catalog read did (``split(".", 1)`` -> parts), not on every dot:
    # a table whose bare name CONTAINS a dot produced a 3-part identifier here while the
    # catalog read produced the right 2-part one, so the MAX was sent to a relation that does
    # not exist.
    table_id = sql.Identifier(*([schema_name, bare] if schema_name else [bare]))
    col_id = sql.Identifier(column)
    cursor = connection.cursor()
    try:
        cursor.execute(
            sql.SQL("SELECT MAX({col}) FROM {table}").format(col=col_id, table=table_id)
        )
        row = cursor.fetchone()
    finally:
        _safe_close(cursor)
    current_max = row[0] if row is not None else None
    if not isinstance(current_max, int):
        if not isinstance(floor, int) or floor <= 1:
            # Empty table (or a non-integer identity) with no source counter past its start:
            # the sequence's own start is already correct.
            return None
        restart_at = floor
    else:
        restart_at = max(current_max + 1, floor if isinstance(floor, int) else 0)
    # NEVER BACKWARDS. A sync can run again after cut over (the runbook says it is safe to
    # repeat), when the application has drawn ids the table no longer holds (an outbox
    # emptied by its consumer), or without the source counter (a restart dropped the
    # password, the source is stopped): restarting at MAX + 1 or at the floor then reissued
    # ids already handed out -- below a restart this tool made itself. The sequence's own
    # position is the bound; unreadable, the sync does what it always did.
    position = _identity_next_value(connection, schema_name, bare, column)
    if isinstance(position, int) and restart_at <= position:
        return None  # already at or past it: nothing to advance
    cursor = connection.cursor()
    try:
        cursor.execute(
            sql.SQL("ALTER TABLE {table} ALTER COLUMN {col} RESTART WITH {value}").format(
                table=table_id, col=col_id, value=sql.Literal(restart_at)
            )
        )
    finally:
        _safe_close(cursor)
    return restart_at


def _identity_next_value(
    connection: Any, schema_name: "Optional[str]", bare: str, column: str
) -> Optional[int]:
    """The value the identity sequence of ``column`` hands out next (``last_value`` +1
    once drawn from; with CACHE it counts every block a session reserved), or ``None``
    when it cannot be read. Read-only; a failed read leaves no aborted transaction behind
    (the sync's connection is in autocommit, as every target connection is). RAISES on a 40001,
    which the caller answers by reading it again: as "unknown" it would let the restart move
    the sequence backwards."""
    from psycopg import sql

    from dsql_migrator.core.occ import is_occ_conflict

    qualified = ".".join(
        '"' + part.replace('"', '""') + '"' for part in ((schema_name, bare) if schema_name else (bare,))
    )
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT pg_get_serial_sequence(%s, %s)", (qualified, column))
        row = cursor.fetchone()
        sequence = row[0] if row is not None else None
        if not sequence:
            return None
        cursor.execute(
            sql.SQL("SELECT last_value, is_called FROM {}").format(
                sql.Identifier(*_split_regclass(str(sequence)))
            )
        )
        row = cursor.fetchone()
    except Exception as exc:  # noqa: BLE001 - unknown position: the caller restarts as before
        if is_occ_conflict(exc):
            raise
        return None
    finally:
        _safe_close(cursor)
    if row is None or len(row) < 2 or not isinstance(row[0], int):
        return None
    return row[0] + 1 if row[1] else row[0]


def _split_regclass(text: str) -> "list[str]":
    """The parts of a regclass's text form (``app."Odd.Name_seq"``), quotes removed."""
    return [
        quoted.replace('""', '"') if quoted else bare
        for quoted, bare in re.findall(r'"((?:[^"]|"")*)"|([^."]+)', text)
    ]


def partition_identity_sync(
    result: "Mapping[str, Union[int, str, None]]",
) -> "tuple[dict[str, int], dict[str, str]]":
    """Split a :func:`sync_identity_sequences` result into ``(advanced, failed)``.

    ``advanced`` maps table -> the ``int`` RESTART value that was applied; ``failed``
    maps table -> the ``str`` failure reason. ``None`` no-op entries (no identity
    column / empty / unreadable) belong to neither and are dropped. This is the one
    place callers should classify the result, so a failed ALTER can never be mistaken
    for "nothing to advance".
    """
    advanced: dict[str, int] = {}
    failed: dict[str, str] = {}
    for name, value in result.items():
        if isinstance(value, bool):  # guard: bool is an int subclass, never a value here
            continue
        if isinstance(value, int):
            advanced[name] = value
        elif isinstance(value, str):
            failed[name] = value
    return advanced, failed


__all__ = [
    "ColumnNullFacts",
    "TableOverlayFacts",
    "pg_stored_name",
    "read_overlay_column_facts",
    "target_overlay_facts",
    "TargetIntrospector",
    "ConnectorFactory",
    "build_inventory",
    "count_target_rows",
    "max_pk_target",
    "sync_identity_sequences",
    "partition_identity_sync",
    "TargetNames",
    "relations_blocked_on_target",
    "relations_existing_on_target",
    "tables_with_rows",
    "read_primary_key_index_name",
    "read_column_value_limits",
    "target_primary_key_columns",
    "target_primary_keys",
    "target_unique_keys",
    "target_foreign_keys",
    "target_index_names",
    "target_unique_indexes",
    "target_network_columns",
    "NETWORK_COLUMNS_QUERY",
    "TargetTrigger",
    "TARGET_TRIGGERS_QUERY",
    "TARGET_ROUTINES_QUERY",
    "target_user_triggers",
    "target_triggers",
    "target_routine_names",
    "INDEX_BUILD_UNLISTED_DETAILS",
    "INDEX_BUILDING",
    "INDEX_NOT_VALID",
    "INDEX_VALID",
    "IndexBuildRead",
    "index_build_states",
    "unique_index_state",
    "SYSTEM_SCHEMAS",
    "RELATIONS_QUERY",
    "COLUMNS_QUERY",
    "INDEXES_QUERY",
]
