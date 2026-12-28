# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The :class:`SourceDialect` ABC -- the engine-agnostic source-reading contract.

Each concrete dialect lives in its own module (``mysql.py``, ``postgres.py``) so an
engine's specifics stay in one place; this base carries only the shared interface.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Mapping, Optional, Sequence

from dsql_migrator.core.models import SourceType

if TYPE_CHECKING:
    from datetime import datetime

    from dsql_migrator.core.catalog_postgres import PgCatalogFacts, RowSecurityFacts
    from dsql_migrator.core.cdc_postgres import SlotHealth
    from dsql_migrator.core.prerequisites_postgres import PostgresCdcFacts


@dataclass(frozen=True)
class SourceVersions:
    """Best-effort version metadata probed read-only from a source connection.

    Every field is optional: each version is probed independently and any failure
    (a missing variable/function, an engine that has no Aurora version) leaves it
    ``None`` without failing the connection test. Rendered on the overview diagram.

    - ``server_version``: raw server version string in the engine's own format
      (MySQL ``VERSION()`` e.g. ``8.0.mysql_aurora.3.04.0``; PostgreSQL ``version()``).
    - ``engine_version``: the clean base-engine version (MySQL community patch from
      ``@@innodb_version`` e.g. ``8.0.42``; PostgreSQL ``server_version`` e.g. ``16.4``).
    - ``aurora_version``: the Aurora-managed engine version (Aurora MySQL from
      ``@@aurora_version`` e.g. ``3.07.1``; Aurora PostgreSQL from ``aurora_version()``).
      ``None`` for RDS/community/self-managed sources.
    """

    server_version: Optional[str] = None
    engine_version: Optional[str] = None
    aurora_version: Optional[str] = None


def probe_scalar(connection: object, sql: str) -> Optional[str]:
    """Run a scalar query read-only, returning its first column as ``str`` or ``None``.

    Best effort: any failure (a variable/function the engine lacks, a driver error)
    returns ``None`` so an optional version probe never fails the connection test.
    Shared by every dialect's :meth:`SourceDialect.probe_versions` -- engine-neutral,
    so it lives on the base rather than in a per-engine module.
    """
    from sqlalchemy import text

    try:
        row = connection.execute(text(sql)).first()  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001 - optional metadata; never fail the caller
        return None
    return str(row[0]) if row and row[0] is not None else None


def estimate_row_counts_query(
    connection: object,
    tables: list[str],
    *,
    current_schema_sql: str,
    select_from: str,
    schema_column: str,
    table_column: str,
    estimate_column: str,
    extra_filter: str = "",
    parse_estimate=lambda value: int(value) if value is not None else None,
    only_found: bool = False,
) -> "dict[str, Optional[int]]":
    """Scan-free per-table row ESTIMATE, keyed exactly as ``tables`` was passed.

    The engine-neutral skeleton behind each dialect's :meth:`SourceDialect.
    estimate_row_counts`: resolve the default schema (``current_schema_sql``), split each
    requested name into ``(schema, table)`` (an unqualified name uses the default
    schema), and read the metadata row estimate in ONE query -- never a ``COUNT(*)``
    scan. A name missing from the estimate maps to ``None`` (unknown, distinct from a
    genuine 0). The engine supplies its own catalog source: ``select_from`` (FROM/JOINs),
    the ``schema_column``/``table_column``/``estimate_column`` projections, an optional
    ``extra_filter`` (e.g. PostgreSQL ``c.relkind IN ('r','p')``), and ``parse_estimate``
    (e.g. map PostgreSQL's never-analyzed ``-1`` to ``None``). Column names come from the
    dialect (never user input), so the interpolation is injection-safe; values bind.

    ``only_found`` returns ONLY the tables the catalog matched, instead of mapping every
    requested name to ``None`` up front. For a caller whose ``None`` VALUE already means
    something (``estimate_stats_at``: "present, statistics never refreshed"), a missing
    table has to stay distinguishable from that, so it is left out rather than conflated.
    """
    from sqlalchemy import text

    from dsql_migrator.core.introspector import ReadOnlySourceError

    if not tables:
        return {}
    current_schema: Optional[str] = None
    try:
        current_schema = connection.execute(  # type: ignore[attr-defined]
            text(current_schema_sql)
        ).scalar()
    except ReadOnlySourceError:
        raise
    except Exception:  # noqa: BLE001 - degrade gracefully
        current_schema = None

    wanted: dict[tuple[str, str], str] = {}
    params: dict[str, str] = {}
    clauses: list[str] = []
    for index, name in enumerate(tables):
        schema, separator, obj = name.partition(".")
        if not (separator and schema and obj):
            schema, obj = (current_schema or ""), name
        wanted[(schema, obj)] = name
        params[f"s{index}"] = schema
        params[f"t{index}"] = obj
        clauses.append(f"({schema_column} = :s{index} AND {table_column} = :t{index})")

    out: dict[str, Optional[int]] = {} if only_found else {name: None for name in tables}
    if not clauses:
        return out
    where = " OR ".join(clauses)
    if extra_filter:
        where = f"{extra_filter} AND ({where})"
    query = text(
        f"SELECT {schema_column}, {table_column}, {estimate_column} "
        f"{select_from} WHERE {where}"
    )
    try:
        result = connection.execute(query, params)  # type: ignore[attr-defined]
    except ReadOnlySourceError:
        raise
    except Exception:  # noqa: BLE001 - estimates are non-critical; leave None
        return out
    for row in result:
        original = wanted.get((str(row[0]), str(row[1])))
        if original is not None:
            out[original] = parse_estimate(row[2])
    return out


def keyset_param_names(key_columns: int) -> list[str]:
    """The bind parameters a keyset cursor carries the previous page's last key in, one
    per key column in key order: ``last`` for a one-column key, else ``last_0``,
    ``last_1``, ... Shared by every dialect's :meth:`SourceDialect.keyset_after_sql`."""
    return ["last"] if key_columns == 1 else [f"last_{i}" for i in range(key_columns)]


def text_safe(sql_text: str) -> str:
    """``sql_text`` -- a quoted name, or SQL without a bind parameter of its own -- as
    SQLAlchemy ``text()`` must be given it for the source to receive it as written.

    ``text()`` reads a ``:`` that follows a space or other punctuation and precedes a word
    as a bind parameter, inside a quoted name too, and turns ``\\:`` into ``:``: a table,
    column or key named ``a :b`` or ``:b`` failed the statement ("A value is required for
    bind parameter 'b'"), one named after a parameter the statement binds (``:last``) took
    that parameter's value, and ``a\\:b`` reached the source as ``a:b``. Each ``:`` is
    written ``\\:``, which ``text()`` turns back into that one ``:``, so the source receives
    the name itself; anything without a ``:`` comes out unchanged. Only for a statement run
    through ``text()``: anywhere else the backslashes would stay.
    """
    return sql_text.replace(":", "\\:")


def error_candidates(exc: BaseException) -> list[BaseException]:
    """``exc`` followed by the driver errors it wraps: its ``.orig`` (where SQLAlchemy keeps
    the DBAPI error, and with it PyMySQL's numeric code or psycopg's ``.sqlstate``), then its
    ``.__cause__`` -- each only when set and not ``exc`` itself.

    The one candidate walk of the source-error classifiers: MySQL's transient and
    too-many-connections checks and PostgreSQL's transient, too-many-connections and
    row-security checks each look for their code on these. Never ``.__context__``: an error
    raised while another was being handled is not that error. The one shape judged by its
    context -- SQLAlchemy's ``PendingRollbackError``, recoverable exactly when the error that
    invalidated its connection was -- is each dialect's :meth:`SourceDialect.
    is_transient_error` rule alone; here it would also move the too-many-connections and
    row-security answers.
    """
    candidates: list[BaseException] = [exc]
    for attr in ("orig", "__cause__"):
        nested = getattr(exc, attr, None)
        if nested is not None and nested is not exc:
            candidates.append(nested)
    return candidates


class SourceDialect(ABC):
    """Source-engine-specific behavior for reading a migration source (read-only)."""

    #: The ``SourceType`` this dialect serves.
    source_type: SourceType

    #: Whether the ``database`` connection field names a single SCHEMA to reflect
    #: (MySQL: a database IS a schema) or the connection database whose non-system
    #: schemas should ALL be reflected (PostgreSQL: schemas live inside the database).
    #: Drives ``_assemble_inventory``: True -> a set database reflects that one schema
    #: (unqualified); False -> every non-system schema of the connected database is
    #: reflected, ``schema.table``-qualified (so a PG source never silently drops a
    #: non-``public`` schema).
    database_is_schema: bool = True

    @property
    @abstractmethod
    def driver_scheme(self) -> str:
        """SQLAlchemy URL scheme for this source engine (e.g. ``mysql+pymysql``)."""

    @property
    @abstractmethod
    def default_port(self) -> int:
        """Default TCP port for this source engine."""

    @property
    @abstractmethod
    def system_schemas(self) -> frozenset[str]:
        """Schemas never part of a user's migratable inventory (engine internals)."""

    def list_schemas(self, connection: object) -> Optional[list[str]]:
        """All schema names for cluster-wide reflection, or ``None`` to fall back to
        the SQLAlchemy inspector's ``get_schema_names()``.

        The caller subtracts :attr:`system_schemas`. Default is ``None`` (use the
        inspector); a dialect overrides this only when the inspector's default listing
        is wrong for it (e.g. PostgreSQL, whose ``get_schema_names()`` filters
        ``nspname NOT LIKE 'pg_%'`` with an UNESCAPED ``_`` and so silently drops user
        schemas named like ``pgapp``/``pgdata``).
        """
        return None

    @property
    @abstractmethod
    def require_tls_query(self) -> dict[str, str]:
        """URL query that makes the driver refuse an unencrypted connection (encrypt only:
        no certificate check, since the tool ships no CA)."""

    @abstractmethod
    def engine_kwargs(
        self, *, read_timeout_seconds: Optional[int] = None
    ) -> dict[str, object]:
        """``create_engine`` kwargs shared by every engine for this source."""

    @abstractmethod
    def enrich(
        self,
        connection: object,
        enrich_db: str,
        tables: list,
        views: "Optional[list]" = None,
    ) -> tuple[list, list, list]:
        """Enrich reflected ``tables`` and collect (triggers, routines, events).

        Engine-specific catalog reads for one schema (column defaults, index method,
        partitioning) applied to ``tables`` in place, plus the schema's stored
        triggers/routines/events returned as three lists. A dialect with no
        engine-specific enrichment returns three empty lists. Structural reflection
        (tables/columns/views) is dialect-agnostic and done by the caller.

        ``views`` is the caller's reflected view list, passed so a dialect can REMOVE an
        entry the same way it already removes a table (PostgreSQL drops an extension's own
        relations, which structural reflection cannot tell apart from the user's).
        Optional, so a dialect that does not need it -- and any caller that has no views to
        offer -- is unaffected.
        """

    def database_collation(self, connection: object) -> "Optional[str]":
        """The DATABASE-level default collation, or ``None`` when the engine has no such
        concept / it cannot be read.

        Database-scoped, so read ONCE per introspection. Needed because the per-COLUMN
        collation capture deliberately ignores the collation literally named ``default`` --
        that is not a collation, it is "whatever this database's default is" -- which means
        the ordinary case, where every text column inherits a non-C database collation, was
        invisible. Aurora DSQL runs ``C``, so on a stock ``en_US.utf8`` source every text
        column's ORDER BY and range comparison changes after cut over.
        """
        return None

    def sibling_databases(self, connection: object) -> "list[str]":
        """Other databases on the same server, for a "wrong database?" hint. Empty default.

        Only meaningful where a connection is scoped to ONE database, which for the sources
        this tool supports means PostgreSQL: MySQL assesses the whole cluster when the
        Database field is blank, so it has no equivalent trap. A PostgreSQL operator who
        enters the wrong name -- easiest with Aurora, which always provides an empty
        ``postgres`` database alongside theirs, and easiest of all when the database and the
        schema share a name -- gets a clean run over zero tables with nothing pointing at
        the cause. Naming the alternatives turns that dead end into one obvious next step.
        """
        return []

    def server_settings(self, connection: object) -> "dict[str, str]":
        """The source server's settings an APPLICATION session gets by default, as
        ``{name: value}`` (G148). Empty by default, and on any failed read: best effort,
        never a failed Evaluation.

        Server-scoped, so read ONCE per introspection, catalog/settings only. Not the tool's
        own session values, which the engine kwargs pin (MySQL ``time_zone`` / ``sql_mode``
        through the driver's ``init_command``, PostgreSQL ``timezone`` through the libpq
        startup options): each dialect reads past its own pin. What none can see is a value
        the application sets itself (a ``SET``, or a driver or connection-string option).
        """
        return {}

    def list_extensions(self, connection: object) -> "list[str]":
        """Installed EXTENSIONs as ``"name (schema)"``; empty when the engine has none.

        Read ONCE per introspection (not per schema) because an extension is
        database-scoped. Its own objects are filtered OUT of the collected inventory, so
        this is what keeps the real signal: Aurora DSQL provides no extensions, so source
        SQL that calls one must change. Default is none (MySQL).
        """
        return []

    def partition_children(self, connection: object, schema: "Optional[str]") -> "set[str]":
        """The bare names of the schema's partition CHILDREN, read before reflection: a
        child is listed with the tables but never migrates on its own (its parent does), so
        one dropped mid-read (partition retention) is no table the migration loses.
        Default none (MySQL partitions are no tables). Best effort: empty on a failed read."""
        return set()

    def extra_relations(self, connection: object, enrich_db: str) -> "list":
        """Relations with NO Aurora DSQL target that structural reflection MISSES.

        Returned as :class:`~dsql_migrator.core.models.ViewDef` entries flagged via
        ``unsupported_kind`` so Evaluation surfaces them (rather than the migration
        silently omitting them). Default is none; PostgreSQL overrides this to enumerate
        materialized views and foreign tables (relkinds 'm'/'f'), which
        ``get_view_names``/``get_table_names`` do not return. MySQL has neither, so it
        keeps the empty default. Names are bare (the caller qualifies them).
        """
        return []

    @abstractmethod
    def quote_identifier(self, name: str) -> str:
        """Quote a bare identifier for this engine (e.g. MySQL backticks)."""

    @abstractmethod
    def quote_table(self, name: str) -> str:
        """Quote a possibly ``schema.table`` name, quoting each part separately.

        Cluster-wide introspection qualifies names as ``schema.table``; each part
        must be quoted independently so the engine reads it as schema + table, not
        one identifier containing a dot.
        """

    def text_identifier(self, name: str) -> str:
        """:meth:`quote_identifier` for a statement run through SQLAlchemy ``text()``
        (:func:`text_safe`): the source receives the name as written, a ``:`` included."""
        return text_safe(self.quote_identifier(name))

    def text_table(self, name: str) -> str:
        """:meth:`quote_table` for a statement run through SQLAlchemy ``text()``
        (:func:`text_safe`)."""
        return text_safe(self.quote_table(name))

    @property
    @abstractmethod
    def integer_pk_types(self) -> frozenset[str]:
        """Base type names whose LEADING PK column is range-shardable (integers)."""

    @abstractmethod
    def select_column_sql(
        self, column: object, *, target_type: Optional[str] = None
    ) -> str:
        """SELECT-list expression to read one source column (quoted, engine-specific), for
        a statement run through SQLAlchemy ``text()`` (names by :meth:`text_identifier`).

        ``target_type`` is the APPLIED target column type when it is known and differs
        from the source's -- the operator may have remodelled a DSQL-unsupported type in
        Schema Conversion, on the tool's own advice, and the read has to produce something
        the new column can accept. ``None`` means "read it as itself".

        MySQL wraps a spatial column as ``ST_AsBinary(col) AS col`` (WKB bytes,
        matching what Debezium delivers) so it can migrate to ``bytea``; an ordinary
        column is just the quoted name.
        """

    @abstractmethod
    def keyset_after_sql(
        self,
        table: object,
        last_key: "Sequence[object]",
        members: "Mapping[str, tuple[str, tuple[str, ...]]]",
    ) -> "tuple[str, dict[str, object]]":
        """The keyset cursor of a next page, and its bind parameters, for SQLAlchemy
        ``text()`` (names by :meth:`text_identifier`).

        A predicate true for exactly the rows of ``table`` whose primary key sorts after
        ``last_key`` -- the previous page's last key as the driver returned it, one value
        per key column in key order -- in the ORDER BY the read uses (each key column,
        native), written in the form the engine's primary-key index serves as a range:
        a predicate the index only FILTERS re-reads the key from its start on every page,
        O(n^2) over a large table. For a key the read walks (:meth:`keyset_walk`), the
        rows after ``last_key`` that share its leading value. ``members`` is what
        :meth:`keyset_key_members` read when the stream started. The parameters carry
        ``last_key`` in :func:`keyset_param_names` (plus any a dialect derives from it).
        Built per page.
        """

    def keyset_key_members(
        self, connection: object, table: object
    ) -> "dict[str, tuple[str, tuple[str, ...]]]":
        """The values of ``table``'s enumerated key columns as the source holds them NOW.

        ``{column: (kind, values in key order)}`` for each key column whose order the
        keyset cursor has to spell out value by value (a MySQL ``ENUM`` / ``SET``), read
        once when a table's keyset stream starts -- one catalog read, never a scan -- and
        handed to :meth:`keyset_after_sql` / :meth:`keyset_walk` for each of its pages.
        Raises when they cannot be read. The base: ``{}`` (every key column compares
        natively), with no read.
        """
        return {}

    def keyset_walk(
        self, table: object, members: "Mapping[str, tuple[str, tuple[str, ...]]]"
    ) -> "Optional[tuple[str, ...]]":
        """The leading key column's values in key order when the read takes them one at a
        time, else ``None`` (the base).

        Such a key is read value by value: each page is ``<leading column> = <value>``
        (its first) or :meth:`keyset_after_sql` (the rest of that value's rows), the next
        value once a page comes back short, and the read ends after the last one -- for a
        leading column whose "every value after this one" no index serves as a range.
        """
        return None

    def keyset_rereads_cursor(self, table: object) -> bool:
        """Whether a next page can return rows whose key reads back as its cursor -- rows
        the read has already passed, as far as the target can tell them apart -- which the
        read then skips rather than stopping. The base: ``False`` (each key column is
        bound so the source compares it with the stored value exactly).
        """
        return False

    def reads_own_rows_only(self, connection: object, table_name: str) -> bool:
        """Whether a read of ``table_name`` must say ``FROM ONLY`` -- take the table's own
        rows, not its children's (G25). Asked by every source read that scans a table: the
        Full Load, Validation, the CDC monitor's ``MAX(pk)`` and the value-size probe. The
        base: ``False``, with no read (MySQL has no table inheritance).
        """
        return False

    @property
    @abstractmethod
    def snapshot_start_sql(self) -> str:
        """SQL that opens the read-only consistent-snapshot transaction for a stream."""

    @property
    def supports_shared_snapshot(self) -> bool:
        """Whether multiple shard readers can share ONE point-in-time snapshot.

        When True, range-sharding a table's read is consistent even on a live source and
        WITHOUT a CDC stream to reconcile it: every shard imports the same exported snapshot
        (one point-in-time cut), so no cross-shard torn read is possible. PostgreSQL supports
        this (``pg_export_snapshot`` / ``SET TRANSACTION SNAPSHOT`` -- the mechanism
        ``pg_dump -j`` uses); MySQL/InnoDB has no equivalent, so it stays False (each shard
        opens its own independently-timed snapshot, safe only under a CDC handoff).
        """
        return False

    def export_snapshot_sql(self) -> str:
        """SQL returning a snapshot id to share across shard readers (only on a dialect
        whose :pyattr:`supports_shared_snapshot` is True)."""
        raise NotImplementedError("this source dialect cannot export a shared snapshot")

    def set_transaction_snapshot_sql(self, snapshot_id: str) -> str:
        """SQL that makes the CURRENT transaction read the exported ``snapshot_id``. Must run
        as the FIRST statement after :pyattr:`snapshot_start_sql`, before any query."""
        raise NotImplementedError("this source dialect cannot import a shared snapshot")

    def live_number_shape(self, entry: object) -> "Optional[tuple[str, Optional[int]]]":
        """The shape of one DBAPI ``cursor.description`` entry whose values Aurora DSQL could
        round, or ``None``.

        ``("decimal", scale)`` for an exact decimal (``scale`` ``None`` when the column has
        no declared scale), ``("float", None)`` for a floating-point column, ``("text", None)``
        for a character column (its text can spell a number), ``None`` for
        anything else or an unknown shape. Read from the live result's type metadata, never
        from a value, so the Full Load value-fit check (:class:`~dsql_migrator.core.exporter.
        ValueFitGuard`) can decide once per stream which columns could need checking. The
        default knows no driver, which leaves the check off.
        """
        return None

    @abstractmethod
    def value_converter(self, table: object, *, target_types: object = None) -> object:
        """Per-row value converter for reading ``table`` from this source.

        Turns a raw driver row into target-ready values (engine/driver-specific quirks
        -> canonical types); ``target_types`` optionally overrides the target type per
        column. MySQL returns the PyMySQL-aware :class:`~dsql_migrator.core.exporter.
        ValueConverter`.
        """

    @abstractmethod
    def estimate_row_counts(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[int]]":
        """Scan-free per-table row ESTIMATE (``None`` = unknown/missing), keyed as passed.

        Reads the engine's metadata row estimate in ONE query -- never a ``COUNT(*)``
        scan -- so a watermark/consistency baseline adds negligible load even for a
        very large source. MySQL reads ``information_schema.tables.table_rows``;
        PostgreSQL reads ``pg_class.reltuples``. Typically implemented via
        :func:`estimate_row_counts_query`.
        """

    def estimate_stats_at(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[datetime]]":
        """When each table's row ESTIMATE was last refreshed, scan-free (best effort).

        Tells the operator how old the :meth:`estimate_row_counts` figure is: an
        estimate from an hour-old ANALYZE on a table that has since been written to is
        expected to be off. Keyed as passed. The value is the refresh time (UTC), or
        ``None`` when the table is known but its statistics were NEVER refreshed -- the
        state behind a blank estimate -- and a table ABSENT from the result is unknown.

        The default returns ``{}`` (unknown for every table). MySQL keeps InnoDB's
        statistics time in ``mysql.innodb_table_stats``, which a least-privilege
        read-only migration user normally cannot read, so it does not override this.
        Never raises: this is display metadata and must not fail the counts refresh.
        """
        return {}

    def estimate_rows_from_size(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[int]]":
        """Scan-free row ESTIMATE from each table's size on disk (``None`` = unknown),
        keyed as passed: the fallback for a table :meth:`estimate_row_counts` cannot
        estimate.

        Only the Full Load's start order reads it (the largest tables start first). The
        default returns ``{}`` without touching ``connection``: a MySQL table always has
        its ``information_schema`` estimate. PostgreSQL overrides it for a table whose
        ``reltuples`` is -1 (never analysed or vacuumed).
        """
        return {}

    def prepare_estimate_session(self, connection: object) -> None:
        """Make the row estimates read next on ``connection`` current, before they are read.

        Called once on each session the tool reads its scan-free estimates in, before
        those reads: the Full Load's start point (whose estimates decide which tables are
        read in key ranges and the order the tables start in) and shard planner (an
        explicit Reader shards value against ``SHARD_MIN_ROWS``), and the UI's own reads
        (the counts refresh behind the CDC monitor's Source rows (est.), and the CDC
        partition sizing of a deploy with no start point to size from). Best effort: a
        session it cannot prepare reads the estimates as they stand and the read goes on;
        only a :class:`~dsql_migrator.core.introspector.ReadOnlySourceError` propagates. The
        default sends nothing (PostgreSQL's ``reltuples`` is read as it stands); MySQL 8.0
        and later reads them from the storage engine instead of its statistics cache.
        """
        return None

    @abstractmethod
    def probe_versions(self, connection: object) -> SourceVersions:
        """Read source version metadata read-only for the overview diagram.

        Best effort: each version is probed independently (via :func:`probe_scalar`)
        and any failure yields ``None`` -- it must never fail the connection test.
        MySQL reads ``VERSION()`` / ``@@innodb_version`` / ``@@aurora_version``;
        PostgreSQL reads ``version()`` / ``server_version`` / ``aurora_version()``.
        """

    def listing_gaps(self, connection: object, databases: "Sequence[str]") -> list[str]:
        """What the source user's privileges keep out of the inventory, one line per object
        kind (``[]`` when nothing is or when it cannot be told). Read only; best effort."""
        return []

    def read_next_key_values(self, connection: object, tables: "Sequence[object]") -> "dict[str, int]":
        """``{table: the next value the source would generate}`` for the tables of
        ``tables`` with a generated key (``auto_increment_column``): the floor an identity
        sequence on the target is restarted at, so ids the source issued and then deleted
        are not issued again after cut over. Read only; best effort (a table that cannot
        be read is left out)."""
        return {}

    @property
    def session_setup_sql(self) -> "tuple[str, ...]":
        """Statements every new source connection runs (committed) before it is used.

        Sent as statements after connect, never as startup parameters, so a proxy that
        rejects those (RDS Proxy refuses the libpq ``options`` parameter) still connects.
        Installed on every source engine by
        :func:`~dsql_migrator.core.introspector.install_session_setup`, on the DBAPI
        connection, below the read-only guard: each must be one the guard lets through
        (:func:`~dsql_migrator.core.introspector.is_write_or_ddl` false). Default: none.
        PostgreSQL turns ``row_security`` off; MySQL sets the session to REPEATABLE READ,
        without which ``START TRANSACTION WITH CONSISTENT SNAPSHOT`` opens no snapshot on a
        source configured READ-COMMITTED (its session time zone and ``sql_mode`` are pinned
        through the driver's ``init_command`` instead).
        """
        return ()

    def read_source_catalog(self, connection: object) -> "Optional[PgCatalogFacts]":
        """Source catalog facts the inventory does not carry, for Evaluation to grade.

        PostgreSQL returns its row-level security and standalone sequences
        (:class:`~dsql_migrator.core.catalog_postgres.PgCatalogFacts`); an engine with
        neither returns ``None`` (the default -- MySQL). Read only.
        """
        return None

    def read_row_security(self, connection: object) -> "Optional[RowSecurityFacts]":
        """The tables with row-level security enabled and whether the login is exempt from
        their policies, or ``None`` for an engine without row-level security (MySQL).
        Read only; a failed read raises."""
        return None

    def is_row_security_refusal(self, exc: BaseException) -> bool:
        """True when ``exc`` is the source refusing a read that a row-level security policy
        would have filtered (PostgreSQL with ``row_security = off``). False by default."""
        return False

    @abstractmethod
    def probe_grants(self, connection: object) -> list[str]:
        """Read the source user's privilege grants read-only, as raw text lines.

        Feeds the "Source user has the required privileges" prerequisite, which joins +
        upper-cases the returned blob and looks for the tokens a mode needs (Full Load:
        ``SELECT``; ``ALL PRIVILEGES`` satisfies any). Best effort: any error yields
        ``[]`` (the check then reports a FAIL with remediation rather than crashing).
        The grant surface is engine-specific -- MySQL reads ``SHOW GRANTS``; PostgreSQL
        (which has no ``SHOW GRANTS``) reports ``ALL PRIVILEGES`` for a superuser, else
        the distinct table-privilege types granted to the current role -- so it MUST be
        gathered per dialect, not with one MySQL statement run against every engine.
        """

    @property
    @abstractmethod
    def engine_display_name(self) -> str:
        """Human-facing engine name for operator messages (``MySQL`` / ``PostgreSQL``).

        Used to word the source-failure hints for the right engine so a PostgreSQL
        migration never shows "the source MySQL connection dropped".
        """

    @abstractmethod
    def is_transient_error(self, exc: BaseException) -> bool:
        """True for a SOURCE failure a fresh connection can recover from (retry it).

        The Full Load's source read is where this matters: an Aurora failover / any
        connection drop / stall kills the in-flight read of a large table, but the table
        is NOT broken -- re-reading from a new connection succeeds -- so it is worth an
        automatic retry, whereas a genuine data/schema error would fail identically
        forever and must surface at once. The recoverable shapes are engine-specific
        (MySQL numeric driver codes; PostgreSQL SQLSTATE classes on ``.sqlstate``), so
        each dialect classifies its own -- a MySQL-only classifier silently never fires
        for psycopg (which carries a string SQLSTATE, not an int code), leaving a PG
        failover un-retried. Anything unrecognized is NON-transient (never retried).
        """

    @abstractmethod
    def is_too_many_connections(self, exc: BaseException) -> bool:
        """True when the SOURCE refused a connection for lack of free slots.

        A subset of the transient errors that needs different advice (reduce reader
        concurrency / raise the source limit, not just "wait and re-run"). MySQL uses
        error codes 1040/1203; PostgreSQL uses SQLSTATE ``53300``.
        """

    @abstractmethod
    def capture_resume_lsn(self, connection: object) -> Optional[str]:
        """Read the engine's CDC resume coordinate at the Full Load consistency point.

        The gapless Full Load -> CDC handoff point (CDC resumes streaming from here).
        PostgreSQL returns the current WAL LSN (``pg_current_wal_lsn`` on a primary /
        ``pg_last_wal_replay_lsn`` on a standby); it is captured BEFORE the per-table
        reader snapshots open (which are at or after it), so replaying from it is a
        superset and the idempotent load converges with no gap -- the PG analog of
        capturing MySQL's binlog:pos. MySQL returns ``None`` here: its binlog/GTID
        coordinate is captured by the dedicated ``WatermarkCapturer``, not this seam.
        Best effort: any failure (insufficient privilege, unreadable) returns ``None``.
        """

    @abstractmethod
    def read_active_query_count(self, connection: object) -> Optional[int]:
        """Read the source's live active-query concurrency, or ``None`` on any failure.

        Feeds the opt-in :class:`~dsql_migrator.core.exporter.SourceLoadGovernor`, which
        pauses Full Load reads while this exceeds a ceiling (protecting a live-serving
        source). The metric is engine-specific: MySQL reads global ``Threads_running``
        (``SHOW GLOBAL STATUS``), PostgreSQL counts ``active`` backends in
        ``pg_stat_activity``. It MUST be a valid statement for the engine AND succeed
        inside the export's open snapshot transaction -- a MySQL ``SHOW`` run on a
        PostgreSQL source is a syntax error that would ABORT that transaction and fail
        every subsequent page read. Best effort: any failure returns ``None`` so the
        governor fails open (treats it as "don't throttle") and never stalls the load --
        except on a LOST connection, whose error is raised so the source retry sees it.
        """

    @abstractmethod
    def probe_cdc_prerequisites(
        self,
        connection: object,
        table_names: Sequence[str],
        *,
        publication_name: str = "",
        slot_name: str = "",
    ) -> "Optional[PostgresCdcFacts]":
        """Read the CDC logical-replication readiness facts (PostgreSQL only).

        Gathers -- read-only, best-effort -- the facts the PostgreSQL CDC prerequisite
        checks need (``wal_level``, whether the user can create a slot, slot/wal-sender
        headroom, whether the source is a writer, and each captured table's REPLICA
        IDENTITY) into a :class:`~dsql_migrator.core.prerequisites_postgres.PostgresCdcFacts`.
        MySQL returns ``None``: its CDC readiness is the binlog/GTID checks, not this
        seam. Every field is best-effort so an under-privileged source degrades to
        "unknown" (a non-blocking INFO) rather than erroring the gate. Read-only, so it
        passes the source read-only guard (only ``SHOW`` / ``SELECT`` on system views).
        """

    @abstractmethod
    def read_replication_slot_health(
        self, connection: object, slot_name: str
    ) -> "Optional[SlotHealth]":
        """Read a logical replication slot's WAL-retention health (PostgreSQL only).

        Returns a :class:`~dsql_migrator.core.cdc_postgres.SlotHealth` from
        ``pg_replication_slots`` (active / wal_status / safe_wal_size / restart_lsn /
        confirmed_flush_lsn) so the CDC monitor can warn about WAL pressure before the
        source disk fills. MySQL returns ``None`` (its binlog auto-expires -- no slot to
        watch). Read-only (a plain ``SELECT`` on ``pg_replication_slots``) and best-effort
        (any failure returns ``None``), so it never disturbs the read-only source or the
        poll.
        """


__all__ = [
    "SourceDialect",
    "SourceVersions",
    "probe_scalar",
    "estimate_row_counts_query",
    "keyset_param_names",
    "text_safe",
]
