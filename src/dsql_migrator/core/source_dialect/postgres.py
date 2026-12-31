# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``PostgresSourceDialect`` -- RDS/Aurora PostgreSQL source-reading behavior.

The migration TARGET is Aurora DSQL (PostgreSQL-16 wire), so a PostgreSQL source is
near-identity: psycopg driver, double-quote identifiers, a REPEATABLE READ snapshot,
psycopg-native values. It backs the full journey (Evaluation, Schema Conversion, Full
Load, Validation, and CDC): ``enrich`` reads the PG catalog for exact column types
(``format_type``) and the STORED-generated flag, and ``value_converter`` returns the
pass-through :class:`PostgresValueConverter`.
"""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import datetime  # noqa: F401 - referenced by string annotations
from typing import Mapping, Optional, Sequence

from sqlalchemy import text

from dsql_migrator.core.catalog_postgres import (
    PgCatalogFacts,
    RowSecurityFacts,
    RowSecurityPolicy,
    RowSecurityTable,
    SourceLogin,
    StandaloneSequence,
)
from dsql_migrator.core.introspector import SOURCE_CONNECT_TIMEOUT_SECONDS
from dsql_migrator.core.models import (
    DeferrableKeyDef,
    ExclusionConstraintDef,
    ObjectRef,
    ObjectType,
    SourceType,
    TemporalKeyDef,
    ViewDef,
)
from dsql_migrator.core.source_dialect.base import (
    SourceDialect,
    SourceVersions,
    error_candidates,
    estimate_row_counts_query,
    keyset_param_names,
    probe_scalar,
    text_safe,
)

# User schemas to restrict to when resolving a bare (unqualified) table's columns and no
# reflected schema is available -- the fallback path in _pg_enrich_columns.
_PG_SYSTEM_SCHEMAS_SQL = "('pg_catalog', 'information_schema', 'pg_toast')"


def _not_extension_owned(classid: str, oid_expr: str) -> str:
    """SQL fragment excluding rows that belong to an installed EXTENSION.

    ``pg_depend`` records extension membership as ``deptype='e'`` (the PostgreSQL docs'
    ``DEPENDENCY_EXTENSION``: "the dependent object is a member of the extension that is
    the referenced object"), which is exactly the line ``pg_dump`` draws -- it emits an
    extension's objects as ``CREATE EXTENSION``, never as their own DDL. Matching it makes
    the tool's notion of "the user's objects" the same as pg_dump's.

    Parameterised by BOTH the catalog and the oid expression, not by ``classid`` alone,
    because a single fragment does not fit all three call sites:

    * ``('pg_proc', 'p.oid')`` / ``('pg_class', 'c.oid')`` test the object itself.
    * A TRIGGER must test its TABLE (``('pg_class', 'c.oid')``): a trigger created by an
      extension's install script is NOT recorded as an extension member -- verified against
      a real extension, ``pg_depend`` holds only ``'a'``->its table and ``'n'``->its
      function -- so a ``pg_trigger``-keyed test is silently always false. (Keying on the
      trigger's FUNCTION would be wrong the other way: a genuine USER trigger calling
      contrib ``moddatetime`` would vanish.)

    ``classid`` is required, not decorative: ``pg_depend.objid`` "references any OID
    column", so an object is identified by the PAIR (classid, objid) and OIDs are not
    unique across catalogs. Without it a user object whose OID collided with an
    extension member's would be silently dropped -- a MISSING finding, worse than the
    over-reporting this fixes.

    Both arguments are module-owned literals, never user input (the same
    interpolate-dialect-owned-SQL argument as ``base.estimate_row_counts_query``).
    """
    return (
        "AND NOT EXISTS (SELECT 1 FROM pg_depend d "
        f"WHERE d.classid = '{classid}'::regclass AND d.objid = {oid_expr} "
        "AND d.deptype = 'e') "
    )

# PostgreSQL SQLSTATEs (beyond connection class ``08``) that a fresh connection +
# idempotent re-read recovers from during Full Load: operator_intervention (57P0x --
# admin/crash shutdown and cannot_connect_now during a failover), insufficient_resources
# (53300 too_many_connections / 53400 configuration_limit), which drain as other readers
# finish, and query_canceled (57014). 57014 is how the Full Load per-page read timeout
# surfaces on PostgreSQL: ``read_timeout_seconds`` is applied as libpq ``statement_timeout``
# (see engine_kwargs), so a stalled or over-long page is canceled with 57014 -- the exact
# analog of MySQL's socket ``read_timeout`` (a stall -> socket.timeout, classified transient)
# -- and must likewise auto-retry the table from a fresh snapshot (the read path's only
# source of 57014; a cooperative Stop raises ExportCancelled, not a driver cancel). A
# genuine data/schema error carries a 22/23/42 SQLSTATE and is therefore NOT matched
# (never retried into a delay loop); bounded retry attempts stop a page that never completes.
_PG_TRANSIENT_SQLSTATES = frozenset(
    {"57P01", "57P02", "57P03", "53300", "53400", "57014"}
)


# PostgreSQL's network address types (lower-cased base names), read as text (see
# _reads_as_text).
_PG_NETWORK_TYPES = frozenset({"inet", "cidr", "macaddr", "macaddr8"})


def _reads_as_text(type_string: str) -> bool:
    """True for PG types Full Load must read via a text cast rather than natively.

    psycopg's native round trip is lossy or parse-heavy for these:
    - ``json`` / ``jsonb``: the default loader ``json.loads`` -> a Python dict/list, which
      the target dumper would ``json.dumps`` back (a ~10x round trip) and which collapses a
      JSON literal ``null`` to Python ``None`` (-> SQL NULL);
    - ``interval`` (incl. fields-qualified ``interval day to second``): psycopg loads it as
      a ``datetime.timedelta``, which CANNOT hold months/years -- it silently collapses
      ``1 mon`` -> 30 days / ``1 year`` -> 365 days, and raises under a non-default
      ``IntervalStyle``;
    - the date/time types and the times of day (below), and the network types ``inet`` /
      ``cidr`` / ``macaddr`` / ``macaddr8``, whose text suits a native and a text target
      alike.
    Reading these as their exact source text (``CAST(col AS text)``) and binding that text
    to the identical target column as an unknown-typed literal (oid 0, which the server
    re-parses) is faithful for all of them -- the same path MySQL's JSON text uses.
    """
    base = _base_type_name(type_string)
    if base in ("json", "jsonb") or base.startswith("interval"):
        return True
    # Date/time types, for the same reason one step further: psycopg loads them into
    # ``datetime``, which CANNOT represent values PostgreSQL stores happily --
    # ``infinity``/``-infinity``, a year past 9999, or a BC date. Those raise
    # ``psycopg.DataError`` ("timestamp too large (after year 10K)") on the READ, which is
    # not a per-row quarantine but an exception out of the streaming cursor: the whole
    # worker dies and the table fails, with a driver message that names no column.
    # Live-verified on PostgreSQL 16; the text cast reads all three faithfully, and the
    # session already pins ISO DateStyle + UTC so the text is unambiguous and re-parses
    # into the identical value on the target.
    if base in ("date", "timestamp", "timestamptz") or base.startswith("timestamp"):
        return True
    # A time of day too (``time``, ``timetz``, with or without a precision): PostgreSQL's
    # ``time`` holds ``24:00:00``, the end of a day, which psycopg's ``datetime.time``
    # loader refuses on the READ ("can't parse time '24:00:00': hour must be in 0..23", a
    # ``timetz`` likewise) -- one such value failed the whole table the same way. Aurora
    # DSQL stores it and takes the text as an untyped parameter (both live-verified), so
    # the text read keeps it exactly; a time key's text cursor binds back to its type. Not
    # an array of them: its target is jsonb, read through to_jsonb (_pg_read_expression).
    if (base in ("time", "timetz") or base.startswith("time ")) and not str(
        type_string
    ).strip().endswith("]"):
        return True
    # The network types, whatever the target type. Aurora DSQL has them natively since
    # v0.1.592, while a table created by an earlier version holds them as text -- and both
    # take the text: the native column parses it as an unknown-typed literal, and a text
    # column stores exactly what v0.1.591's CAST(col AS text) stored, with no live catalog
    # read to tell the two apart. Natively psycopg would build an ``ipaddress`` object per
    # inet/cidr value (1.2 to 3.8 us each, measured) only for the target to print it. A
    # text-read inet/cidr KEY is compared back in Python on the recovery path, which
    # parses both sides (batched_import._normalize_key); macaddr/macaddr8 have no psycopg
    # loader and are plain str either way.
    return base in _PG_NETWORK_TYPES


def _base_type_name(type_string: str) -> str:
    """The lower-cased type name with any precision/length modifier stripped."""
    return str(type_string or "").split("(", 1)[0].strip().lower()


# Target types that accept a value's canonical SOURCE TEXT verbatim. Reading a remodelled
# column as ``CAST(col AS text)`` and binding it as an unknown-typed literal (oid 0, which
# the server re-parses) is faithful for these -- the same mechanism json/interval already
# use. This is what makes the tool's own remodel advice (xml/tsvector/point/geometric ->
# text, "its canonical text form") actually work on the data path; without it the value
# arrived in the SOURCE type and the target rejected it, or -- worse -- accepted a wrong
# one.
_PG_TEXTUAL_TARGETS = frozenset(
    {"text", "varchar", "character varying", "char", "character", "citext"}
)


def _pg_read_expression(
    quoted: str, source_type: str, target_type: Optional[str]
) -> Optional[str]:
    """The SELECT expression for a column whose TARGET type differs from its source.

    ``None`` when no target-driven cast is needed (the caller falls back to the
    source-driven rule). What is left to the value itself is
    :class:`~dsql_migrator.core.exporter_postgres.PostgresValueConverter`'s.

    * -> a textual target: read the canonical source text, a float's -0 as 0 (as in
      :func:`~dsql_migrator.core.exporter_mysql._unsigned_zero`).
    * ``money`` -> a number: psycopg returns money as a LOCALE-FORMATTED string
      (``'$12.34'``), which a number rejects (22P02), so cast on the source instead.
    * an ARRAY or ``hstore`` -> ``jsonb`` / ``json``: neither's text (``{a,b}``, ``"a"=>"1"``)
      is JSON, so read ``to_jsonb(col)`` as text.
    """
    if not target_type:
        return None
    src = _base_type_name(source_type)
    tgt = _base_type_name(target_type)
    if src == tgt:
        return None
    if tgt in _PG_TEXTUAL_TARGETS:
        value = f"{quoted} + CAST(0 AS real)" if src in _PG_FLOAT_TYPES else quoted
        return f"CAST({value} AS text) AS {quoted}"
    if src == "money" and tgt in _PG_INTEGER_PK_TYPES | _PG_NUMERIC_TYPES | _PG_FLOAT_TYPES:
        return f"CAST({quoted} AS numeric) AS {quoted}"
    if tgt in ("jsonb", "json") and (source_type.strip().endswith("[]") or _is_hstore(src)):
        return f"CAST(to_jsonb({quoted}) AS text) AS {quoted}"
    return None


def _is_hstore(base: str) -> bool:
    """hstore's type name, which PostgreSQL qualifies (``ext.hstore``) when its schema is not
    on the search path."""
    return base.rsplit(".", 1)[-1] == "hstore"


_PG_NUMERIC_TYPES = frozenset({"numeric", "decimal"})
_PG_REAL_TYPES = frozenset({"real", "float4"})
# ``float`` is ``float(n)``: a real or a double precision.
_PG_FLOAT_TYPES = _PG_REAL_TYPES | {"double precision", "float8", "float"}

# PostgreSQL integer base types (lower-cased, precision stripped). Same sharding
# rationale as MySQL: only a collation-free integer leading PK column is range-shardable.
# Includes the internal aliases (int2/int4/int8) and the serial pseudo-types, which
# reflect as their underlying integer type but are listed for robustness.
_PG_INTEGER_PK_TYPES = frozenset(
    {
        "smallint",
        "integer",
        "int",
        "bigint",
        "int2",
        "int4",
        "int8",
        "smallserial",
        "serial",
        "bigserial",
    }
)


def _pg_apply_partitioning(connection: object, nsp: str, tables: list) -> None:
    """Mark partitioned parents and DROP partition children from ``tables`` in place.

    ``get_table_names`` returns both the partitioned parent (relkind 'p') and every
    declarative partition child (``relispartition``) as independent tables. The parent's
    ``SELECT *`` already returns all partitions' rows, so keeping the children would
    migrate their data twice. Reads only ``pg_class`` for the reflected schema: a
    parent -> ``partitioned=True`` (PartitionedTableRule fires); a child (leaf or
    intermediate) -> removed. ``relispartition`` is precise for DECLARATIVE partitioning
    (never true for classic INHERITS children), so ordinary inherited tables are kept.
    """
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT c.relname AS relname, c.relkind AS relkind, "
            "c.relispartition AS is_partition "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :nsp AND c.relkind IN ('r', 'p')"
        ),
        {"nsp": nsp},
    ).mappings()
    parents: set[str] = set()
    children: set[str] = set()
    for row in rows:
        name = row["relname"]
        if str(row.get("relkind")) == "p":
            parents.add(name)
        if row.get("is_partition"):
            children.add(name)
    kept = []
    for table in tables:
        if table.name in children:
            continue  # migrated as part of its partitioned parent
        if table.name in parents:
            table.partitioned = True
        kept.append(table)
    tables[:] = kept


# Is the table a PLAIN table with inheritance children (``INHERITS``)? Catalog only: no
# scan, no lock. ``relhassubclass`` can stay true after its last child is dropped, which only
# adds a harmless ONLY; a partitioned table (relkind 'p') is never one.
_PG_INHERITANCE_PARENT_SQL = (
    "SELECT (c.relkind = 'r' AND c.relhassubclass) AS inheritance_parent "
    "FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relname = :name"
)


def pg_reads_own_rows_only(connection: object, table_name: str) -> bool:
    """Must a read of ``table_name`` say ``FROM ONLY``? One catalog read (G25).

    True for a plain table with inheritance children: a bare ``FROM`` also returns every
    child's rows, while CDC captures only the table's own (its publication is ``FOR TABLE
    ONLY``, and pgoutput names each change after the table that holds the row). The
    introspection keeps each child as its own table, so the Full Load and Validation read
    each table's own rows -- a child's rows are migrated, and compared, as the child's.
    False for a partitioned table (``ONLY`` would return none of its rows: they live in its
    partitions, which CDC publishes under the parent), any other table, a name not found,
    and an unqualified name (no schema to look it up in, as
    ``validator._source_declared_column_types``). Read LIVE, not from the Step 1 inventory:
    a table partitioned since then must never read as empty. A failed read raises.
    """
    schema, separator, name = str(table_name or "").partition(".")
    if not (separator and schema and name):
        return False
    value = connection.execute(  # type: ignore[attr-defined]
        text(_PG_INHERITANCE_PARENT_SQL), {"schema": schema, "name": name}
    ).scalar()
    return bool(value)


def _pg_drop_extension_relations(connection: object, nsp: str, tables: list) -> set:
    """DROP extension-owned tables from ``tables`` in place; return their names.

    The most consequential half of the extension problem, and the only one that is not
    merely report noise. ``get_table_names`` / ``get_view_names`` apply no extension filter,
    so an extension's OWN relations (PostGIS ``spatial_ref_sys`` / ``geometry_columns``,
    pg_partman's ``part_config``, a monitoring extension's tables) arrive as ordinary
    migratable tables -- and since the default selection is "all tables", Full Load
    actually WRITES their rows to the target, a view whose body calls a C function is
    handed to Schema Apply and fails there, and Validation then compares objects the user
    never created.

    Structured exactly like :func:`_pg_apply_partitioning` -- one ``pg_class`` read for the
    reflected schema, then a filter of the list the caller holds -- because it is the same
    kind of correction: an object the catalog reports that is not an independent migration
    unit. Returns the dropped names so the caller can prune ``views`` the same way.
    """
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            # The POSITIVE form of :func:`_not_extension_owned` -- spelled out rather than
            # derived from it, so what this executes is readable on its own.
            "SELECT c.relname AS relname "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_depend d ON d.classid = 'pg_class'::regclass "
            "  AND d.objid = c.oid AND d.deptype = 'e' "
            "WHERE n.nspname = :nsp"
        ),
        {"nsp": nsp},
    ).mappings()
    owned = {row["relname"] for row in rows}
    if not owned:
        return owned
    tables[:] = [table for table in tables if table.name not in owned]
    return owned


# The view options Aurora DSQL accepts (live-probed: each kept in its reloptions), and the
# values written back (on/off, true/false, local/cascaded): no other text reaches the DDL.
_PG_VIEW_OPTION_NAMES = frozenset({"check_option", "security_barrier", "security_invoker"})
_PG_VIEW_OPTION_VALUE_RE = re.compile(r"^[A-Za-z0-9_]+$")


def _pg_read_view_options(connection: object, nsp: str, views: list) -> None:
    """Set each view's :attr:`ViewDef.options` from ``pg_class.reloptions``, in place:
    ``pg_get_viewdef`` returns only the query, so a view's ``check_option``,
    ``security_invoker`` and ``security_barrier`` were lost. One catalog read per schema,
    of the views that have options."""
    if not views:
        return
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT c.relname AS relname, c.reloptions AS reloptions "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :nsp AND c.relkind = 'v' AND c.reloptions IS NOT NULL"
        ),
        {"nsp": nsp},
    ).mappings()
    found: dict[str, tuple[str, ...]] = {}
    for row in rows:
        entries = row.get("reloptions") or ()
        if isinstance(entries, str):  # a driver that returns the array's text form
            entries = entries.strip("{}").split(",")
        kept = []
        for entry in entries:
            name, equals, value = str(entry).strip().strip('"').partition("=")
            if equals and name in _PG_VIEW_OPTION_NAMES and _PG_VIEW_OPTION_VALUE_RE.match(value):
                kept.append(f"{name}={value}")
        if kept:
            found[str(row.get("relname"))] = tuple(kept)
    for view in views:
        if view.name in found:
            view.options = found[view.name]


# pg_type.typtype -> the KIND name used in messages. 'b' (base/built-in) is deliberately
# absent: it is normalised to NULL in the query, since only a USER-DEFINED kind changes
# what the operator has to do. "enum" here names a KIND, not a type -- PostgreSQL has no
# type spelled ``enum``.
_PG_TYPE_KINDS = {
    "e": "enum",
    "c": "composite",
    "d": "domain",
    "r": "range",
    "m": "multirange",
}


# How many domain levels the chain reader below follows. A deeper chain keeps the deepest
# domain reached as its base, which no check then recognises: a miss, never a false alarm.
_PG_DOMAIN_CHAIN_DEPTH = 16

# A domain column's chain, through a domain over a domain down to the type it is finally
# built on. ONE reader for Evaluation's inventory (_pg_enrich_columns) and the Data
# Migration step's CDC prerequisite probe (_PG_CDC_UNCARRYABLE_COLUMNS_SQL), so the two
# cannot judge a chain differently: read one level deep, the probe resolved a domain over a
# domain to the inner DOMAIN, a user-schema type every branch skipped, so a chain over
# tsvector, numeric[] or bit varying(n) passed while Evaluation flagged it.
#
# Joined right after the attribute's type ``t``. For a column that is not a domain the
# anchor's ``t.typtype = 'd'`` is false (a One-Time Filter: the recursion never starts) and
# ``dom`` is all NULL. Each row carries the type below a domain with that domain's own
# modifier, as information_schema's _pg_truetypmod reads it (a domain-typed column's
# atttypmod is always -1, so a domain over varchar(20) read as an unbounded "character
# varying"); the deepest row pairs the innermost domain's modifier with its base. Columns:
#   base_oid, typmod -- the type the chain is built on and the innermost domain's modifier
#   base_typ         -- format_type of the two
#   inner_domains    -- the domains below the column's own, outermost first
#   domain_not_null  -- whether any domain of the chain is NOT NULL (the column's
#                       attnotnull does not say so)
# Cost, measured on PostgreSQL 13.23, 16.15 and 18.7 with the probe's statement over 500
# tables of 40 columns (three chain columns each): 0.25 s on 13 and 0.02 s on 16 and 18.
# Most of 13's time is JIT (0.24 of 0.30 s under EXPLAIN ANALYZE; 0.04 s with jit off): its
# plan, which re-runs the LATERAL for every attribute, costs above jit_above_cost, while 16
# and 18 memoize the LATERAL per type and stay below it at this size.
_PG_DOMAIN_CHAIN_LATERAL = (
    "LEFT JOIN LATERAL ("
    "  WITH RECURSIVE chain(base_oid, typmod, depth, names, not_null) AS ("
    "    SELECT t.typbasetype, t.typtypmod, 1, ARRAY[]::text[], t.typnotnull "
    "    WHERE t.typtype = 'd' "
    "    UNION ALL "
    "    SELECT d.typbasetype, d.typtypmod, chain.depth + 1, "
    "           chain.names || pg_catalog.format_type(d.oid, NULL), "
    "           chain.not_null OR d.typnotnull "
    "    FROM chain JOIN pg_catalog.pg_type d ON d.oid = chain.base_oid "
    f"    WHERE d.typtype = 'd' AND chain.depth < {_PG_DOMAIN_CHAIN_DEPTH}) "
    "  SELECT base_oid, typmod, pg_catalog.format_type(base_oid, typmod) AS base_typ, "
    "         names AS inner_domains, not_null AS domain_not_null "
    "  FROM chain ORDER BY depth DESC LIMIT 1) dom ON true "
)


# The columns PostgreSQL CDC cannot carry, for the selected tables -- ONE round trip,
# catalog-only (pg_attribute / pg_class / pg_namespace / pg_type): no table scan, no lock,
# so it keeps the source read-only. Read by ``probe_cdc_prerequisites`` and graded by
# ``classify_uncarryable_cdc_column``; only the RAW discriminators are returned, so the type
# policy stays in prerequisites_postgres.py next to the check that renders it.
#
# Why the catalog and not the existing inventory: ``format_type`` is the only type string
# the inventory carries, and it is search_path-dependent (``money[]`` may be pg_catalog's or
# a user enum's) while for a DOMAIN it is just the domain's NAME. The joins resolve both, by
# OID:
#   dom -- a DOMAIN column's chain (_PG_DOMAIN_CHAIN_LATERAL, shared with Evaluation),
#          followed through a domain over a domain to the type it is finally built on,
#          with the innermost domain's modifier.
#   bt  -- that type (the column's own for any other column), so a domain over an
#          array, or over a domain over one, becomes the array.
#   et  -- the ELEMENT of a TRUE array type. ``typcategory = 'A'`` alone is wrong in BOTH
#          directions, hence the pairing with ``typelem <> 0``: point/box/lseg/line/name all
#          carry a non-zero typelem while being category G/S, and a DOMAIN over an array is
#          category 'A' with typelem = 0. (Verified on PostgreSQL 17.11.)
#   ebt -- the element's type; an element that is a domain resolved one level to its base.
# An array OF a domain (``et.typtype = 'd'``: a domain over any base or over another domain,
# also as the element of a domain over an array) is returned by its own branch, flagged
# ``element_domain``, and graded as arriving NULL whatever ``ebt`` names: the bundled
# Debezium 2.7.4 connector builds an array's element schema from the element type's own JDBC
# type, DISTINCT for a domain, for which it has no schema, so it logs "No converter found for
# column" and leaves the column out of every change event. Checked with the committed plugin
# on PostgreSQL 16.15: arrays of domains over text, int, money, timetz, numeric,
# numeric(10,2) and bit(3) (a NOT NULL one too: the connector kept running), of a domain over
# a domain, and a domain over an array of a domain were all absent; text[], int[], numeric[],
# timetz[] and a scalar domain column were carried. A chain deeper than
# _PG_DOMAIN_CHAIN_DEPTH levels is still a miss, never a false alarm.
#
# A type defined OUTSIDE pg_catalog -- an extension's, such as pgvector's ``vector`` -- is
# returned by a third branch with no candidate list (G153): every BASE type
# (``typtype = 'b'``; an array's element type, through one domain) outside pg_catalog whose
# name the bundled connector does not know (``:carried_extension_types`` holds those it knows,
# ``prerequisites_postgres.CDC_CARRIED_EXTENSION_TYPES``), flagged ``outside_catalog``, and
# every COMPOSITE, RANGE or MULTIRANGE type outside pg_catalog (G171: the connector leaves
# them out too, verified with its own schema builder). An enum is carried, so it is not
# returned; a domain over a domain is judged by the type its chain is built on, as any
# domain is by its base. Verified on PostgreSQL 17.11 (pgvector
# 0.8.7) and 13.23: vector, halfvec, sparsevec, vector[], cube, seg, ean13, lquery, earth (a
# domain over cube) and a domain over vector are returned; citext, ltree, isbn (and
# their arrays), a base type named geometry, an enum and an enum[] are not (G153); and on
# 17.11 a composite, a range and a multirange of the user's, their arrays and a domain over a
# composite are returned (G171).
#
# ``attndims`` is deliberately NOT read. It is only the DECLARED dimensionality and
# PostgreSQL enforces it in NEITHER direction -- live-verified on 17.11: a column declared
# ``int[]`` (attndims=1) accepted and stored ``{{1,2},{3,4}}`` (array_ndims 2), while one
# declared ``int[][]`` (attndims=2) stored a 1-D ``{9,8}``. A catalog-only
# multi-dimensional check would therefore be both unsound and incomplete, so that case is
# documentation only (detecting it for real needs a per-row ``array_ndims`` scan, which the
# large-scale data-path stance rules out).
_PG_CDC_UNCARRYABLE_COLUMNS_SQL = (
    "SELECT n.nspname || '.' || c.relname AS qname, a.attname AS col, "
    "pg_catalog.format_type(a.atttypid, a.atttypmod) AS declared_type, "
    "(ebt.oid IS NOT NULL) AS is_array, "
    "COALESCE(ebt.typname, bt.typname) AS base_name, "
    # The element's modifier: on the ATTRIBUTE for a plain column, on the innermost DOMAIN
    # of a domain column's chain (the one that declares it: an outer domain over a domain
    # cannot carry one). numeric(p,s)[] vs numeric[] is the only place it decides anything.
    "CASE WHEN a.atttypmod <> -1 THEN a.atttypmod "
    "     WHEN t.typtype = 'd' THEN dom.typmod ELSE -1 END AS element_typmod, "
    # NOT NULL: a column left out of the event then has every write refused (23502). A
    # domain's own NOT NULL counts too, one level deep, as pgjdbc's getColumns (which
    # Debezium marks the field optional or required by) and cdc_catalog_drift read it.
    "(a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null, "
    "(COALESCE(ebt.typnamespace, bt.typnamespace) "
    "   <> 'pg_catalog'::regnamespace) AS outside_catalog, "
    "COALESCE(et.typtype = 'd', false) AS element_domain "
    "FROM pg_catalog.pg_attribute a "
    "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid "
    + _PG_DOMAIN_CHAIN_LATERAL
    + "JOIN pg_catalog.pg_type bt "
    "  ON bt.oid = CASE WHEN t.typtype = 'd' THEN dom.base_oid ELSE t.oid END "
    "LEFT JOIN pg_catalog.pg_type et "
    "  ON bt.typcategory = 'A' AND bt.typelem <> 0 AND et.oid = bt.typelem "
    "LEFT JOIN pg_catalog.pg_type ebt "
    "  ON ebt.oid = CASE WHEN et.typtype = 'd' THEN et.typbasetype ELSE et.oid END "
    "WHERE a.attnum > 0 AND NOT a.attisdropped "
    "  AND n.nspname || '.' || c.relname = ANY(:names) "
    # The candidate lists name built-in types ONLY (so a user enum named ``money`` is never
    # matched), and the array and scalar lists stay APART: scalar money/xml/point/interval/
    # bit/varbit replicate fine, it is money[]/xml[]/... that do not.
    "  AND ((ebt.oid IS NOT NULL "
    "        AND ebt.typnamespace = 'pg_catalog'::regnamespace "
    "        AND ebt.typname = ANY(:array_elements)) "
    "    OR (ebt.oid IS NULL "
    "        AND bt.typnamespace = 'pg_catalog'::regnamespace "
    "        AND bt.typname = ANY(:scalars)) "
    # An extension's type the connector does not know, scalar or array (see above) -- or a
    # composite, range or multirange type of the user's (G171).
    "    OR (COALESCE(ebt.typtype, bt.typtype) IN ('b', 'c', 'r', 'm') "
    "        AND COALESCE(ebt.typnamespace, bt.typnamespace) "
    "            <> 'pg_catalog'::regnamespace "
    "        AND COALESCE(ebt.typname, bt.typname) <> ALL(:carried_extension_types)) "
    # An array of a domain, whatever the domain is built on (see above).
    "    OR et.typtype = 'd') "
    "ORDER BY qname, a.attnum"
)


# The array, bytea and PostGIS columns of the selected tables that hold out-of-line (TOASTed)
# values and are not on REPLICA IDENTITY FULL: an UPDATE that leaves such a value unchanged does
# not carry it (graded by ``loses_unchanged_large_value``). Every column of a table that has a
# name with a character outside ASCII, or that has ``key.unread``: a primary key column by which
# the connector does not find the row again ("Failed to re-select row"). The bundled one does not
# (``finds.quoted`` is false) by a type, or a domain over it, whose value it sends in another form
# (run with each type), by a type outside the search path, which ``"name"=?::"type"`` does not
# name, and by a name outside ASCII. One before v63 does not either where ``name=?::type`` lacks
# the quotes (``finds.unquoted`` is false: "orderId", a reserved word), nor by a bit varying
# column. That one works when it is sent as text, which only the target's type tells
# (``key.from_v63``: it is lost for these two reasons alone). The types of the columns decide
# whether that matters. ``columns``: every stored column, whose sizes _pg_kept_outside_sql adds
# up. Catalog-only, and one round trip: pg_relation_size reads the TOAST table's file size, not
# its rows. A partitioned table is judged by its partitions, whose own identity and storage
# count. ``a.attstorage``: 'p' is never stored out of line, and 'm' only when the row does not
# fit a page, so its size alone proves nothing (``moved_out``). A generated column is not
# published.
_PG_CDC_UNCHANGED_LARGE_VALUES_SQL = (
    "SELECT n.nspname || '.' || c.relname AS qname, a.attname AS col, "
    "pg_catalog.format_type(a.atttypid, a.atttypmod) AS declared_type, "
    "(t.typtype = 'd') AS is_domain, "
    "(et.oid IS NOT NULL) AS is_array, "
    "COALESCE(et.typname, bt.typname) AS base_name, "
    "(a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null, "
    "(a.attstorage IN ('x', 'e')) AS moved_out, "
    "c.relkind AS relkind, "
    "names.stored AS columns, "
    "key.unread AS key_unread, "
    "key.from_v63 AS key_from_v63 "
    "FROM pg_catalog.pg_attribute a "
    "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid "
    "CROSS JOIN LATERAL ("
    "  SELECT bool_or(o.attgenerated = '' AND o.attstorage <> 'p' "
    "                 AND o.attname::text ~ '[^\\x01-\\x7F]') AS non_ascii, "
    "    array_agg(o.attname::text) FILTER (WHERE o.attgenerated <> 'v') AS stored "
    "  FROM pg_catalog.pg_attribute o "
    "  WHERE o.attrelid = c.oid AND o.attnum > 0 AND NOT o.attisdropped) names "
    "CROSS JOIN LATERAL ("
    "  SELECT count(*) > 0 AS unread, bool_and(finds.quoted) AS from_v63 "
    "  FROM pg_catalog.pg_index i "
    "  JOIN pg_catalog.pg_attribute k ON k.attrelid = i.indrelid AND k.attnum = ANY(i.indkey) "
    "  JOIN pg_catalog.pg_type t ON t.oid = k.atttypid "
    + _PG_DOMAIN_CHAIN_LATERAL
    + "  JOIN pg_catalog.pg_type kt ON kt.oid = COALESCE(dom.base_oid, t.oid) "
    "  CROSS JOIN LATERAL (SELECT "
    "    pg_catalog.pg_type_is_visible(t.oid) AND k.attname::text !~ '[^\\x01-\\x7F]' "
    "    AND kt.typname NOT IN ('timestamp', 'date', 'time', 'bit', 'bytea', 'hstore') "
    "    AND (kt.typname <> 'numeric' OR COALESCE(dom.typmod, k.atttypmod) <> -1) AS quoted, "
    "    k.attname::text ~ '^[a-z_][a-z0-9_$]*$' "
    "    AND k.attname::text <> ALL(ARRAY(SELECT w.word FROM pg_catalog.pg_get_keywords() w "
    "                                     WHERE w.catcode IN ('R', 'T'))) "
    "    AND (t.typnamespace = 'pg_catalog'::regnamespace "
    "         OR pg_catalog.quote_ident(t.typname::text) = t.typname::text) AS unquoted) finds "
    "  WHERE i.indrelid = c.oid AND i.indisprimary "
    "    AND NOT (finds.quoted AND finds.unquoted AND kt.typname <> 'varbit')) key "
    + _PG_DOMAIN_CHAIN_LATERAL
    + "JOIN pg_catalog.pg_type bt "
    "  ON bt.oid = CASE WHEN t.typtype = 'd' THEN dom.base_oid ELSE t.oid END "
    # The element of a true array type.
    "LEFT JOIN pg_catalog.pg_type et ON et.typarray = bt.oid "
    "WHERE a.attnum > 0 AND NOT a.attisdropped "
    "  AND a.attgenerated = '' AND a.attstorage <> 'p' "
    "  AND c.relkind IN ('r', 'p') "
    "  AND n.nspname || '.' || c.relname = ANY(:names) "
    "  AND (et.oid IS NOT NULL OR bt.typname IN ('bytea', 'geometry', 'geography') "
    "       OR names.non_ascii OR key.unread) "
    "  AND EXISTS ("
    "    SELECT 1 FROM ("
    "      SELECT c.oid AS relid WHERE c.relkind = 'r' "
    "      UNION ALL "
    "      SELECT p.relid::oid FROM pg_catalog.pg_partition_tree(c.oid) p "
    "      WHERE c.relkind = 'p' AND p.isleaf) own "
    "    JOIN pg_catalog.pg_class l ON l.oid = own.relid "
    "    WHERE l.relreplident <> 'f' AND l.reltoastrelid <> 0 "
    "      AND pg_catalog.pg_relation_size(l.reltoastrelid) > 0) "
    "ORDER BY qname, a.attnum"
)
# The size that proves an out-of-line value: a row keeps none larger than about 2 KB.
# pg_column_size reports the stored size without reading the out-of-line value.
_PG_LARGE_VALUE_BYTES = 2048
# The time limit of each of these reads (milliseconds): they are advice, so a busy source
# must not hold the checks.
_PG_LARGE_VALUE_TIMEOUT_MS = 5000


def _pg_kept_outside_sql(
    source: str, asked: "Sequence[tuple[str, Sequence[str]]]", columns: "Sequence[str]", rows: int
) -> str:
    """Per ``(column, beside)`` of ``asked``: whether one of the first ``rows`` rows of ``source``
    keeps the value of ``column`` outside the row, and one of ``beside`` too when there are any.
    ``columns``: every column of the table. The names are quoted already.

    Judged by the stored sizes, as no function before PostgreSQL 17 tells: from a row over about
    2 KB PostgreSQL moves the largest values out, one after another, until the rest fits, and
    keeps an 18-byte pointer for each (never for a value of 24 bytes or less). So a value of
    1.5 KB can be outside, and one of 32 bytes in a row of many such values. ``edge`` is the size
    from which this row's values are. 4: a value outside is reported without its header. 1,900:
    room for the padding between the values."""
    names = list(dict.fromkeys(name for column, beside in asked for name in (column, *beside)))
    ref = {name: f"s.c{i}" for i, name in enumerate(names)}
    judged = []
    for column, beside in asked:
        found = f"{ref[column]} >= s.edge"
        if beside:
            found += f" AND greatest({', '.join(ref[name] for name in beside)}) >= s.edge"
        judged.append(f"bool_or({found})")

    def size(name: str) -> str:
        return f"pg_catalog.pg_column_size({name})"

    picked = ", ".join(f"{size(name)} AS c{i}" for i, name in enumerate(names))
    upto = "OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING)"
    return (
        f"SELECT {', '.join(judged)} FROM (SELECT {picked}, "
        f"(SELECT min(h.v) FROM (SELECT v, sum(v) {upto} + 18 * (count(*) OVER () - count(*) "
        f"{upto}) AS held FROM unnest(ARRAY[{', '.join(map(size, columns))}]) v "
        "WHERE v IS NOT NULL) h WHERE h.v > 24 AND h.held > 1900) AS edge "
        f"FROM {source} LIMIT {rows}) s"
    )


def _qualified_default_calls(default: str, functions: "Sequence[tuple[str, str]]") -> str:
    """``default`` with each bare call of a function outside pg_catalog named
    ``schema.function`` -- how pg_get_expr prints one that is not on the search path,
    which is what Schema Conversion tells apart from a built-in. ``functions`` holds
    ``(quoted schema.name, quoted name)``; a call inside a string literal is left alone."""
    from dsql_migrator.core.sql_text import _mask_sql_literals

    out = default
    for qualified, name in functions:
        masked = _mask_sql_literals(out)
        spans = [
            match.span(1)
            for match in re.finditer(rf'(?<![\w$."])({re.escape(name)})\s*\(', masked)
        ]
        for start, end in reversed(spans):
            out = out[:start] + qualified + out[end:]
    return out


def _enrich_name(name: str, schema: Optional[str]) -> "tuple[str, str]":
    """``(schema, relation)`` of a table name as enrichment sees it. Inside a schema read
    the name is the BARE relation name (enrich runs before the names are qualified), which
    may itself contain a dot ("orders.v2"):
    splitting it at its last dot looked up a relation "v2" in schema "orders", so the table
    silently kept its reflected types (timestamptz read as TIMESTAMP, its identity lost)."""
    if schema:
        # As read, prefix and all: a relation literally named "public.orders" (pandas
        # to_sql makes one) is not schema public's "orders".
        return schema, name
    head, _, tail = name.rpartition(".")
    return head, tail


def _pg_enrich_columns(connection: object, enrich_db: str, tables: list) -> None:
    """Overwrite each column's type with the EXACT ``format_type`` string + generated flag,
    and flag a serial/identity PRIMARY-KEY column as the table's ``auto_increment_column``.

    Scoped to the reflected schema (``enrich_db``) so a same-named table in another schema
    cannot bleed its column types/flags in (the last-wins bug). A name-embedded schema is
    used only as a FALLBACK when ``enrich_db`` is falsy; if neither is available (a bare
    name with no schema at all) it restricts to user schemas. A column absent from the
    catalog result is left unchanged.

    Setting ``auto_increment_column`` is what makes the converter's primary-key strategy
    apply to a PostgreSQL serial/identity key (MySQL sets it on its AUTO_INCREMENT column):
    without it a ``serial``/``GENERATED ... AS IDENTITY`` key silently migrated as a plain
    integer with no auto-generation and no hot-partition RECOMMENDATION. Detected on a PK
    column via either a ``nextval(...)`` DEFAULT (serial) or ``pg_attribute.attidentity``
    ('a' = GENERATED ALWAYS, 'd' = GENERATED BY DEFAULT); the first such PK column wins.
    """
    for table in tables:
        schema, bare = _enrich_name(table.name, enrich_db)
        nsp = enrich_db or schema
        params: dict[str, object] = {"rel": bare}
        if nsp:
            schema_filter = "AND n.nspname = :nsp"
            params["nsp"] = nsp
        else:
            schema_filter = f"AND n.nspname NOT IN {_PG_SYSTEM_SCHEMAS_SQL}"
        rows = connection.execute(  # type: ignore[attr-defined]
            text(
                "SELECT a.attname AS col, "
                "format_type(a.atttypid, a.atttypmod) AS typ, "
                # attgenerated: 's' = STORED generated column, 'v' = VIRTUAL generated
                # column (new in PG18, its DEFAULT kind for a keyword-less GENERATED
                # ALWAYS AS (expr)), '' = ordinary. DSQL has neither, so the converter
                # warns and creates it ordinary -- see _pg_generated_column_warning.
                "a.attgenerated AS gen, "
                # attidentity: 'a' = GENERATED ALWAYS AS IDENTITY, 'd' = GENERATED BY
                # DEFAULT AS IDENTITY, '' = not an identity column. Used (with a nextval
                # DEFAULT for serial) to flag the identity PRIMARY-KEY column so the
                # primary-key strategy governs it (see auto_increment_column below).
                "a.attidentity AS ident, "
                # A NON-DEFAULT column collation. Aurora DSQL creates the column under
                # the target's default collation (the converter does not re-emit a
                # COLLATE clause), so a source column collated e.g. with a
                # case-insensitive ICU collation silently changes =, LIKE, ORDER BY and
                # UNIQUE semantics after cut over. 'default'/'C'/'POSIX' are excluded
                # because they already match the target, so they are not a change --
                # the same "only report an actual difference" rule the MySQL enricher's
                # _ci filter applies. NULL for a non-collatable type (attcollation = 0).
                "(SELECT cl.collname FROM pg_collation cl "
                " WHERE cl.oid = a.attcollation "
                "   AND cl.collname NOT IN ('default', 'C', 'POSIX')) AS coll "
                # A DOMAIN's format_type is the domain NAME, but PostgreSQL still
                # describes the result with the BASE type's OID (so psycopg applies the
                # base loader). Carry the base type so read decisions see the storage
                # type; NULL for a non-domain (typtype <> 'd'), from the `dom` join below.
                ", dom.base_typ, dom.inner_domains, dom.domain_not_null "
                # The generated column's EXPRESSION. attgenerated above only says a column
                # IS generated, so the rendered source DDL had to print
                # "/* expression not captured */" -- while the Evaluation finding told the
                # operator to "read the generating expression from the source, since it is
                # not carried over", which they could not do from inside the tool. The
                # expression lives in pg_attrdef like an ordinary default; it needs no
                # privilege beyond reading the catalog.
                ", CASE WHEN a.attgenerated <> '' THEN "
                "  pg_get_expr(ad.adbin, ad.adrelid) END AS gen_expr "
                # WHICH KIND of user-defined type, and (for an enum) its labels. Without
                # these, format_type's bare NAME made an enum, a composite and a domain
                # indistinguishable, so every message hedged across all three -- and a
                # DOMAIN was reported UNSUPPORTED even though Aurora DSQL supports
                # CREATE DOMAIN. 'b' (base) is normalised to NULL so only a user-defined
                # kind is carried.
                ", NULLIF(t.typtype, 'b') AS typkind "
                ", CASE WHEN t.typtype = 'e' THEN ("
                "    SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder) "
                "    FROM pg_enum e WHERE e.enumtypid = t.oid) END AS enum_labels "
                # The functions outside pg_catalog a DEFAULT calls, from pg_depend (each
                # schema, then each name, both as quote_ident prints them). pg_get_expr
                # prints such a function BARE when it is on the search path (public), so
                # its spelling cannot tell an application's next_token() from a built-in:
                # carried verbatim, it failed the CREATE TABLE on Aurora DSQL.
                ", CASE WHEN ad.oid IS NOT NULL AND a.attgenerated = '' THEN ("
                "    SELECT array_agg(quote_ident(pn.nspname) || '.' || quote_ident(p.proname)"
                "                     ORDER BY p.oid) "
                "    FROM pg_depend dep "
                "    JOIN pg_proc p ON p.oid = dep.refobjid "
                "    JOIN pg_namespace pn ON pn.oid = p.pronamespace "
                "    WHERE dep.classid = 'pg_attrdef'::regclass AND dep.objid = ad.oid "
                "      AND dep.refclassid = 'pg_proc'::regclass "
                "      AND pn.nspname <> 'pg_catalog') END AS default_functions "
                ", CASE WHEN ad.oid IS NOT NULL AND a.attgenerated = '' THEN ("
                "    SELECT array_agg(quote_ident(p.proname) ORDER BY p.oid) "
                "    FROM pg_depend dep "
                "    JOIN pg_proc p ON p.oid = dep.refobjid "
                "    JOIN pg_namespace pn ON pn.oid = p.pronamespace "
                "    WHERE dep.classid = 'pg_attrdef'::regclass AND dep.objid = ad.oid "
                "      AND dep.refclassid = 'pg_proc'::regclass "
                "      AND pn.nspname <> 'pg_catalog') END AS default_function_names "
                # How this session prints money (lc_monetary), as the Full Load's does. Only
                # for a money column: it fails when the database's encoding lacks the
                # currency's sign.
                ", CASE WHEN COALESCE(dom.base_typ, format_type(a.atttypid, a.atttypmod)) "
                "= 'money' THEN (-1234.5)::numeric::money::text END AS money_text "
                "FROM pg_attribute a "
                "JOIN pg_type t ON t.oid = a.atttypid "
                "JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                # A domain's base type, through a domain over a domain down to the type it
                # is finally built on (_PG_DOMAIN_CHAIN_LATERAL, the reader the CDC
                # prerequisite probe shares). Read one level deep, a domain over app.email
                # carried the NAME app.email as its base, so Evaluation called it a type it
                # did not read (Unsupported), and Full Load read a chain over jsonb or
                # interval natively (a JSON null became SQL NULL, months became days).
                + _PG_DOMAIN_CHAIN_LATERAL
                + "LEFT JOIN pg_attrdef ad "
                "  ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum "
                "WHERE c.relname = :rel AND a.attnum > 0 "
                f"AND NOT a.attisdropped {schema_filter}"
            ),
            params,
        ).mappings()
        exact = {
            row["col"]: (
                row["typ"], row.get("gen"), row.get("ident"), row.get("coll"),
                row.get("base_typ"), row.get("gen_expr"), row.get("typkind"),
                row.get("enum_labels"),
                tuple(
                    zip(row.get("default_functions") or (), row.get("default_function_names") or ())
                ),
                row.get("inner_domains"), row.get("domain_not_null"),
                row.get("money_text"),
            )
            for row in rows
        }
        for column in table.columns:
            resolved = exact.get(column.name)
            if resolved:
                column.mysql_type = resolved[0]
                if resolved[1] in ("s", "v"):  # 's'=STORED, 'v'=VIRTUAL (PG18+)
                    column.generated = True
                    # The KIND decides the outcome and was being read and thrown away:
                    # Aurora DSQL supports a STORED generated column (and maintains it),
                    # but rejects VIRTUAL outright. Collapsing both into the boolean made
                    # the tool treat the supported case as the unsupported one.
                    column.generated_kind = "STORED" if resolved[1] == "s" else "VIRTUAL"
                    # Carry the expression: for a STORED column it is re-emitted into the
                    # target DDL so DSQL keeps computing the value, and for any kind it is
                    # what the source panel shows.
                    if len(resolved) > 5 and resolved[5]:
                        column.generated_expression = str(resolved[5])
                # 'a'=GENERATED ALWAYS, 'd'=GENERATED BY DEFAULT AS IDENTITY. Recorded for
                # EVERY column, not only the key one resolved below: an identity column has
                # no pg_attrdef default, so a value-generation check keyed on ``default``
                # cannot see it, and a NON-key identity column would lose its generation
                # with nothing said.
                if resolved[2] in ("a", "d"):
                    column.identity = True
                    # Keep WHICH spelling. It was read and dropped, so the rendered source
                    # DDL had to omit the clause entirely -- and ALWAYS vs BY DEFAULT is a
                    # real behavioural difference (ALWAYS rejects an explicit INSERT value
                    # without OVERRIDING SYSTEM VALUE).
                    column.identity_generation = (
                        "ALWAYS" if resolved[2] == "a" else "BY DEFAULT"
                    )
                # SQLAlchemy reflection does not supply a collation, so this field was
                # None for every PostgreSQL column and the collation warning could never
                # fire for a PG source.
                if resolved[3]:
                    column.collation = resolved[3]
                # A DOMAIN column: record the storage type so select_column_sql's
                # text-cast rule matches on it rather than on the domain's own name.
                if len(resolved) > 4 and resolved[4]:
                    column.base_type = str(resolved[4])
                # A domain over a domain: the domains between the column's own and that
                # type, innermost first (the order they are created in).
                if len(resolved) > 9 and resolved[9]:
                    column.inner_domains = tuple(str(name) for name in reversed(resolved[9]))
                if len(resolved) > 10 and resolved[10]:
                    column.domain_not_null = True
                if len(resolved) > 11 and resolved[11]:
                    column.money_text = str(resolved[11])
                # The type's KIND and, for an enum, its labels. Both are read from the
                # pg_type join that was already there; only the values were missing.
                if len(resolved) > 6 and resolved[6]:
                    column.type_kind = _PG_TYPE_KINDS.get(str(resolved[6]))
                if len(resolved) > 7 and resolved[7]:
                    column.enum_labels = tuple(str(label) for label in resolved[7])
                if len(resolved) > 8 and resolved[8] and column.default:
                    column.default = _qualified_default_calls(column.default, resolved[8])
        # A serial/identity PRIMARY-KEY column becomes the auto_increment_column so the
        # converter's primary-key strategy (IDENTITY / UUID / KEEP) applies to it.
        if table.auto_increment_column is None:
            primary_key = set(table.primary_key)
            for column in table.columns:
                if column.name not in primary_key:
                    continue
                identity_flag = exact.get(column.name, (None, None, None))[2]
                # A serial's own DEFAULT -- the sequence's value, even under a number cast
                # or in the late-binding spelling -- whatever the key's type: the strategy
                # makes an integer one an identity and says, for any other, that the
                # value now has to come from the application. An expression that FORMATS
                # a sequence value into a text key is no generated key (an identity cannot
                # reproduce it); its DEFAULT note says so.
                from dsql_migrator.core.converter_postgres import pg_is_bare_nextval

                if identity_flag in ("a", "d") or pg_is_bare_nextval(column.default):
                    table.auto_increment_column = column.name
                    break


def _pg_correct_fk_schemas(connection: object, nsp: str, tables: list) -> None:
    """Fix each FK's referenced-table qualification using the catalog (confrelid), and drop
    the copies PostgreSQL keeps of a foreign key that references a partitioned table.

    SQLAlchemy returns ``referred_schema=None`` when the parent is visible via the
    search_path (commonly ``public``), and ``_reflect_tables`` then defaults that to the
    CHILD's schema -- so a cross-schema FK points at the wrong (child) schema. Resolve the
    real referenced schema+table from ``pg_constraint`` (search_path-independent) and
    rewrite ``referenced_table`` in place. A foreign key into a partitioned table also has
    one derived copy per partition, on the same table (``conparentid`` <> 0, ``confrelid``
    the partition: plain_part_id_fkey1 on PostgreSQL 13-17, plain_part_id_fkey_1 on 18),
    which reflection returns as keys of their own. They are dropped (G185): the partitions
    are folded into their parent and never created on Aurora DSQL, so each copy would be
    added as a key to a table that does not exist there, and the declared key (conparentid
    0) covers every partition. Skipped entirely when no table has a foreign key, so it adds
    no query to the common case.
    """
    if not any(table.foreign_keys for table in tables):
        return
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT c.relname AS child, con.conname AS conname, "
            "refn.nspname AS ref_schema, refc.relname AS ref_table, "
            "con.conparentid <> 0 AS derived "
            "FROM pg_constraint con "
            "JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_class refc ON refc.oid = con.confrelid "
            "JOIN pg_namespace refn ON refn.oid = refc.relnamespace "
            "WHERE con.contype = 'f' AND n.nspname = :nsp"
        ),
        {"nsp": nsp},
    ).mappings()
    target: dict[tuple[str, str], str] = {}
    derived: set[tuple[str, str]] = set()
    for row in rows:
        target[(row["child"], row["conname"])] = f"{row['ref_schema']}.{row['ref_table']}"
        if row.get("derived"):
            derived.add((row["child"], row["conname"]))
    for table in tables:
        _schema, bare = _enrich_name(table.name, nsp)
        if derived:
            table.foreign_keys = [
                fk for fk in table.foreign_keys if (bare, fk.name) not in derived
            ]
        for fk in table.foreign_keys:
            resolved = target.get((bare, fk.name))
            if resolved:
                fk.referenced_table = resolved


# One table's foreign keys straight from pg_constraint, in the shape SQLAlchemy's
# ``Inspector.get_foreign_keys`` returns (K16). SQLAlchemy 2.0's PostgreSQL dialect reads
# every key of a table at once and parses each one out of ``pg_get_constraintdef`` with a
# regular expression that cannot read a PostgreSQL 18 ``FOREIGN KEY (a, PERIOD p) REFERENCES
# t (id, PERIOD v)``: the match is None and ``.groups()`` raises AttributeError, which failed
# the whole Evaluation (verified on 18.6). The columns come from ``conkey`` / ``confkey`` in
# key order, the referenced schema from the catalog (so search_path never hides it), the
# actions, MATCH and DEFERRABLE / INITIALLY from their codes -- a PostgreSQL 15+ ``SET NULL
# (col, ...)`` keeps its column list as ``pg_get_constraintdef`` prints it, as SQLAlchemy
# keeps it. ``conperiod`` exists only from PostgreSQL 18 and naming it on 13-17 fails the
# statement, so it is named only for a server reported as 18 or later. Catalog-only, one
# table: run only when reflection failed for that table. Verified on 13.23, 17.11 and 18.6.
_PG_FOREIGN_KEYS_SQL = (
    "SELECT con.conname AS conname, "
    "ARRAY(SELECT a.attname::text FROM unnest(con.conkey) WITH ORDINALITY AS k(num, ord) "
    "      JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.num "
    "      ORDER BY k.ord) AS columns, "
    "rn.nspname AS ref_schema, rc.relname AS ref_table, "
    "ARRAY(SELECT a.attname::text FROM unnest(con.confkey) WITH ORDINALITY AS k(num, ord) "
    "      JOIN pg_catalog.pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.num "
    "      ORDER BY k.ord) AS ref_columns, "
    "con.confupdtype AS on_update, con.confdeltype AS on_delete, "
    "con.confmatchtype AS match_type, con.condeferrable AS deferrable, "
    "con.condeferred AS deferred, "
    "pg_catalog.pg_get_constraintdef(con.oid, true) AS definition, "
    "d.description AS comment{period} "
    "FROM pg_catalog.pg_constraint con "
    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_class rc ON rc.oid = con.confrelid "
    "JOIN pg_catalog.pg_namespace rn ON rn.oid = rc.relnamespace "
    "LEFT JOIN pg_catalog.pg_description d ON d.objoid = con.oid "
    # Not the copies of a key into a partitioned table, one per partition (G185; see
    # _pg_correct_fk_schemas).
    "WHERE con.contype = 'f' AND con.conparentid = 0 AND n.nspname = :nsp AND c.relname = :rel "
    "ORDER BY con.conname"
)
_PG_FK_ACTIONS = {"r": "RESTRICT", "c": "CASCADE", "n": "SET NULL", "d": "SET DEFAULT"}


def pg_foreign_keys_sql(server_version: "Optional[Sequence[int]]") -> str:
    """The statement :func:`pg_foreign_keys_from_catalog` runs for a server of
    ``server_version`` (``None`` when unknown, read as earlier than 18). Pure."""
    period = (
        ", con.conperiod AS period"
        if server_version and tuple(server_version) >= (18,)
        else ""
    )
    return _PG_FOREIGN_KEYS_SQL.format(period=period)


def _pg_fk_action(code: object, keyword: str, definition: str) -> "Optional[str]":
    """SQLAlchemy's spelling of one referential action: ``None`` for NO ACTION, and a ``SET
    NULL`` / ``SET DEFAULT`` with its column list as the definition prints it -- whole, a
    quoted name in it holding a parenthesis too (``SET NULL ("x)y")``), which the key keeps
    on Aurora DSQL (G193)."""
    action = _PG_FK_ACTIONS.get(str(code or ""))
    if action and action.startswith("SET "):
        listed = re.search(
            rf'ON {keyword} ({action} \((?:"(?:[^"]|"")*"|[^")])*\))', definition
        )
        if listed:
            return listed.group(1)
    return action


def pg_foreign_keys_from_catalog(connection: object, schema: str, table: str) -> "list[dict]":
    """``table``'s foreign keys read from pg_constraint, as SQLAlchemy reflects them, plus
    ``period`` -- True for a PostgreSQL 18 FOREIGN KEY ... PERIOD (see
    ``_PG_FOREIGN_KEYS_SQL``). For a table SQLAlchemy's reflection cannot read."""
    version = getattr(getattr(connection, "dialect", None), "server_version_info", None)
    rows = connection.execute(  # type: ignore[attr-defined]
        text(pg_foreign_keys_sql(version)), {"nsp": schema, "rel": table}
    ).mappings()
    keys: list[dict] = []
    for row in rows:
        definition = str(row.get("definition") or "")
        options = {
            name: value
            for name, value in (
                ("onupdate", _pg_fk_action(row.get("on_update"), "UPDATE", definition)),
                ("ondelete", _pg_fk_action(row.get("on_delete"), "DELETE", definition)),
                ("initially", "DEFERRED" if row.get("deferred") else None),
                ("deferrable", True if row.get("deferrable") else None),
                ("match", "FULL" if str(row.get("match_type") or "") == "f" else None),
            )
            if value is not None
        }
        keys.append(
            {
                "name": row.get("conname"),
                "constrained_columns": list(row.get("columns") or ()),
                "referred_schema": row.get("ref_schema"),
                "referred_table": row.get("ref_table"),
                "referred_columns": list(row.get("ref_columns") or ()),
                "options": options,
                "comment": row.get("comment"),
                "period": bool(row.get("period")),
            }
        )
    return keys


# The EXCLUDE constraints of the tables read and, on PostgreSQL 18+, their PRIMARY KEY /
# UNIQUE keys declared WITHOUT OVERLAPS (G151): ONE catalog round trip per schema
# (pg_constraint / pg_class / pg_namespace), no table scanned. ``pg_get_constraintdef`` gives
# each definition as pg_dump prints it. ``conperiod``, the WITHOUT OVERLAPS flag, exists only
# from PostgreSQL 18, and naming it on 13-17 fails the whole statement ("column con.conperiod
# does not exist", verified on 17.11), so it is named only for a server SQLAlchemy reports as
# 18 or later -- the gate its own reflection uses for pg_index.indnullsnotdistinct (15+). A
# temporal key is ``contype`` 'p' / 'u' with ``conperiod``; a FOREIGN KEY ... PERIOD (also
# ``conperiod``, contype 'f') is not read here.
_PG_EXCLUSION_RULES_SQL = (
    "SELECT c.relname AS rel, con.conname AS conname, con.contype AS contype, "
    "pg_catalog.pg_get_constraintdef(con.oid) AS definition, ic.relname AS index_name "
    "FROM pg_catalog.pg_constraint con "
    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_class ic ON ic.oid = con.conindid "
    "WHERE n.nspname = :nsp AND c.relname = ANY(:names) AND ({kinds}) "
    "ORDER BY c.relname, con.conname"
)
_PG_EXCLUDE_KIND = "con.contype = 'x'"
_PG_TEMPORAL_KEY_KIND = "con.contype IN ('p', 'u') AND con.conperiod"


def pg_exclusion_rules_sql(server_version: "Optional[Sequence[int]]") -> str:
    """The statement :func:`_pg_read_exclusion_rules` runs for a server of
    ``server_version`` (SQLAlchemy's ``server_version_info``; ``None`` when unknown, read
    as earlier than 18). Pure."""
    kinds = _PG_EXCLUDE_KIND
    if server_version and tuple(server_version) >= (18,):
        kinds += f" OR ({_PG_TEMPORAL_KEY_KIND})"
    return _PG_EXCLUSION_RULES_SQL.format(kinds=kinds)


def _pg_read_exclusion_rules(connection: object, nsp: str, tables: list) -> None:
    """Record each table's EXCLUDE constraints and WITHOUT OVERLAPS keys, in place (G151).

    An exclusion constraint goes to ``exclusion_constraints`` and its index leaves
    ``indexes`` and ``expression_indexes``. SQLAlchemy reflects that index as an ordinary
    non-unique one (one over an expression by name alone), so Schema Conversion created it
    as a plain btree ``CREATE INDEX ASYNC`` that enforced nothing, and graded a btree one --
    ``EXCLUDE USING btree (code WITH =)``, a uniqueness rule -- AUTO. The index existed only
    to enforce the rule, which Aurora DSQL rejects, so it is gone from every count too (the
    index budget, the index renames). A WITHOUT OVERLAPS key goes to ``temporal_keys``; a
    UNIQUE one's index stays, created as an ordinary UNIQUE index on the same columns, as the
    primary key is. Rows of an unexpected shape are skipped.
    """
    if not tables:
        return
    version = getattr(getattr(connection, "dialect", None), "server_version_info", None)
    rows = connection.execute(  # type: ignore[attr-defined]
        text(pg_exclusion_rules_sql(version)),
        {"nsp": nsp, "names": [table.name for table in tables]},
    ).mappings()
    found: dict[str, list[tuple[str, str, str, Optional[str]]]] = {}
    for row in rows:
        contype = str(row.get("contype") or "")
        relation, name = row.get("rel"), row.get("conname")
        if not relation or not name or contype not in ("x", "p", "u"):
            continue
        index = row.get("index_name")
        found.setdefault(str(relation), []).append(
            (contype, str(name), str(row.get("definition") or ""), str(index) if index else None)
        )
    for table in tables:
        for contype, name, definition, index in found.get(table.name, ()):
            if contype == "x":
                table.exclusion_constraints.append(
                    ExclusionConstraintDef(name=name, definition=definition, index=index)
                )
                if index:
                    table.indexes[:] = [i for i in table.indexes if i.name != index]
                    table.expression_indexes[:] = [
                        n for n in table.expression_indexes if n != index
                    ]
            else:
                table.temporal_keys.append(
                    TemporalKeyDef(
                        name=name, definition=definition, primary=contype == "p", index=index
                    )
                )


# The PRIMARY KEY / UNIQUE constraints of the tables read declared DEFERRABLE and, on
# PostgreSQL 18+, their FOREIGN KEYs declared NOT ENFORCED (G152): ONE catalog round trip per
# schema, no table scanned. SQLAlchemy reflects neither -- it reads a key's columns, not
# whether it is deferrable, and parses a foreign key's DEFERRABLE / INITIALLY / MATCH out of
# pg_get_constraintdef, not its NOT ENFORCED. ``conenforced`` exists only from PostgreSQL 18
# (as does NOT ENFORCED), and naming it on 13-17 fails the whole statement ("column
# con.conenforced does not exist"), so it is named only for a server SQLAlchemy reports as 18
# or later, as ``conperiod`` is above.
_PG_KEY_TIMING_SQL = (
    "SELECT c.relname AS rel, con.conname AS conname, con.contype AS contype, "
    "con.condeferred AS deferred, "
    "pg_catalog.pg_get_constraintdef(con.oid) AS definition, ic.relname AS index_name "
    "FROM pg_catalog.pg_constraint con "
    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_class ic ON ic.oid = con.conindid "
    "WHERE n.nspname = :nsp AND c.relname = ANY(:names) AND ({kinds}) "
    "ORDER BY c.relname, con.conname"
)
_PG_DEFERRABLE_KEY_KIND = "con.contype IN ('p', 'u') AND con.condeferrable"
_PG_NOT_ENFORCED_FK_KIND = "con.contype = 'f' AND NOT con.conenforced"


def pg_key_timing_sql(server_version: "Optional[Sequence[int]]") -> str:
    """The statement :func:`_pg_read_key_timing` runs for a server of ``server_version``
    (SQLAlchemy's ``server_version_info``; ``None`` when unknown, read as earlier than 18).
    Pure."""
    kinds = f"({_PG_DEFERRABLE_KEY_KIND})"
    if server_version and tuple(server_version) >= (18,):
        kinds += f" OR ({_PG_NOT_ENFORCED_FK_KIND})"
    return _PG_KEY_TIMING_SQL.format(kinds=kinds)


def _pg_read_key_timing(connection: object, nsp: str, tables: list) -> None:
    """Record each table's DEFERRABLE keys and NOT ENFORCED foreign keys, in place (G152).

    A DEFERRABLE primary key or UNIQUE constraint goes to ``deferrable_keys``; it stays an
    ordinary key (Aurora DSQL rejects DEFERRABLE on a unique key), so nothing else changes.
    A NOT ENFORCED foreign key (PostgreSQL 18) is marked ``enforced=False``, so Schema
    Conversion does not create it: the source never checks it, and Aurora DSQL would. Rows of
    an unexpected shape are skipped, and so is a foreign key reflection did not read.
    """
    if not tables:
        return
    version = getattr(getattr(connection, "dialect", None), "server_version_info", None)
    rows = connection.execute(  # type: ignore[attr-defined]
        text(pg_key_timing_sql(version)),
        {"nsp": nsp, "names": [table.name for table in tables]},
    ).mappings()
    keys: dict[str, list[DeferrableKeyDef]] = {}
    not_enforced: dict[str, set[str]] = {}
    for row in rows:
        contype = str(row.get("contype") or "")
        relation, name = row.get("rel"), row.get("conname")
        if not relation or not name:
            continue
        if contype in ("p", "u"):
            index = row.get("index_name")
            keys.setdefault(str(relation), []).append(
                DeferrableKeyDef(
                    name=str(name),
                    definition=str(row.get("definition") or ""),
                    primary=contype == "p",
                    initially_deferred=bool(row.get("deferred")),
                    index=str(index) if index else None,
                )
            )
        elif contype == "f":
            not_enforced.setdefault(str(relation), set()).add(str(name))
    for table in tables:
        table.deferrable_keys.extend(keys.get(table.name, ()))
        names = not_enforced.get(table.name, ())
        for fk in table.foreign_keys:
            if fk.name in names:
                fk.enforced = False


# The columns of the tables read whose NOT NULL constraint was added NOT VALID (PostgreSQL 18,
# G167): ONE catalog round trip per schema. PostgreSQL 18 sets attnotnull for such a column as
# soon as the constraint exists, so reflection reports it NOT NULL, although rows from before
# it may hold NULL (verified on 18.6: pg_attribute.attnotnull t, the 'n' constraint not
# convalidated, a row with NULL). PostgreSQL 13-17 have no 'n' rows in pg_constraint, so the
# statement returns nothing there and needs no version gate (verified on 13.23 and 17.11).
_PG_UNVALIDATED_NOT_NULL_SQL = (
    "SELECT c.relname AS rel, a.attname AS col "
    "FROM pg_catalog.pg_constraint con "
    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[1] "
    "WHERE con.contype = 'n' AND NOT con.convalidated "
    "AND n.nspname = :nsp AND c.relname = ANY(:names) "
    "ORDER BY c.relname, a.attnum"
)


def _pg_read_unvalidated_not_null(connection: object, nsp: str, tables: list) -> None:
    """Mark each column whose NOT NULL was added NOT VALID nullable, in place (G167), so the
    target column is created without NOT NULL: created NOT NULL, Aurora DSQL would refuse the
    rows that still hold NULL, and Full Load would quarantine them. Never a primary-key
    column (its NOT NULL is the key's). The conversion notes each one."""
    if not tables:
        return
    rows = connection.execute(  # type: ignore[attr-defined]
        text(_PG_UNVALIDATED_NOT_NULL_SQL),
        {"nsp": nsp, "names": [table.name for table in tables]},
    ).mappings()
    found: dict[str, set[str]] = {}
    for row in rows:
        relation, column = row.get("rel"), row.get("col")
        if relation and column:
            found.setdefault(str(relation), set()).add(str(column))
    for table in tables:
        names = found.get(table.name, set()) - set(table.primary_key or ())
        for column in table.columns:
            if column.name in names:
                column.nullable = True
                column.not_null_not_valid = True


def _pg_collect_triggers(connection: object, nsp: str) -> list:
    """Read user trigger names for the schema (mirrors MySQL ``collect_triggers`` shape).

    Excludes internal triggers (``tgisinternal``, e.g. FK-enforcement triggers) and
    returns bare ``ObjectRef``s of type TRIGGER; the caller qualifies the names. The tool
    does not migrate triggers, so TriggerRule flags each MANUAL, to re-create by hand.

    A trigger that fires on TRUNCATE -- the TRIGGER_TYPE_TRUNCATE bit (32) of ``tgtype``,
    alone or with other events -- is marked ``unsupported_kind="TRUNCATE trigger"``:
    Aurora DSQL has no TRUNCATE and refuses such a trigger, so TriggerRule tells the
    operator to put its logic in a statement-level DELETE trigger instead of re-creating it
    as it is. One that does not fire for the application on the source carries its
    ``source_state`` ("disabled" or "replica only", from ``tgenabled`` 'D' and 'R'): Aurora
    DSQL needs nothing for it. Both read in the same query, from the same row.

    ``tgisinternal`` alone is NOT enough: it marks only SYSTEM-generated constraint
    triggers, so a trigger an extension creates in its install script has
    ``tgisinternal = false`` and was reported as the user's. Filtered via its TABLE, since
    the trigger itself carries no extension-membership row -- see
    :func:`_not_extension_owned`. A trigger an extension puts on a USER table is still
    reported, which is right: the tool does not create it on the target either.

    The name carries its TABLE for exactly the reason the routine collector carries identity
    arguments: a PostgreSQL trigger name is unique only per table (``pg_trigger`` is keyed on
    ``(tgrelid, tgname)``), so ``tgname`` alone produced rows the report could not tell
    apart -- and because the findings bucket is keyed by object name, each duplicate row also
    repeated every sibling's concerns. A conventional name like ``set_updated_at`` on twelve
    tables rendered as twelve identical rows, none of which said which table to reimplement
    the logic for -- the one fact the operator needs.
    """
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT c.relname || '.' || t.tgname AS name, "
            "(t.tgtype::int & 32) <> 0 AS on_truncate, "
            "t.tgenabled::text AS state FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE NOT t.tgisinternal AND n.nspname = :nsp "
            + _not_extension_owned("pg_class", "c.oid")
            + "ORDER BY c.relname, t.tgname"
        ),
        {"nsp": nsp},
    ).mappings()
    return [
        ObjectRef(
            name=row["name"],
            object_type=ObjectType.TRIGGER,
            unsupported_kind=_PG_TRUNCATE_TRIGGER if row.get("on_truncate") else None,
            source_state=_PG_OFF_TRIGGER_STATES.get(row.get("state")),
        )
        for row in rows
    ]


# The label a trigger that fires on TRUNCATE carries (see _pg_collect_triggers).
_PG_TRUNCATE_TRIGGER = "TRUNCATE trigger"

# The pg_trigger.tgenabled values of a trigger the application's writes do not fire, by
# ObjectRef.source_state ('O' and 'A' fire: None).
_PG_OFF_TRIGGER_STATES = {"D": "disabled", "R": "replica only"}

# The pg_proc.prokind values with no Aurora DSQL form, by the label the findings use.
_PG_UNSUPPORTED_PROKINDS = {"a": "aggregate", "w": "window function"}

# The languages Aurora DSQL creates a function or procedure in (its pg_language also lists
# c and internal, but CREATE FUNCTION in either is refused, as in any other language).
_DSQL_ROUTINE_LANGUAGES = frozenset({"sql", "plpgsql"})


def _pg_routine_unsupported_kind(kind: str, language: Optional[str]) -> Optional[str]:
    """The ``unsupported_kind`` of a routine with ``prokind`` ``kind`` written in
    ``language`` (``pg_language.lanname``), or ``None`` when Aurora DSQL can host it.

    The prokind decides first: an aggregate's ``prolang`` is ``internal`` and a window
    function's is usually ``c``, and neither has an Aurora DSQL form whatever the language.
    A function or procedure in any language but SQL or PL/pgSQL is ``LANGUAGE <lanname>
    function`` / ``procedure``. An unknown language (``None``) is never graded as one: it
    keeps the re-create-by-hand advice."""
    label = _PG_UNSUPPORTED_PROKINDS.get(kind)
    if label is not None:
        return label
    if not language or language in _DSQL_ROUTINE_LANGUAGES:
        return None
    return f"LANGUAGE {language} {'procedure' if kind == 'p' else 'function'}"


def _pg_collect_routines(connection: object, nsp: str) -> list:
    """Read stored functions/procedures for the schema (mirrors ``collect_routines``).

    ``prokind`` distinguishes a procedure ('p') from a function ('f'); an aggregate ('a')
    or window ('w') routine is reported as a FUNCTION marked with its
    ``unsupported_kind``. Bare ObjectRefs; the caller qualifies. ProcedureRule flags a
    function or procedure MANUAL, to re-create by hand (Aurora DSQL runs SQL and PL/pgSQL
    ones), and an aggregate or window function UNSUPPORTED: Aurora DSQL has no
    CREATE AGGREGATE, a window function can only be written in C, and
    pg_get_functiondef() refuses an aggregate, so neither can be re-created.

    The routine's LANGUAGE (``pg_language.lanname``, through ``prolang``) is read too:
    Aurora DSQL creates functions and procedures only in SQL and PL/pgSQL and refuses any
    other language (C, internal, PL/Perl, PL/Python, PL/v8...), so such a routine is marked
    ``LANGUAGE <lanname> function`` / ``procedure`` and graded UNSUPPORTED as well (see
    :func:`_pg_routine_unsupported_kind`). A LEFT JOIN, so a routine whose language row
    cannot be read is still listed, with no language and the re-create-by-hand advice.

    EXTENSION-owned routines are excluded (see :func:`_not_extension_owned`). Without that
    filter a single ``CREATE EXTENSION pgcrypto`` -- which defaults to ``public``, a schema
    the tool always sweeps -- added 36 ``UNSUPPORTED / SIGNIFICANT`` findings advising the
    operator to "reimplement as a LANGUAGE SQL function" a C function they did not write
    and cannot reimplement, and swung the readiness score of a one-table database from
    57/100 to 2/100. The filter is OBJECT-level, so a user function that merely LIVES in an
    extension's schema is still reported.

    The name carries the IDENTITY ARGUMENTS because PostgreSQL allows overloading, and
    ``proname`` alone produced rows the report could not tell apart -- worse than N
    duplicates, since the findings bucket is keyed by object name, so each duplicate row
    repeated every sibling's concerns (3 overloads rendered as 9 table rows).
    ``pg_get_function_identity_arguments`` needs no privilege beyond reading ``pg_proc``
    and renders a zero-argument routine as the idiomatic ``name()``.
    """
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT p.proname || '(' "
            "|| pg_get_function_identity_arguments(p.oid) || ')' AS name, "
            "p.prokind AS kind, l.lanname AS language FROM pg_proc p "
            "JOIN pg_namespace n ON n.oid = p.pronamespace "
            "LEFT JOIN pg_language l ON l.oid = p.prolang "
            "WHERE n.nspname = :nsp "
            + _not_extension_owned("pg_proc", "p.oid")
            + "ORDER BY p.proname, 1"
        ),
        {"nsp": nsp},
    ).mappings()
    out: list[ObjectRef] = []
    for row in rows:
        kind = str(row.get("kind"))
        language = row.get("language")
        object_type = ObjectType.PROCEDURE if kind == "p" else ObjectType.FUNCTION
        out.append(
            ObjectRef(
                name=row["name"],
                object_type=object_type,
                unsupported_kind=_pg_routine_unsupported_kind(
                    kind, str(language) if language is not None else None
                ),
            )
        )
    return out



# Sent on every new source connection (see ``PostgresSourceDialect.session_setup_sql``), as
# pg_dump does by default and for the same reason: with ``row_security = off`` a read that
# a row-level security policy would FILTER fails instead -- SQLSTATE 42501, "query would be
# affected by row-level security policy for table ..." -- so a migration role the policies
# apply to cannot copy, count or checksum a filtered subset of a table and report it
# complete. A role exempt from them (a superuser, BYPASSRLS, or the owner of a table that is
# not FORCE ROW LEVEL SECURITY) is unaffected: PostgreSQL applies no policy to its reads, so
# there is nothing to refuse.
#
# A SET after connect, NOT a libpq ``options`` startup parameter: RDS Proxy rejects the
# ``options`` parameter, while it accepts a SET.
_PG_ROW_SECURITY_OFF = "SET row_security = off"
# How that refusal is told apart from an ordinary permission error with the same SQLSTATE.
_PG_ROW_SECURITY_REFUSAL = "row-level security"


# The source server settings Step 1 (Evaluation) reads (G148): the TimeZone an application
# session gets by default. The tool's own sessions cannot show it: they send ``timezone=UTC``
# as a libpq startup option (see ``PostgresSourceDialect.engine_kwargs``), which outranks the
# configuration file (the DB / DB cluster parameter group) and every ALTER DATABASE / ALTER
# ROLE default, so their TimeZone -- pg_settings' ``setting`` and ``reset_val`` alike -- is
# always UTC. So it is read over a short connection of its own that sends no startup option:
# what a new session of the migration login gets in this database. ``source`` says where the
# value came from; ``client`` would be this process's own PGTZ / PGOPTIONS, not the server's.
_PG_SESSION_TIMEZONE_SQL = "SELECT setting, source FROM pg_settings WHERE name = 'TimeZone'"
# That connection: the source's own URL (credentials stay in memory), no pool, a bounded
# connect, no startup options -- and the read-only guard, like every source engine.
_SETTINGS_PROBE_KWARGS: "dict[str, object]" = {
    "connect_args": {"connect_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS},
}
# The TimeZone defaults ALTER DATABASE / ALTER ROLE set for the connected database: the role
# an application connects as may have its own, which the probe (made as the migration
# login) does not apply. pg_db_role_setting is readable by every role; only the TimeZone
# entries leave the server (a role's other settings can hold anything). ``is_login`` marks
# the migration user's own (``session_user``), whose sessions -- the probe's too -- get it.
_PG_TIMEZONE_DEFAULTS_SQL = (
    "SELECT COALESCE(r.rolname, '') AS role, s.setdatabase <> 0 AS in_database, "
    "substr(c.entry, strpos(c.entry, '=') + 1) AS value, "
    "COALESCE(r.rolname = session_user, false) AS is_login "
    "FROM pg_db_role_setting s "
    "CROSS JOIN LATERAL unnest(s.setconfig) AS c(entry) "
    "LEFT JOIN pg_roles r ON r.oid = s.setrole "
    "WHERE lower(split_part(c.entry, '=', 1)) = 'timezone' "
    "AND s.setdatabase IN (0, (SELECT oid FROM pg_database WHERE datname = current_database())) "
    "ORDER BY s.setrole <> 0, r.rolname, s.setdatabase <> 0"
)


def _settings_probe_engine(url: object) -> object:
    """The one-connection engine :func:`pg_default_timezone` reads with (see
    :data:`_SETTINGS_PROBE_KWARGS`)."""
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool

    from dsql_migrator.core.introspector import install_read_only_guard

    engine = create_engine(url, poolclass=NullPool, **_SETTINGS_PROBE_KWARGS)
    install_read_only_guard(engine)
    return engine


def pg_default_timezone(connection: object) -> Optional[str]:
    """The TimeZone a new session of ``connection``'s login gets in its database when the
    client sets none, or ``None`` when it cannot be read. Reads over a probe connection of
    its own (:data:`_PG_SESSION_TIMEZONE_SQL`), since the tool's sessions pin UTC."""
    read = pg_session_timezone(connection)
    return None if read is None else read[0]


# pg_settings.source values that mean the session's TimeZone is the LOGIN's own role default
# (ALTER ROLE <login> [IN DATABASE] SET timezone), which outranks ALTER DATABASE, ALTER ROLE ALL
# and the configuration file (live-verified on 16.15) -- what an application role without a
# default of its own does not get.
_PG_LOGIN_ROLE_SOURCES = frozenset({"user", "database user"})
# How the migration user's own TimeZone defaults are keyed in ``server_settings`` (the
# statement that set each, then this): read by ``assessor`` so the user's own is never
# described as another role's, nor taken for the source's default.
PG_LOGIN_ZONE_MARK = ", the migration user)"


def pg_session_timezone(connection: object) -> "Optional[tuple[str, str]]":
    """``(setting, source)`` of the TimeZone a new session of ``connection``'s login gets
    in its database (pg_settings; ``source`` is where it came from, such as ``configuration
    file`` or ``user``), or ``None`` when it cannot be read, or came from this process's own
    environment (``client``)."""
    url = getattr(getattr(connection, "engine", None), "url", None)
    if url is None:
        return None
    try:
        probe = _settings_probe_engine(url)
    except Exception:  # noqa: BLE001 - best effort
        return None
    try:
        with probe.connect() as probe_connection:  # type: ignore[attr-defined]
            row = probe_connection.execute(text(_PG_SESSION_TIMEZONE_SQL)).first()
    except Exception:  # noqa: BLE001 - best effort; never fail Evaluation over a report line
        return None
    finally:
        probe.dispose()  # type: ignore[attr-defined]
    source = str(row[1] or "").strip().lower() if row is not None else ""
    if row is None or not row[0] or source == "client":
        return None
    return str(row[0]), source


def pg_timezone_defaults(connection: object) -> "dict[str, str]":
    """The TimeZone defaults ALTER DATABASE / ALTER ROLE set for ``connection``'s database,
    keyed as the statement that set each (``TimeZone (ALTER ROLE app)``). Empty when there
    are none or they cannot be read."""
    try:
        rows = connection.execute(  # type: ignore[attr-defined]
            text(_PG_TIMEZONE_DEFAULTS_SQL)
        ).fetchall()
    except Exception:  # noqa: BLE001 - best effort
        return {}
    out: dict[str, str] = {}
    for role, in_database, value, *login in rows:
        if not role:
            # setrole 0: every role -- ALTER DATABASE (this database), ALTER ROLE ALL (any).
            scope = "ALTER DATABASE" if in_database else "ALTER ROLE ALL"
        else:
            scope = f"ALTER ROLE {role}" + (" IN DATABASE" if in_database else "")
        key = f"TimeZone ({scope})"
        if role and login and login[0]:
            key = key[:-1] + PG_LOGIN_ZONE_MARK
        out[key] = "" if value is None else str(value)
    return out


def pg_read_row_security(connection: object, schemas: "list[str]") -> RowSecurityFacts:
    """Read the tables of ``schemas`` that have row-level security ENABLED, their policies,
    and whether the login is exempt from them. Read-only catalog statements; raises on a
    failed read (the caller decides what an unread answer means).

    One statement in the common case (no table has row-level security), three otherwise.
    A declarative partition is left out: Full Load reads its parent, whose own policies are
    the ones PostgreSQL applies to that read, and the partition is not a table of the
    inventory. An extension's own table is left out like every other extension object.
    """
    if not schemas:
        return RowSecurityFacts(login=None)
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT n.nspname AS nsp, c.relname AS rel, c.relforcerowsecurity AS forced, "
            "pg_get_userbyid(c.relowner) AS owner, "
            # 'USAGE': the login has the owner's privileges WITHOUT a SET ROLE -- the owner
            # itself or an inheriting member -- which is how PostgreSQL decides the owner
            # exemption (object_ownercheck -> has_privs_of_role).
            "pg_has_role(c.relowner, 'USAGE') AS owned "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relrowsecurity AND c.relkind IN ('r', 'p') AND NOT c.relispartition "
            "AND n.nspname = ANY(:schemas) "
            + _not_extension_owned("pg_class", "c.oid")
            + "ORDER BY n.nspname, c.relname"
        ),
        {"schemas": list(schemas)},
    ).mappings()
    found = [(f"{row['nsp']}.{row['rel']}", row) for row in rows]
    if not found:
        return RowSecurityFacts(login=None)
    login_row = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT current_user AS login, r.rolsuper AS superuser, "
            "r.rolbypassrls AS bypassrls FROM pg_roles r WHERE r.rolname = current_user"
        )
    ).mappings().first()
    login = (
        SourceLogin(
            name=str(login_row["login"]),
            superuser=bool(login_row["superuser"]),
            bypass_rls=bool(login_row["bypassrls"]),
        )
        if login_row is not None
        else None
    )
    policies: dict[str, list[RowSecurityPolicy]] = {}
    # Only the policies of the tables found above: deparsing a policy (pg_get_expr) locks
    # its table, so a dormant policy on a table without row-level security could hold the
    # read up behind an unrelated ALTER TABLE. (The name filter can still match a
    # same-named table in another listed schema; those rows are dropped below.)
    wanted = {name for name, _row in found}
    for row in connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT schemaname AS nsp, tablename AS rel, policyname AS name, permissive, "
            "roles, cmd, qual, with_check FROM pg_policies "
            "WHERE schemaname = ANY(:schemas) AND tablename = ANY(:tables) "
            "ORDER BY schemaname, tablename, policyname"
        ),
        {"schemas": list(schemas), "tables": sorted({str(row["rel"]) for _n, row in found})},
    ).mappings():
        if f"{row['nsp']}.{row['rel']}" not in wanted:
            continue
        policies.setdefault(f"{row['nsp']}.{row['rel']}", []).append(
            RowSecurityPolicy(
                name=str(row["name"]),
                command=str(row["cmd"] or "ALL"),
                permissive=str(row["permissive"] or "PERMISSIVE").upper() != "RESTRICTIVE",
                roles=tuple(str(role) for role in (row["roles"] or ())),
                using=str(row["qual"]) if row["qual"] is not None else None,
                with_check=(
                    str(row["with_check"]) if row["with_check"] is not None else None
                ),
            )
        )
    return RowSecurityFacts(
        login=login,
        tables=tuple(
            RowSecurityTable(
                table=name,
                owner=str(row["owner"]),
                login_owns=bool(row["owned"]),
                forced=bool(row["forced"]),
                policies=tuple(policies.get(name, ())),
            )
            for name, row in found
        ),
    )


def pg_read_standalone_sequences(
    connection: object, schemas: "list[str]"
) -> "tuple[StandaloneSequence, ...]":
    """Read the sequences of ``schemas`` that no column owns, with their definitions and
    last values. Read-only (``pg_sequences``); raises on a failed read.

    "No column owns it" is the ``pg_depend`` test: a ``serial`` column's sequence (and one
    attached with ``OWNED BY``) has an ``'a'`` (auto) dependency on its column and an
    identity column's an ``'i'`` (internal) one -- both are governed by their column's
    conversion. Everything else is created by hand and used by the application or by a
    column DEFAULT, and Schema Conversion creates none of it. An extension's own sequence is
    left out like every other extension object.

    ``last_value`` comes from ``pg_sequences``, which hides it (NULL) both when the user may
    not read it (``readable`` tells) and when nothing has been drawn from the sequence since
    it was created, RESTARTed or ``setval(..., false)``-ed. For that second case the value is
    read from the sequence's own row (``SELECT last_value, is_called``, as pg_dump does; it
    needs SELECT on the sequence): after ``RESTART WITH 5000`` the next value is 5000, and
    taking it for "never used, starts at 1" would re-issue values the application had used.
    """
    if not schemas:
        return ()
    rows = connection.execute(  # type: ignore[attr-defined]
        text(
            "SELECT s.schemaname AS nsp, s.sequencename AS name, "
            "s.data_type::text AS data_type, s.start_value, s.min_value, s.max_value, "
            "s.increment_by, s.cycle, s.cache_size, s.last_value, "
            "has_sequence_privilege(c.oid, 'SELECT,USAGE') AS readable "
            "FROM pg_sequences s "
            "JOIN pg_namespace n ON n.nspname = s.schemaname "
            "JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = s.sequencename "
            "AND c.relkind = 'S' "
            "WHERE s.schemaname = ANY(:schemas) "
            "AND NOT EXISTS (SELECT 1 FROM pg_depend o "
            "WHERE o.classid = 'pg_class'::regclass AND o.objid = c.oid "
            "AND o.refclassid = 'pg_class'::regclass AND o.deptype IN ('a', 'i')) "
            + _not_extension_owned("pg_class", "c.oid")
            + "ORDER BY s.schemaname, s.sequencename"
        ),
        {"schemas": list(schemas)},
    ).mappings()
    rows = list(rows)
    callers = _sequence_callers(connection, schemas) if rows else {}  # None: unread
    sequences = []
    for row in rows:
        last_value = int(row["last_value"]) if row["last_value"] is not None else None
        is_called: Optional[bool] = True if last_value is not None else None
        if last_value is None and bool(row["readable"]):
            last_value, is_called = _sequence_row(connection, row["nsp"], row["name"])
        sequences.append(
            StandaloneSequence(
                name=f"{row['nsp']}.{row['name']}",
                data_type=str(row["data_type"]),
                start_value=int(row["start_value"]),
                min_value=int(row["min_value"]),
                max_value=int(row["max_value"]),
                increment=int(row["increment_by"]),
                cycle=bool(row["cycle"]),
                cache_size=int(row["cache_size"]),
                last_value=last_value,
                readable=bool(row["readable"]),
                is_called=is_called,
                callers=(
                    tuple(callers.get(f"{row['nsp']}.{row['name']}", ()))
                    if callers is not None
                    else None
                ),
            )
        )
    return tuple(sequences)


def _sequence_callers(
    connection: object, schemas: "list[str]"
) -> "Optional[dict[str, list[tuple[str, str, str]]]]":
    """``{sequence: [(table, column, DEFAULT expression)]}`` for the sequences of
    ``schemas``, from the catalog: a column DEFAULT that calls ``nextval`` depends on the
    sequence (``pg_depend`` from its ``pg_attrdef`` row), whichever schema the table is in
    and however the expression spells the name. Ordinary and partitioned tables only: a
    partition copies its parent's DEFAULT, and another session's temp table is no
    migration object. Read-only; ``None`` when it cannot be read."""
    try:
        rows = connection.execute(  # type: ignore[attr-defined]
            text(
                "SELECT sn.nspname AS seq_nsp, s.relname AS seq_name, tn.nspname AS nsp, "
                "t.relname AS rel, a.attname AS col, pg_get_expr(ad.adbin, ad.adrelid) AS expr "
                "FROM pg_depend d "
                "JOIN pg_attrdef ad ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid "
                "JOIN pg_class t ON t.oid = ad.adrelid "
                "JOIN pg_namespace tn ON tn.oid = t.relnamespace "
                "JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum "
                "JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S' "
                "JOIN pg_namespace sn ON sn.oid = s.relnamespace "
                "WHERE d.refclassid = 'pg_class'::regclass AND sn.nspname = ANY(:schemas) "
                "AND t.relkind IN ('r', 'p') AND NOT t.relispartition "
                "AND t.relpersistence <> 't' "
                "ORDER BY tn.nspname, t.relname, a.attnum"
            ),
            {"schemas": list(schemas)},
        ).mappings()
    except Exception:  # noqa: BLE001 - the item then falls back to the DEFAULT text
        return None
    out: dict[str, list[tuple[str, str, str]]] = {}
    for row in rows:
        out.setdefault(f"{row['seq_nsp']}.{row['seq_name']}", []).append(
            (f"{row['nsp']}.{row['rel']}", str(row["col"]), str(row["expr"] or ""))
        )
    return out


def _sequence_row(
    connection: object, schema: str, name: str
) -> "tuple[Optional[int], Optional[bool]]":
    """``(last_value, is_called)`` from the sequence's own row, ``(None, None)`` when it
    cannot be read (a user with USAGE but not SELECT on it). Read-only."""
    quoted = ".".join('"' + part.replace('"', '""') + '"' for part in (schema, name))
    try:
        row = connection.execute(  # type: ignore[attr-defined]
            text(f"SELECT last_value, is_called FROM {text_safe(quoted)}")
        ).first()
    except Exception:  # noqa: BLE001 - unreadable: the statement keeps its placeholder
        return None, None
    if row is None or row[0] is None:
        return None, None
    return int(row[0]), bool(row[1])


class PostgresSourceDialect(SourceDialect):
    """RDS/Aurora PostgreSQL source dialect (read-only)."""

    def read_next_key_values(self, connection: object, tables) -> "dict[str, int]":
        # The generated key's own sequence (serial or identity: pg_get_serial_sequence
        # finds both). pg_sequences hides last_value when the sequence was never drawn
        # from or was reset, or when the user may not read it: then no floor is claimed.
        out: dict[str, int] = {}
        for table in tables:
            column = getattr(table, "auto_increment_column", None)
            if not column:
                continue
            schema, _, bare = table.name.partition(".")
            qualified = ".".join(
                '"' + part.replace('"', '""') + '"' for part in ((schema, bare) if bare else (schema,))
            )
            try:
                row = connection.execute(  # type: ignore[attr-defined]
                    text(
                        "SELECT s.last_value, s.increment_by FROM pg_sequences s "
                        "JOIN pg_namespace n ON n.nspname = s.schemaname "
                        "JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = s.sequencename "
                        "WHERE c.oid = pg_get_serial_sequence(:table, :column)::regclass"
                    ),
                    {"table": qualified, "column": column},
                ).first()
            except Exception:  # noqa: BLE001 - best effort: no floor for this table
                continue
            if row is not None and row[0] is not None:
                out[table.name] = int(row[0]) + int(row[1] or 1)
        return out

    source_type = SourceType.POSTGRES
    # A PostgreSQL "database" is the connection target; its user data lives in SCHEMAS
    # inside it. So a set ``database`` must reflect ALL non-system schemas (public, app,
    # ...), schema-qualified -- not just the default ``public`` (which would silently
    # drop every other schema). Contrast MySQL, where a database IS a schema.
    database_is_schema = False

    @property
    def driver_scheme(self) -> str:
        # psycopg 3 (already a project dependency); the SQLAlchemy 2.x psycopg dialect.
        return "postgresql+psycopg"

    @property
    def default_port(self) -> int:
        return 5432

    @property
    def system_schemas(self) -> frozenset[str]:
        # Engine-internal schemas never part of a user's migratable inventory.
        return frozenset({"pg_catalog", "information_schema", "pg_toast"})

    @property
    def require_tls_query(self) -> dict[str, str]:
        # Outranks PGSSLMODE. libpq also checks the certificate if ~/.postgresql/root.crt
        # exists (its own rule for ``require``): stricter, so left alone.
        return {"sslmode": "require"}

    def engine_kwargs(
        self, *, read_timeout_seconds: Optional[int] = None
    ) -> dict[str, object]:
        # Pin locale/format GUCs so the source renders text IDENTICALLY to the Aurora
        # DSQL target (whose defaults are exactly these: timezone/DateStyle=ISO,
        # IntervalStyle=postgres, lc_numeric=C). Validation reuses the target's PG
        # checksum renderer, whose date/interval ::text honor DateStyle/IntervalStyle -- so a
        # source DB with a non-default DateStyle/IntervalStyle would otherwise produce a FALSE
        # checksum MISMATCH on byte-identical data. ``lc_numeric`` is belt-and-braces ONLY: the
        # numeric checksum render is ``round(col, s)::text`` and numeric_out consults no locale,
        # and even the fixed-width to_char mask it replaced used a LITERAL '.' rather than the
        # locale-aware 'D' template -- so contrary to what this comment used to claim,
        # lc_numeric never reached the numeric checksum. Kept so the source matches the
        # target's own C default. Pinning also makes the Full Load
        # interval text cast (see select_column_sql) style-consistent. UTC also keeps
        # timestamp/timestamptz deterministic. psycopg passes these via libpq ``options``;
        # a read timeout bounds a stalled stream via ``statement_timeout`` (milliseconds).
        #
        # ``extra_float_digits=3`` is the fifth pin and it guards against DATA LOSS, not just
        # a false mismatch. It controls how many significant digits float4/float8 render with
        # in TEXT output, and the tool reads a float array as ``CAST(to_jsonb(col) AS text)``
        # -- so a source that inherits a LOWERED value (RDS/Aurora accept -15..3, settable per
        # parameter group or ``ALTER DATABASE/ROLE``, all dynamic) silently TRUNCATES the value
        # on the way in. Measured on a live Aurora PostgreSQL 17.7: at ``extra_float_digits=0``
        # a float4 already loses its 7th digit (1.0000001 -> 1); at -5,
        # 12345.6789012345 renders ``[12345.6789]``; at -15, ``[10000]``. Worse, Validation's
        # CHECKSUM renders the source with that SAME expression, so both ends agree on the
        # truncated text and the loss reports as MATCH -- a checksum derived from the write
        # path's own rendering can never detect that path's loss. (A row written by CDC carries
        # the exact double from the sink, so before this pin the same table could FALSE-MATCH on
        # Full-Loaded rows and FALSE-MISMATCH on CDC-written ones -- the two write paths
        # diverged in opposite directions.)
        #
        # Pinning 3 does NOT have to match the target's own setting, and deliberately does not
        # try to: from PostgreSQL 12 on, ANY ``extra_float_digits > 0`` selects the same
        # "shortest text that round-trips exactly" output, so every positive value renders
        # identically and only <= 0 truncates. Measured: the live Aurora DSQL target runs
        # ``extra_float_digits = 1`` and renders ``to_jsonb(12345.6789012345::float8)`` as
        # ``12345.6789012345`` -- byte-identical to this source at 3. 3 is simply the maximum,
        # so it is the value that cannot be a truncation whatever the server default is.
        #
        # ``bytea_output=hex``: a bytea or bytea[] held as text has the form that CDC writes
        # (plugin v64 asks for hex too), whatever the source's own setting is.
        options = (
            "-c timezone=UTC -c datestyle=ISO -c intervalstyle=postgres -c lc_numeric=C"
            " -c extra_float_digits=3 -c bytea_output=hex"
        )
        connect_args: dict[str, object] = {
            "connect_timeout": SOURCE_CONNECT_TIMEOUT_SECONDS,
            "options": options,
        }
        if read_timeout_seconds is not None:
            timeout = int(read_timeout_seconds)
            # MySQL's read timeout is a per-socket IDLE timeout: it fails a STALLED read
            # (a page that stops delivering rows / a dropped or failed-over connection)
            # WITHOUT capping a healthy page that keeps streaming. PostgreSQL has no
            # per-statement idle timeout, so match the intent with two libpq mechanisms:
            #   - TCP keepalives + tcp_user_timeout detect a dead/stalled/failed-over
            #     connection (unACKed data) within ~the budget -> a class-08 connection
            #     error the dialect classifies transient -> the table auto-retries. These
            #     do NOT fire while a page is actively streaming (data keeps getting
            #     ACKed), so a legitimately slow-but-progressing page is never killed --
            #     unlike a bare statement_timeout, which is a TOTAL per-statement cap.
            #   - statement_timeout stays as the backstop for a hung-but-alive query
            #     (server executing, delivering nothing): it fires SQLSTATE 57014, also
            #     classified transient (see _PG_TRANSIENT_SQLSTATES) so the table retries.
            options += f" -c statement_timeout={timeout * 1000}"
            connect_args["options"] = options
            connect_args["keepalives"] = 1
            connect_args["keepalives_idle"] = max(1, timeout // 3)
            connect_args["keepalives_interval"] = max(1, timeout // 6)
            connect_args["keepalives_count"] = 3
            # tcp_user_timeout is milliseconds; no-op on platforms without TCP_USER_TIMEOUT
            # (e.g. macOS) and on Unix-domain sockets, effective on the Linux deploy target.
            connect_args["tcp_user_timeout"] = timeout * 1000
        return {"pool_pre_ping": True, "connect_args": connect_args}

    @property
    def session_setup_sql(self) -> tuple[str, ...]:
        # Every source session, not only the Full Load export and Validation that read rows
        # in bulk: the prerequisite size probe, the exclusion dialog's size check and the
        # CDC monitor's MAX(pk) read rows too, and a filtered answer from any of them is
        # wrong in the same way. A catalog-only session is unaffected (no system catalog
        # has row-level security). See _PG_ROW_SECURITY_OFF.
        return (_PG_ROW_SECURITY_OFF,)

    def enrich(
        self,
        connection: object,
        enrich_db: str,
        tables: list,
        views: "Optional[list]" = None,
    ) -> tuple[list, list, list]:
        # PostgreSQL catalog enrichment for ONE reflected schema (``enrich_db``): at this
        # point every ``table.name`` is still BARE (the caller qualifies with the schema
        # AFTER enrich), so the schema to scope every catalog read to is ``enrich_db``, not
        # a name-embedded prefix. A non-PostgreSQL connection (e.g. the SQLite test double)
        # no-ops (mirrors the MySQL dialect's runtime guard).
        dialect_name = getattr(getattr(connection, "dialect", None), "name", None)
        if dialect_name != "postgresql":
            return ([], [], [])

        # (1) Partitioning: get_table_names returns the partitioned PARENT (relkind 'p')
        # AND each declarative partition child (relispartition) as independent tables.
        # Migrating both double-represents the data (the parent's SELECT * already returns
        # every partition's rows), so mark the parent ``partitioned`` (PartitionedTableRule)
        # and REMOVE the children from ``tables`` IN PLACE (the caller holds the same list).
        _pg_apply_partitioning(connection, enrich_db, tables)

        # (1b) DROP the extension's OWN relations. Unlike everything else here this is not
        # report cosmetics: with the default select-all they would be LOADED into the
        # target, and a view whose body calls a C function would fail at Schema Apply.
        owned = _pg_drop_extension_relations(connection, enrich_db, tables)
        if views is not None and owned:
            views[:] = [view for view in views if view.name not in owned]

        # (1c) Each view's options (check_option, security_invoker, security_barrier), which
        # pg_get_viewdef leaves out, so the target CREATE VIEW keeps them.
        _pg_read_view_options(connection, enrich_db, views or [])

        # (2) Exact column types + generated flag, scoped to THIS schema (``enrich_db``).
        # format_type keeps array element types (text[], not the lossy "ARRAY"),
        # timestamptz, precision, etc.; attgenerated flags a STORED ('s') / VIRTUAL ('v',
        # PG18+) generated column. Scoping to :nsp is what stops a multi-schema source with
        # same-named tables from bleeding another schema's column types/flags in (last-wins).
        _pg_enrich_columns(connection, enrich_db, tables)

        # (3) Correct each foreign key's REFERENCED schema from the catalog (confrelid):
        # SQLAlchemy reports referred_schema=None when the parent is search_path-visible
        # (commonly public), which _reflect_tables then mis-qualifies to the CHILD's schema.
        _pg_correct_fk_schemas(connection, enrich_db, tables)

        # (3b) EXCLUDE constraints and (PG18+) WITHOUT OVERLAPS keys, which Aurora DSQL
        # cannot enforce: an exclusion constraint's index leaves ``indexes`` (G151).
        _pg_read_exclusion_rules(connection, enrich_db, tables)

        # (3c) DEFERRABLE primary keys / UNIQUE constraints, which Aurora DSQL creates as
        # ordinary keys, and (PG18+) NOT ENFORCED foreign keys, which it does not create
        # (G152).
        _pg_read_key_timing(connection, enrich_db, tables)

        # (3d) PostgreSQL 18 NOT NULL ... NOT VALID columns, which may still hold NULLs: the
        # target column is created without NOT NULL (G167).
        _pg_read_unvalidated_not_null(connection, enrich_db, tables)

        # (4) Stored triggers + routines (functions/procedures) for the schema, returned as
        # the ObjectRef shape the MySQL path uses so TriggerRule/ProcedureRule flag them
        # (the tool migrates neither). Events stay empty -- PostgreSQL has no scheduled
        # events.
        triggers = _pg_collect_triggers(connection, enrich_db)
        routines = _pg_collect_routines(connection, enrich_db)
        return (triggers, routines, [])

    def partition_children(self, connection: object, schema: "Optional[str]") -> "set[str]":
        dialect_name = getattr(getattr(connection, "dialect", None), "name", None)
        if dialect_name != "postgresql" or not schema:
            return set()
        try:
            rows = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT c.relname FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = :nsp AND c.relispartition"
                ),
                {"nsp": schema},
            )
            return {str(row[0]) for row in rows}
        except Exception:  # noqa: BLE001 - best effort: nothing is filtered then
            return set()

    def extra_relations(self, connection: object, enrich_db: str) -> list:
        # Materialized views (relkind 'm') and foreign tables (relkind 'f') for the schema.
        # Neither is returned by get_view_names / get_table_names, and Aurora DSQL supports
        # neither, so surface each as a flagged ViewDef (Evaluation reports it UNSUPPORTED)
        # rather than silently omitting it. PG-only (guarded); names are bare (qualified by
        # the caller). MySQL's Inspector.get_materialized_view_names raises, so this seam --
        # not a shared inspector call -- is why it must be gated to the PG dialect.
        dialect_name = getattr(getattr(connection, "dialect", None), "name", None)
        if dialect_name != "postgresql":
            return []
        rows = connection.execute(  # type: ignore[attr-defined]
            text(
                "SELECT c.relname AS name, c.relkind AS relkind, "
                # The matview's DEFINITION. Without it the UNSUPPORTED finding said
                # "reimplement it as a plain table that the application refreshes" with
                # nothing to reimplement FROM -- the one artifact the operator needs was a
                # single catalog call away. A foreign table has no viewdef (NULL), which is
                # correct: its definition is an external server/options, not a query.
                "CASE WHEN c.relkind = 'm' THEN pg_get_viewdef(c.oid, true) END AS defn "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = :nsp AND c.relkind IN ('m', 'f') "
                # An extension's own matview / foreign table is not the user's object to
                # re-create; the extension itself is reported once instead
                # (PgExtensionRule), so the information is kept without N bogus rows.
                + _not_extension_owned("pg_class", "c.oid")
                + "ORDER BY c.relname"
            ),
            {"nsp": enrich_db},
        ).mappings()
        label = {"m": "materialized view", "f": "foreign table"}
        out: list[ViewDef] = []
        for row in rows:
            kind = label.get(str(row.get("relkind")))
            if kind is None:
                continue
            out.append(
                ViewDef(
                    name=row["name"],
                    unsupported_kind=kind,
                    definition=str(row.get("defn") or ""),
                )
            )
        return out

    def list_schemas(self, connection: object) -> Optional[list[str]]:
        # SQLAlchemy's PG get_schema_names() filters `nspname NOT LIKE 'pg_%'` with an
        # UNESCAPED underscore, so `_` matches ANY single char and it wrongly drops user
        # schemas like `pgapp`/`pgdata`/`pghero` (they migrate silently to nothing).
        # Enumerate directly and ESCAPE the underscore so ONLY real system/temp schemas
        # (pg_catalog, pg_toast, pg_temp_*, pg_toast_temp_*) are excluded; the caller
        # then subtracts system_schemas (drops information_schema). Keeps `pgapp`.
        # A schema an EXTENSION created is deliberately NOT excluded here. Filtering it
        # looked like belt-and-braces on top of the per-object filters and was in fact
        # strictly coarser than them: a schema is a CONTAINER, so dropping it also drops
        # whatever the USER put inside it -- and people do (PostGIS's tiger_data holds the
        # loader's tables; teams add their own objects to topology/cron). That table then
        # vanished from Evaluation, could not even be listed for Full Load, and Validation
        # reported MATCH over a set that silently excluded it, with no finding to explain
        # any of it. The per-object ``deptype='e'`` filters already empty such a schema of
        # the extension's OWN objects while keeping the user's, which is the whole point of
        # filtering by object; and the rule this repo applies to itself -- a MISSING finding
        # is strictly worse than an over-reported one -- condemns the coarser layer.
        rows = connection.execute(  # type: ignore[attr-defined]
            text(
                r"SELECT n.nspname FROM pg_catalog.pg_namespace n "
                r"WHERE n.nspname NOT LIKE 'pg\_%' ESCAPE '\' "
                r"ORDER BY n.nspname"
            )
        ).mappings()
        return [row["nspname"] for row in rows]

    def database_collation(self, connection: object) -> "Optional[str]":
        # Best-effort: a failure returns None so introspection is never broken by a report
        # line. ``datcollate`` is what an unqualified text column actually sorts by.
        try:
            row = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT datcollate FROM pg_database "
                    "WHERE datname = current_database()"
                )
            ).first()
            return str(row[0]) if row and row[0] else None
        except Exception:  # noqa: BLE001 - best-effort; never break introspection
            return None

    def server_settings(self, connection: object) -> "dict[str, str]":
        # G148: the TimeZone an application session gets by default -- what a new session
        # of a role without a TimeZone default of its own gets in this database
        # (``TimeZone``, read past the tool's own UTC pin as the migration login) -- and the
        # ALTER DATABASE / ALTER ROLE defaults another role would get, the migration user's
        # own marked (G164). Not an application's own SET TIME ZONE, nor a zone its driver or
        # connection string sends. Only on a genuine PostgreSQL connection (the probe opens
        # one of its own), each part best effort.
        if getattr(getattr(connection, "dialect", None), "name", None) != "postgresql":
            return {}
        settings: dict[str, str] = {}
        read = pg_session_timezone(connection)
        defaults = pg_timezone_defaults(connection)
        if read is not None:
            zone, source = read
            if source in _PG_LOGIN_ROLE_SOURCES:
                # The migration user's own ALTER ROLE default, not what a role without one
                # gets: that is the ALTER DATABASE default, else the ALTER ROLE ALL one, else
                # the parameter group's, which no session of this login can show (PG-3).
                zone = (
                    defaults.get("TimeZone (ALTER DATABASE)")
                    or defaults.get("TimeZone (ALTER ROLE ALL)")
                    or None
                )
            if zone is not None:
                settings["TimeZone"] = zone
        settings.update(defaults)
        return settings

    def sibling_databases(self, connection: object) -> "list[str]":
        # The other connectable, non-template databases on this server. Read from the same
        # catalog ``database_collation`` above already uses, so this costs one extra cheap
        # query and no new privilege. Best-effort: a failure returns none rather than
        # breaking introspection over a hint.
        try:
            rows = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT datname FROM pg_database "
                    "WHERE datallowconn AND NOT datistemplate "
                    "  AND datname <> current_database() "
                    "ORDER BY datname"
                )
            ).mappings()
            return [str(row["datname"]) for row in rows]
        except Exception:  # noqa: BLE001 - best-effort; never break introspection
            return []

    def list_extensions(self, connection: object) -> "list[str]":
        # ``plpgsql`` is excluded: it is installed in every PostgreSQL database by default
        # and is not something the operator chose. Best-effort -- a failure returns none
        # rather than breaking introspection, since this feeds a report line, not the
        # migration itself.
        try:
            rows = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT e.extname AS name, n.nspname AS nsp "
                    "FROM pg_extension e "
                    "JOIN pg_namespace n ON n.oid = e.extnamespace "
                    "WHERE e.extname <> 'plpgsql' ORDER BY e.extname"
                )
            ).mappings()
            return [f"{row['name']} ({row['nsp']})" for row in rows]
        except Exception:  # noqa: BLE001 - best-effort; never break introspection
            return []

    def _reflected_schemas(self, connection: object) -> "list[str]":
        """The schemas introspection reflects: :meth:`list_schemas` minus the system ones
        -- the same two definitions ``_assemble_inventory`` applies, so a catalog read
        scoped by this covers exactly the inventory's schemas (including one that holds
        only sequences)."""
        return [
            name
            for name in (self.list_schemas(connection) or [])
            if name not in self.system_schemas
        ]

    def read_source_catalog(self, connection: object) -> PgCatalogFacts:
        # Row-level security and standalone sequences across the reflected schemas, each
        # part read on its own so one failed read does not hide the other (the caller's
        # connection is in autocommit, so a failed statement does not poison the next).
        # Value-free failure reasons: the exception class only.
        try:
            schemas = self._reflected_schemas(connection)
        except Exception as exc:  # noqa: BLE001 - reported as unread, never as clean
            reason = type(exc).__name__
            return PgCatalogFacts(
                read_errors=(f"row-level security: {reason}", f"sequences: {reason}")
            )
        errors: list[str] = []
        try:
            row_security: Optional[RowSecurityFacts] = pg_read_row_security(
                connection, schemas
            )
        except Exception as exc:  # noqa: BLE001 - reported as unread
            row_security = None
            errors.append(f"row-level security: {type(exc).__name__}")
        try:
            sequences: "Optional[tuple[StandaloneSequence, ...]]" = (
                pg_read_standalone_sequences(connection, schemas)
            )
        except Exception as exc:  # noqa: BLE001 - reported as unread
            sequences = None
            errors.append(f"sequences: {type(exc).__name__}")
        return PgCatalogFacts(
            row_security=row_security, sequences=sequences, read_errors=tuple(errors)
        )

    def read_row_security(self, connection: object) -> RowSecurityFacts:
        # Raises on a failed read; the prerequisite probe turns that into "not read".
        return pg_read_row_security(connection, self._reflected_schemas(connection))

    def is_row_security_refusal(self, exc: BaseException) -> bool:
        for candidate in error_candidates(exc):
            if (
                getattr(candidate, "sqlstate", None) == "42501"
                and _PG_ROW_SECURITY_REFUSAL in str(candidate)
            ):
                return True
        return False

    def quote_identifier(self, name: str) -> str:
        # PostgreSQL: double quotes, embedded double-quotes doubled.
        escaped = name.replace('"', '""')
        return f'"{escaped}"'

    def quote_table(self, name: str) -> str:
        # Split on the first dot so ``schema.table`` becomes "schema"."table"; each part
        # is quoted independently (a lone quoted "schema.table" would be one identifier).
        schema, separator, obj = name.partition(".")
        if separator and schema and obj:
            return f"{self.quote_identifier(schema)}.{self.quote_identifier(obj)}"
        return self.quote_identifier(name)

    @property
    def integer_pk_types(self) -> frozenset[str]:
        return _PG_INTEGER_PK_TYPES

    def select_column_sql(
        self, column: object, *, target_type: Optional[str] = None
    ) -> str:
        # Most columns read as-is (quoted). json/jsonb/interval are read via a text cast so
        # Full Load streams their EXACT text and binds it back to the identical target
        # column as an unknown-typed literal (oid 0), which the server re-parses --
        # faithful AND fast (see _reads_as_text for why the native psycopg round trip is
        # lossy/parse-heavy for these). json/jsonb can't be a PK; an interval PK reads as
        # this same-name text CAST, and the keyset WHERE boundary rebinds fine (``"col" >
        # :last`` coerces the text `:last` back to interval), but gapless pagination ALSO
        # requires the exporter's ORDER BY to reference the NATIVE column -- a bare
        # ``ORDER BY "col"`` would resolve to THIS text-cast output alias and sort by text
        # order while WHERE advances by native interval, so the exporter table-qualifies
        # the PK in ORDER BY (see keyset_stream) to keep both orderings native and gapless.
        # PostGIS geometry is out of scope (no ST_AsBinary-style case) for a first release.
        quoted = self.text_identifier(column.name)  # type: ignore[attr-defined]
        # Match on the STORAGE type. A DOMAIN's format_type is the domain's own NAME, so
        # matching ``mysql_type`` alone missed a domain over jsonb/interval -- while
        # PostgreSQL still describes the result with the BASE type's OID, so psycopg
        # applied the base loader and the exact loss this cast exists to prevent happened
        # silently: a JSON literal ``null`` became SQL NULL, and ``1 mon`` became
        # ``30 days``. ``base_type`` is set only for a domain (see ColumnDef.base_type).
        declared = getattr(column, "mysql_type", "")  # type: ignore[attr-defined]
        storage = getattr(column, "base_type", None) or declared
        # The APPLIED target type wins when it differs: the operator may have remodelled a
        # DSQL-unsupported type on the tool's own advice, and until this consulted
        # ``target_type`` that advice was unimplementable on the data path -- the value
        # arrived in the SOURCE type, so money->numeric and array->jsonb were rejected with
        # an opaque driver error and bit->bytea SILENTLY stored the ASCII digits of the bit
        # string instead of the bits.
        retyped = _pg_read_expression(quoted, storage, target_type)
        if retyped is not None:
            return retyped
        if _reads_as_text(declared) or _reads_as_text(storage):
            return f"CAST({quoted} AS text) AS {quoted}"
        # psycopg returns a real as the double of its shortest decimal (0.1), not the number it
        # holds (0.10000000149011612), and sends a double: Aurora DSQL rounds that decimal a
        # second time, for some values to the neighbouring real. A numeric takes the decimal.
        if (
            _base_type_name(storage) in _PG_REAL_TYPES
            and _base_type_name(target_type) not in _PG_NUMERIC_TYPES
        ):
            return f"CAST({quoted} AS double precision) AS {quoted}"
        return quoted

    def keyset_after_sql(
        self,
        table: object,
        last_key: "Sequence[object]",
        members: "Mapping[str, tuple[str, tuple[str, ...]]]",
    ) -> "tuple[str, dict[str, object]]":
        # A composite key is the ROW-VALUE comparison ("k0", "k1", ...) > (:last_0, ...):
        # the btree's index condition on the primary key (and on each partition's), in the
        # ORDER BY's column-by-column order and collations. MySQL's lexicographic
        # disjunction is only a Filter here -- each page re-read the key from its start,
        # O(n^2) over the read (2M rows on PostgreSQL 16: 32.8 s, each 250k rows slower than
        # the last, against 5.9 s by the row value and 4.8 s for a one-column key). Neither a
        # shard's leading-column band nor an added ``k0 >= :last_0`` would do: each page
        # would still re-read every row of the cursor's leading value. Bare columns, as in
        # every WHERE here: they are the native ones, and a text-read key's cursor text
        # binds back to its type. ``members`` is always empty: a PostgreSQL enum key
        # compares by its declared order natively. A ``real`` key's value goes back as text
        # too: for a numeric target psycopg reads it as the float of its shortest
        # decimal ('0.3' for 0.300000012) and binds that float as a float8, which is not the
        # stored float4. Below it (about half the values), the next page returned the
        # cursor's own row and the read stopped (PostgreSQL 16 and 17: 10,000 of 20,000 rows);
        # above it, a ``real`` followed by another key column passed the rest of that value's
        # rows by, silently. Untyped, the server parses the text as a float4, which is the stored
        # value.
        primary_key = [self.text_identifier(c) for c in table.primary_key]  # type: ignore[attr-defined]
        names = keyset_param_names(len(primary_key))
        reals = {
            c.name
            for c in getattr(table, "columns", ())
            if _base_type_name(getattr(c, "base_type", None) or c.mysql_type) in _PG_REAL_TYPES
        }
        params: dict[str, object] = {
            name: repr(value) if column in reals and isinstance(value, float) else value
            for name, column, value in zip(names, table.primary_key, last_key)  # type: ignore[attr-defined]
        }
        if len(primary_key) == 1:
            return f"{primary_key[0]} > :{names[0]}", params
        bound = ", ".join(f":{name}" for name in names)
        return f"({', '.join(primary_key)}) > ({bound})", params

    def reads_own_rows_only(self, connection: object, table_name: str) -> bool:
        # An inheritance parent: one live catalog read (pg_reads_own_rows_only), looked up
        # through this module's global at call time so a patch of it applies to every reader.
        return pg_reads_own_rows_only(connection, table_name)

    @property
    def snapshot_start_sql(self) -> str:
        # PostgreSQL consistent read snapshot for the streaming read.
        return "START TRANSACTION ISOLATION LEVEL REPEATABLE READ"

    @property
    def supports_shared_snapshot(self) -> bool:
        # PostgreSQL exports a snapshot so all shard readers observe one point-in-time cut,
        # making a range-sharded read consistent even on a live source with no CDC handoff.
        return True

    def export_snapshot_sql(self) -> str:
        # Run inside the anchor's REPEATABLE READ transaction (held open for the load); the
        # returned id is imported by each shard via set_transaction_snapshot_sql.
        return "SELECT pg_export_snapshot()"

    def set_transaction_snapshot_sql(self, snapshot_id: str) -> str:
        # The snapshot id cannot be a bind parameter (SET TRANSACTION SNAPSHOT takes a
        # literal), so validate it strictly before interpolating. pg_export_snapshot ids are
        # short tokens like "00000003-0000001B-1"; reject anything with quotes/whitespace/;.
        if not re.fullmatch(r"[0-9A-Za-z._-]+", snapshot_id or ""):
            raise ValueError(f"unexpected PostgreSQL exported-snapshot id: {snapshot_id!r}")
        return f"SET TRANSACTION SNAPSHOT '{snapshot_id}'"

    def value_converter(self, table: object, *, target_types: object = None) -> object:
        # PG->DSQL is psycopg-native on both ends, so a value passes through unless its
        # column's type was changed (json/jsonb/interval fidelity is handled by
        # select_column_sql's text cast on read, not per value). Kept in its own module
        # (exporter_postgres) per the per-engine separation rule.
        from dsql_migrator.core.exporter_postgres import PostgresValueConverter

        return PostgresValueConverter(table, target_types=target_types)

    def live_number_shape(self, entry: object) -> "Optional[tuple[str, Optional[int]]]":
        # psycopg's Column is a DB-API sequence (name, type_code, ..., scale at 5, null_ok).
        # numeric (oid 1700) reports its declared scale, or None when unconstrained (as is a
        # money column read through CAST(... AS numeric)); float4/float8 (700/701) are
        # floating point; text (25), char (1042) and varchar (1043) are text, and so is what
        # psycopg returns for a type that is not built in (from oid 16384: citext, an enum).
        try:
            type_code = entry[1]  # type: ignore[index]
            if type_code == 1700:
                scale = entry[5]  # type: ignore[index]
                return ("decimal", int(scale) if scale is not None else None)
            if type_code in (700, 701):
                return ("float", None)
            if type_code in (25, 1042, 1043) or type_code >= 16384:
                return ("text", None)
        except (IndexError, TypeError, ValueError):
            return None
        return None

    def estimate_row_counts(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[int]]":
        # PostgreSQL: pg_class.reltuples is the planner's row estimate (maintained by
        # ANALYZE/autovacuum); join pg_namespace for the schema, and the default schema is
        # current_schema() (NOT current_database()). relkind IN ('r','p') covers ordinary
        # + partitioned tables. reltuples is -1 for a never-analyzed table in PG14+ (and
        # can be a stale float); map negative/NULL to None ("unknown", not a real 0).
        return estimate_row_counts_query(
            connection,
            tables,
            current_schema_sql="SELECT current_schema()",
            select_from="FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
            schema_column="n.nspname",
            table_column="c.relname",
            # A partitioned PARENT stores 0/-1 in its own reltuples -- the rows live in the
            # partitions -- so reading it alone left the estimate UNKNOWN for exactly the
            # tables most likely to be huge, and the load panel showed no denominator and no
            # ETA for hours. Summing the LEAF partitions is still catalog-only (no scan).
            # FILTER, not COALESCE/GREATEST: when NO leaf has stats the sum stays NULL ->
            # None ("unknown"), rather than collapsing to a confident and wrong 0.
            estimate_column=(
                "CASE WHEN c.relkind = 'p' THEN ("
                "  SELECT (sum(l.reltuples) FILTER (WHERE l.reltuples >= 0))::bigint"
                "  FROM pg_catalog.pg_partition_tree(c.oid) t"
                "  JOIN pg_catalog.pg_class l ON l.oid = t.relid"
                "  WHERE t.isleaf"
                ") ELSE c.reltuples::bigint END"
            ),
            extra_filter="c.relkind IN ('r', 'p')",
            parse_estimate=lambda value: (
                None if value is None or int(value) < 0 else int(value)
            ),
        )

    def estimate_stats_at(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[datetime]]":
        # When reltuples was last refreshed. ANALYZE, VACUUM (manual or autovacuum) and
        # CREATE INDEX all rewrite pg_class.reltuples; the first two are timestamped, so
        # the time is the latest of the four ANALYZE/VACUUM stamps (CREATE INDEX is not
        # recorded -- the true figure can only be NEWER than the time shown, never older).
        # GREATEST ignores NULLs in PostgreSQL; all NULL -> None.
        #
        # Read through the per-OID pg_stat_get_*_time() functions, NOT the
        # pg_stat_all_tables view: that view is GROUP BY-built and cannot be flattened, so
        # joining it per partitioned parent evaluated the whole view (every relation) once
        # per parent -- O(parents x relations) catalog work on a large schema.
        #
        # A partitioned PARENT keeps no statistics of its own, and estimate_row_counts sums
        # its LEAVES, so the parent's age is its OLDEST leaf (the least current part of the
        # summed figure) -- and NULL if ANY leaf has never been refreshed, because that
        # leaf's rows are missing from the sum entirely and no single time describes it.
        # Reporting the newest leaf (max) made a partly-counted estimate look fresh.
        # only_found: a table the catalog does not have is UNKNOWN (absent), not "never
        # analyzed" -- the UI labels only the latter.
        stamp = (
            "GREATEST(pg_catalog.pg_stat_get_last_analyze_time({oid}),"
            " pg_catalog.pg_stat_get_last_autoanalyze_time({oid}),"
            " pg_catalog.pg_stat_get_last_vacuum_time({oid}),"
            " pg_catalog.pg_stat_get_last_autovacuum_time({oid}))"
        )
        return estimate_row_counts_query(
            connection,
            tables,
            current_schema_sql="SELECT current_schema()",
            select_from="FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
            schema_column="n.nspname",
            table_column="c.relname",
            estimate_column=(
                "CASE WHEN c.relkind = 'p' THEN ("
                "  SELECT CASE WHEN bool_or(x.at IS NULL) THEN NULL ELSE min(x.at) END"
                "  FROM (SELECT " + stamp.format(oid="t.relid") + " AS at"
                "        FROM pg_catalog.pg_partition_tree(c.oid) t WHERE t.isleaf) x"
                ") ELSE " + stamp.format(oid="c.oid") + " END"
            ),
            extra_filter="c.relkind IN ('r', 'p')",
            parse_estimate=lambda value: value,
            only_found=True,
        )

    def estimate_rows_from_size(
        self, connection: object, tables: list[str]
    ) -> "dict[str, Optional[int]]":
        # For a table whose reltuples is -1 (never analysed or vacuumed: the normal state
        # of a freshly bulk-loaded source, and of a small table autovacuum never reached),
        # the planner's rule for such a table, simplified: its size now over a row width
        # taken from its column types -- 28 bytes of tuple header and line pointer, each
        # fixed-width column at its length, any other at 32 bytes (PostgreSQL's guess for a
        # variable-width value without a declared length). Live-checked on PostgreSQL 16:
        # within 7% of EXPLAIN's row estimate, which also floors a never-vacuumed table at
        # 10 pages; this does not (an empty table is 0). pg_relation_size reads the size of
        # the table's main data files and takes only the ACCESS SHARE lock a SELECT takes:
        # no row is read. A partitioned PARENT has no storage of its own, so its LEAVES are
        # summed (none: 0 rows), as estimate_row_counts sums their reltuples; the width is
        # the parent's columns.
        return estimate_row_counts_query(
            connection,
            tables,
            current_schema_sql="SELECT current_schema()",
            select_from="FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
            schema_column="n.nspname",
            table_column="c.relname",
            estimate_column=(
                "(CASE WHEN c.relkind = 'p' THEN ("
                "  SELECT coalesce(sum(pg_catalog.pg_relation_size(t.relid)), 0)"
                "  FROM pg_catalog.pg_partition_tree(c.oid) t WHERE t.isleaf"
                ") ELSE pg_catalog.pg_relation_size(c.oid) END"
                " / (28 + ("
                "  SELECT coalesce(sum(CASE WHEN a.attlen > 0 THEN a.attlen ELSE 32 END), 0)"
                "  FROM pg_catalog.pg_attribute a"
                "  WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped"
                ")))::bigint"
            ),
            extra_filter="c.relkind IN ('r', 'p')",
            parse_estimate=lambda value: (
                None if value is None or int(value) < 0 else int(value)
            ),
        )

    def probe_versions(self, connection: object) -> SourceVersions:
        # version() is the verbose banner ("PostgreSQL 16.4 ... on <arch>").
        # SHOW server_version is "<numeric>[ (<packaging>)]" -- "16.10 (Homebrew)",
        # "16.4 (Debian ...)", or a clean "16.4" on RDS/Aurora -- so keep only the
        # leading numeric token for a clean engine_version. aurora_version() gives the
        # Aurora PostgreSQL engine version (Aurora only; community/RDS lacks the
        # function, so it best-efforts to None).
        server_version = probe_scalar(connection, "SHOW server_version")
        return SourceVersions(
            server_version=probe_scalar(connection, "SELECT version()"),
            engine_version=server_version.split()[0] if server_version else None,
            aurora_version=probe_scalar(connection, "SELECT aurora_version()"),
        )

    def probe_grants(self, connection: object) -> list[str]:
        # PostgreSQL has NO ``SHOW GRANTS`` (running MySQL's statement here errors ->
        # empty -> a FALSE "SELECT missing" FAIL that blocks the Full Load). Instead:
        # a superuser bypasses every privilege check, so report ALL PRIVILEGES; a
        # non-superuser's table privileges come from information_schema.role_table_grants.
        # The grantee filter uses ``pg_has_role(current_user, grantee, 'USAGE')`` (plus
        # 'PUBLIC'), NOT ``grantee = current_user``: the Full Load connects as current_user
        # WITH inheritance, so a SELECT granted to a group role the user is a member of is
        # EFFECTIVE for it. The old current_user-only filter missed that and reported a
        # FALSE "SELECT missing" that blocked the load for a perfectly-privileged
        # role-based setup. pg_has_role(..., 'USAGE') also matches current_user itself, so
        # direct grants are still included. Scan-free (catalog metadata only). Coarse by
        # design -- grant presence, not per-migrated-table -- matching MySQL's SHOW GRANTS.
        # Best effort: any error yields [] (the check FAILs with remediation).
        try:
            is_super = connection.execute(  # type: ignore[attr-defined]
                text("SELECT current_setting('is_superuser')")
            ).scalar()
        except Exception:  # noqa: BLE001 - unknown -> fall through to the grants query
            is_super = None
        if str(is_super).lower() == "on":
            return ["ALL PRIVILEGES"]
        try:
            rows = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT DISTINCT privilege_type "
                    "FROM information_schema.role_table_grants "
                    "WHERE grantee = 'PUBLIC' "
                    "OR pg_has_role(current_user, grantee, 'USAGE')"
                )
            ).fetchall()
        except Exception:  # noqa: BLE001 - treated as "no grants visible"
            return []
        return [str(row[0]) for row in rows if row]

    @property
    def engine_display_name(self) -> str:
        return "PostgreSQL"

    def is_transient_error(self, exc: BaseException) -> bool:
        # psycopg carries a STRING SQLSTATE on .sqlstate (never an int code like MySQL),
        # so the MySQL classifier would never fire for a PG source. Classify by SQLSTATE:
        # connection class 08 or the operator-intervention/insufficient-resource states a
        # fresh connection recovers from. A decisive non-transient SQLSTATE (22/23/42 data
        # or schema error) means NOT transient -- never fall through to signatures. Only
        # when NO SQLSTATE is present anywhere (server never answered: a dropped socket /
        # TLS teardown / connect timeout the wrapper may have flattened) do we treat a
        # psycopg connection-level error type, or a known drop signature, as transient.
        import socket

        # SQLAlchemy raises PendingRollbackError on a connection an EARLIER error invalidated;
        # it is recoverable exactly when that earlier error (its context) was -- the MySQL
        # classifier's rule (introspector._mysql_source_transient), which this twin lacked
        # (A3): the same shape after a 57P01 / class-08 drop failed the table here and was
        # re-read on MySQL. Only this type looks behind itself, and only this classifier:
        # error_candidates never follows __context__, so too-many-connections and the
        # row-security refusal are judged as before.
        if type(exc).__name__ == "PendingRollbackError" and exc.__context__ is not None:
            return self.is_transient_error(exc.__context__)

        candidates = error_candidates(exc)
        saw_sqlstate = False
        for candidate in candidates:
            if isinstance(candidate, (socket.timeout, TimeoutError)):
                return True
            state = getattr(candidate, "sqlstate", None)
            if isinstance(state, str):
                saw_sqlstate = True
                if state.startswith("08") or state in _PG_TRANSIENT_SQLSTATES:
                    return True
        if saw_sqlstate:
            return False  # a real, non-transient SQLSTATE is authoritative
        for candidate in candidates:
            module = type(candidate).__module__ or ""
            name = type(candidate).__name__
            if module.startswith("psycopg") and name in (
                "OperationalError",
                "InterfaceError",
            ):
                return True
        from dsql_migrator.core.target_connection import TRANSIENT_CONN_SIGNATURES

        message = str(exc).lower()
        return any(sig in message for sig in TRANSIENT_CONN_SIGNATURES)

    def is_too_many_connections(self, exc: BaseException) -> bool:
        # PostgreSQL too_many_connections is SQLSTATE 53300 (its message is
        # "sorry, too many clients already" / "remaining connection slots are reserved").
        for candidate in error_candidates(exc):
            state = getattr(candidate, "sqlstate", None)
            if isinstance(state, str) and state == "53300":
                return True
        low = str(exc).lower()
        return (
            "too many clients" in low
            or "too many connections" in low
            or "remaining connection slots" in low
        )

    def capture_resume_lsn(self, connection: object) -> Optional[str]:
        # The WAL LSN a PostgreSQL CDC catch-up resumes from (the gapless handoff point,
        # PG's analog of MySQL binlog:pos). pg_current_wal_lsn() is the primary's current
        # insert position; on a standby/read-replica it errors, so branch on
        # pg_is_in_recovery() to pg_last_wal_replay_lsn(). Cast to text ('3/AF012B8').
        # Best effort via probe_scalar: any failure (insufficient privilege) -> None.
        return probe_scalar(
            connection,
            "SELECT (CASE WHEN pg_is_in_recovery() "
            "THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END)::text",
        )

    def read_active_query_count(self, connection: object) -> Optional[int]:
        # PostgreSQL live active-query concurrency = backends currently executing a query
        # in pg_stat_activity (state='active'). This is a plain SELECT that SUCCEEDS
        # inside the export's REPEATABLE READ snapshot (so it never aborts the txn the way
        # a MySQL SHOW would) and reads live shared-memory state (not the MVCC snapshot),
        # so the governor sees current load. pg_stat_activity.state exists on every
        # supported PostgreSQL (9.2+). Fail-open: None on any error -> governor won't
        # throttle (and never stalls the load).
        try:
            value = connection.execute(  # type: ignore[attr-defined]
                text("SELECT count(*) FROM pg_stat_activity WHERE state = 'active'")
            ).scalar()
        except Exception as exc:  # noqa: BLE001 - best-effort; never fail the load on a probe
            # Fail-open only on a LIVE connection (see exporter.source_connection_lost).
            from dsql_migrator.core.exporter import source_connection_lost

            if source_connection_lost(exc, connection):
                raise
            return None
        try:
            return int(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    def _unchanged_large_values(self, catalog_rows, read) -> "dict[str, tuple]":
        """``PostgresCdcFacts.unchanged_large_values`` from the rows of
        :data:`_PG_CDC_UNCHANGED_LARGE_VALUES_SQL`. ``read`` runs one bounded statement and
        returns its rows, or ``None``.

        A NOT NULL column, and one that is only lost because the connector's look-up fails, is
        looked for in the first rows of the table, never in a scan: does it hold such a value?"""
        from dsql_migrator.core.prerequisites_postgres import (
            LARGE_VALUE_SAMPLE_ROWS,
            UnchangedLargeValueColumn,
            left_out_when_unchanged,
            looked_up_when_unchanged,
            loses_unchanged_large_value,
        )

        by_table: dict[str, list] = {}
        for r in catalog_rows:
            by_table.setdefault(str(r[0]), []).append(r)
        quoted = self.text_identifier
        out: dict[str, tuple] = {}
        for qname, rows in by_table.items():
            # FROM ONLY for a plain table: an inheritance child's rows are not its own.
            source = f"{'' if str(rows[0][8]) == 'p' else 'ONLY '}{self.text_table(qname)}"
            kinds = {
                str(r[1]): dict(is_array=bool(r[4]), base_type_name=r[5], domain=bool(r[3]))
                for r in rows
            }
            looked_up = {name for name, kind in kinds.items() if looked_up_when_unchanged(**kind)}
            misread = [name for name in kinds if name in looked_up and not name.isascii()]
            key_unread = bool(rows[0][10])
            lost: dict[str, UnchangedLargeValueColumn] = {}
            asked: dict[str, "Sequence[str]"] = {}
            for r in rows:
                name = str(r[1])
                kind = dict(kinds[name], look_up_fails=key_unread or bool(misread))
                if not loses_unchanged_large_value(**kind):
                    continue
                lost[name] = column = UnchangedLargeValueColumn(
                    column=name,
                    declared_type=str(r[2]),
                    nullable=not bool(r[6]),
                    left_out=left_out_when_unchanged(**kind),
                    needs_newer_plugin=name in looked_up and bool(rows[0][11])
                    and not misread,
                    lost_as_text=(key_unread and not rows[0][11]) or bool(misread)
                    or not name.isascii(),
                )
                if name in looked_up:
                    asked[name] = () if key_unread or name in misread else misread
                elif column.refused:
                    asked[name] = ()
                elif column.stops_connector and bool(r[7]):
                    # It blocks, so only a size that proves such a value counts.
                    sample = read(
                        f"SELECT bool_or(pg_catalog.pg_column_size(s.c) > "
                        f"{_PG_LARGE_VALUE_BYTES}) FROM (SELECT {quoted(name)} AS c "
                        f"FROM {source} LIMIT {LARGE_VALUE_SAMPLE_ROWS}) s"
                    )
                    if sample:
                        lost[name] = replace(column, stored=bool(sample[0][0]))
            if asked:
                sample = read(
                    _pg_kept_outside_sql(
                        source,
                        [(quoted(n), [quoted(b) for b in beside]) for n, beside in asked.items()],
                        [quoted(str(name)) for name in rows[0][9]],
                        LARGE_VALUE_SAMPLE_ROWS,
                    )
                )
                for name, found in zip(asked, sample[0] if sample else ()):
                    if found or name not in looked_up:
                        lost[name] = replace(lost[name], stored=bool(found))
                    else:
                        del lost[name]
            if lost:
                out[qname] = tuple(lost.values())
        return out

    def probe_cdc_prerequisites(
        self, connection: object, table_names, *, publication_name="", slot_name=""
    ):
        # Gather the PostgreSQL CDC logical-replication readiness facts read-only and
        # best-effort (each field None/False on any failure, so an under-privileged
        # source degrades to "unknown" rather than erroring the gate). All plain SHOW /
        # SELECT on system catalogs, so it passes the read-only guard.
        from dsql_migrator.core.prerequisites_postgres import (
            CDC_CARRIED_EXTENSION_TYPES,
            CDC_UNCARRYABLE_CANDIDATE_ARRAY_ELEMENTS,
            CDC_UNCARRYABLE_CANDIDATE_SCALARS,
            PostgresCdcFacts,
            UncarryableCdcColumn,
            classify_uncarryable_cdc_column,
        )

        # ROLL BACK after a failed statement. All ~13 statements share one connection,
        # hence one implicit transaction: swallowing the exception without a rollback left
        # the transaction ABORTED, so every LATER statement failed with 25P02 and silently
        # became None too. One unreadable catalog therefore blanked every fact after it --
        # and because the object returned is still a PostgresCdcFacts (not None), the
        # blocking "readiness could not be verified" FAIL could not engage: a report that
        # had correctly BLOCKED on a REPLICA IDENTITY of 'nothing' flipped to
        # can_proceed=True with nothing actually verified. Now a failure blanks only its
        # own fact. (Verified: with pg_class revoked, statements after it succeed on their
        # own connection, so the Nones were purely transaction poisoning.)
        def _rollback() -> None:
            try:
                connection.rollback()  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001 - best-effort probe
                pass

        def _scalar(sql: str, params=None):
            try:
                return connection.execute(  # type: ignore[attr-defined]
                    text(sql), params or {}
                ).scalar()
            except Exception:  # noqa: BLE001 - best-effort probe
                _rollback()
                return None

        def _bool_or_none(value):
            # None must stay None: "not read" is not "absent". A defaulted False here
            # would assert an absence nobody verified and block the deploy on it.
            return None if value is None else bool(value)

        def _rows(sql: str, params=None):
            try:
                return connection.execute(  # type: ignore[attr-defined]
                    text(sql), params or {}
                ).fetchall()
            except Exception:  # noqa: BLE001 - best-effort probe
                _rollback()
                return None

        def _bounded_rows(sql: str, params=None):
            """:func:`_rows` under a time limit, in a transaction of its own (SET LOCAL ends
            with it): for a read that is advice, on a source that may be busy."""
            _rollback()
            try:
                connection.execute(  # type: ignore[attr-defined]
                    text(f"SET LOCAL statement_timeout = {_PG_LARGE_VALUE_TIMEOUT_MS}")
                )
                return connection.execute(  # type: ignore[attr-defined]
                    text(sql), params or {}
                ).fetchall()
            except Exception:  # noqa: BLE001 - best-effort probe
                return None
            finally:
                _rollback()

        def _bool(value):
            """Tri-state: None stays None (unread), anything else becomes a real bool."""
            return None if value is None else bool(value)

        def _int(value):
            try:
                return int(value) if value is not None else None
            except (TypeError, ValueError):
                return None

        wal_level = _scalar("SHOW wal_level")
        _super_raw = _scalar("SELECT current_setting('is_superuser')")
        is_super = (
            None if _super_raw is None else str(_super_raw).strip().lower() == "on"
        )
        # REPLICATION role attribute (self-managed) OR rds_replication membership
        # (RDS/Aurora, where the attribute cannot be granted). The CASE guards
        # pg_has_role against a non-existent rds_replication role (self-managed).
        repl_attr = _bool(
            _scalar("SELECT rolreplication FROM pg_roles WHERE rolname = current_user")
        )
        rds_member = _bool(
            _scalar(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE "
                "rolname = 'rds_replication') THEN pg_has_role(current_user, "
                "'rds_replication', 'MEMBER') ELSE false END"
            )
        )
        has_repl_role = (
            None
            if repl_attr is None and rds_member is None
            else bool(repl_attr) or bool(rds_member)
        )
        # Counting walsenders needs to SEE other backends: outside pg_monitor (and without
        # superuser) pg_stat_activity masks backend_type for every row but your own, so the
        # count came back 0 and the exhaustion WARN was dead in the least-privilege setup
        # the tool recommends. Only trust the count when the connection can actually see it.
        can_see_backends = bool(is_super) or bool(
            _scalar("SELECT pg_has_role(current_user, 'pg_monitor', 'MEMBER')")
        )
        identity: dict[str, str] = {}
        leaf_identity: dict[str, dict[str, str]] = {}
        identity_index_valid: dict[str, bool] = {}
        identity_index_is_primary: dict[str, bool] = {}
        unlogged: dict[str, bool] = {}
        # None until the read SUCCEEDS -- an empty dict means "read, nothing offending".
        uncarryable: Optional[dict[str, tuple]] = None
        large_values: Optional[dict[str, tuple]] = None
        # None until the read SUCCEEDS (G20): unknown, never "usable".
        identity_problems: Optional[dict[str, Optional[str]]] = None
        identity_remedies: Optional[dict[str, str]] = None
        full_refused: dict[str, bool] = {}
        inheritance: Optional[dict[str, tuple]] = None
        not_owned: list[str] = []
        names = list(table_names)
        if names:
            # One catalog read per concern, each isolated by _rows so an unreadable one
            # cannot blank the others. All catalog-only: no table scan, no lock.
            rows = _rows(
                "SELECT n.nspname || '.' || c.relname AS qname, c.relreplident, "
                "c.relpersistence, pg_catalog.pg_get_userbyid(c.relowner) AS owner, "
                "EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid "
                "        AND i.indisreplident AND i.indisvalid) AS has_identity_index, "
                "EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid "
                "        AND i.indisreplident AND i.indisvalid "
                "        AND i.indisprimary) AS identity_index_is_pk "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname || '.' || c.relname = ANY(:names)",
                {"names": names},
            )
            for r in rows or ():
                qname = str(r[0])
                identity[qname] = str(r[1])
                unlogged[qname] = str(r[2]) == "u"
                identity_index_valid[qname] = bool(r[4])
                identity_index_is_primary[qname] = bool(r[5])
            # Ownership of every published table is required for CREATE PUBLICATION.
            owned = _rows(
                "SELECT n.nspname || '.' || c.relname AS qname "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname || '.' || c.relname = ANY(:names) "
                "  AND NOT pg_catalog.pg_has_role(current_user, c.relowner, 'USAGE')",
                {"names": names},
            )
            if owned is not None:
                not_owned = sorted(str(r[0]) for r in owned)
            # Leaf partitions of any selected PARTITIONED parent. pg_partition_tree gives
            # the whole tree (PG12+); isleaf picks the relations PostgreSQL actually
            # publishes and whose identity it enforces.
            leaves = _rows(
                "SELECT pn.nspname || '.' || p.relname AS parent, "
                "       ln.nspname || '.' || l.relname AS leaf, l.relreplident "
                "FROM pg_class p "
                "JOIN pg_namespace pn ON pn.oid = p.relnamespace "
                "JOIN LATERAL pg_partition_tree(p.oid) t ON t.isleaf "
                "JOIN pg_class l ON l.oid = t.relid "
                "JOIN pg_namespace ln ON ln.oid = l.relnamespace "
                "WHERE p.relkind = 'p' "
                "  AND pn.nspname || '.' || p.relname = ANY(:names)",
                {"names": names},
            )
            for r in leaves or ():
                leaf_identity.setdefault(str(r[0]), {})[str(r[1])] = str(r[2])
            # G20: whether publishing each table would make its UPDATE/DELETE fail on the
            # source, graded server-side by the SAME catalog read and rule the Full Load's
            # provisioning refuses on (a valid immediate primary key behind DEFAULT, a valid
            # identity index behind USING INDEX, every leaf of a partitioned table,
            # PostgreSQL 18's generated-column rule) -- so the prerequisite and the write
            # layer cannot disagree, and (G25) each problem carries the same per-cause fix.
            # One isolated read like the others: a failure rolls back and leaves the facts
            # unknown (None), never "usable". Imported lazily (cdc_pg_slot imports this
            # package).
            try:
                from dsql_migrator.core.cdc_pg_slot import (
                    read_inheritance_children,
                    read_replica_identity_usability,
                    replica_identity_problem,
                    replica_identity_remedy,
                )

                usability = read_replica_identity_usability(connection, names)
                identity_problems = {
                    qname: replica_identity_problem(read) for qname, read in usability.items()
                }
                identity_remedies = {
                    qname: replica_identity_remedy(usability[qname], table=qname)
                    for qname, problem in identity_problems.items()
                    if problem
                }
                full_refused = {
                    qname: True for qname, read in usability.items() if read.full_refused
                }
            except Exception:  # noqa: BLE001 - best-effort probe
                _rollback()
                identity_problems = None
                identity_remedies = None
                full_refused = {}
            # G25: the selected plain tables with inheritance (INHERITS) child tables, whose
            # rows the run migrates only as those tables (one catalog read, isolated: None
            # when it fails -- Start CDC reads it again, and refuses a snapshot it cannot).
            try:
                inheritance = {
                    table: (count, sample)
                    for table, count, sample in read_inheritance_children(connection, names)
                }
            except Exception:  # noqa: BLE001 - best-effort probe
                _rollback()
                inheritance = None
            # The columns CDC cannot carry: ONE catalog round trip for ALL selected
            # tables (see _PG_CDC_UNCARRYABLE_COLUMNS_SQL). The type policy is the
            # classifier's, so this only shapes rows into the fact. A failed read leaves
            # the fact None -- "unknown", which the check degrades to INFO -- because an
            # empty dict would claim every table is clean. (Degradation live-verified on
            # PostgreSQL 17.11: with SELECT on pg_catalog.pg_type revoked the statement
            # raises "permission denied for table pg_type", which _rows catches and
            # rolls back so the LATER facts still read.)
            carry_rows = _rows(
                _PG_CDC_UNCARRYABLE_COLUMNS_SQL,
                {
                    "names": names,
                    "array_elements": list(CDC_UNCARRYABLE_CANDIDATE_ARRAY_ELEMENTS),
                    "scalars": list(CDC_UNCARRYABLE_CANDIDATE_SCALARS),
                    "carried_extension_types": list(CDC_CARRIED_EXTENSION_TYPES),
                },
            )
            if carry_rows is not None:
                found: dict[str, list] = {}
                for r in carry_rows:
                    # A type defined outside pg_catalog (an extension's): the query's third
                    # branch, graded by name alone.
                    extension = bool(r[7]) if len(r) > 7 else False
                    # An array of a domain: left out of the event whatever its base.
                    element_domain = bool(r[8]) if len(r) > 8 else False
                    reason = classify_uncarryable_cdc_column(
                        is_array=bool(r[3]),
                        base_type_name=str(r[4]) if r[4] is not None else None,
                        element_typmod=int(r[5]),
                        extension=extension,
                        element_domain=element_domain,
                    )
                    # None = a candidate type that carries fine after all, today only
                    # numeric(p,s)[]. Filtering server-side on the type NAME keeps the
                    # query simple; the modifier rule lives in the pure classifier.
                    if reason is None:
                        continue
                    found.setdefault(str(r[0]), []).append(
                        UncarryableCdcColumn(
                            column=str(r[1]),
                            declared_type=str(r[2]),
                            reason=reason,
                            nullable=(not bool(r[6])) if len(r) > 6 else None,
                            in_event=(
                                bool(r[3]) and str(r[4]) == "bit"
                                and not extension and not element_domain
                            ),
                        )
                    )
                uncarryable = {k: tuple(v) for k, v in found.items()}
            # The columns whose large value an UPDATE of other columns loses.
            large_rows = _bounded_rows(_PG_CDC_UNCHANGED_LARGE_VALUES_SQL, {"names": names})
            if large_rows is not None:
                large_values = self._unchanged_large_values(large_rows, _bounded_rows)
        return PostgresCdcFacts(
            wal_level=str(wal_level) if wal_level is not None else None,
            is_superuser=is_super,
            has_replication_role=has_repl_role,
            max_replication_slots=_int(_scalar("SHOW max_replication_slots")),
            used_replication_slots=_int(
                _scalar("SELECT count(*) FROM pg_replication_slots")
            ),
            max_wal_senders=_int(_scalar("SHOW max_wal_senders")),
            # Active walsender backends (read replicas / other CDC + our own). A full pool
            # means no sender for a new CDC slot even when slot entries are free. Only read
            # when this connection can see other backends (see can_see_backends): a masked
            # count of 0 would claim headroom that may not exist.
            used_wal_senders=(
                _int(
                    _scalar(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE backend_type = 'walsender'"
                    )
                )
                if can_see_backends
                else None
            ),
            is_in_recovery=_bool(_scalar("SELECT pg_is_in_recovery()")),
            replica_identity=identity,
            leaf_replica_identity=leaf_identity,
            identity_index_valid=identity_index_valid,
            identity_index_is_primary=identity_index_is_primary,
            unlogged=unlogged,
            cdc_uncarryable_columns=uncarryable,
            unchanged_large_values=large_values,
            replica_identity_problems=identity_problems,
            replica_identity_remedies=identity_remedies,
            full_identity_refused=full_refused,
            inheritance_children=inheritance,
            has_database_create=_bool(
                _scalar(
                    "SELECT pg_catalog.has_database_privilege("
                    "current_user, current_database(), 'CREATE')"
                )
            ),
            tables_not_owned=tuple(not_owned),
            # Read from pg_settings, NOT SHOW: SHOW renders a unit-suffixed string ("1GB",
            # "-1") that would need unit parsing, whereas pg_settings.setting is the raw
            # number in pg_settings.unit. The unit is always MB for this GUC, so the value
            # is used as MB directly. PG13+; on an older server the row is absent -> None
            # -> the check reports "unknown" instead of a false alarm.
            max_slot_wal_keep_size_mb=_int(
                _scalar(
                    "SELECT setting FROM pg_settings "
                    "WHERE name = 'max_slot_wal_keep_size'"
                )
            ),
            # Do CDC's objects EXIST? Only asked when the caller knows their names, i.e.
            # when this run must FIND them rather than create them. Each read goes through
            # _scalar/_rows, so one unreadable catalog blanks only its OWN fact instead of
            # poisoning the transaction and nulling every later one. The slot match is
            # scoped to a logical pgoutput slot in THIS database: pg_replication_slots is
            # cluster-wide, so a bare name match can hit a slot the connector cannot use.
            **(
                {
                    "checked_publication_name": publication_name,
                    "checked_slot_name": slot_name,
                    "publication_present": _bool_or_none(
                        _scalar(
                            "SELECT count(*) > 0 FROM pg_publication "
                            "WHERE pubname = :p",
                            {"p": publication_name},
                        )
                    ),
                    "publication_publishes_all_dml": _bool_or_none(
                        _scalar(
                            "SELECT bool_and(pubinsert AND pubupdate AND pubdelete) "
                            "FROM pg_publication WHERE pubname = :p",
                            {"p": publication_name},
                        )
                    ),
                    "publication_tables": tuple(
                        str(r[0])
                        for r in (
                            _rows(
                                "SELECT schemaname || '.' || tablename "
                                "FROM pg_publication_tables WHERE pubname = :p",
                                {"p": publication_name},
                            )
                            or ()
                        )
                    ),
                    "slot_present_any_database": _bool_or_none(
                        _scalar(
                            "SELECT count(*) > 0 FROM pg_replication_slots "
                            "WHERE slot_name = :s",
                            {"s": slot_name},
                        )
                    ),
                    "slot_usable": _bool_or_none(
                        _scalar(
                            "SELECT count(*) > 0 FROM pg_replication_slots "
                            "WHERE slot_name = :s AND slot_type = 'logical' "
                            "AND plugin = 'pgoutput' AND database = current_database() "
                            # Must match read_pg_replication_objects exactly, or a `lost`
                            # slot passes the PREREQUISITE while the runtime probe blocks.
                            "AND coalesce(wal_status, 'reserved') <> 'lost'",
                            {"s": slot_name},
                        )
                    ),
                }
                if publication_name and slot_name
                else {}
            ),
        )

    def read_replication_slot_health(self, connection: object, slot_name: str):
        # Read the slot's WAL-retention health from pg_replication_slots (a plain
        # SELECT -> passes the read-only guard). wal_status/safe_wal_size are PG13+; the
        # tool targets PG13-16, and this is best-effort (any failure -> None) so it never
        # disturbs the poll. 0 rows -> the slot does not exist (exists=False).
        from dsql_migrator.core.cdc_postgres import SlotHealth

        try:
            row = connection.execute(  # type: ignore[attr-defined]
                text(
                    "SELECT active, wal_status, safe_wal_size, "
                    "restart_lsn::text, confirmed_flush_lsn::text, "
                    # How much WAL this slot is PINNING right now. The query already read
                    # restart_lsn and then never used it: the slot holds every segment from
                    # there forward, and at PostgreSQL's DEFAULT max_slot_wal_keep_size = -1
                    # (measured on the live source) there is no server-side reclaim at all,
                    # so an inactive slot pins WAL without bound until it is dropped. Still
                    # one plain SELECT over a catalog view plus an LSN subtraction -- no
                    # scan, no lock, no extra round trip.
                    "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint "
                    "FROM pg_replication_slots WHERE slot_name = :name"
                ),
                {"name": slot_name},
            ).first()
        except Exception:  # noqa: BLE001 - best-effort; never fail the poll
            return None
        if row is None:
            return SlotHealth(slot_name=slot_name, exists=False)

        def _int(value):
            try:
                return int(value) if value is not None else None
            except (TypeError, ValueError):
                return None

        return SlotHealth(
            slot_name=slot_name,
            exists=True,
            active=bool(row[0]),
            wal_status=str(row[1]) if row[1] is not None else None,
            safe_wal_size=_int(row[2]),
            restart_lsn=str(row[3]) if row[3] is not None else None,
            confirmed_flush_lsn=str(row[4]) if row[4] is not None else None,
            retained_bytes=_int(row[5]),
        )


__all__ = [
    "PostgresSourceDialect",
    "pg_default_timezone",
    "pg_session_timezone",
    "PG_LOGIN_ZONE_MARK",
    "pg_exclusion_rules_sql",
    "pg_key_timing_sql",
    "pg_reads_own_rows_only",
    "pg_timezone_defaults",
]
