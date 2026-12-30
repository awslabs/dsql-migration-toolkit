# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL CDC prerequisite checks (logical-replication readiness).

The PostgreSQL analog of the MySQL binlog/GTID CDC checks in ``prerequisites.py``,
kept in its own module (repo convention: ``assessor_postgres`` / ``converter_postgres``
/ ``exporter_postgres`` / ``validator_postgres`` / ``cdc_postgres``). PostgreSQL CDC uses
Debezium ``pgoutput`` -- a logical replication slot + a publication -- so the source must
have ``wal_level=logical``, a role that can create a slot, slot/wal-sender headroom, be a
writer (not a standby), and each captured table must have a usable REPLICA IDENTITY.

The facts are gathered ONCE by a read-only dialect probe
(:meth:`PostgresSourceDialect.probe_cdc_prerequisites`) into :class:`PostgresCdcFacts`;
each pure ``check_*`` here turns those facts into a :class:`PrerequisiteResult`. Only
imports ``core.models`` (no dependency on ``prerequisites``), so ``prerequisites`` can
import this lazily without a cycle. All strings are English, credential-free (Property 7).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Iterable, Mapping, Optional, Sequence

from dsql_migrator.core.cdc import (
    FULL_LOAD_FORM_MIN_PLUGIN_VERSION,
    SOURCE_TEXT_MIN_PLUGIN_VERSION,
    _plugin_at_least,
    plugin_writes_full_load_forms,
)
from dsql_migrator.core.models import (
    ColumnDef,
    PrerequisiteCheckId,
    PrerequisiteResult,
    PrerequisiteStatus,
    SourceType,
    TableDef,
)

if TYPE_CHECKING:
    from dsql_migrator.core.catalog_postgres import RowSecurityFacts

# pg_class.relreplident values that let Debezium key an UPDATE/DELETE: 'd' default
# (uses the primary key -- which the migration already requires), 'f' full, 'i' a
# unique index. 'n' (nothing) makes UPDATE/DELETE on the table ERROR on the publisher.
_USABLE_REPLICA_IDENTITY = frozenset({"d", "f", "i"})


def _quoted(name: str) -> str:
    """``schema.table`` as the quoted identifier a printed statement needs -- unquoted,
    PostgreSQL folds ``MixS.Orders`` to ``mixs.orders`` and the remedy fails (G25). The
    tool's own source writes quote the same way."""
    # Lazy: the dialect package imports this module.
    from dsql_migrator.core.source_dialect import dialect_for

    return dialect_for(SourceType.POSTGRES).quote_table(name)


# --- Columns PostgreSQL CDC cannot carry -----------------------------------------------
# Full Load loads every one of these CORRECTLY (the exporter reads
# ``CAST(to_jsonb(col) AS text)``) and Schema Conversion maps every ``<t>[]`` to jsonb
# (Aurora DSQL has no array type), so the divergence appears ONLY on rows that arrive via
# CDC. A Debezium after-image carries every column, so the FIRST unrenderable one decides
# the outcome for the whole row. Live-established on a PostgreSQL 17.7 -> MSK -> DSQL run;
# until this check the operator learned it from a Validation CHECKSUM mismatch -- after the
# billable MSK infrastructure existed and the target already held wrong data.
#
# The reason codes are the three CONSEQUENCES, because the consequence is what the operator
# decides on and what the prerequisite row has to SAY. It is not what sets the grade: all
# three are WARN / non-blocking, including the dead-lettering class -- see
# :func:`check_columns_replicable` for why a FAIL here would block the Full Load that
# carries these columns correctly, with no route in the UI to clear it.
UNCARRYABLE_ROW_DEAD_LETTERS = "row_dead_letters"
UNCARRYABLE_COLUMN_ARRIVES_NULL = "column_arrives_null"
UNCARRYABLE_COLUMN_ARRIVES_WRONG = "column_arrives_wrong"
# A value the connector cannot read: it stops, for every captured table. This one is a FAIL.
UNCARRYABLE_CONNECTOR_STOPS = "connector_stops"

# The built-in types the shipped Debezium 2.7.4 PostgreSQL connector has no converter for at
# all, scalar or array (G171, K28): it types each as java.sql.Types.OTHER (an array as ARRAY)
# and leaves the column out of every change event, as it does tsvector. Established by
# building the connector's OWN change-event schemas -- PostgresSchema.refresh through its
# PostgresConnection and TypeRegistry, with cdc-stack.yaml's value settings -- from a live
# PostgreSQL 17.11 catalog: each of these, and its array, is absent from the value schema,
# while xml, interval, money, point, name, oid, the six built-in ranges and an enum are in it.
_CDC_NO_CONVERTER_TYPES = (
    "pg_lsn", "jsonpath", "xid", "xid8", "cid", "tid", "aclitem",
    "regclass", "regtype", "regproc", "regprocedure", "regoper", "regoperator", "regconfig",
    "regdictionary", "regnamespace", "regrole", "regcollation",
    "txid_snapshot", "pg_snapshot",
    "int4multirange", "int8multirange", "nummultirange", "datemultirange", "tsmultirange",
    "tstzmultirange",
)

# Keyed by the pg_catalog name of an ARRAY column's ELEMENT type (``_timetz`` -> timetz).
# Built-in only: the probe's query requires ``typnamespace = 'pg_catalog'``, so a
# user-defined type spelled ``money`` is never matched -- verified on PostgreSQL 17.11, a
# ``cdcprobe.money[]`` enum column is not returned while a ``pg_catalog.money[]`` one is.
# An array of a user-defined ENUM must NOT be listed here: enums arrive as plain strings
# and replicate correctly. A type an EXTENSION defines is graded apart, by the rule at
# :data:`_CDC_CARRIED_EXTENSION_TYPES`.
_CDC_UNCARRYABLE_ARRAY_ELEMENTS = {
    # (A) the whole ROW dead-letters -- no row reaches the target at all, for EVERY change
    # to that table, because the sink throws on the first unrenderable column.
    #   timetz[]  -- Debezium's ZonedTime normalises to UTC and discards the offset that
    #                to_jsonb preserves.
    #   bytea[]   -- the spelling depends on the SOURCE's bytea_output GUC, which the
    #                change event does not carry.
    #   numeric[] -- ONLY when UNCONSTRAINED (see classify_uncarryable_cdc_column):
    #                Debezium sends VariableScaleDecimal and stripTrailingZeros() has
    #                already run, so the display scale is gone before the sink sees it.
    "timetz": UNCARRYABLE_ROW_DEAD_LETTERS,
    "bytea": UNCARRYABLE_ROW_DEAD_LETTERS,
    "numeric": UNCARRYABLE_ROW_DEAD_LETTERS,
    # (B) only that COLUMN is lost: the row lands, nothing dead-letters, and ONLY the
    # Validation CHECKSUM can see it. Two mechanisms, one outcome (the column is NULL) --
    # for interval/varbit/money/xml/point/name the SOURCE connector logs "No converter
    # found for column ... The column will not be part of change events for that table"
    # (established from the shipped Debezium 2.7.4 jar and confirmed live); for bit(n)[]
    # the field IS present and the connector's CONVERSION fails ("Failed to properly
    # convert data value ... Failed to read value of array").
    "interval": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "varbit": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "bit": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "money": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "xml": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "point": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "name": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    # The types the shipped Debezium 2.7.4 PostgresValueConverter has no converter for at
    # all (scalar or array: it handles none of PGbox/PGcircle/PGline/PGlseg/PGpath/
    # PGpolygon, nor tsquery), so the column is left out of every change event.
    "box": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "circle": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "line": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "lseg": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "path": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "polygon": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "tsquery": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    "tsvector": UNCARRYABLE_COLUMN_ARRIVES_NULL,
    # (B) but WRONG rather than absent: to_jsonb writes ["42"] (a quoted string) while the
    # event carries an unnamed int64 array, so the target renders [42].
    "oid": UNCARRYABLE_COLUMN_ARRIVES_WRONG,
    # (B), no converter at all (G171).
    **{name: UNCARRYABLE_COLUMN_ARRIVES_NULL for name in _CDC_NO_CONVERTER_TYPES},
}

# SCALAR types with the same problem. Scalar timetz / interval / money / xml / point have
# real Debezium converters and replicate fine (a point since sink plugin v54, which writes it
# as its own text rather than WKB bytes) -- it is only their ARRAY forms above that do not --
# so listing them here would warn about columns that work. The types with no converter at
# all are listed in both maps.
#
# ``bit`` / ``varbit`` are the exception and are NOT in this map: their outcome depends on
# the DECLARED WIDTH, so they are handled by the length-aware arm in
# :func:`classify_uncarryable_cdc_column`. An earlier version of this comment asserted that
# scalar bit/varbit "replicate fine"; live measurement on Aurora PostgreSQL 17.7 refuted it
# for three of the four width bands (see that function).
_CDC_UNCARRYABLE_SCALARS = {
    name: UNCARRYABLE_COLUMN_ARRIVES_NULL
    for name in (
        "tsvector", "tsquery", "box", "circle", "line", "lseg", "path", "polygon",
        *_CDC_NO_CONVERTER_TYPES,
    )
}

# The widest bit string the remodeled target column can hold. MUST stay equal to the sink's
# own ``DebeziumTypeConverter.MAX_STORABLE_BIT_LENGTH`` (Aurora DSQL's documented
# ``character varying`` limit): the sink REFUSES a declared length above it, so this is the
# boundary between "dead-letters" and "arrives". Pinned by a test so the two cannot drift.
_MAX_STORABLE_BIT_LENGTH = 65535

# The candidate names the PROBE filters on server-side, so the query returns only columns
# worth classifying instead of every column of every selected table. Derived from the maps
# above rather than spelled out again, so the SQL filter cannot drift from the classifier.
CDC_UNCARRYABLE_CANDIDATE_ARRAY_ELEMENTS = tuple(sorted(_CDC_UNCARRYABLE_ARRAY_ELEMENTS))
# ``bit``/``varbit`` are appended explicitly: they are not in the scalar MAP (their reason
# depends on the declared width, see classify_uncarryable_cdc_column) but the probe must
# still RETURN them, or the classifier never gets the chance to grade them.
CDC_UNCARRYABLE_CANDIDATE_SCALARS = tuple(
    sorted(set(_CDC_UNCARRYABLE_SCALARS) | {"bit", "varbit"})
)

# --- Types defined outside pg_catalog: an extension's -----------------------------------
# A type an extension creates (pgvector's vector, cube, seg, ...), or any other base type
# created outside pg_catalog, gets its OID when it is created, so the bundled Debezium 2.7.4
# connector can recognise it only by NAME. Its TypeRegistry knows six such names, in whatever
# schema the type lives (it compares pg_type.typname), and PostgresValueConverter gives each a
# schema: PostGIS geometry and geography (a WKB + SRID struct), citext, hstore (a JSON string:
# cdc-stack.yaml leaves hstore.handling.mode at its default, json), ltree and isbn -- and an
# array of any of them. Every OTHER base type outside pg_catalog is java.sql.Types.OTHER to
# it: PostgresValueConverter.schemaBuilder and JdbcValueConverters return no schema, the
# connector logs "No converter found for column ... The column will not be part of change
# events for that table", and the column is left OUT of every change event, as tsvector is.
# include.unknown.datatypes would send it as raw bytes instead, and cdc-stack.yaml does not
# set it (its default, false, "omits the fields"). Established from the shipped jars with
# javap (G153); a test pins the six names against the bundled connector.
_CDC_CARRIED_EXTENSION_TYPES = frozenset(
    {"citext", "geography", "geometry", "hstore", "isbn", "ltree"}
)
CDC_CARRIED_EXTENSION_TYPES = tuple(sorted(_CDC_CARRIED_EXTENSION_TYPES))

# The extension types Evaluation recognises, by NAME: it reads no catalog for this check, and
# an inventory type string does not say which schema a type lives in. Each one is a base type
# outside pg_catalog that the connector does not know (verified on PostgreSQL 17.11 with
# pgvector 0.8.7, and 13.23). Step 3's probe needs no list -- it reads the catalog and flags
# EVERY base type outside pg_catalog the connector does not know -- so a type missing here is a miss at
# Evaluation, never a false alarm, as a domain is.
_CDC_DROPPED_EXTENSION_TYPES = frozenset(
    {
        "vector", "halfvec", "sparsevec",  # pgvector
        "cube",
        "seg",
        "ean13", "isbn13", "ismn", "ismn13", "issn", "issn13", "upc",  # isn, but isbn
        "lquery", "ltxtquery",  # ltree's query types; ltree itself is carried
    }
)
# The user-defined KINDS of ColumnDef.type_kind. An extension's type is a BASE type, so a
# column of one of these kinds is never one, whatever it is named (an enum called ``cube``).
_USER_DEFINED_TYPE_KINDS = frozenset({"enum", "composite", "domain", "range", "multirange"})
# The ranges the connector knows (by OID: built in), so a column of one is carried; every
# other range -- one a user creates -- and every composite and multirange is left out of the
# change event (G171, verified as _CDC_NO_CONVERTER_TYPES is). An enum is carried.
_CDC_CARRIED_RANGES = frozenset(
    {"int4range", "int8range", "numrange", "tsrange", "tstzrange", "daterange"}
)


def classify_uncarryable_cdc_column(
    *,
    is_array: bool,
    base_type_name: Optional[str],
    element_typmod: int,
    extension: bool = False,
    element_domain: bool = False,
) -> Optional[str]:
    """Why CDC cannot carry this column, or ``None`` when it can.

    Pure, so the whole type taxonomy is unit-testable without a PostgreSQL. Takes the raw
    catalog discriminators the probe reads -- whether the column's effective type is an
    array, the pg_catalog name of its element (or of the scalar itself), and the element's
    ``atttypmod`` -- and applies the tables above.

    ``extension`` says that type is defined OUTSIDE pg_catalog, which the probe reads from
    the catalog: the connector then carries it only when it knows its name
    (:data:`_CDC_CARRIED_EXTENSION_TYPES`), scalar or array, whatever its modifier, and leaves
    any other out of every change event, so the column arrives NULL. The pg_catalog tables are
    not consulted for it: an extension's type that shares a built-in's name is not one.

    A column that is carried, but that CDC stores in another form than Full Load because of its
    type on Aurora DSQL, is not judged here (:func:`altered_columns_of`).

    ``element_domain`` says the column is an ARRAY whose element is a domain, at any depth
    and over any base: the connector has no schema for such an element and leaves the column
    out of every change event, so it arrives NULL, whatever the other discriminators say.

    ``numeric`` is the one type whose MODIFIER decides: ``numeric(p,s)[]`` carries fine
    (Debezium sends a fixed-scale Decimal), while an UNCONSTRAINED ``numeric[]`` becomes a
    VariableScaleDecimal whose display scale is already lost. Verified on PostgreSQL 17.11:
    ``atttypmod`` is -1 for ``numeric[]``, 655366 for ``numeric(10,2)[]`` and 655364 for
    ``numeric(10)[]`` -- and for a DOMAIN over ``numeric(10,2)[]`` the modifier sits on
    ``pg_type.typtypmod``, which the probe's query folds in.

    Deliberately silent on the DATA-DEPENDENT losses, which no catalog read can see: a
    date/timestamp/timestamptz array element outside years 0001..9999 (incl. +/-infinity),
    a ``time '24:00:00'`` array element, a NaN element in an otherwise-fine
    ``numeric(p,s)[]``, and a multi-dimensional value (``attndims`` is only the DECLARED
    dimensionality and PostgreSQL enforces it in neither direction -- see
    ``_PG_CDC_UNCARRYABLE_COLUMNS_SQL``). A scalar ``time '24:00:00'`` is carried (Debezium
    sends 86,400,000,000 microseconds, which the sink writes as 24:00:00), but a scalar
    ``timetz '24:00:00+00'`` arrives as ``00:00:00+00``: Debezium 2.7's parser resolves the
    hour 24 to the next midnight before the sink sees it.
    """
    if element_domain:
        return UNCARRYABLE_COLUMN_ARRIVES_NULL
    if not base_type_name:
        return None
    if extension:
        if base_type_name in _CDC_CARRIED_EXTENSION_TYPES:
            return None
        return UNCARRYABLE_COLUMN_ARRIVES_NULL
    if not is_array:
        if base_type_name in ("bit", "varbit"):
            # No modifier (an unbounded bit varying), or wider than the sink accepts.
            storable = 0 <= element_typmod <= _MAX_STORABLE_BIT_LENGTH
            return None if storable else UNCARRYABLE_ROW_DEAD_LETTERS
        return _CDC_UNCARRYABLE_SCALARS.get(base_type_name)
    if base_type_name == "numeric" and element_typmod != -1:
        return None
    return _CDC_UNCARRYABLE_ARRAY_ELEMENTS.get(base_type_name)


# An UPDATE that leaves an out-of-line (TOASTed) value unchanged does not carry it, only a
# marker. cdc-stack.yaml's re-select looks the value up again for the types whose marker the
# connector can put in the event: every string type, and the arrays of these elements.
# bytea and uuid[] (sink plugin v61) are left out by the sink: Aurora DSQL keeps the value of
# the row, but refuses a NOT NULL column that is left out, and an UPDATE of the key inserts a
# new row, whose value is then NULL. So is every looked-up column of a row that the connector
# cannot find. Every other array and PostGIS's two types arrive NULL. Run against the bundled
# Debezium 2.7.4 classes.
_CDC_RESELECTED_ARRAY_ELEMENTS = frozenset(
    {"text", "varchar", "json", "jsonb", "int4", "int8", "date"}
)
_CDC_RESELECTED_SCALARS = frozenset(
    {"text", "varchar", "bpchar", "json", "jsonb", "xml", "citext", "hstore"}
)
_CDC_NOT_RESELECTED_SCALARS = frozenset({"geometry", "geography"})


def looked_up_when_unchanged(
    *, is_array: bool, base_type_name: Optional[str], domain: bool = False
) -> bool:
    """Whether the connector reads the value of such a column from the source again. A domain
    over an array has a type name of its own, and is not looked up. Pure."""
    if is_array:
        return not domain and base_type_name in _CDC_RESELECTED_ARRAY_ELEMENTS
    return base_type_name in _CDC_RESELECTED_SCALARS


def left_out_when_unchanged(
    *, is_array: bool, base_type_name: Optional[str], domain: bool = False,
    look_up_fails: bool = False,
) -> bool:
    """Whether the sink leaves this column out of an UPDATE whose large value did not change:
    the event has a marker the sink knows, and the connector does not look the value up again.

    ``look_up_fails``: the connector's one SELECT for the row fails. It does when the primary key
    has a type that the connector cannot compare (``_PG_CDC_UNCHANGED_LARGE_VALUES_SQL``), and
    when the UPDATE also leaves a large value unchanged in a looked-up column whose name has a
    character outside ASCII. A domain over an array has no marker. Pure."""
    if look_up_fails and looked_up_when_unchanged(
        is_array=is_array, base_type_name=base_type_name, domain=domain
    ):
        return True
    if is_array:
        return not domain and base_type_name == "uuid"
    return base_type_name == "bytea"


def loses_unchanged_large_value(
    *, is_array: bool, base_type_name: Optional[str], domain: bool = False,
    look_up_fails: bool = False,
) -> bool:
    """Whether CDC can lose this column's value, or the UPDATE, when an UPDATE leaves a large
    value unchanged.

    ``base_type_name`` is the element of an array, else the type itself, through a domain.
    ``domain``: the column's own type is a domain. The connector recognises an array by its
    type name, so no domain over an array is looked up again. Pure."""
    if left_out_when_unchanged(
        is_array=is_array, base_type_name=base_type_name, domain=domain,
        look_up_fails=look_up_fails,
    ):
        return True
    if is_array:
        return not looked_up_when_unchanged(
            is_array=is_array, base_type_name=base_type_name, domain=domain
        )
    return base_type_name in _CDC_NOT_RESELECTED_SCALARS


# format_type spellings whose pg_catalog name differs (the classifier keys on the latter).
_FORMAT_TYPE_CATALOG_NAMES = {"time with time zone": "timetz", "bit varying": "varbit"}


def _catalog_discriminators(declared: str) -> "tuple[bool, str, int]":
    """``(is_array, pg_catalog base name, atttypmod stand-in)`` from a ``format_type``
    spelling such as ``numeric(10,2)[]``, ``bit varying(5)`` or ``time with time zone[]``.
    The typmod stand-in is what the classifier reads: -1 for an unconstrained numeric or an
    unbounded bit varying, the declared width for bit / bit varying, and 1 for any
    constrained numeric (only "is it -1" matters there)."""
    text = " ".join((declared or "").lower().split())
    is_array = text.endswith("[]")
    while text.endswith("[]"):
        text = text[:-2].rstrip()
    modifier = re.search(r"\(([^)]*)\)", text)
    base = " ".join(re.sub(r"\([^)]*\)", "", text).split())
    if base.startswith("interval"):
        base = "interval"  # interval day to second, interval(3)
    base = _FORMAT_TYPE_CATALOG_NAMES.get(base, base)
    first = (modifier.group(1).split(",")[0].strip() if modifier else "")
    if base in ("bit", "varbit"):
        if first.isdigit():
            typmod = int(first)
        else:
            typmod = 1 if base == "bit" else -1  # bare bit means bit(1)
    elif base == "numeric":
        typmod = 1 if modifier else -1
    else:
        typmod = -1
    return is_array, base, typmod


def _judged_type(column: ColumnDef) -> "tuple[str, Optional[str]]":
    """``(type, kind)`` CDC's verdict on ``column`` follows: a DOMAIN's base type (G171, PG-9;
    the inventory carries it, through a domain over a domain down to the type it is finally
    built on, read by the same chain reader as the Step 3 probe), else the column's own."""
    if column.type_kind == "domain" and column.base_type:
        return column.base_type, None
    return column.mysql_type, column.type_kind


def cdc_drops_extension_type(column: ColumnDef) -> bool:
    """Whether CDC leaves ``column`` out of every change event because its type (an array's
    element type, a domain's base type) is an extension's the bundled connector does not
    know -- judged by NAME from the inventory (:data:`_CDC_DROPPED_EXTENSION_TYPES`), as
    Evaluation must. ``format_type`` qualifies a type whose schema is not on the search path
    (``ext.vector(3)``), so the schema is ignored. An ARRAY of a user-defined type that
    shares such a name is not told apart (the inventory records no element kind); the
    probe, which reads the element's ``typtype``, does. Pure."""
    declared, kind = _judged_type(column)
    if kind in _USER_DEFINED_TYPE_KINDS:
        return False
    base = _catalog_discriminators(declared)[1]
    return base.rpartition(".")[2] in _CDC_DROPPED_EXTENSION_TYPES


def uncarryable_columns_of(table: TableDef) -> "list[UncarryableCdcColumn]":
    """The columns of ``table`` CDC cannot carry, judged from the inventory's own column
    types -- the same verdict the Step 3 probe reaches from the catalog, for Evaluation,
    which reads no catalog for it. A DOMAIN is judged by its base type (G171; for a domain
    over a domain, the type it is finally built on, as the probe judges it: both read the
    chain with one reader); a composite, a multirange and a range other than the built-in six
    by their kind. An ARRAY of a domain, or of a composite or range type of the user's, is
    not seen here (the inventory records no element kind), nor an extension's type
    :func:`cdc_drops_extension_type` does not name; the probe still sees each of them. Last,
    the columns the default conversion makes CDC store in another form than Full Load
    (:func:`altered_columns_of`).
    Pure."""
    found: list[UncarryableCdcColumn] = []
    by_target = _judged_as_text(table)
    for column in table.columns:
        if column.name in by_target:
            continue
        declared, kind = _judged_type(column)
        is_array, base, typmod = _catalog_discriminators(declared)
        extension = cdc_drops_extension_type(column)
        if kind in ("composite", "multirange") or (
            kind == "range" and base.rpartition(".")[2] not in _CDC_CARRIED_RANGES
        ):
            reason: Optional[str] = UNCARRYABLE_COLUMN_ARRIVES_NULL
        else:
            reason = classify_uncarryable_cdc_column(
                is_array=is_array,
                base_type_name=base.rpartition(".")[2] if extension else base,
                element_typmod=typmod,
                extension=extension,
            )
        if reason is not None:
            found.append(
                UncarryableCdcColumn(
                    column=column.name,
                    declared_type=column.mysql_type,
                    reason=reason,
                    # A NOT NULL added NOT VALID is the source's NOT NULL, as the probe reads
                    # it; the inventory has the column nullable for the target (G167).
                    nullable=False if column.not_null_not_valid else column.nullable,
                    in_event=is_array and base == "bit",
                    target_nullable=True if column.not_null_not_valid else None,
                )
            )
    named = {c.column for c in found}
    return found + [c for c in altered_columns_of(table) if c.column not in named]


# --- A column that CDC stores in another form than Full Load --------------------------------
# Its value arrives, and the type the column has on Aurora DSQL decides what is stored. One row
# for each case: the source types (_source_form), the applied types (as
# parse_target_column_types spells them), what CDC does, the plugin version from which it
# stores what Full Load stores -- of a column of the type itself, and of one whose type is a
# domain over it (None: no version does) -- and a type that is the same on both paths. Each
# row was measured through both write paths. Applied types of None: whatever the type.
_TEXT_TYPES = frozenset({"text", "varchar"})
_CHARACTER_TYPES = _TEXT_TYPES | {"char", "bpchar"}
_INTEGER_TYPES = frozenset({"smallint", "int", "bigint"})
_DECIMAL_TYPES = frozenset({"decimal", "real", "double precision"})
_NUMERIC_WITH_SCALE = "numeric(p,s)"
_UNBOUNDED_BITS = "varbit without a length"
_OTHER_MONEY = "money in another form"
_MISREAD_MONEY = "money the connector cannot read"
_V62, _V63 = FULL_LOAD_FORM_MIN_PLUGIN_VERSION, SOURCE_TEXT_MIN_PLUGIN_VERSION
_ALTERED_FORMS = (
    ({"hstore"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V63), "jsonb"),
    ({"bit(1)"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V63), "smallint"),
    ({"varbit(1)", "varbit"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V63, _V63),
     ""),
    ({_UNBOUNDED_BITS}, _CHARACTER_TYPES, UNCARRYABLE_ROW_DEAD_LETTERS, (_V63, _V63), ""),
    ({"char"}, _TEXT_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V63), "char(n)"),
    ({"inet"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (None, _V63), "inet"),
    ({"bit(1)", "varbit(1)", "boolean"}, _DECIMAL_TYPES, UNCARRYABLE_ROW_DEAD_LETTERS,
     (_V62, _V62), "smallint"),
    ({"bit"}, _INTEGER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V62), "text"),
    ({"varbit"}, _INTEGER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V62), ""),
    ({"real"}, {"decimal"}, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V62), "real"),
    ({"double precision"}, {"decimal"}, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V62, _V62),
     "double precision"),
    ({"numeric"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V63, _V63),
     _NUMERIC_WITH_SCALE),
    ({"array"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V63, _V63), "jsonb"),
    ({"money"}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (_V63, _V63),
     "numeric(23,4)"),
    ({_OTHER_MONEY}, _CHARACTER_TYPES, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (None, None),
     "numeric(23,4)"),
    ({_MISREAD_MONEY}, None, UNCARRYABLE_CONNECTOR_STOPS, (None, None), ""),
    ({"timetz"}, _CHARACTER_TYPES | {"time"}, UNCARRYABLE_COLUMN_ARRIVES_WRONG, (None, None),
     "time with time zone"),
    ({"interval"}, {"time"}, UNCARRYABLE_ROW_DEAD_LETTERS, (_V63, _V63), "interval"),
)
# Judged as text with no applied type: what Schema Conversion makes of a bit string, and the
# usual choice for an hstore, which Aurora DSQL does not have.
_TEXT_BY_DEFAULT = frozenset({"hstore", "bit(1)", "varbit(1)", "varbit", _UNBOUNDED_BITS})
_BIT_VARYING = frozenset({"varbit(1)", "varbit", _UNBOUNDED_BITS})
_ALTERED_SOURCES = frozenset().union(*(row[0] for row in _ALTERED_FORMS))
_SPELLED_TYPES = {"decimal": "numeric", "int": "integer", "timetz": "time with time zone"}


def _source_form(column: ColumnDef) -> str:
    """``column``'s source type as :data:`_ALTERED_FORMS` names it, a domain's by its base type;
    ``""`` for a user-defined type. A numeric with a precision is ``numeric(p,s)``. An inet
    counts only through a domain: a plain one has a warning of its own (core.cdc
    ``inet_text_key_warning``). Money is judged by how the source prints it. Pure."""
    declared, kind = _judged_type(column)
    is_array, base, typmod = _catalog_discriminators(declared)
    if is_array:
        return "array"
    if kind in _USER_DEFINED_TYPE_KINDS:
        return ""
    if base == "varbit" and not 0 <= typmod <= _MAX_STORABLE_BIT_LENGTH:
        return _UNBOUNDED_BITS
    if base in ("bit", "varbit"):
        return f"{base}(1)" if typmod == 1 else base
    if base == "inet" and column.type_kind != "domain":
        return ""
    if base == "numeric":
        return "numeric" if typmod == -1 else "numeric(p,s)"
    if base in ("character", "bpchar"):
        return "char"
    if base == "money":
        return _money_form(column.money_text)
    # An extension's type is qualified when its schema is not on the search path.
    return "hstore" if base.rpartition(".")[2] == "hstore" else base


def _money_form(printed: Optional[str]) -> str:
    """The form of a money column whose source prints -1234.50 as ``printed`` (None: not read).
    The connector drops one character for the currency and every comma, and stops when the rest
    is no number, as with ``-1.234,50 €``. Pure."""
    if printed == "-$1,234.50":
        return "money"
    # 1,235 where the currency has no decimals.
    read = printed is None or re.fullmatch(r"[-(]?[^-(\d]-?1,?23(4\.50*|5)\)?", printed)
    return _OTHER_MONEY if read else _MISREAD_MONEY


def held_as_text(column: ColumnDef, target_type: Optional[str]) -> bool:
    """Whether Aurora DSQL holds ``column`` as text, varchar or char: by ``target_type`` (as
    the applied DDL or information_schema spells it), else by the default conversion. Pure."""
    target = target_type or ("text" if _source_form(column) in _TEXT_BY_DEFAULT else "")
    return target in _CHARACTER_TYPES or target in ("character varying", "character")


def can_be_sent_as_text(column: ColumnDef) -> bool:
    """Whether the source connector sends ``column`` as text when SourceTextColumns names it.
    An hstore counts only through a domain: the sink itself makes a plain one's text. Pure."""
    form = _source_form(column)
    return form in _BIT_VARYING | {"numeric", "array", "money"} or (
        form == "hstore" and column.type_kind == "domain"
    )


def set_aside_unless_text(column: ColumnDef) -> bool:
    """Whether the sink sets aside each insert and update with a value in this column that the
    source connector can send as text and does not: a bit varying without a length, an array it
    cannot write, such as bytea[], and a NOT NULL one that arrives as NULL, such as interval[]
    (a bit(n)[] stops the connector). Pure."""
    is_array, base, typmod = _catalog_discriminators(_judged_type(column)[0])
    reason = classify_uncarryable_cdc_column(
        is_array=is_array, base_type_name=base, element_typmod=typmod
    )
    return can_be_sent_as_text(column) and (
        reason == UNCARRYABLE_ROW_DEAD_LETTERS
        or (reason == UNCARRYABLE_COLUMN_ARRIVES_NULL
            and (not column.nullable or column.domain_not_null))
    )


def _judged_as_text(
    table: TableDef, applied_ddl: str = "", plugin_tier: str = SOURCE_TEXT_MIN_PLUGIN_VERSION
) -> "set[str]":
    """The columns that Aurora DSQL holds as text of which :func:`altered_columns_of`, and not
    the source type alone, says what CDC does: a bit varying without a length, and an array that
    the plugins of ``plugin_tier`` send as text. Pure."""
    from dsql_migrator.core.converter import parse_target_column_types

    forms = {_UNBOUNDED_BITS} | ({"array"} if _plugin_at_least(plugin_tier, _V63) else set())
    columns = [c for c in table.columns if _source_form(c) in forms]
    applied = parse_target_column_types(applied_ddl) if columns and applied_ddl else {}
    return {c.name for c in columns if held_as_text(c, applied.get(c.name))}


def _finds_row_by_key(table: TableDef, applied_ddl: str, plugin_tier: str) -> bool:
    """Whether the source connector of ``plugin_tier`` finds a row again by a primary key by which
    only an older one never does (``UnchangedLargeValueColumn.needs_newer_plugin``): it does,
    unless a bit varying column of the key is not held as text on Aurora DSQL, and so not sent
    as text. Pure."""
    from dsql_migrator.core.converter import parse_target_column_types

    applied = parse_target_column_types(applied_ddl) if applied_ddl else {}
    return _plugin_at_least(plugin_tier, _V63) and all(
        held_as_text(column, applied.get(column.name)) for column in table.columns
        if column.name in table.primary_key and _source_form(column) in _BIT_VARYING
    )


def altered_columns_of(
    table: TableDef, applied_ddl: str = "", *, plugin_tier: str = SOURCE_TEXT_MIN_PLUGIN_VERSION
) -> "list[UncarryableCdcColumn]":
    """The columns of ``table`` whose value CDC stores in another form than Full Load, or
    dead-letters, because of their type on Aurora DSQL (:data:`_ALTERED_FORMS`): the one
    ``applied_ddl`` gives, else the default conversion's. ``plugin_tier`` (core.cdc
    ``plugin_value_tier``) is of the plugins CDC runs, or will run. A generated column is never
    sent. Pure; the DDL is read only for a table with such a source type."""
    from dsql_migrator.core.converter import parse_target_column_types
    from dsql_migrator.core.validation_sql import _checksum_omits_column

    forms = [
        (column, form) for column in table.columns
        if not column.generated and (form := _source_form(column)) in _ALTERED_SOURCES
    ]
    applied = parse_target_column_types(applied_ddl) if forms and applied_ddl else {}
    found: list[UncarryableCdcColumn] = []
    for column, form in forms:
        target = applied.get(column.name) or ("text" if form in _TEXT_BY_DEFAULT else "")
        for sources, targets, reason, fixed_since, instead in _ALTERED_FORMS:
            if form not in sources or (targets is not None and target not in targets):
                continue
            since = fixed_since[column.type_kind == "domain"]
            if since is not None and _plugin_at_least(plugin_tier, since):
                break
            found.append(
                UncarryableCdcColumn(
                    column=column.name,
                    declared_type=column.mysql_type,
                    reason=reason,
                    nullable=False if column.not_null_not_valid else column.nullable,
                    target_nullable=True if column.not_null_not_valid else None,
                    target_type=_SPELLED_TYPES.get(target, target) if targets else "",
                    needs_newer_plugin=since is not None,
                    same_type=instead,
                    unchecked=_checksum_omits_column(
                        column.model_copy(update={"target_type": target}), True
                    ),
                    two_decimals=form == _MISREAD_MONEY
                    and bool(re.search(r"[.,]50(?!\d)", column.money_text or "")),
                )
            )
            break
    return found


@dataclass(frozen=True)
class UncarryableCdcColumn:
    """One column of one table that PostgreSQL CDC cannot carry, and why.

    ``declared_type`` is the source's own ``format_type`` spelling (e.g. ``time with time
    zone[]``, or a domain's own name), so the prerequisite row can NAME the column and its
    type instead of describing a category. ``reason`` is one of the ``UNCARRYABLE_*`` codes.
    """

    column: str
    declared_type: str
    reason: str
    # NOT NULL on the source (and so on the target): a column left out of the change event
    # then has every insert and update refused (23502), not landed NULL. None: not read.
    nullable: Optional[bool] = None
    # The column stays IN the change event as a field Debezium failed to convert (a
    # bit(n)[], whatever its declared name -- a domain over one included). None: judged
    # from ``declared_type``.
    in_event: Optional[bool] = None
    # The TARGET column's NULL rule where it differs from the source's: a PostgreSQL 18 NOT
    # NULL added NOT VALID is NOT NULL on the source (Debezium marks the field required) but
    # the column is created without NOT NULL on Aurora DSQL (G167). None: as ``nullable``.
    target_nullable: Optional[bool] = None
    # The column's type in the applied DDL is still a PostgreSQL domain that is NOT NULL, or
    # is built on one that is (as the exclusion rule B5 judges it): the domain refuses the
    # NULL CDC writes, whatever ``nullable`` (one level, Debezium's view) and
    # ``target_nullable`` say. False with no applied DDL: Aurora DSQL cannot create a domain
    # over any type CDC cannot carry, so Schema Conversion's domain note asks for another
    # type, and the column then has the NOT NULL it writes one level deep (``nullable``).
    domain_not_null: bool = False
    # Set by altered_columns_of, for a column whose type on Aurora DSQL is what makes CDC store
    # another value than Full Load: that type, whether CDC infrastructure deployed with this
    # version would store the same, a type that is the same on both paths ("": none), and
    # whether the CHECKSUM leaves the column out.
    target_type: str = ""
    needs_newer_plugin: bool = False
    same_type: str = ""
    unchecked: bool = False
    # Money that the connector cannot read, of a currency with two decimals. PostgreSQL stores
    # the smallest unit, and lc_monetary C has two: 1,235 of another currency would read 12.35.
    two_decimals: bool = False


# How many rows of a table are read to find a large value in a NOT NULL column.
LARGE_VALUE_SAMPLE_ROWS = 1000


@dataclass(frozen=True)
class UnchangedLargeValueColumn:
    """A column of a table with out-of-line values whose value CDC loses when an UPDATE
    leaves it unchanged (:func:`loses_unchanged_large_value`)."""

    column: str
    declared_type: str
    nullable: bool = True
    # The sink leaves the column out (:func:`left_out_when_unchanged`), where another arrives
    # NULL.
    left_out: bool = False
    # For a NOT NULL column, and one that the connector fails to look up: whether one of the rows
    # read keeps its value outside the row. None: not looked for, or not read.
    stored: Optional[bool] = None
    # Not lost with a connector that finds the row by its key (:func:`_finds_row_by_key`).
    needs_newer_plugin: bool = False
    # For an array: lost also when the connector sends it as text, because it cannot find the
    # row again. Any other such array it reads again if it finds the row by its key.
    lost_as_text: bool = False

    @property
    def stops_connector(self) -> bool:
        """The change has NULL for a required field."""
        return not self.nullable and not self.left_out

    @property
    def refused(self) -> bool:
        """Aurora DSQL refuses the UPDATE, which leaves out a NOT NULL column."""
        return not self.nullable and self.left_out

    @property
    def none_found(self) -> bool:
        """Such a column in which the rows read hold no such value: a small one is always sent."""
        return self.refused and self.stored is False

    @property
    def lost_on_key_change(self) -> bool:
        """The row keeps the value; a new row, which an UPDATE of the key makes, has NULL."""
        return self.nullable and self.left_out


@dataclass(frozen=True)
class PostgresCdcFacts:
    """Read-only source facts for the PostgreSQL CDC prerequisite checks.

    Every field is best-effort: ``None`` means the probe could not read it (e.g.
    insufficient privilege), which the checks treat as "unknown" (a non-blocking INFO)
    rather than a false failure. ``replica_identity`` maps a qualified ``schema.table``
    to its ``pg_class.relreplident`` code.
    """

    wal_level: Optional[str] = None
    # Tri-state, NOT plain bools: these three used to default to ``False``, which for
    # ``is_in_recovery`` meant an unreadable source produced a confidently green
    # "Source accepts writes (pg_is_in_recovery=false)" on a REQUIRED check -- a
    # fail-OPEN on the one fact that decides whether a slot can exist at all. ``None``
    # now means "not read", which the checks surface as a non-blocking INFO instead of
    # asserting a fact nobody verified.
    is_superuser: Optional[bool] = None
    has_replication_role: Optional[bool] = None
    max_replication_slots: Optional[int] = None
    used_replication_slots: Optional[int] = None
    max_wal_senders: Optional[int] = None
    # ``None`` when the connection cannot see OTHER backends' ``backend_type``: a
    # non-superuser outside ``pg_monitor`` gets its own row only, so counting walsenders
    # silently returned 0 and the exhaustion WARN could never fire -- dead in exactly the
    # least-privilege setup the tool recommends. Unknown is reported as unknown.
    used_wal_senders: Optional[int] = None
    is_in_recovery: Optional[bool] = None
    replica_identity: Mapping[str, str] = field(default_factory=dict)
    # Per-table replicability facts, all keyed by the same qualified ``schema.table``.
    #
    # ``leaf_replica_identity`` maps a PARTITIONED parent to ``{leaf qname: relreplident}``.
    # This is not redundant with ``replica_identity``: the tool migrates the parent (the
    # children are dropped from the inventory by ``_pg_apply_partitioning``), but a
    # publication on a parent expands to the LEAVES and PostgreSQL enforces and logs the
    # LEAF's identity -- so ``ALTER TABLE <parent> REPLICA IDENTITY FULL`` leaves every
    # leaf untouched and a leaf with 'nothing' makes UPDATE/DELETE on the parent ERROR.
    leaf_replica_identity: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    # For ``relreplident='i'``: whether a live ``pg_index.indisreplident`` index still
    # backs it. PostgreSQL does NOT reset ``relreplident`` when that index is dropped, so
    # the table keeps reporting 'i' while behaving exactly like 'nothing'.
    identity_index_valid: Mapping[str, bool] = field(default_factory=dict)
    # For ``relreplident='i'``: whether that index is the PRIMARY KEY. When it is not, the
    # UPDATE/DELETE before-image carries only the index's columns, so a primary-key column
    # outside that index is not carried. (Offline-proven against the shipped Debezium 2.7.4
    # jar: its key generator fills an absent NOT NULL key column with a placeholder -- 0, ''
    # or the column's DEFAULT -- not NULL, so the change addresses a row that is not there.)
    identity_index_is_primary: Mapping[str, bool] = field(default_factory=dict)
    # ``relpersistence='u'``: an UNLOGGED table cannot be published at all.
    unlogged: Mapping[str, bool] = field(default_factory=dict)
    # Per selected table, the columns CDC cannot carry (see
    # :func:`classify_uncarryable_cdc_column`). ``None`` -- NOT an empty dict -- means the
    # catalog read failed, because the two are different answers: an absent/empty entry
    # means "read, nothing offending" (PASS) while None means "unknown" and must degrade
    # to a non-blocking INFO. The same tri-state discipline as the fields above: a defaulted
    # {} would assert a clean bill of health nobody verified, and this is the only check
    # that looks at column types at all, so nothing else would contradict it.
    cdc_uncarryable_columns: Optional[Mapping[str, Sequence[UncarryableCdcColumn]]] = None
    # Per selected table that holds out-of-line values and is not on REPLICA IDENTITY FULL
    # (each partition, for a partitioned one), the columns whose value CDC loses when an UPDATE
    # leaves it unchanged. ``None``: not read. It then adds nothing to the report: a catalog
    # that cannot be read has its INFO row from the field above.
    unchanged_large_values: Optional[
        Mapping[str, Sequence[UnchangedLargeValueColumn]]
    ] = None
    # Whether the source user can CREATE a publication: CREATE on the database AND
    # ownership of every table to be published. ``tables_not_owned`` names the offenders
    # so the remediation is actionable rather than "permission denied".
    has_database_create: Optional[bool] = None
    tables_not_owned: Sequence[str] = field(default_factory=tuple)
    # ``max_slot_wal_keep_size`` in MEGABYTES (PG13+). ``-1`` means unlimited: the server
    # never discards WAL a slot still needs. Any other value caps that retention, so a
    # slow Full Load can outlive the slot's WAL and invalidate it.
    max_slot_wal_keep_size_mb: Optional[int] = None
    # Do CDC's objects EXIST? Only read when the run must FIND them (a CDC-only start);
    # ``None`` means not read, never a defaulted bool -- the same tri-state discipline as
    # the facts above, and for the same reason: a defaulted False here would assert an
    # absence nobody verified and block the deploy on it.
    publication_present: Optional[bool] = None
    publication_publishes_all_dml: Optional[bool] = None
    slot_present_any_database: Optional[bool] = None
    slot_usable: Optional[bool] = None
    publication_tables: Sequence[str] = field(default_factory=tuple)
    # The names actually checked, so the row can name them and a stack rename cannot make
    # the row silently describe a different object than the connector will use.
    checked_publication_name: str = ""
    checked_slot_name: str = ""
    # G20: per selected table, why publishing it would make its UPDATE/DELETE fail on the
    # source -- the value-free phrase of ``cdc_pg_slot.replica_identity_problem``, graded
    # from the live catalog by the SAME rule the Full Load's provisioning and the one-table
    # ADD refuse on (a valid immediate primary key behind DEFAULT, a valid unique identity
    # index behind USING INDEX, every partition of a partitioned table) -- or ``None`` for
    # a table that is fine. ``None`` for the whole map means not read (a failed read, or
    # facts built without it): grading then falls back to the relreplident code alone, as
    # before. A table absent from a provided map was not found as a plain or partitioned
    # table, and is graded by its code too.
    replica_identity_problems: Optional[Mapping[str, Optional[str]]] = None
    # G25, from the same read: per table with a problem, the fix for THAT cause
    # (``cdc_pg_slot.replica_identity_remedy``, with the exact quoted statement where FULL is
    # it), so this check, the Full Load's refusal and its per-table row name the same fix.
    # ``None`` when not read; a table missing from it gets the general advice.
    replica_identity_remedies: Optional[Mapping[str, str]] = None
    # G25: the tables on which PostgreSQL 18+ refuses UPDATE/DELETE under a published
    # REPLICA IDENTITY FULL -- they have a generated column, which CDC's publication does not
    # publish -- so no remedy here may offer FULL for them. Absent means not refused or not
    # read (PostgreSQL 13-17 never refuse it).
    full_identity_refused: Mapping[str, bool] = field(default_factory=dict)
    # G25: per selected plain table with inheritance (INHERITS) child tables, ``(child count,
    # first child names)`` (``cdc_pg_slot.read_inheritance_children``). ``None`` when not
    # read; a table missing from a read map has none.
    inheritance_children: Optional[Mapping[str, tuple]] = None


def check_wal_level_logical(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """PASS when ``wal_level=logical`` -- required for pgoutput logical replication."""
    known = facts.wal_level is not None
    ok = (facts.wal_level or "").strip().lower() == "logical"
    if not known:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.WAL_LEVEL_LOGICAL,
            title="Source wal_level is 'logical'",
            status=PrerequisiteStatus.INFO,
            required=False,
            detail="Could not read wal_level on the source.",
            remediation=(
                "Verify wal_level=logical on the source (the connection lacked the "
                "privilege to read it)."
            ),
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.WAL_LEVEL_LOGICAL,
        title="Source wal_level is 'logical'",
        status=PrerequisiteStatus.PASS if ok else PrerequisiteStatus.FAIL,
        required=True,
        detail=(
            "wal_level=logical."
            if ok
            else f"wal_level is '{facts.wal_level}', not 'logical'."
        ),
        remediation=""
        if ok
        else (
            "Enable logical replication on the source and reboot. On RDS/Aurora set "
            "the parameter-group value rds.logical_replication=1 (a static parameter "
            "-- it requires a reboot); on self-managed PostgreSQL set wal_level=logical "
            "and restart."
        ),
    )


def check_replication_role(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """PASS when the source user can create a logical replication slot.

    That needs the REPLICATION role attribute or, on RDS/Aurora (where the attribute
    cannot be granted), membership in the ``rds_replication`` role; a superuser has it
    implicitly. Not the community REPLICATION *privilege* -- RDS blocks that.
    """
    if facts.is_superuser is None and facts.has_replication_role is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICATION_ROLE,
            title="Source user can create a replication slot",
            status=PrerequisiteStatus.INFO,
            required=False,
            detail="Could not read the source user's replication rights.",
            remediation=(
                "Confirm the source user has replication rights (rds_replication "
                "membership on RDS/Aurora, the REPLICATION attribute on self-managed)."
            ),
        )
    ok = bool(facts.is_superuser) or bool(facts.has_replication_role)
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.REPLICATION_ROLE,
        title="Source user can create a replication slot",
        status=PrerequisiteStatus.PASS if ok else PrerequisiteStatus.FAIL,
        required=True,
        detail="Replication role present."
        if ok
        else "The source user lacks the REPLICATION role / rds_replication membership.",
        remediation=""
        if ok
        else (
            "Grant the source user replication rights: on RDS/Aurora "
            "GRANT rds_replication TO <user>; on self-managed PostgreSQL "
            "ALTER ROLE <user> WITH REPLICATION. Prefer a dedicated least-privilege "
            "user over an admin account."
        ),
    )


def check_replication_slot_headroom(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """WARN (non-blocking) when there is no room for another logical slot / WAL sender.

    A new slot needs a free ``max_replication_slots`` entry AND a free ``max_wal_senders``
    (the connector's walsender). A source whose OTHER replication (read replicas, other
    CDC) has consumed the wal_sender pool has slot room but no sender room, so the connector
    would fail to attach at Start with a confusing "all replication slots are in use"-style
    error -- catch it here (WARN) instead. Unknown counts (unreadable) are a non-blocking
    INFO.
    """
    walsenders_full = (
        facts.used_wal_senders is not None
        and facts.max_wal_senders is not None
        and facts.used_wal_senders >= facts.max_wal_senders
    )
    if facts.max_replication_slots is None or facts.used_replication_slots is None:
        status = PrerequisiteStatus.INFO
        detail = "Could not read replication-slot capacity on the source."
    elif facts.max_replication_slots < 1 or (
        facts.max_wal_senders is not None and facts.max_wal_senders < 1
    ):
        # A CONFIGURED zero is categorically different from a full pool: nothing can be
        # freed, so no CDC slot can ever be created on this source, and the remediation
        # ("drop an unused slot") cannot work. Logical replication is switched off outright
        # -- and because the Full Load takes the snapshot through the same slot, the run
        # cannot even start. Blocking, with a remediation that says so.
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICATION_SLOTS,
            title="Source has replication-slot headroom",
            status=PrerequisiteStatus.FAIL,
            required=True,
            detail=(
                f"max_replication_slots={facts.max_replication_slots}, "
                f"max_wal_senders={facts.max_wal_senders}: replication is disabled on "
                "this source, so no CDC slot can be created at all."
            ),
            remediation=(
                "Raise max_replication_slots and max_wal_senders above 0 on the source "
                "(both are static parameters -- a reboot is required on RDS/Aurora). "
                "Nothing can be freed to make room: at zero the setting itself forbids "
                "every replication slot, so the Full Load + CDC run cannot begin."
            ),
        )
    elif (
        facts.used_replication_slots >= facts.max_replication_slots
        or (facts.max_wal_senders is not None and facts.max_wal_senders < 1)
        or walsenders_full
    ):
        status = PrerequisiteStatus.WARN
        senders = (
            f"{facts.used_wal_senders}/{facts.max_wal_senders}"
            if facts.used_wal_senders is not None
            else str(facts.max_wal_senders)
        )
        detail = (
            f"{facts.used_replication_slots}/{facts.max_replication_slots} replication "
            f"slots in use (wal_senders={senders}); no headroom for a new CDC slot/sender."
        )
    else:
        status = PrerequisiteStatus.PASS
        detail = (
            f"{facts.used_replication_slots}/{facts.max_replication_slots} slots in use "
            f"(max_wal_senders={facts.max_wal_senders})."
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.REPLICATION_SLOTS,
        title="Source has replication-slot headroom",
        status=status,
        required=False,  # non-blocking: a stale slot can be freed
        detail=detail,
        remediation=""
        if status in (PrerequisiteStatus.PASS, PrerequisiteStatus.INFO)
        else (
            "Free or raise max_replication_slots / max_wal_senders on the source "
            "(both are static parameters and need a reboot on RDS/Aurora), or drop an "
            "unused replication slot, so CDC can create its slot."
        ),
    )


def check_source_is_writer(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """PASS when the source is a writer (not a standby): a standby cannot host a slot.

    An UNREADABLE ``pg_is_in_recovery()`` is a non-blocking INFO, not a PASS. It used to
    default to ``False``, so a source whose probe failed produced a confidently green
    "Source accepts writes (pg_is_in_recovery=false)" on a REQUIRED check -- asserting a
    specific catalog value nobody had read, and failing OPEN on the one fact that decides
    whether a replication slot can exist at all.
    """
    if facts.is_in_recovery is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.SOURCE_IS_WRITER,
            title="Source is a writer (not a standby)",
            status=PrerequisiteStatus.INFO,
            required=False,
            detail="Could not read whether the source is a standby.",
            remediation=(
                "Confirm the connection points at the cluster WRITER endpoint: a standby "
                "cannot create the logical replication slot CDC needs."
            ),
        )
    ok = not facts.is_in_recovery
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.SOURCE_IS_WRITER,
        title="Source is a writer (not a standby)",
        status=PrerequisiteStatus.PASS if ok else PrerequisiteStatus.FAIL,
        required=True,
        detail="Source accepts writes (pg_is_in_recovery=false)."
        if ok
        else "Source is a read replica / standby (pg_is_in_recovery=true).",
        remediation=""
        if ok
        else (
            "Point CDC at the writer (primary) instance: a standby cannot create a "
            "logical replication slot. Use the cluster writer endpoint, not a reader."
        ),
    )


def check_replica_identity(
    table: TableDef, facts: PostgresCdcFacts
) -> PrerequisiteResult:
    """PASS when ``table`` has a REPLICA IDENTITY usable for UPDATE/DELETE replication.

    'n' (nothing) -- on the table or on one of its partitions -- makes an UPDATE or DELETE
    on it ERROR on the publisher, and so does an 'i' whose index is gone. Beyond the code,
    the table is graded from the source's live catalog by the rule the Full Load's
    provisioning refuses on before any write (``facts.replica_identity_problems``, G20):
    'd' needs a valid primary key that is not DEFERRABLE -- PostgreSQL keeps 'd' when the
    key is dropped, and the Step 1 inventory ``check_table_primary_key`` reads can predate
    that -- 'i' a valid unique identity index, and a partitioned table a usable identity on
    every partition. Any of those is a required FAIL, whose remedy is the one for its cause
    (``facts.replica_identity_remedies``, G25). When that grading was not read, the
    code alone decides, as before ('d'/'f'/'i' PASS). An identity index that is not the
    primary key is a WARN; an unknown/unreadable identity is a non-blocking INFO (the
    connector, and the Full Load's own fail-closed check, remain the final authority).
    A printed statement quotes the table's name; no remedy offers FULL for a table
    PostgreSQL 18 refuses it on (``facts.full_identity_refused``).
    """
    identity = facts.replica_identity.get(table.name)
    quoted = _quoted(table.name)
    full_refused = bool(facts.full_identity_refused.get(table.name))
    if identity is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICA_IDENTITY,
            title="Table has a usable REPLICA IDENTITY",
            status=PrerequisiteStatus.INFO,
            required=False,
            target=table.name,
            detail="Could not read the table's REPLICA IDENTITY.",
        )

    def _fail(detail: str, remediation: str) -> PrerequisiteResult:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICA_IDENTITY,
            title="Table has a usable REPLICA IDENTITY",
            status=PrerequisiteStatus.FAIL,
            required=True,
            target=table.name,
            detail=detail,
            remediation=remediation,
        )

    # A PARTITIONED parent is what the migration selects (``_pg_apply_partitioning``
    # drops the children), but a publication on a parent expands to the LEAVES and
    # PostgreSQL enforces and logs the LEAF's identity. Live-verified: with the parent set
    # to REPLICA IDENTITY FULL and one leaf set to NOTHING, an UPDATE through the parent
    # still fails -- 'cannot update table "<leaf>" because it does not have a replica
    # identity and publishes updates'. So the parent's own code says nothing about whether
    # the table is replicable, and ALTER TABLE on the parent does not fix a leaf.
    unusable_leaves = sorted(
        leaf
        for leaf, code in (facts.leaf_replica_identity.get(table.name) or {}).items()
        if code not in _USABLE_REPLICA_IDENTITY
    )
    if unusable_leaves:
        shown = ", ".join(unusable_leaves[:5])
        more = (
            f" (and {len(unusable_leaves) - 5} more)" if len(unusable_leaves) > 5 else ""
        )
        return _fail(
            f"{len(unusable_leaves)} partition(s) of {table.name} have REPLICA IDENTITY "
            f"'nothing': {shown}{more}. PostgreSQL enforces the PARTITION's identity, "
            "so UPDATE/DELETE through the parent would fail on the publisher.",
            "Set the identity on each PARTITION, not the parent -- ALTER TABLE on the "
            "parent does not propagate to existing partitions. For each one run "
            + (
                "ALTER TABLE <partition> REPLICA IDENTITY DEFAULT with a primary key that "
                "is not DEFERRABLE (on PostgreSQL 18, FULL fails every UPDATE and DELETE "
                "of a published table with generated columns)"
                if full_refused
                else "ALTER TABLE <partition> REPLICA IDENTITY FULL (or DEFAULT if it has "
                "a primary key)"
            )
            + ", and set it on new partitions as they are created.",
        )

    if identity not in _USABLE_REPLICA_IDENTITY:
        # PostgreSQL 18's generated-column rule is checked on the table an UPDATE/DELETE
        # runs on: a partitioned parent's own identity never is (its partitions' are, and
        # they are graded above), so FULL on the parent stays a fix (G25).
        partitioned = table.partitioned or table.name in facts.leaf_replica_identity
        return _fail(
            "REPLICA IDENTITY is 'nothing' -- UPDATE/DELETE would fail on the publisher.",
            f"Give {table.name} a primary key that is not DEFERRABLE and run ALTER TABLE "
            f"{quoted} REPLICA IDENTITY DEFAULT: on PostgreSQL 18, FULL fails every UPDATE "
            "and DELETE of a published table with generated columns."
            if full_refused and not partitioned
            else f"Set a REPLICA IDENTITY on {table.name}: with a primary key the default is "
            f"enough; otherwise run ALTER TABLE {quoted} REPLICA IDENTITY FULL so Debezium "
            "can replicate UPDATE/DELETE.",
        )

    if identity == "i":
        # PostgreSQL does NOT reset relreplident when the index backing
        # REPLICA IDENTITY USING INDEX is dropped (live-verified on PG 16): the column
        # stays 'i' while the table behaves exactly like 'nothing', so accepting 'i' by
        # code alone graded a table PASS whose every UPDATE/DELETE the source then
        # refuses. ``pg_index.indisreplident`` is the authoritative signal.
        if facts.identity_index_valid.get(table.name) is False:
            return _fail(
                "REPLICA IDENTITY is 'index' but no valid index backs it (the designated "
                "index was dropped), so the table behaves as 'nothing' and UPDATE/DELETE "
                "would fail on the publisher.",
                f"Re-point the identity on {table.name}: recreate the unique index and "
                f"run ALTER TABLE {quoted} REPLICA IDENTITY USING INDEX <index>, or use "
                "REPLICA IDENTITY DEFAULT (primary key)"
                + ("." if full_refused else " / FULL."),
            )

    # G20: the live-catalog grading the Full Load's provisioning refuses on before any
    # write -- the same rule, so the operator learns it here, before the load. It stays
    # AHEAD of the non-PK index WARN below (do not merge the two 'i' blocks): a partitioned
    # parent can have a valid non-PK identity index while a partition has no usable key.
    problems = facts.replica_identity_problems
    problem = problems.get(table.name) if problems is not None else None
    if problem:
        # Lazy: cdc_pg_slot imports source_dialect, which imports this module.
        from dsql_migrator.core.cdc_pg_slot import (
            INDEX_GONE_PROBLEM,
            NO_PRIMARY_KEY_PROBLEM,
        )

        remedy = (facts.replica_identity_remedies or {}).get(table.name)
        # Only a key or index that is GONE leaves its setting behind; a DEFERRABLE key, a
        # generated column or a partition is there to see (G25).
        kept = (
            " PostgreSQL keeps the REPLICA IDENTITY setting when the key or index behind "
            "it is dropped."
            if problem in (NO_PRIMARY_KEY_PROBLEM, INDEX_GONE_PROBLEM)
            else ""
        )
        return _fail(
            f"{table.name} has no usable REPLICA IDENTITY on the source ({problem}), so "
            "once it is in CDC's publication every UPDATE and DELETE on it would fail "
            f"there.{kept}",
            f"To fix {table.name}, {remedy}, then re-run the prerequisite checks."
            if remedy
            else f"Give {table.name} a valid primary key that is not DEFERRABLE, or run "
            f"ALTER TABLE {quoted} REPLICA IDENTITY FULL (on a partitioned table, on each "
            "partition: ALTER TABLE on the parent does not reach existing partitions), "
            "then re-run the prerequisite checks.",
        )

    if identity == "i":
        # A non-PK identity index publishes only ITS columns in the before-image, so a
        # primary-key column outside that index is not carried for UPDATE/DELETE (Debezium
        # fills an absent NOT NULL key column with a placeholder -- 0, '' or its DEFAULT --
        # offline-proven against the shipped jar, not NULL). Non-blocking (the load itself
        # is fine and the user may have keyed the sink differently), but it is a real
        # change-replication risk, so WARN rather than a silent PASS.
        if facts.identity_index_is_primary.get(table.name) is False:
            return PrerequisiteResult(
                check_id=PrerequisiteCheckId.REPLICA_IDENTITY,
                title="Table has a usable REPLICA IDENTITY",
                status=PrerequisiteStatus.WARN,
                required=False,
                target=table.name,
                detail=(
                    "REPLICA IDENTITY is an index that is NOT the primary key, so an "
                    "UPDATE/DELETE before-image carries only that index's columns: a "
                    "primary-key column outside it is not carried, and the change cannot "
                    "locate its row on the target."
                ),
                remediation=(
                    f"Prefer ALTER TABLE {quoted} REPLICA IDENTITY DEFAULT (the primary "
                    f"key){'' if full_refused else ' or FULL'}, so every replicated change "
                    "carries the key Aurora DSQL needs."
                ),
            )

    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.REPLICA_IDENTITY,
        title="Table has a usable REPLICA IDENTITY",
        status=PrerequisiteStatus.PASS,
        required=True,
        target=table.name,
        detail="REPLICA IDENTITY is set for change replication.",
    )


def check_replica_identity_covers_key(
    table: TableDef,
    facts: PostgresCdcFacts,
    key_columns: Sequence[str],
) -> Optional[PrerequisiteResult]:
    """Can the before-image supply every column the CDC record is KEYED on?

    A different question from :func:`check_replica_identity`, with a different remedy, so it
    is a separate check (the precedent this repo already set for PUBLICATION_PRIVILEGE vs
    CDC_REPLICATION_OBJECTS). That one asks "is an identity set at all" and accepts 'd';
    this one asks whether 'd' is ENOUGH -- and for a re-keyed table it is not.

    **The failure it exists to stop is silent.** When Schema Conversion's per-table
    "Composite key" option prepends a high-cardinality column to the target primary key (a
    DSQL hot-partition remedy), a DELETE must carry that column to find its row. Under
    ``REPLICA IDENTITY DEFAULT`` PostgreSQL limits the UPDATE/DELETE before-image to the
    SOURCE primary key, so the prepended column is ABSENT from a DELETE, and on a record keyed
    on the composite key (``message.key.columns``) the delete does not remove its row on
    Aurora DSQL -- no error, no dead-letter, no log. Live-observed on Aurora PostgreSQL 17.7:
    one deleted order stayed on the target while its child rows (no re-key, so keyed on the
    source PK) deleted correctly.

    How it is lost is not the sink's NULL-key guard: Debezium's key generator converts the
    absent column with no null check, and for a NOT NULL column (a composite key's leading
    column always is) yields a placeholder -- 0, '' or the column's DEFAULT -- so the record
    key is non-NULL and addresses a row that is not there (or, when the key omits part of the
    source primary key, possibly a different row). Live-confirmed on PostgreSQL 17
    (2026-10-03): the DELETE reached the sink keyed ``{lead: 7, id: 2}`` -- 7 the column
    DEFAULT, for a row whose lead was 5 -- matched 0 rows, and nothing was dead-lettered.
    Since G15, CDC infrastructure with sink plugin v51 or later keys such a table on its SOURCE
    primary key and deletes by it once Aurora DSQL's unique index on it is valid; an UPDATE that
    changes only the added column (it arrives with no old image) then replaces the row holding
    that key. FULL is still required: until that index is valid and on infrastructure deployed
    by an earlier version a weak identity still loses the change (such an UPDATE is
    dead-lettered, the old row kept). INSERTs and other UPDATEs are not affected -- their
    after-image carries every column.

    The tool DOES widen the identity itself (``cdc_pg_slot.set_replica_identity_full``), but
    only on the path where the Full Load provisions the replication slot. A Full-load-only
    run continued to CDC, a CDC-only start, an identity reset after provisioning, and a
    PARTITIONED table (``ALTER TABLE`` on the parent does not reach existing partitions,
    while PostgreSQL logs the LEAF's identity) all reach streaming with the identity still
    DEFAULT. This check verifies the source's actual catalog instead of trusting that the
    widening ran, so every route is covered by the same gate -- and the CDC monitor re-reads
    the same catalog facts while CDC runs and grades them with the SAME rule
    (:func:`replica_identity_covers_key_result`), so an identity dropped after Start holds
    Cut over.

    Returns ``None`` when there is nothing to grade: no re-key for this table, or the key
    adds nothing beyond the source primary key (a pure reorder). Pure.
    """
    weak_leaves = sorted(
        leaf
        for leaf, code in (facts.leaf_replica_identity.get(table.name) or {}).items()
        if code != "f"
    )
    return replica_identity_covers_key_result(
        table,
        key_columns,
        identity=facts.replica_identity.get(table.name),
        weak_partition_names=weak_leaves,
        weak_partition_count=len(weak_leaves),
        full_refused=bool(facts.full_identity_refused.get(table.name)),
    )


def replica_identity_covers_key_result(
    table: TableDef,
    key_columns: Sequence[str],
    *,
    identity: Optional[str],
    weak_partition_names: Sequence[str],
    weak_partition_count: int,
    full_refused: bool = False,
) -> Optional[PrerequisiteResult]:
    """The REPLICA_IDENTITY_COVERS_KEY rule on explicit catalog facts. Pure.

    Shared by the Start prerequisite (:func:`check_replica_identity_covers_key`) and the CDC
    monitor's runtime re-check (``cdc_pg_slot.grade_rekeyed_replica_identity``), so a state
    that passes Start can never raise the runtime finding and the reverse. In order: ``None``
    when the key adds nothing beyond ``table.primary_key``; INFO when ``identity`` is unknown;
    FAIL when any partition is not FULL (``weak_partition_count``; at most five of
    ``weak_partition_names`` are named); PASS on 'f'; FAIL on 'd', 'n' and 'i'.
    ``full_refused`` (PostgreSQL 18, a generated column: a published FULL refuses every
    UPDATE/DELETE) makes 'f' a FAIL too, and every FAIL's remedy removing the re-key (G25).
    """
    extra = [c for c in (key_columns or []) if c not in set(table.primary_key or ())]
    if not extra:
        return None
    title = "Re-keyed table's before-image carries its composite key"
    key_desc = ", ".join(key_columns)
    missing = ", ".join(extra)
    if identity is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICA_IDENTITY_COVERS_KEY,
            title=title,
            status=PrerequisiteStatus.INFO,
            required=False,
            target=table.name,
            detail=(
                "Could not read the table's REPLICA IDENTITY, so it is unknown whether a "
                f"DELETE would carry {missing}."
            ),
        )

    # FULL is no remedy when PostgreSQL 18 refuses it: published, it fails the table's every
    # UPDATE/DELETE -- so every FAIL then says to remove the re-key instead (G25).
    keep_source_pk = (
        f"Set {table.name} back to \"Keep source PK\" in Schema Conversion, which removes "
        "the re-key and the need for REPLICA IDENTITY FULL: on PostgreSQL 18, FULL fails "
        "every UPDATE and DELETE of a published table with generated columns, and DEFAULT "
        "does not carry the composite key."
    )

    def _fail(detail: str, remediation: str) -> PrerequisiteResult:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICA_IDENTITY_COVERS_KEY,
            title=title,
            status=PrerequisiteStatus.FAIL,
            required=True,
            target=table.name,
            detail=detail,
            remediation=keep_source_pk if full_refused else remediation,
        )

    # PARTITIONS FIRST, and they are graded even when the parent itself is FULL: PostgreSQL
    # enforces and logs the LEAF's identity, and ALTER TABLE on a parent does not propagate
    # to existing partitions (live-verified elsewhere in this module). So a re-keyed
    # partitioned table whose parent the tool widened still loses deletes on every leaf.
    count = max(int(weak_partition_count or 0), 0)
    if count:
        names = list(weak_partition_names or ())[:5]
        shown = ", ".join(names)
        more = f" (and {count - len(names)} more)" if count > len(names) else ""
        return _fail(
            f"The Aurora DSQL primary key of {table.name} is ({key_desc}), which adds "
            f"{missing} beyond the source primary key, but {count} partition(s) are not "
            f"REPLICA IDENTITY FULL: {shown}{more}. PostgreSQL logs the PARTITION's "
            f"identity, so a DELETE would not carry {missing} and can miss its row on "
            "Aurora DSQL with no error.",
            "Run ALTER TABLE <partition> REPLICA IDENTITY FULL on each PARTITION (the "
            "parent does not propagate to existing partitions), and set it on new "
            "partitions as they are created. Keep them FULL for the whole run: while CDC "
            "runs the tool re-checks it and holds Cut over if it drops.",
        )

    if identity == "f" and full_refused:
        # FULL carries the key, but on PostgreSQL 18 it is the very identity that fails
        # the table's UPDATE/DELETE once published (the REPLICA_IDENTITY check refuses it
        # too), and the identity it then needs, DEFAULT, does not carry the key (G25).
        return _fail(
            f"REPLICA IDENTITY FULL carries {missing}, but {table.name} has generated "
            "columns: on PostgreSQL 18 a published FULL table with generated columns fails "
            f"every UPDATE and DELETE on the source, and DEFAULT does not carry {missing}.",
            keep_source_pk,
        )

    if identity == "f":
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.REPLICA_IDENTITY_COVERS_KEY,
            title=title,
            status=PrerequisiteStatus.PASS,
            required=True,
            target=table.name,
            detail=(
                f"REPLICA IDENTITY FULL, so a DELETE carries {missing} and the composite key "
                f"({key_desc}) locates the target row."
            ),
        )

    # Everything else -- 'd', 'n', and 'i' whether or not the index is the primary key --
    # publishes at most the primary key (or that index's columns) in the before-image, so
    # the added key column is absent. 'i' is graded FAIL rather than probed for its column
    # list: FULL is the remedy either way, and a WARN here would let the silent loss ship.
    _reason = {
        "d": (
            "REPLICA IDENTITY is DEFAULT, so the UPDATE/DELETE before-image carries only "
            "the source primary key"
        ),
        "n": (
            "REPLICA IDENTITY is 'nothing', so there is no before-image at all (and "
            "UPDATE/DELETE would fail on the publisher)"
        ),
    }.get(
        identity,
        "REPLICA IDENTITY is an index, so the before-image carries only that index's "
        "columns",
    )
    return _fail(
        f"The Aurora DSQL primary key of {table.name} is ({key_desc}) -- the composite key "
        f"chosen in Schema Conversion -- which adds {missing} beyond the source primary "
        f"key ({', '.join(table.primary_key or ()) or 'none'}). {_reason}, so a DELETE, or "
        f"an UPDATE that changes the source primary key, does not carry {missing} and can miss "
        "its row on Aurora DSQL with no error and no dead letter; an UPDATE of "
        f"{missing} alone can be dead-lettered (a unique constraint rejected the row) and "
        "leave the old row. INSERTs and other UPDATEs are not affected (their after-image "
        "carries every column).",
        f"Run ALTER TABLE {_quoted(table.name)} REPLICA IDENTITY FULL on the source, then "
        "re-run these checks. DEFAULT is not enough for a re-keyed table. The alternative is to "
        f"set {table.name} back to \"Keep source PK\" in Schema Conversion, which removes "
        "the re-key and the requirement with it. Keep it FULL for the whole run: while CDC "
        "runs the tool re-checks it and holds Cut over if it drops.",
    )


def check_table_replicable(
    table: TableDef, facts: PostgresCdcFacts
) -> PrerequisiteResult:
    """FAIL when the table cannot be in a publication at all (UNLOGGED).

    An UNLOGGED table's changes are never WAL-logged, so PostgreSQL refuses to add it to a
    publication -- which aborts the ENTIRE ``CREATE PUBLICATION`` for the migration, not
    just that table, surfacing as a raw driver error at Start CDC. Caught here with the
    table named instead.
    """
    is_unlogged = facts.unlogged.get(table.name)
    if is_unlogged is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.TABLE_REPLICABLE,
            title="Table can be replicated (not UNLOGGED)",
            status=PrerequisiteStatus.INFO,
            required=False,
            target=table.name,
            detail="Could not read the table's persistence.",
        )
    if not is_unlogged:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.TABLE_REPLICABLE,
            title="Table can be replicated (not UNLOGGED)",
            status=PrerequisiteStatus.PASS,
            required=True,
            target=table.name,
            detail="Table is logged, so its changes reach the WAL.",
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.TABLE_REPLICABLE,
        title="Table can be replicated (not UNLOGGED)",
        status=PrerequisiteStatus.FAIL,
        required=True,
        target=table.name,
        detail=(
            "Table is UNLOGGED: its changes never reach the WAL, so PostgreSQL rejects it "
            "from a publication and the whole CDC publication creation fails."
        ),
        remediation=(
            f"Either convert it with ALTER TABLE {_quoted(table.name)} SET LOGGED, or "
            "deselect it and migrate it with Full Load only (an UNLOGGED table can never "
            "be change-replicated)."
        ),
    )


_ROW_SECURITY_TITLE = "Source user reads every row (row-level security)"


def check_row_security(
    table: TableDef, facts: "RowSecurityFacts"
) -> Optional[PrerequisiteResult]:
    """Whether the source user reads EVERY row of ``table`` despite its row-level security,
    or ``None`` when row-level security is not enabled on it. Pure. Every mode.

    The tool reads the source with ``row_security = off``, as pg_dump does, so a user the
    policies apply to has the Full Load and Validation stop on this table with "query would
    be affected by row-level security policy" instead of copying -- and then validating --
    only the rows the policies show it. That is the loud failure the setting exists for;
    this row says so before the run, as a required FAIL, rather than mid-load. A user that
    is exempt (a superuser, BYPASSRLS, or the owner of a table that is not FORCE ROW LEVEL
    SECURITY) PASSes; an unreadable login is a non-blocking INFO, since the setting still
    turns a subset into a refusal. That the policies themselves do not exist on Aurora DSQL
    is Evaluation's finding (``PG_ROW_LEVEL_SECURITY``), not a precondition of the load.
    """
    from dsql_migrator.core.catalog_postgres import row_security_exemption

    entry = next((t for t in facts.tables if t.table == table.name), None)
    if entry is None:
        return None
    exemption = row_security_exemption(entry, facts.login)
    if exemption is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.ROW_SECURITY,
            title=_ROW_SECURITY_TITLE,
            status=PrerequisiteStatus.INFO,
            required=False,
            target=table.name,
            detail=(
                f"Row-level security is enabled on {table.name}, and whether it applies to "
                "the source user could not be read."
            ),
            remediation=(
                "If it applies to the source user, the Full Load and Validation stop on "
                f"{table.name} with an error (the tool reads with row_security = off): run "
                "the migration as a superuser, a role with BYPASSRLS, or the table's owner."
            ),
        )
    login = facts.login.name if facts.login is not None else "the source user"
    if exemption:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.ROW_SECURITY,
            title=_ROW_SECURITY_TITLE,
            status=PrerequisiteStatus.PASS,
            required=True,
            target=table.name,
            detail=(
                f"Row-level security is enabled on {table.name}; the source user {login} "
                f"reads every row as {exemption}."
            ),
        )
    ownership = (
        "it owns the table, but FORCE ROW LEVEL SECURITY applies it to the owner too"
        if entry.login_owns
        else f"it is not the table's owner, {entry.owner}"
    )
    # With no policy, what this user would have read is nothing at all (default deny).
    instead = (
        "copy and compare only the rows its policies show this user"
        if entry.policies
        else "copy an empty table (it has no policy, so it shows this user no rows)"
    )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.ROW_SECURITY,
        title=_ROW_SECURITY_TITLE,
        status=PrerequisiteStatus.FAIL,
        required=True,
        target=table.name,
        detail=(
            f"Row-level security is enabled on {table.name} and applies to the source user "
            f"{login} (not a superuser, no BYPASSRLS, and {ownership}). The tool reads "
            "with row_security = off, as pg_dump does, so the Full Load and Validation "
            f"would stop on {table.name} rather than {instead}."
        ),
        remediation=(
            f"Run the migration as a role that reads every row of {table.name}: a superuser "
            "or a role with BYPASSRLS"
            + (
                " (not the owner: FORCE ROW LEVEL SECURITY subjects it to the policies)"
                if entry.forced
                else f", or its owner {entry.owner}"
            )
            + f". Or untick {table.name}."
        ),
    )


_INHERITANCE_TITLE = "Inheritance child tables are migrated as tables of their own"


def check_inheritance_children(
    table: TableDef, facts: PostgresCdcFacts, *, snapshots: bool, started: bool = False
) -> Optional[PrerequisiteResult]:
    """The rows of ``table``'s inheritance (INHERITS) child tables are not migrated into it
    (G25) -- or ``None`` when it has none, or that was not read (Start CDC reads it again
    and refuses a snapshot it cannot check). Pure.

    Aurora DSQL has no table inheritance, and CDC captures only the table's own changes (its
    publication lists it ``ONLY``), so the Full Load and Validation read only its own rows
    too (``FROM ONLY``), and each child table migrates as a table of its own, when it is
    selected. A non-blocking WARN: a child table that is not selected is not migrated at
    all, and a query of the table on Aurora DSQL no longer returns its child tables' rows. A
    required FAIL when this run's Start CDC snapshots (``snapshots``: CDC only, or a recorded
    re-snapshot): Debezium's snapshot reads the table WITH its child tables' rows, which CDC
    then never changes on Aurora DSQL, so Start CDC refuses it
    (``cdc_pg_slot.pg_replication_objects_blocker``) -- said here, before the billable CDC
    infrastructure is deployed. Its fix is a Full load + CDC run, a new start point, so on a
    stack whose connectors were started before (``started``) the route rule's route follows
    it, new CDC topics first, as in the Start CDC dialog's block (G25, rule B).
    """
    count, sample = (facts.inheritance_children or {}).get(table.name) or (0, ())
    count, sample = int(count or 0), tuple(sample or ())
    if count <= 0:
        return None
    shown = ", ".join(sample) + (" …" if count > len(sample) else "")
    children = f"{count} inheritance (INHERITS) child table{'s' if count != 1 else ''}: {shown}"
    if snapshots:
        route = ""
        if started:
            # Lazy: cdc_pg_slot imports source_dialect, which imports this module.
            from dsql_migrator.core.cdc_pg_slot import INHERITANCE_SNAPSHOT_HEADER, pg_cdc_route

            route = " " + pg_cdc_route(INHERITANCE_SNAPSHOT_HEADER, started=True, cdc_only=None)
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.TABLE_REPLICABLE,
            title=_INHERITANCE_TITLE,
            status=PrerequisiteStatus.FAIL,
            required=True,
            target=table.name,
            detail=(
                f"{table.name} has {children}. This migration's Start CDC takes a snapshot "
                f"(snapshot.mode=initial), and Debezium's snapshot reads {table.name} with "
                f"its child tables' rows: they would be copied into {table.name} on Aurora "
                "DSQL, where CDC never updates or deletes them, so Start CDC refuses it."
            ),
            remediation=(
                f"Untick {table.name} (each child table migrates as a table of its own), or "
                'migrate it in a "Full load + CDC" run whose CDC starts from its Full Load\'s '
                f"snapshot point: that Full Load reads only {table.name}'s own rows, and its "
                f"CDC takes no snapshot.{route}"
            ),
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.TABLE_REPLICABLE,
        title=_INHERITANCE_TITLE,
        status=PrerequisiteStatus.WARN,
        required=False,
        target=table.name,
        detail=(
            f"{table.name} has {children}. Aurora DSQL has no table inheritance, so the Full "
            f"Load, CDC and Validation take only {table.name}'s own rows (FROM ONLY): the "
            "rows of a child table migrate only as that table, and only if it is selected. A "
            f"query of {table.name} that returns its child tables' rows on the source "
            "returns only its own on Aurora DSQL."
        ),
        remediation=(
            "Select each child table whose rows you need: it migrates as a table of its own "
            "and needs a primary key of its own (PostgreSQL does not inherit one)."
        ),
    )


_COLUMN_REPLICABLE_TITLE = "Every column's type can be carried by CDC"


def _describe_columns(
    columns: "Sequence[UncarryableCdcColumn | UnchangedLargeValueColumn]",
) -> str:
    """``\\`col\\` (type)`` for each column, in catalog order -- the house listing shape; with
    the type on Aurora DSQL where that is what matters."""
    return ", ".join(
        f"`{c.column}` ({c.declared_type}"
        f"{f', {held} on Aurora DSQL' if (held := getattr(c, 'target_type', '')) else ''})"
        for c in columns
    )


def _is_are(columns: "Sequence[object]") -> str:
    return "is" if len(columns) == 1 else "are"


def _it_they(columns: "Sequence[UncarryableCdcColumn]") -> str:
    return "it arrives" if len(columns) == 1 else "they arrive"


def check_columns_replicable(
    table: TableDef,
    facts: PostgresCdcFacts,
    *,
    excluded: "Iterable[str]" = (),
    key_columns: "Iterable[str]" = (),
    applied_ddl: str = "",
    plugin_tier: str = SOURCE_TEXT_MIN_PLUGIN_VERSION,
) -> Optional[PrerequisiteResult]:
    """WARN when a column's type cannot survive the CDC hop, NAMING each column and type.

    It also names a column that arrives, but that CDC stores in another form than Full Load
    because of its type in ``applied_ddl`` (:func:`altered_columns_of`, which ``plugin_tier`` is
    for).

    Whether the target refuses a column left out of the change event is the TARGET's NULL
    rule: ``applied_ddl``, the table's applied target DDL, where it names the column (an
    explicit NOT NULL or key, its DEFAULT, and a type that is still one of the column's NOT
    NULL domains), else what Schema Conversion writes -- the source's NOT NULL one level deep
    and its DEFAULT (see ``UncarryableCdcColumn.domain_not_null``). The same rule decides
    whether the target refuses the explicit NULL a column that stays in the event carries.
    The DDL is read only for a table that has such a column.

    One level below :func:`check_table_replicable`: the table publishes fine, but
    :func:`classify_uncarryable_cdc_column` found a column whose PostgreSQL type a Debezium
    pgoutput event cannot carry to the jsonb target. Two consequences, and the row states
    which applies because they read nothing alike -- "every change to this table
    dead-letters" is not "this column arrives NULL".

    Returns ``None`` when the table has no such column, deliberately: no per-table PASS.
    The precedent is :func:`prerequisites.check_source_value_size`, the other non-blocking,
    TYPE-CONDITIONAL per-table check ("a schema of ordinary columns adds no row to the
    report") -- and it is the right one, because a clean table is the norm here. The
    per-table PASS rows this module does emit (TABLE_REPLICABLE, REPLICA_IDENTITY) are
    REQUIRED gates, where the PASS row is the evidence a blocking check cleared; a green
    row on every table for a non-blocking check would bury the few tables that matter.
    Unreadable facts still get their INFO row -- unknown is reported as unknown.

    **WARN, not FAIL, and that is argued rather than lax** -- including for the
    dead-lettering class, which loses every row of the table:

    * A required FAIL would block the FULL LOAD, not just the deploy. Executed:
      ``PrerequisiteReport.build`` sets ``can_proceed=False``, and
      ``full_load_run_guard_reason`` ends in ``prerequisite_block_reason(report,
      mode=CDC)`` -- the mode a "Full load + CDC" run checks -- so the Run button goes
      dead. Full Load carries every one of these columns CORRECTLY (the exporter reads
      ``CAST(to_jsonb(col) AS text)``), so a FAIL would stop the one operation that works.
    * The operator decides, and every option is a choice, not a fix: exclude the column
      in Exclude tables & columns (it then migrates as NULL and CDC never captures it --
      an ``excluded`` column is not judged here at all), remodel the type on the source,
      or leave the table out of the selection. A FAIL would hold the Full Load over a
      choice.
    * The consequence shape is ``SOURCE_VALUE_SIZE``'s, not ``TABLE_REPLICABLE``'s: rows
      the target cannot store, dead-lettered VISIBLY, which that check grades WARN /
      ``required=False`` as "a decision the operator owns". An UNLOGGED table, by contrast,
      aborts the whole ``CREATE PUBLICATION`` for every other table too.
    * The gap is recoverable: the table is correct after Full Load and correct again after
      a reload with writes stopped -- specifically a **'Drop & reload'**, because an
      append reload only inserts primary keys the target is missing and so cannot rewrite
      the NULL a row already carries -- and Validation reports it meanwhile.

    The exceptions are graded FAIL / required, like TABLE_REPLICABLE. A NOT NULL bit(n)[]
    (:func:`connector_stopping_columns`) stops the source connector, so CDC halts for every
    captured table. A KEY column (:func:`uncarried_key_columns`: of the key each change is
    keyed by, :func:`change_key_columns` -- the source primary key and ``key_columns``, the
    key a re-keyed table's records carry) breaks the key every change is applied by, and
    none of the choices above is one: a key column cannot be
    excluded, its NOT NULL cannot be dropped, and accepting it is not a gap a reload closes --
    with a composite key, CDC applies a DELETE by the remaining key columns, removing every
    target row that shares them, silently (K27; executed against the shipped Debezium 2.7.4
    and sink jars). The table is CDC's to leave out (Full load only) or the key's type the
    source's to change.

    The silent class is WARN rather than INFO for the opposite reason: ``INFO`` means
    expected / optional / no action needed, and a column that arrives NULL with no error is
    none of those -- it fails the table's CHECKSUM, which the cut-over gate reads.

    The same row reports the columns CDC carries except when an UPDATE leaves a large value
    unchanged (``facts.unchanged_large_values``). WARN too: it is FAIL only for a NOT NULL
    column that already holds such a value, where that UPDATE stops CDC for every table, and
    INFO when only an UPDATE of the primary key loses a value, in a column not known to hold
    one, or when no such value was found in the column whose UPDATE Aurora DSQL would refuse.
    """
    from dsql_migrator.core.key_rounding import rounded_keys

    # Only columns this migration still writes: an excluded column is never captured.
    # The connector reads its value all the same, so one it stops at is still judged.
    skip = set(excluded or ())
    altered = [
        c for c in altered_columns_of(table, applied_ddl, plugin_tier=plugin_tier)
        if c.column not in skip or c.reason == UNCARRYABLE_CONNECTOR_STOPS
    ]
    per_table = facts.cdc_uncarryable_columns
    if per_table is None and not altered:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.COLUMN_REPLICABLE,
            title=_COLUMN_REPLICABLE_TITLE,
            status=PrerequisiteStatus.INFO,
            required=False,
            target=table.name,
            detail=(
                "Could not read the table's column types, so it is unknown whether any "
                "column holds a type CDC cannot carry."
            ),
            remediation=(
                "Confirm the migration user can read pg_catalog (pg_attribute, pg_type), "
                "then re-run the checks."
            ),
        )
    # The probe reads the SOURCE's NOT NULL; a NOT NULL added NOT VALID is created without
    # it on the target (G167), so what an insert there does is judged by the target's.
    by_target = _judged_as_text(table, applied_ddl, plugin_tier)
    probed = [
        c for c in ((per_table or {}).get(table.name) or ())
        if c.column not in skip and c.column not in by_target
    ]
    if altered:
        known = {c.column for c in probed}
        # An array these plugins cannot write as text, but newer ones can.
        newer = {c.column: c.target_type for c in altered if c.needs_newer_plugin}
        probed = [
            replace(c, target_type=newer[c.column], needs_newer_plugin=True)
            if c.column in newer else c for c in probed
        ]
        order = {c.name: i for i, c in enumerate(table.columns)}
        probed = sorted(
            [*probed, *(c for c in altered if c.column not in known)],
            key=lambda c: order.get(c.column, len(order)),
        )
    # A column CDC never carries is not reported a second time for its large values.
    never = {c.column for c in probed}
    large = [
        c
        for c in (facts.unchanged_large_values or {}).get(table.name) or ()
        if c.column not in skip and c.column not in never
    ]
    finds_row = bool(large) and _finds_row_by_key(table, applied_ddl, plugin_tier)
    large = [
        c for c in large
        if not (c.needs_newer_plugin and finds_row)
        and (c.column not in by_target or c.lost_as_text or not finds_row)
    ]
    large = [replace(c, left_out=True) if c.column in by_target else c for c in large]
    shared_key = bool(large and rounded_keys(table, applied_ddl, key_columns))
    redeploy = bool(large) and all(c.needs_newer_plugin for c in large) and _finds_row_by_key(
        table, applied_ddl, _V63
    )
    if not probed:
        if not large:
            return None
        detail, remediation, blocks = _unchanged_large_value_texts(
            table, facts, large, shared_key=shared_key, redeploy=redeploy
        )
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.COLUMN_REPLICABLE,
            title=_COLUMN_REPLICABLE_TITLE,
            status=(
                PrerequisiteStatus.FAIL if blocks
                else PrerequisiteStatus.INFO
                if all((c.lost_on_key_change and not c.stored) or c.none_found for c in large)
                else PrerequisiteStatus.WARN
            ),
            required=blocks,
            target=table.name,
            detail=detail,
            remediation=remediation,
        )
    unvalidated = {c.name for c in table.columns if c.not_null_not_valid}
    by_name = {c.name: c for c in table.columns}
    applied = _applied_null_rules(by_name, applied_ddl)
    found = [
        replace(c, target_nullable=not applied[c.column][0],
                domain_not_null=applied[c.column][1])
        if c.column in applied
        else (replace(c, target_nullable=True) if c.column in unvalidated else c)
        for c in probed
    ]
    defaulted = {n for n in target_defaulted_columns(table) if n not in applied} | {
        n for n, rule in applied.items() if rule[2]
    }
    keys = change_key_columns(table, key_columns)
    detail, remediation = uncarryable_column_texts(
        found,
        defaulted=defaulted,
        key_columns=keys,
        primary_key=table.primary_key,
    )
    if per_table is None:
        detail += " The source's catalog could not be read, so no other type was checked."
    # A column that stops the source connector halts CDC for EVERY captured table, as an
    # UNLOGGED table aborts the whole publication, and a key column CDC cannot carry breaks
    # every change to this one: both graded like TABLE_REPLICABLE.
    blocks = bool(connector_stopping_columns(found)) or bool(
        uncarried_key_columns(found, keys)
    )
    if large:
        more, more_remedy, more_blocks = _unchanged_large_value_texts(
            table, facts, large, shared_key=shared_key, redeploy=redeploy
        )
        detail, remediation = f"{detail} {more}", f"{remediation} {more_remedy}"
        blocks = blocks or more_blocks
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.COLUMN_REPLICABLE,
        title=_COLUMN_REPLICABLE_TITLE,
        status=PrerequisiteStatus.FAIL if blocks else PrerequisiteStatus.WARN,
        required=blocks,
        target=table.name,
        detail=detail,
        remediation=remediation,
    )


def _unchanged_large_value_texts(
    table: TableDef,
    facts: PostgresCdcFacts,
    columns: "Sequence[UnchangedLargeValueColumn]",
    *,
    shared_key: bool = False,
    redeploy: bool = False,
) -> "tuple[str, str, bool]":
    """``(what happens, what to do, whether it blocks)`` for the columns whose value CDC loses
    when an UPDATE leaves a large one unchanged. ``shared_key``: two source rows can have one key
    on Aurora DSQL (core.key_rounding). ``redeploy``: the plugins of this version lose none of
    them. The statement is only named: the tool sets REPLICA IDENTITY on a re-keyed table alone."""
    stopping = [c for c in columns if c.stops_connector]
    nulled = [c for c in columns if c.nullable and not c.left_out]
    refused = [c for c in columns if c.refused and not c.none_found]
    small = [c for c in columns if c.none_found]
    kept = [c for c in columns if c.lost_on_key_change]
    stored = [c for c in stopping if c.stored]
    detail = [
        "PostgreSQL stores the largest values of a row outside it when the row is over about "
        "2 KB, and an UPDATE that does not change such a value does not send it to CDC."
    ]
    if redeploy:
        detail.append(
            "The deployed CDC plugins are older than this version's and cannot read it again by "
            "this table's primary key."
        )
    if stopping:
        holds = (
            f" {_names([c.column for c in stored])} already "
            f"{'holds' if len(stored) == 1 else 'hold'} such values."
            if stored
            else ""
        )
        detail.append(
            f"{_describe_columns(stopping)} {_is_are(stopping)} NOT NULL: an UPDATE that leaves "
            "such a value there unchanged stops the PostgreSQL source connector, and CDC stops "
            "for every captured table."
            + holds
        )
    if nulled:
        detail.append(
            f"For {_describe_columns(nulled)}, CDC then writes NULL over the value on Aurora "
            "DSQL. The row is applied and nothing is dead-lettered. Validation with CHECKSUM "
            "finds the difference."
        )
    if refused:
        detail.append(
            f"{_describe_columns(refused)} {_is_are(refused)} NOT NULL: an UPDATE that leaves "
            "such a value there unchanged carries no value, so Aurora DSQL refuses the whole "
            "UPDATE (SQLSTATE 23502) and it goes to the dead-letter queue."
        )
    if small:
        detail.append(
            f"{_describe_columns(small)} {_is_are(small)} NOT NULL, and no such value was found "
            f"there in the first {LARGE_VALUE_SAMPLE_ROWS:,} rows. If another row holds one, "
            "Aurora DSQL refuses an UPDATE that leaves it unchanged (SQLSTATE 23502), and the "
            "UPDATE goes to the dead-letter queue."
        )
    if kept:
        other = (
            ", or the value of another row whose key was the same on Aurora DSQL"
            if shared_key
            else ""
        )
        detail.append(
            f"For {_describe_columns(kept)}, Aurora DSQL keeps the value, unless the UPDATE "
            f"changes the primary key: the row then has NULL there{other}, and nothing is "
            "dead-lettered. Validation with CHECKSUM finds the difference."
        )

    in_key = set(table.primary_key or ())
    exclude = (
        "exclude the column in Exclude tables & columns, or "
        if any(c.column not in in_key for c in columns)
        else ""
    )
    harmless = []
    if small:
        harmless.append(f"no row holds such a value in {_names([c.column for c in small])}")
    if kept:
        harmless.append("no UPDATE changes the primary key of a row with such a value")
    needless = (
        f"Nothing is needed if {' and '.join(harmless)}. Otherwise, "
        if len(small) + len(kept) == len(columns)
        else ""
    )
    if redeploy:
        needless += (
            f"{'delete' if needless else 'Delete'} the CDC infrastructure, re-run these checks and "
            "deploy it again with this version of the tool, whose CDC plugins read these values "
            "again. Or "
        )
    if facts.full_identity_refused.get(table.name):
        remediation = (
            f"{needless or 'Before the Full Load, '}{exclude}migrate this table with Full load "
            "only. Do not set REPLICA IDENTITY FULL here: the table has a generated column, and "
            "PostgreSQL 18 and later would then refuse every UPDATE and DELETE on it."
        )
        return " ".join(detail), remediation, bool(stored)
    leaves = sorted(
        leaf
        for leaf, code in (facts.leaf_replica_identity.get(table.name) or {}).items()
        if code != "f"
    )
    if leaves:
        shown = ", ".join(leaves[:3]) + (f" (and {len(leaves) - 3} more)" if leaves[3:] else "")
        statement = (
            "ALTER TABLE ... REPLICA IDENTITY FULL on each partition of the source table "
            f"({shown})"
        )
    else:
        statement = f"ALTER TABLE {_quoted(table.name)} REPLICA IDENTITY FULL on the source"
    remediation = (
        f"{needless}{'run' if needless else 'Run'} {statement} before the Full Load (for CDC "
        "only, before Start CDC), then re-run these checks. Every UPDATE made after it carries the value; one made before it does "
        "not. The source then writes more WAL, and an UPDATE carries the row before and after "
        f"the change, which counts toward CDC's 4 MiB limit. You can instead {exclude}"
        "migrate this table with Full load only."
    )
    return " ".join(detail), remediation, bool(stored)


def unread_name_columns(table: TableDef) -> "list[str]":
    """The published columns of ``table`` whose name has a character outside ASCII. The bundled
    Debezium 2.7.4 reads such a name from a change as other characters. Pure."""
    return [c.name for c in table.columns if not c.generated and not c.name.isascii()]


def check_column_names(
    table: TableDef,
    *,
    key_columns: "Iterable[str]" = (),
    excluded: "Iterable[str]" = (),
    plugin_tier: str = SOURCE_TEXT_MIN_PLUGIN_VERSION,
) -> Optional[PrerequisiteResult]:
    """The columns whose NAME the bundled PostgreSQL source connector misreads; ``None`` for a
    table without one.

    * Two names that differ only in the case of ASCII letters: the connector looks a column up
      in lower case, and stops at the first change of the table. FAIL.
    * A name with a character outside ASCII (:func:`unread_name_columns`). The sink restores it
      since plugin v62, so a value column is a WARN on an older ``plugin_tier`` only. The record key
      has no such column, whatever the sink: FAIL. And ``column.exclude.list`` does not match
      it, so an ``excluded`` one is captured: WARN.

    ``table`` has every column, the excluded ones too: leaving one out at capture changes none
    of this. Run against the bundled plugins. Pure."""
    from dsql_migrator.core.cdc import _cdc_ascii_fold

    by_fold: dict[str, list[str]] = {}
    for column in table.columns:
        if not column.generated:
            by_fold.setdefault(_cdc_ascii_fold(column.name), []).append(column.name)
    twins = [name for names in by_fold.values() if len(names) > 1 for name in names]
    unread = unread_name_columns(table)
    # A table re-keyed on more than its source primary key is still keyed on that one, and the
    # sink takes the other columns from the row.
    keys = change_key_columns(table, key_columns)
    if set(table.primary_key or ()) <= set(keys):
        keys = list(table.primary_key or ())
    keyed = [name for name in unread if name in keys]
    values = [name for name in unread if name not in keys]
    captured = [name for name in values if name in set(excluded or ())]
    detail: list[str] = []
    remedies: list[str] = []
    if twins:
        detail.append(
            f"{_names(twins)} have the same name in lower case. The PostgreSQL source connector "
            "stops at the first change of this table, and CDC stops for every captured table."
        )
    restored = plugin_writes_full_load_forms(plugin_tier)
    if keyed or (values and not restored) or captured:
        detail.append(
            "The PostgreSQL source connector misreads a column name that has a character "
            "outside ASCII."
        )
    if keyed:
        types = {c.name: c.mysql_type for c in table.columns}
        detail += _uncarried_key_sentences(
            [
                UncarryableCdcColumn(name, types[name], UNCARRYABLE_COLUMN_ARRIVES_NULL)
                for name in keyed
            ],
            keys,
        )
    if twins or keyed:
        renamed = [_names(keyed)] if keyed else []
        if twins:
            renamed.append(f"one of {_names(twins)}")
        remedies.append(
            f"Rename {' and '.join(renamed)} on the source before you migrate this table, or "
            "leave the table out of the selection and migrate it with Full load only. To "
            "exclude the column in Exclude tables & columns does not help."
        )
    elif values and not restored:
        detail.append(
            "The deployed sink plugin is older than this version's and does not correct "
            f"{_names(values)}, so every insert and update of this table goes to the "
            "dead-letter queue."
        )
        remedies.append(
            "Delete the CDC infrastructure, re-run these checks, and deploy it again with this "
            "version of the tool, whose sink writes these columns."
        )
    elif captured:
        detail.append(
            f"{_names(captured)} {_is_are(captured)} excluded, but the connector does not leave "
            f"{'it' if len(captured) == 1 else 'them'} out, and CDC writes the values to Aurora "
            "DSQL."
        )
        remedies.append(
            "To keep the values out of Aurora DSQL, rename the column on the source before you "
            "migrate this table, or migrate the table with Full load only."
        )
    if not remedies:
        return None
    blocks = bool(twins or keyed)
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.COLUMN_REPLICABLE,
        title="CDC can read every column name",
        status=PrerequisiteStatus.FAIL if blocks else PrerequisiteStatus.WARN,
        required=blocks,
        target=table.name,
        detail=" ".join(detail),
        remediation=" ".join(remedies),
    )


def change_key_columns(table: TableDef, key_columns: "Iterable[str]" = ()) -> "list[str]":
    """The columns a change to ``table`` is keyed and applied by: its source primary key,
    then any column of ``key_columns`` (the target key a re-keyed table's records carry)
    beyond it, in order -- or ``key_columns`` alone when they leave out a source primary-key
    column (an edited target key): Debezium then keys the records on them
    (``message.key.columns``, see :func:`~dsql_migrator.core.cdc.sink_keyable_rekeys`), so the
    column left out is a value column (G186). Pure."""
    key = list(dict.fromkeys(key_columns or ()))
    if key and not set(table.primary_key or ()) <= set(key):
        return key
    return list(dict.fromkeys([*(table.primary_key or ()), *key]))


def uncarried_key_columns(
    found: "Sequence[UncarryableCdcColumn]", key_columns: "Iterable[str]"
) -> "list[UncarryableCdcColumn]":
    """The columns of ``found`` that are in ``key_columns``, whatever CDC does with them,
    except one that stops the source connector (:func:`connector_stopping_columns`, which says
    so on its own). Debezium builds a change record's key from the key columns it has a
    schema for, and a key column it cannot carry breaks every change: left out of the event,
    it is left out of the KEY too (TableSchemaBuilder skips it), so the sink applies each
    change by the remaining key columns -- or finds no key at all; rendered differently, it
    addresses a row that is not there; unrenderable, it dead-letters every change. Pure."""
    key = set(key_columns or ())
    stopping = connector_stopping_columns(found)
    return [c for c in found if c.column in key and c not in stopping]


def target_defaulted_columns(table: TableDef) -> "set[str]":
    """The columns of a PostgreSQL ``table`` that Schema Conversion gives a DEFAULT on the
    target: an insert that leaves one out takes it rather than NULL. Pure."""
    from dsql_migrator.core.converter_postgres import pg_column_default_sql

    return {
        column.name
        for column in table.columns
        if pg_column_default_sql(column, is_key_column=column.name in table.primary_key)[0]
        is not None
    }


def _applied_null_rules(
    columns: "Mapping[str, ColumnDef]", applied_ddl: str
) -> "dict[str, tuple[bool, bool, bool]]":
    """``{column: (NOT NULL in the DDL, a NOT NULL domain, a DEFAULT)}`` for each column
    ``applied_ddl`` (an applied target CREATE TABLE) names: an explicit NOT NULL or key,
    whether its type there is still one of its NOT NULL domains
    (``column_exclusion.not_null_domain_blocks``, the exclusion rule B5's reading), and
    whether the DDL gives it a DEFAULT. ``{}`` without a DDL or for one this cannot read.
    Pure."""
    if not applied_ddl:
        return {}
    from dsql_migrator.core.column_exclusion import not_null_domain_blocks
    from dsql_migrator.core.converter import parse_target_column_texts, parse_target_primary_key

    parsed = parse_target_column_texts(applied_ddl)
    if parsed is None:
        return {}
    key = parse_target_primary_key(applied_ddl, for_exclusion=True)
    return {
        column.name: (
            column.rejects_null(key),
            not_null_domain_blocks(columns.get(column.name), column.type),
            column.default is not None,
        )
        for column in parsed.columns
    }


def _declared_not_null(column: UncarryableCdcColumn) -> bool:
    """Whether the TARGET column itself is declared NOT NULL: ``target_nullable``, else the
    source's rule."""
    nullable = column.nullable if column.target_nullable is None else column.target_nullable
    return nullable is False


def _target_not_null(column: UncarryableCdcColumn) -> bool:
    """Whether the TARGET column is NOT NULL: its NOT NULL domain, or its own NOT NULL."""
    return column.domain_not_null or _declared_not_null(column)


def _stays_in_event(column: UncarryableCdcColumn) -> bool:
    """A column that arrives NULL because it stays IN the change event as a field Debezium
    failed to convert (a bit(n)[]), rather than being left out of it."""
    if column.in_event is not None:
        return column.in_event
    return _catalog_discriminators(column.declared_type)[:2] == (True, "bit")


def connector_stopping_columns(
    found: "Sequence[UncarryableCdcColumn]",
) -> "list[UncarryableCdcColumn]":
    """The columns of ``found`` that stop the PostgreSQL source connector -- and so CDC for
    every captured table -- at the first change to their table. A bit(n)[] stays IN the
    event as a field Debezium failed to convert: a nullable one is NULL on every insert and
    update, but a NOT NULL one is a required field left null, and
    ``event.processing.failure.handling.mode`` defaults to fail -- nothing is dead-lettered.
    So does money that the connector cannot read (:func:`_money_form`). Pure."""
    return [
        c for c in found
        if c.reason == UNCARRYABLE_CONNECTOR_STOPS
        or (c.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL
            and _stays_in_event(c)
            and c.nullable is False)
    ]


def _names(columns: "Sequence[str]") -> str:
    return ", ".join(f"`{c}`" for c in columns)


def _uncarried_key_sentences(
    keyed: "Sequence[UncarryableCdcColumn]", key_columns: "Sequence[str]"
) -> "list[str]":
    """What CDC does to a table whose KEY column it cannot carry
    (:func:`uncarried_key_columns`), by what happens to that column. Executed against the
    shipped Debezium 2.7.4 and sink jars (K27): TableSchemaBuilder leaves a column with no
    schema out of the record key as well as the value, the sink takes the key columns from
    the record key, and DsqlDialect builds a DELETE's WHERE from whichever arrive."""
    keys = list(dict.fromkeys(key_columns))
    dropped = [
        c for c in keyed
        if c.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL and not _stays_in_event(c)
    ]
    wrong = [c for c in keyed if c.reason == UNCARRYABLE_COLUMN_ARRIVES_WRONG]
    unrendered = [c for c in keyed if c not in dropped and c not in wrong]
    one = {True: "it", False: "them"}
    sentences: list[str] = []
    if dropped:
        gone = {c.column for c in dropped}
        remaining = [k for k in keys if k not in gone]
        if remaining:
            sentences.append(
                f"{_describe_columns(dropped)} {_is_are(dropped)} part of the primary key, "
                f"and CDC leaves {one[len(dropped) == 1]} out of every change event, and so "
                "out of each change's key: CDC applies this table's changes by "
                f"{_names(remaining)} alone. An insert or update is refused there (no unique "
                f"key matches {_names(remaining)} alone) and dead-lettered, and a DELETE "
                f"removes EVERY target row with the deleted row's {_names(remaining)}, with "
                "nothing dead-lettered."
            )
        else:
            sentences.append(
                f"{_describe_columns(dropped)} {_is_are(dropped)} the whole primary key, and "
                f"CDC leaves {one[len(dropped) == 1]} out of every change event, so the "
                "changes carry no key: every insert and update is dead-lettered, and so is a "
                "DELETE -- unless the table's REPLICA IDENTITY is FULL, when a DELETE is "
                "applied by the deleted row's other columns and removes every target row "
                "that holds the same values."
            )
    if wrong:
        sentences.append(
            f"{_describe_columns(wrong)} {_is_are(wrong)} part of the primary key and "
            f"{'arrives' if len(wrong) == 1 else 'arrive'} with a different value than Full "
            "Load writes for the same row, so a change CDC applies to a row Full Load copied "
            "lands as a second row beside it, and a DELETE misses it."
        )
    if unrendered:
        sentences.append(
            f"{_describe_columns(unrendered)} {_is_are(unrendered)} part of the primary key, "
            f"and CDC cannot render {one[len(unrendered) == 1]} for the target, so every "
            "change to this table is dead-lettered and none reaches the target."
        )
    sentences.append("CDC cannot replicate this table as it is.")
    return sentences


_UNCARRIED_KEY_REMEDY = (
    "The CDC prerequisite check \"Every column's type can be carried by CDC\" holds the "
    "migration until this table is resolved -- in Full load + CDC, before its Full Load too. "
    "Leave the table out of the selection and migrate it in a separate Full load only "
    "migration, its writes stopped from that load to Cut over, or change the key column's "
    "type on the source to one CDC carries (text), then re-run the checks. A key column "
    "cannot be excluded."
)


def _other_form_routes(
    columns: "Sequence[UncarryableCdcColumn]", *, each: bool = False
) -> "list[str]":
    """The ways out for columns :func:`altered_columns_of` found. One that does not help every
    column of ``columns`` is left out, unless ``each`` (it then names those it helps). Pure."""
    routes = []
    newer = [c for c in columns if c.needs_newer_plugin]
    if newer and (each or len(newer) == len(columns)):
        routes.append(
            "delete the CDC infrastructure, re-run the checks and deploy it again with this "
            f"version of the tool, whose CDC plugins write {_names([c.column for c in newer])} as "
            "Full Load does"
        )
    retyped = [c for c in columns if c.same_type]
    if retyped and (each or len(retyped) == len(columns)):
        types = ", ".join(f"`{c.column}` {c.same_type}" for c in retyped)
        if any(c.same_type == _NUMERIC_WITH_SCALE for c in retyped):
            types += "; give it enough decimals, because numeric alone keeps 6"
        # The checks hold a table with such a key, so they have to run before its load.
        routes.append(
            f"choose a type in Schema Conversion that is the same on both paths ({types}), apply "
            "it, re-run the checks and load the table (with Drop & reload if it was loaded before)"
        )
    return routes


def uncarryable_column_texts(
    found: "Sequence[UncarryableCdcColumn]",
    *,
    defaulted: "Iterable[str]" = (),
    key_columns: "Iterable[str]" = (),
    primary_key: "Iterable[str]" = (),
) -> "tuple[str, str]":
    """``(what happens, what to do)`` for ``found``: the Step 3 ``COLUMN_REPLICABLE`` row's
    wording, which Evaluation's ``CDC_UNCARRYABLE_COLUMN`` finding repeats, so both steps
    describe the same columns the same way. ``defaulted`` names the columns that have a
    DEFAULT on the target. ``key_columns`` names the columns each change is keyed by
    (:func:`change_key_columns`): a column of ``found`` among them leads the text, and the
    only routes offered are then the ones that apply to a key (K27). ``primary_key`` is the
    source primary key: a column of it that a re-key leaves out is a value column (G186), but
    Exclude tables & columns refuses it, so that route is not offered for it. Pure."""
    keys = list(dict.fromkeys(key_columns or ()))
    keyed = uncarried_key_columns(found, keys)
    found = [c for c in found if c not in keyed]
    unexcludable = [c for c in found if c.column in set(primary_key or ())]
    keyed_routes = _other_form_routes(keyed)
    fatal = [c for c in found if c.reason == UNCARRYABLE_ROW_DEAD_LETTERS]
    has_default = set(defaulted)
    lost = [c for c in found if c.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL]
    present = [c for c in lost if _stays_in_event(c)]
    stopping = connector_stopping_columns(found)
    misread = [c for c in stopping if c.reason == UNCARRYABLE_CONNECTOR_STOPS]
    stopped = [c for c in stopping if c not in misread]
    # One that stays in the event arrives as an explicit NULL the sink binds, so a target
    # column that is NOT NULL refuses every insert and update, a DEFAULT or not.
    sent = [c for c in present if c.nullable is not False]
    refused_sent = [c for c in sent if _target_not_null(c)]
    nulled_always = [c for c in sent if c not in refused_sent]
    # The others are left OUT of the event, so the sink's upsert never names them: an
    # insert takes the column's DEFAULT (or NULL) and an update leaves it as it was -- but
    # a NOT NULL one with no DEFAULT has every insert and update refused, because Aurora
    # DSQL checks NOT NULL before ON CONFLICT. That is the TARGET column's NOT NULL.
    dropped = [c for c in lost if c not in present]
    refused = [c for c in dropped if _target_not_null(c) and c.column not in has_default]
    landed_default = [c for c in dropped if c.column in has_default]
    nulled = [c for c in dropped if not _target_not_null(c) and c.column not in has_default]
    wrong = [c for c in found if c.reason == UNCARRYABLE_COLUMN_ARRIVES_WRONG]

    sentences: list[str] = _uncarried_key_sentences(keyed, keys) if keyed else []
    if fatal:
        sentences.append(
            f"CDC cannot render {_describe_columns(fatal)} for the remodeled target column, "
            "and a Debezium change event carries every column, so the sink rejects the whole "
            "record: every insert, update and delete that POPULATES this column dead-letters "
            "(counted on the CDC step's dead-letter panel) and does not reach the target. A "
            "row that leaves the column NULL still lands -- the sink's converter is only "
            "reached for a non-NULL value, live-verified -- so this is not necessarily the "
            "whole table."
        )
    if stopped:
        sentences.append(
            f"{_describe_columns(stopped)} {_is_are(stopped)} NOT NULL, and Debezium cannot "
            f"convert {'it' if len(stopped) == 1 else 'them'}: the first change to this table "
            "leaves a required field null, which STOPS the PostgreSQL source connector -- "
            "CDC halts for every captured table, and nothing is dead-lettered."
        )
    if misread:
        sentences.append(
            f"The source prints {_describe_columns(misread)} in a form that Debezium cannot read "
            "(its lc_monetary setting): the first change with a value there STOPS the PostgreSQL "
            "source connector -- CDC halts for every captured table, and nothing is "
            "dead-lettered. Excluding the column does not avoid it."
        )
    why_refused = [
        f"{_describe_columns(group)} {_is_are(group)} {how} NOT NULL{no_default} on the target"
        for group, how, no_default in (
            (refused, "dropped from the change event but", " with no DEFAULT"),
            (refused_sent, "sent unconverted, as NULL, but", ""),
        )
        if group
    ]
    if why_refused:
        sentences.append(
            f"{', and '.join(why_refused)}, so Aurora DSQL refuses EVERY insert and update "
            "CDC writes for this table (SQLSTATE 23502): they are dead-lettered (counted on "
            "the CDC step's dead-letter panel) and do not reach the target."
        )
    # "Separately" because when the table already dead-letters, a column-level loss is a
    # SECOND finding about the same table rather than a milder description of the first.
    lead = "Separately, " if fatal or why_refused or stopping or keyed else ""
    if nulled_always:
        sentences.append(
            f"{lead}{_describe_columns(nulled_always)} {_is_are(nulled_always)} sent "
            f"unconverted, so {_it_they(nulled_always)} NULL on every row CDC delivers."
        )
        lead = ""
    for group, lands in ((nulled, "NULL"), (landed_default, "the column's DEFAULT")):
        if group:
            sentences.append(
                f"{lead}{_describe_columns(group)} {_is_are(group)} dropped from the change "
                f"event, so a row CDC inserts gets {lands} and an update leaves "
                f"{'it' if len(group) == 1 else 'them'} as before (stale)."
            )
            lead = ""
    if wrong:
        sentences.append(
            f"{lead}{_describe_columns(wrong)} "
            f"{'arrives' if len(wrong) == 1 else 'arrive'} with a different value than "
            "Full Load writes for the same row."
        )
    silent = [*nulled, *nulled_always, *landed_default, *wrong]
    if silent:
        unchecked = [c for c in silent if c.unchecked]
        does_not_compare = f"does not compare {_names([c.column for c in unchecked])}"
        sentences.append(
            "That column-level loss is SILENT: the row lands, nothing is dead-lettered, "
            "nothing is logged, and "
            + (
                f"Validation {does_not_compare}."
                if len(unchecked) == len(silent)
                else "only a Validation CHECKSUM can see it"
                + (f", which {does_not_compare}." if unchecked else ".")
            )
        )
    sentences.append(
        "Full Load itself carries all of these correctly -- it reads each value on the "
        "source in the form the target column takes (jsonb for an array) -- so the "
        "divergence exists only on rows that arrive via CDC."
    )

    money_route = (
        "set lc_monetary to C for the source user on the source (ALTER ROLE ... SET lc_monetary "
        "= 'C'; both paths then read money as $1,234.50) and run Evaluation again, "
        if misread and all(c.two_decimals for c in misread)
        else ""
    )
    # A domain's NOT NULL is not in the DDL to drop: the column's type has to change.
    refused_all = [*refused, *refused_sent]
    by_domain = [c for c in refused_all if c.domain_not_null]
    route = "drop the NOT NULL from the target DDL in Schema Conversion before applying"
    if by_domain:
        retype = f"change the type of {_names([c.column for c in by_domain])}"
        because = (
            f", because {'its domain is' if len(by_domain) == 1 else 'their domains are'} "
            "NOT NULL"
        )
        if any(_declared_not_null(c) for c in refused_all):
            route += f", and {retype} there too{because}"
        else:
            route = f"{retype} in the target DDL in Schema Conversion before applying{because}"
    not_null_route = (
        f"{route} (the column then lands NULL, as on a nullable one), " if refused_all else ""
    )
    if keyed:
        # None of the routes below is one for a key column: it cannot be excluded, its NOT
        # NULL cannot be dropped, and accepting it is not a gap a reload closes.
        return " ".join(sentences), _UNCARRIED_KEY_REMEDY + "".join(
            f" Or {route}." for route in keyed_routes
        )
    # Nor can a column whose type is still a NOT NULL domain be excluded, refused or not
    # (the exclusion rule B5): the overlay drops its DEFAULT, and the domain refuses NULL.
    domain_kept = [c for c in found if c.domain_not_null and c not in unexcludable]
    exclude_route = (
        "exclude the column in Exclude tables & columns (under the table list; it "
        "then migrates as NULL and CDC never captures it), "
        if len({c.column for c in (*unexcludable, *domain_kept, *misread)}) < len(found)
        else ""
    )
    # Held as text, every array is the same on both paths.
    other_form = [
        replace(c, same_type="text") if c.declared_type.endswith("[]") and not c.target_type
        else c
        for c in found
    ]
    remediation = (
        ("Decide before you start CDC: " if any(c.needs_newer_plugin for c in found)
         else "Decide before the CDC infrastructure is created: ")
        + "".join(f"{route}, " for route in _other_form_routes(other_form, each=True))
        + money_route
        + not_null_route
        + exclude_route
        + "remodel the column on the source to a type CDC does carry (text / text[] "
        "carries every one of these), or leave this table out of the selection and "
        "migrate it with Full Load only -- the capture set follows the table "
        "selection, so there is no per-table \"load but do not stream\" switch. "
        + (
            # Not for a column that stops the source connector: no table streams then.
            "Accepting it is also a valid choice: every other table streams normally, "
            + (
                "Validation does not show the difference, "
                if all(c.unchecked for c in found)
                else "Validation will report this one as a mismatch, "
            )
            + "and the table is made correct again by stopping writes to it and using the Full "
            "Load step's per-table Reload before you cut over."
            if not stopping
            else "Do not accept it as it is: the first change to the table stops CDC for "
            "every captured table."
        )
    )
    if unexcludable and exclude_route:
        remediation += (
            f" {_describe_columns(unexcludable)} {_is_are(unexcludable)} part of the source "
            "primary key, which cannot be excluded."
        )
    if domain_kept and exclude_route:
        remediation += f" {_names([c.column for c in domain_kept])} cannot be excluded while " + (
            "its type is its NOT NULL domain."
            if len(domain_kept) == 1
            else "their types are their NOT NULL domains."
        )
    return " ".join(sentences), remediation


def check_publication_privilege(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """FAIL when the source user cannot CREATE the publication CDC needs.

    Separate from :func:`check_replication_role`, which covers the SLOT. PostgreSQL also
    requires CREATE on the database plus OWNERSHIP of every published table, so a user
    granted exactly the documented replication rights still fails at the first step of a
    CDC start -- after the gate said "can proceed" and after the Full Load has run.
    """
    if facts.is_superuser:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.PUBLICATION_PRIVILEGE,
            title="Source user can create the CDC publication",
            status=PrerequisiteStatus.PASS,
            required=True,
            detail="Superuser: publication creation and table ownership are implicit.",
        )
    if facts.has_database_create is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.PUBLICATION_PRIVILEGE,
            title="Source user can create the CDC publication",
            status=PrerequisiteStatus.INFO,
            required=False,
            detail="Could not read the source user's CREATE privilege on the database.",
            remediation=(
                "Confirm the source user has CREATE on the database and owns every "
                "selected table; CDC needs both to create its publication."
            ),
        )
    missing: list[str] = []
    if not facts.has_database_create:
        missing.append("CREATE on the database")
    if facts.tables_not_owned:
        shown = ", ".join(list(facts.tables_not_owned)[:5])
        more = (
            f" (and {len(facts.tables_not_owned) - 5} more)"
            if len(facts.tables_not_owned) > 5
            else ""
        )
        missing.append(f"ownership of {shown}{more}")
    if not missing:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.PUBLICATION_PRIVILEGE,
            title="Source user can create the CDC publication",
            status=PrerequisiteStatus.PASS,
            required=True,
            detail="CREATE on the database, and every selected table is owned.",
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.PUBLICATION_PRIVILEGE,
        title="Source user can create the CDC publication",
        status=PrerequisiteStatus.FAIL,
        required=True,
        detail="The source user cannot create the publication: missing "
        + "; ".join(missing)
        + ".",
        remediation=(
            "CDC creates a publication for exactly the selected tables, which needs "
            "CREATE on the database and ownership of each one. Grant CREATE ON DATABASE "
            "<db> TO <user>, and make the user a member of each table's owning role "
            "(GRANT <owner> TO <user>) -- membership is enough, a transfer of ownership "
            "is not required."
        ),
    )


def check_postgres_cdc_facts_unavailable() -> PrerequisiteResult:
    """A blocking FAIL when the source CDC readiness could not be probed at all.

    For a PostgreSQL source in CDC mode, ``None`` facts mean the read-only probe failed
    (unreachable source, insufficient privilege) -- NOT that CDC is unsupported. CDC must
    not proceed against a source whose logical-replication readiness (wal_level, slot
    role, REPLICA IDENTITY) is unverified: starting it could create a publication that
    breaks source UPDATE/DELETE, or resume from a slot that cannot be created. So this is a
    required FAIL, not an advisory INFO.
    """
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.WAL_LEVEL_LOGICAL,
        title="PostgreSQL CDC readiness could not be verified",
        status=PrerequisiteStatus.FAIL,
        required=True,
        detail="Could not read the source's logical-replication settings.",
        remediation=(
            "Verify the source is reachable and the migration user can read the "
            "server settings, then re-run the checks. CDC will not start until the "
            "PostgreSQL logical-replication prerequisites can be confirmed."
        ),
    )


def check_slot_wal_retention(facts: PostgresCdcFacts) -> PrerequisiteResult:
    """WARN when the source may discard WAL the CDC slot still needs.

    The PostgreSQL counterpart of :func:`prerequisites.check_binlog_retention`, and the
    same failure shape: CDC resumes from the replication slot created at the Full Load
    snapshot point, so the source must still hold that WAL when CDC begins. With a finite
    ``max_slot_wal_keep_size`` the server is free to discard it and INVALIDATE the slot
    (``pg_replication_slots.wal_status = 'lost'``) -- after which the connector cannot
    resume from the watermark, so the changes made during the load are never replayed: a
    SILENT data gap, exactly what the MySQL binlog check exists to prevent.

    Follows that check's calibration deliberately. ``-1`` (unlimited, and the PostgreSQL
    default) is a PASS. A finite cap never hard-blocks -- WARN / ``required=False``, per
    Property 14 -- because a fast load followed by a prompt Start CDC can easily fit
    inside the cap; it is a real but non-obvious risk, not a certainty. Unknown (the probe
    lacked the privilege, or a pre-13 server has no such GUC) degrades to a non-blocking
    INFO rather than a false alarm.
    """
    cap = facts.max_slot_wal_keep_size_mb
    if cap is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.SLOT_WAL_RETENTION,
            title="WAL retention covers the CDC handoff",
            status=PrerequisiteStatus.INFO,
            required=False,
            detail="Could not read max_slot_wal_keep_size on the source.",
            remediation=(
                "Check max_slot_wal_keep_size on the source: -1 (unlimited) guarantees "
                "the replication slot keeps the WAL that CDC resumes from."
            ),
        )
    if cap < 0:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.SLOT_WAL_RETENTION,
            title="WAL retention covers the CDC handoff",
            status=PrerequisiteStatus.PASS,
            required=False,
            detail=(
                "max_slot_wal_keep_size is -1 (unlimited), so the source keeps every WAL "
                "segment the replication slot still needs."
            ),
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.SLOT_WAL_RETENTION,
        title="WAL retention covers the CDC handoff",
        status=PrerequisiteStatus.WARN,
        required=False,
        detail=(
            f"max_slot_wal_keep_size caps slot WAL retention at {cap} MB, so the source "
            "may discard WAL the CDC slot still needs and invalidate it."
        ),
        remediation=(
            "If Full Load takes long enough to write more than this much WAL, the slot is "
            "invalidated and the changes made during the load are lost — CDC cannot "
            "resume from the watermark. Raise max_slot_wal_keep_size (or set -1 for "
            "unlimited) before starting, or start CDC promptly after the load and watch "
            "the slot's WAL-pressure panel."
        ),
    )


def check_cdc_replication_objects(
    facts: PostgresCdcFacts,
    tables: Sequence[TableDef],
    *,
    provisions_replication: bool,
    cdc_start_resnapshots: bool = False,
    pending_tables: Sequence[str] = (),
    cdc_stack_started: bool = False,
    _scope: str = "selected tables",
) -> PrerequisiteResult:
    """Do CDC's publication + replication slot EXIST? Distinct from the PRIVILEGE check.

    ``provisions_replication`` is the whole non-regression guarantee. In "Full load + CDC"
    the Full Load CREATES both at the snapshot point, so they are EXPECTED to be absent
    beforehand -- this must read as SKIP there, never as a problem. Only a run that has to
    FIND them (a CDC-only start) is graded.

    The SKIP detail states that CONDITIONALLY, and must keep doing so. Start CDC is reachable
    under the combined tile with NO Full Load at all (nothing gates on the load), so a detail
    asserting "the Full Load creates them for this run" is false for that session -- and "they
    must not exist beforehand" was false even on the happy path, since ``create_publication``
    REUSES a publication that covers the table set and ``provision_pg_replication`` DROPS a
    same-named stale slot. Gating instead of re-wording is NOT available: with no watermark the
    tool cannot tell "the load is still coming" from "there will never be one", and guessing
    would re-block the deploy-the-infra-DURING-the-load flow the tool itself recommends
    (v0.1.509/510). Start's own probe is the gate for that route; this row must not claim a
    past or future fact it cannot know.

    Grading: an absent publication, or one that omits a selected table or narrows its
    publish list, is a FAIL -- each makes the connector either die at once or report
    RUNNING while replicating nothing. A missing SLOT is only a WARN when no slot is
    RECORDED, because then ``build_pg_source_config`` selects ``initial`` and the connector
    creates its own -- a re-read, not a gap.

    ``cdc_start_resnapshots`` is the operator's recorded decision to re-snapshot
    (``publication.autocreate.mode=filtered`` + ``snapshot.mode=initial``). It re-grades the
    two absences it genuinely repairs to a non-blocking WARN, which is what lets ONE
    re-graded report clear every downstream gate at once instead of leaving a red FAIL
    beside a button the operator has already been told how to unblock. It also splits the
    final PASS: present objects mean nothing is MISSING, NOT that this start resumes from the
    slot. ``pg_snapshot_mode`` keys ``never`` on the slot RECORDED on this run's watermark,
    never on the slot found on the source, so only that branch may promise a resume.

    ``pending_tables`` (G17: selected tables a Full load + CDC Full Load did not load, whose
    guarded load -- Retry unfinished tables -- adds each to this publication before its copy
    starts) are not counted as missing from it, so this row cannot hold the very Retry that
    adds them; the passing detail says so. A CAPTURED table missing from the publication
    still FAILs, and the ownership and REPLICA IDENTITY rows keep grading the pending ones.
    The rest of the selection is graded as "the selected tables CDC captures now"
    (``_scope``, private), so its count never reads as the whole selection's, and with no
    such table left the row says the publication "exists" instead of "covers all 0". The
    pending sentence is added only where their guarded load CAN add them -- a usable slot
    and a publication that publishes every change type; otherwise the row already blocks or
    warns, and their load would refuse them.

    ``cdc_stack_started`` (G25, route rule B): the CDC stack's connectors were started before
    (``_cdc_status.cdc_stack_has_streamed``: stopped since, in place, or a Start
    CloudFormation rolled back). Its Start continues from the committed offset -- Debezium
    skips the snapshot once its source connector has streamed -- and its CDC topics may hold
    changes no sink applied, so none of the copy below holds there (a re-snapshot, "run as
    Full load + CDC", "nothing is lost"). The row is then INFO: what the source shows, and
    that the Start CDC dialog judges it against the stack's own record and names the route
    (``cdc_pg_slot.pg_cdc_route``) when the stream cannot continue as is.
    """
    title = "CDC's publication and replication slot exist on the source"
    if provisions_replication:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.SKIP,
            required=True,
            detail=(
                "Not graded here: this run's Full Load creates the publication and "
                "replication slot at its snapshot LSN, so absent is the expected state "
                "until the load has run. Start CDC checks both again, so a start that "
                "skips the load is still graded there."
            ),
        )
    pub = facts.checked_publication_name
    slot = facts.checked_slot_name
    if not pub or not slot:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.INFO,
            required=False,
            detail=(
                "The CDC stack name is not set yet, so the publication and slot names "
                "this run needs cannot be derived. They are checked again before Start CDC."
            ),
        )
    if facts.publication_present is None:
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.INFO,
            required=False,
            detail=(
                "Could not read the source's publications and replication slots, so "
                f'whether "{pub}" and "{slot}" exist is unknown. They are checked again '
                "before Start CDC."
            ),
        )
    if cdc_stack_started:
        return _started_stack_objects_result(facts, tables, title=title, pub=pub, slot=slot)
    resnapshot_note = (
        "Otherwise choose the re-snapshot option on the CDC start card, which re-reads "
        "every selected table and loses nothing; a slot created now begins at the "
        "source's CURRENT WAL position and can never replay the changes committed since "
        "the Full Load."
    )
    gapless_note = (
        'For a handoff with no gap, run this migration as "Full load + CDC", which '
        "creates the publication and the slot at the snapshot point before the load. "
    )
    # The consequence of a re-snapshotting start, in the operator's terms. Shared by the
    # two branches that lead to one (no publication at all / publication but no slot), so
    # the same route cannot be described two different ways depending on which object the
    # source happens to be missing.
    #
    # WHY this is spelled out at all: an earlier version answered the no-publication case
    # with INFO and an EMPTY remediation, on the reasoning that a re-snapshotting start had
    # already "chosen" this. Nothing chooses it -- it is DERIVED from the absence of a slot
    # on the Full Load's watermark (``pg_snapshot_mode``), so the operator who ran
    # "Full load only" and came back for CDC was never told. This report is the one surface
    # on the critical path to the Deploy button (that button is disabled until the CDC
    # checks run), which is exactly why the disclosure belongs here and not only on a card.
    resnapshot_cost_note = (
        "Nothing is lost: there is no window between the snapshot and the stream, and the "
        "target apply is idempotent. The cost is that the whole selection is read from the "
        "source a second time and every row crosses MSK into DSQL -- through the streaming "
        "pipeline rather than the bulk loader, so expect it to take LONGER than the Full "
        "Load did. Rows DELETED on the source since the Full Load are also never removed "
        "from the target, because a fresh snapshot only reports the rows that still exist."
    )
    if not facts.publication_present:
        if cdc_start_resnapshots:
            return PrerequisiteResult(
                check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
                title=title,
                # WARN, not INFO: a second full read of a production source and a second
                # pass of the whole dataset through MSK is a real -- if non-blocking --
                # issue, and WARN is also what auto-expands the section so the row is read
                # rather than collapsed under a green badge. Verified that WARN keeps
                # ``can_proceed`` True and leaves ``cdc_prerequisite_block_reason`` None,
                # so it informs without blocking a route that is legitimate and lossless.
                status=PrerequisiteStatus.WARN,
                required=False,
                detail=(
                    f'Publication "{pub}" does not exist, so this start cannot resume from '
                    "a Full Load snapshot point. The connector creates its own publication "
                    "over exactly the captured tables and takes a FRESH SNAPSHOT of every "
                    "one of them before it streams any change."
                ),
                remediation=resnapshot_cost_note + " " + gapless_note.strip(),
            )
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.FAIL,
            required=True,
            resolvable_by_resnapshot=True,
            detail=(
                f'Publication "{pub}" does not exist on the source. The connector does '
                "not create it (publication.autocreate.mode=disabled), so the Debezium "
                "source task is killed seconds after the connectors are created: "
                '"Publication autocreation is disabled, please create one and restart '
                'the connector".'
            ),
            remediation=(
                "Fix this BEFORE deploying the CDC infrastructure — MSK Serverless and "
                "both connectors are billed from creation. " + gapless_note + resnapshot_note
            ),
        )
    published = set(facts.publication_tables or ())
    _names = {t.name for t in tables}
    pending = [
        n for n in dict.fromkeys(str(t) for t in pending_tables or ())
        if n in _names and n not in published
    ]
    if pending:
        # Graded over the other selected tables -- the ones CDC captures now -- then the
        # pending ones named (G17), where their load can add them.
        pending_set = set(pending)
        result = check_cdc_replication_objects(
            facts,
            [t for t in tables if t.name not in pending_set],
            provisions_replication=provisions_replication,
            cdc_start_resnapshots=cdc_start_resnapshots,
            _scope="selected tables CDC captures now",
        )
        if not facts.slot_usable or facts.publication_publishes_all_dml is False:
            return result
        return result.model_copy(
            update={"detail": f"{result.detail}{_pending_publication_sentence(pending)}"}
        )
    selected = [t.name for t in tables]
    # The graded set, worded for what it is (``_scope``); none left: the publication exists.
    covers = f"covers all {len(selected)} {_scope}" if selected else "exists"
    missing = sorted(set(selected) - published)
    if missing:
        shown = ", ".join(missing[:5]) + (" …" if len(missing) > 5 else "")
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.FAIL,
            required=True,
            detail=(
                f'Publication "{pub}" exists but does not include {len(missing)} of the '
                f"{len(selected)} {_scope}: {shown}."
            ),
            remediation=(
                "Those tables would replicate NOTHING while the connector reported "
                "RUNNING, which is worse than a visible failure. " + gapless_note
                + resnapshot_note
            ),
        )
    if facts.publication_publishes_all_dml is False:
        # Lazy: cdc_pg_slot imports source_dialect, which imports this module.
        from dsql_migrator.core.cdc_pg_slot import (
            PUBLISH_LIST_HEADER,
            pg_cdc_route,
            publish_list_fix,
        )

        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.FAIL,
            required=True,
            detail=(
                f'Publication "{pub}" is restricted to a subset of '
                "INSERT/UPDATE/DELETE, so the change types it omits would never reach "
                "the target while the connector still reported RUNNING."
            ),
            # Not a re-snapshot, nor a Full Load re-run: both reuse the publication as it is
            # (G25), which is also why a re-snapshot does not re-grade this row. Nor is the fix
            # alone enough (decision C): once the list is set back this row passes and the
            # Start CDC dialog's block no longer fires, but pgoutput judged each change against
            # the publication as it stood at its commit, so a Start that continues from the
            # slot would skip the changes committed while it was narrowed -- the route rule's
            # route follows the fix, as in that block. (A stack started before is INFO above.)
            remediation=(
                f"{publish_list_fix(pub)} first (a re-snapshot and a Full Load re-run both "
                "reuse the publication as it is), then re-run the prerequisite checks. "
                "Setting it back does not bring back the changes committed while it was "
                "narrowed, so a Start that continues from the slot would skip them. "
                + pg_cdc_route(PUBLISH_LIST_HEADER, started=False, cdc_only=None)
            ),
        )
    if not facts.slot_usable:
        if not cdc_start_resnapshots:
            # snapshot.mode=never with the slot GONE is the one unusable-slot state that
            # loses data, so it must FAIL rather than reassure. This run's watermark recorded
            # a slot name -- which is why the mode is ``never`` -- but the slot is not on the
            # source any more (a teardown drops it; an over-retained one is INVALIDATED with
            # wal_status='lost'). A ``never`` start does NOT snapshot, so Debezium creates a
            # replacement slot positioned at the CURRENT WAL and streams forward from there:
            # every change between the Full Load's consistency point and that moment is
            # skipped SILENTLY, with the connector reporting RUNNING. The re-snapshot
            # reassurance below is false here -- there is no snapshot to fall back on -- so
            # this row must block the spend, matching what ``pg_replication_objects_blocker``
            # already refuses at Start.
            return PrerequisiteResult(
                check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
                title=title,
                status=PrerequisiteStatus.FAIL,
                required=True,
                detail=(
                    f'Publication "{pub}" {covers}, but '
                    f'replication slot "{slot}" -- the one this run\'s Full Load recorded -- '
                    "is no longer on this database, so there is no WAL position to resume "
                    "from. This start is configured snapshot.mode=never and would NOT "
                    "re-snapshot: the connector would create a fresh slot at the current WAL "
                    "position and skip every change since the Full Load, silently, while "
                    "reporting RUNNING."
                ),
                remediation=(
                    "Fix this BEFORE deploying the CDC infrastructure — MSK Serverless and "
                    "both connectors are billed from creation. Re-run the Full Load under "
                    '"Full load + CDC" to create a new slot at a fresh consistency point, '
                    "or choose to re-snapshot every selected table instead (lossless, but "
                    "it reads the source again). " + gapless_note.strip()
                ),
            )
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.WARN,
            required=False,
            detail=(
                f'Publication "{pub}" {covers}, but '
                "there is no logical pgoutput replication slot named "
                f'"{slot}" on this database.'
            ),
            remediation=(
                "CDC can still start — Debezium creates the slot itself and takes a fresh "
                "snapshot of every selected table first. " + resnapshot_cost_note + " "
                + gapless_note.strip()
            ),
        )
    if cdc_start_resnapshots:
        # Nothing is MISSING -- but the slot's PRESENCE does not make this start a resume:
        # ``pg_snapshot_mode`` keys ``never`` on the slot RECORDED on this run's watermark,
        # not on the slot the probe FOUND, so this state ships ``snapshot.mode=initial`` and
        # the old sentence promised a resume on the one row an operator reads to confirm the
        # handoff. Still PASS, deliberately, and NOT the WARN the two absences above get:
        # there is no object to create and nothing to fix, the cause-keyed disclosure and its
        # remedy already render on the CDC start card (which, unlike this pure check, sees the
        # committed offset and so can tell a resume from a re-snapshot instead of hedging),
        # and the Deploy dialog withholds the same alarm from a stand-alone CDC-only start for
        # exactly that calibration reason -- the cause which reaches this branch most often.
        return PrerequisiteResult(
            check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
            title=title,
            status=PrerequisiteStatus.PASS,
            required=True,
            detail=(
                f'Publication "{pub}" {covers} and '
                f'replication slot "{slot}" is present, so nothing this start needs is '
                "missing from the source. It is still configured snapshot.mode=initial "
                "rather than to resume from that slot: if this pipeline has already "
                "streamed it continues from the offset committed on MSK, otherwise the "
                "connector snapshots every selected table before any change streams. "
                "Nothing is lost either way, but a first start reads the whole selection "
                "through the streaming pipeline rather than the bulk loader. The CDC start "
                "card resolves which of the two applies."
            ),
        )
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
        title=title,
        status=PrerequisiteStatus.PASS,
        required=True,
        detail=(
            f'Publication "{pub}" {covers} and '
            f'replication slot "{slot}" is present, and this start is configured '
            "snapshot.mode=never, so CDC resumes from that slot without re-reading any "
            "table."
        ),
    )


def _pending_publication_sentence(pending: Sequence[str]) -> str:
    """C-PREREQ: the pending tables a guarded load adds to the publication (G17)."""
    names = list(pending)
    shown = ", ".join(names[:6]) + (f" (+{len(names) - 6} more)" if len(names) > 6 else "")
    one = len(names) == 1
    return (
        f" {shown} {'is' if one else 'are'} not in it yet: "
        f"{'its' if one else 'their'} load (Retry unfinished tables) adds "
        f"{'it' if one else 'them'} before {'its' if one else 'their'} copy starts."
    )


def _started_stack_objects_result(
    facts: PostgresCdcFacts, tables: Sequence[TableDef], *, title: str, pub: str, slot: str
) -> PrerequisiteResult:
    """CDC_REPLICATION_OBJECTS for a CDC stack whose connectors were started before (G25,
    route rule B): INFO -- what the source shows, then that the Start CDC dialog judges it
    against the stack's own record. That dialog is the one gate there: it names the route
    rule's route (new CDC topics first) when the stream cannot continue as is, so this row
    names no route of its own -- the never-started copy (a re-snapshot, "run as Full load +
    CDC", "nothing is lost") would contradict it. Pure."""
    selected = [t.name for t in tables]
    missing = set(selected) - set(facts.publication_tables or ())
    if not facts.publication_present:
        found = f'Publication "{pub}" does not exist on the source'
    elif missing:
        found = (
            f'Publication "{pub}" does not include {len(missing)} of the {len(selected)} '
            "selected tables"
        )
    elif facts.publication_publishes_all_dml is False:
        found = f'Publication "{pub}" does not publish every change type'
    elif not facts.slot_usable:
        found = (
            f'Publication "{pub}" covers the selected tables, but replication slot "{slot}" '
            "is not usable on this database"
        )
    else:
        found = f'Publication "{pub}" and replication slot "{slot}" are present'
    return PrerequisiteResult(
        check_id=PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
        title=title,
        status=PrerequisiteStatus.INFO,
        required=False,
        detail=(
            f"{found}. This CDC stack's connectors were started before, so Start CDC judges "
            "its publication and slot against the stack's own record: it continues from the "
            "slot when the stream can continue as is, and otherwise refuses the Start and "
            "names the way on, new CDC topics first (Debezium skips the snapshot once its "
            "source connector has streamed, so a re-snapshot cannot be relied on here)."
        ),
    )


def check_postgres_cdc_prerequisites(
    facts: PostgresCdcFacts,
    tables: Sequence[TableDef],
    *,
    provisions_replication: bool = True,
    cdc_start_resnapshots: bool = False,
    message_key_columns: Optional[Mapping[str, Sequence[str]]] = None,
    excluded_columns: "Optional[Mapping[str, Iterable[str]]]" = None,
    pending_tables: Sequence[str] = (),
    cdc_stack_started: bool = False,
    applied_ddls: "Optional[Mapping[str, str]]" = None,
    plugin_tier: str = SOURCE_TEXT_MIN_PLUGIN_VERSION,
) -> list[PrerequisiteResult]:
    """Run all PostgreSQL CDC readiness checks (global + per-table REPLICA IDENTITY).

    ``applied_ddls`` (table -> its applied target DDL) is what :func:`check_columns_replicable`
    judges the target's NULL rule and each column's type by, with ``plugin_tier``
    (:func:`altered_columns_of`).

    ``provisions_replication`` defaults True -- "this run creates the objects itself" --
    so every existing caller and the whole Full-load-+-CDC path is unchanged and the
    existence check can never block them. ``pending_tables`` (G17) and
    ``cdc_stack_started`` (G25) -- see :func:`check_cdc_replication_objects`.

    ``message_key_columns`` is the connector's re-key map (qualified table -> the target
    primary key the change record is keyed on). Only tables in it can fail
    :func:`check_replica_identity_covers_key`; an empty/None map means no table was re-keyed,
    so that check emits nothing at all.
    """
    results = [
        check_wal_level_logical(facts),
        check_replication_role(facts),
        check_publication_privilege(facts),
        check_cdc_replication_objects(
            facts,
            tables,
            provisions_replication=provisions_replication,
            cdc_start_resnapshots=cdc_start_resnapshots,
            pending_tables=pending_tables,
            cdc_stack_started=cdc_stack_started,
        ),
        check_replication_slot_headroom(facts),
        check_slot_wal_retention(facts),
        check_source_is_writer(facts),
    ]
    _keys = dict(message_key_columns or {})
    # Will Start CDC snapshot? The same signals the publication/slot row reads: a run that
    # still provisions its slot (Full load + CDC before its load) does not (G25).
    _snapshots = cdc_start_resnapshots and not provisions_replication
    for table in tables:
        results.append(check_table_replicable(table, facts))
        _inheritance = check_inheritance_children(
            table, facts, snapshots=_snapshots, started=cdc_stack_started
        )
        if _inheritance is not None:
            results.append(_inheritance)
        results.append(check_replica_identity(table, facts))
        _columns = check_columns_replicable(
            table, facts, excluded=(excluded_columns or {}).get(table.name, ()),
            key_columns=_keys.get(table.name) or (),
            applied_ddl=(applied_ddls or {}).get(table.name) or "",
            plugin_tier=plugin_tier)
        if _columns is not None:
            results.append(_columns)
        _covers = check_replica_identity_covers_key(
            table, facts, _keys.get(table.name) or ()
        )
        if _covers is not None:
            results.append(_covers)
    return results


# The CDC-critical facts. When the probe read NONE of them the source is not "partially
# unknown", it is unverified -- and a PostgresCdcFacts full of Nones is not None, so the
# blocking check_postgres_cdc_facts_unavailable() could never engage: every check degraded
# itself to a non-blocking INFO and the report proceeded. This lets the checker route that
# state to the blocking FAIL, the same as a probe that returned nothing at all.
_CRITICAL_FACT_NAMES = (
    "wal_level",
    "is_superuser",
    "has_replication_role",
    "is_in_recovery",
    "max_replication_slots",
)


def postgres_cdc_facts_are_unverified(facts: PostgresCdcFacts) -> bool:
    """True when not one CDC-critical fact could be read (see :data:`_CRITICAL_FACT_NAMES`)."""
    return all(getattr(facts, name, None) is None for name in _CRITICAL_FACT_NAMES)


# Title per skipped check, so the Full-Load preview rows read EXACTLY like the CDC rows
# they stand in for. Kept next to the checks themselves rather than in prerequisites.py:
# duplicating the strings there is how a retitled check silently grows a second wording.
_SKIPPED_TITLES: "tuple[tuple, ...]" = (
    (PrerequisiteCheckId.WAL_LEVEL_LOGICAL, "Source wal_level is 'logical'"),
    (PrerequisiteCheckId.REPLICATION_ROLE, "Source user can create a replication slot"),
    (
        PrerequisiteCheckId.PUBLICATION_PRIVILEGE,
        "Source user can create the CDC publication",
    ),
    # The two PROVISIONING-DEPENDENT rows get a bespoke preview detail. This report is the
    # LAST moment the gapless choice is still available: once a Full-load-only run
    # finishes, no slot was retaining WAL and the changes made during the load can never
    # be replayed -- only re-snapshotted. "Not applicable for this mode." hides that.
    (
        PrerequisiteCheckId.CDC_REPLICATION_OBJECTS,
        "CDC's publication and replication slot exist on the source",
        "Not applicable for this mode — and note that a Full-load-only run does NOT "
        'create them. If you may want to stream changes afterwards, choose "Full load + '
        'CDC" now: the replication slot has to exist BEFORE the load, or the changes made '
        "during it can never be replayed.",
    ),
    (PrerequisiteCheckId.REPLICATION_SLOTS, "Source has replication-slot headroom"),
    (
        PrerequisiteCheckId.SLOT_WAL_RETENTION,
        "WAL retention covers the CDC handoff",
        "Not applicable for this mode — a Full-load-only run creates no replication "
        "slot, so no WAL is being retained for a later CDC start.",
    ),
    (PrerequisiteCheckId.SOURCE_IS_WRITER, "Source is a writer (not a standby)"),
    (PrerequisiteCheckId.TABLE_REPLICABLE, "Table can be replicated (not UNLOGGED)"),
    (PrerequisiteCheckId.REPLICA_IDENTITY, "Table has a usable REPLICA IDENTITY"),
    # Bespoke preview detail, for the same reason as the two rows above: this is the one
    # requirement the mode itself REMOVES rather than defers. The bulk loader reads every
    # column as jsonb, so a Full-load-only run has no such thing as an uncarryable column --
    # which is exactly what an operator weighing "add CDC later" needs to know.
    (
        PrerequisiteCheckId.COLUMN_REPLICABLE,
        _COLUMN_REPLICABLE_TITLE,
        "Not applicable for this mode — Full Load carries every column type correctly (it "
        "reads each value in the form the target column takes, e.g. an array as jsonb). "
        "Some of those types cannot be carried by the CDC stream, so this is checked per "
        "table once CDC is in scope.",
    ),
)


def postgres_cdc_prerequisites_skipped() -> list[PrerequisiteResult]:
    """The PostgreSQL CDC readiness checks as SKIP rows, for Full-Load-only mode.

    A Full Load creates no replication slot, so none of these RUN -- but a PostgreSQL
    operator still needs to see them. The point of leaving the CDC rows visible in
    Full-Load-only mode is to preview what switching to CDC will additionally require;
    for a PostgreSQL source that preview used to list MySQL's binlog/GTID checks and
    none of these six, so it previewed another engine's requirements and hid the
    operator's own. One row per check (REPLICA IDENTITY is per-table when it actually
    runs, but a not-applicable row per table would just be noise).
    """
    return [
        PrerequisiteResult(
            check_id=row[0],
            title=row[1],
            status=PrerequisiteStatus.SKIP,
            required=True,
            # A row may carry its own preview detail (element 3); the rest say only that
            # the mode does not apply, which is all there is to say about them.
            detail=row[2] if len(row) > 2 else "Not applicable for this mode.",
        )
        for row in _SKIPPED_TITLES
    ]


__all__ = [
    "PostgresCdcFacts",
    "UncarryableCdcColumn",
    "UnchangedLargeValueColumn",
    "check_column_names",
    "classify_uncarryable_cdc_column",
    "left_out_when_unchanged",
    "looked_up_when_unchanged",
    "loses_unchanged_large_value",
    "unread_name_columns",
    "cdc_drops_extension_type",
    "CDC_CARRIED_EXTENSION_TYPES",
    "CDC_UNCARRYABLE_CANDIDATE_ARRAY_ELEMENTS",
    "CDC_UNCARRYABLE_CANDIDATE_SCALARS",
    "UNCARRYABLE_ROW_DEAD_LETTERS",
    "UNCARRYABLE_COLUMN_ARRIVES_NULL",
    "UNCARRYABLE_COLUMN_ARRIVES_WRONG",
    "check_postgres_cdc_facts_unavailable",
    "postgres_cdc_prerequisites_skipped",
    "check_wal_level_logical",
    "check_replication_role",
    "check_replication_slot_headroom",
    "check_slot_wal_retention",
    "check_source_is_writer",
    "check_replica_identity",
    "check_table_replicable",
    "check_inheritance_children",
    "check_row_security",
    "check_columns_replicable",
    "change_key_columns",
    "uncarried_key_columns",
    "check_publication_privilege",
    "check_cdc_replication_objects",
    "check_postgres_cdc_prerequisites",
    "postgres_cdc_facts_are_unverified",
]
