# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pure cross-engine SQL builders for validation (extracted from ``validator.py``).

These helpers construct the MySQL and PostgreSQL/DSQL SQL the
:class:`~dsql_migrator.core.validator.Validator` runs -- per-table checksums,
primary-key sample / keyset-page tokens, and the orphan-count query -- plus the
PK-classification helpers (:func:`reconcilable_pk_column` / :func:`single_pk_column`).

They are pure: each takes a :class:`~dsql_migrator.core.models.TableDef` /
:class:`~dsql_migrator.core.models.ColumnDef` (or a :class:`ForeignKeyDef`) and
returns a ``str`` / :class:`psycopg.sql.Composed`. They touch no connection,
thread, or run state, so they are unit-tested directly. See ``validator.py``'s
module docstring for the cross-engine checksum-normalization rationale.

A PostgreSQL / Aurora DSQL statement that carries a placeholder (a page after a keyset
cursor) is executed with its parameters, so it names every identifier through
:func:`_param_safe`; one without a placeholder is executed without parameters and names
them as they are. Either way the server receives each name exactly, ``%`` included. The
orphan listing (:func:`build_orphan_listing_sql`) is the exception: shown to the operator
and never run by the tool, it names them as they are, placeholders or not.

A MySQL statement here runs through SQLAlchemy ``text()``, so it names every identifier
through :func:`_text_mysql_identifier` / :func:`_text_mysql_table`: the source receives
each name exactly, ``:`` included.
"""

from __future__ import annotations

import re
from typing import Mapping, Optional, Sequence

from psycopg import sql

# _pg_table_identifier is the Full Load's (one split rule for a target table name); its name
# here stays importable (the validator, the schema applier, scripts and the harness use it).
from dsql_migrator.core.batched_import import _ParamSafeIdentifier, _pg_table_identifier
from dsql_migrator.core.converter import (
    is_spatial_mysql_type,
    map_mysql_type,
    mysql_enum_set_members,
    parse_target_column_types,
    parse_target_value_specs,
)
from dsql_migrator.core.exporter_mysql import _CHARACTER_TARGET_KINDS
from dsql_migrator.core.models import ColumnDef, ForeignKeyDef, SourceType, TableDef
from dsql_migrator.core.mysql_zero_dates import (
    invalid_sql,
    temporal_base,
    unmapped_columns,
    zero_date_mapping,
    zero_sql,
)
from dsql_migrator.core.source_dialect import dialect_for
from dsql_migrator.core.source_dialect.base import text_safe
from dsql_migrator.core.source_dialect.mysql import (
    is_printed_inexactly,
    is_single_precision_float,
)

# A length/precision/scale modifier "(N)" / "(p,s)" anywhere in a type string, used to
# reduce a format_type spelling to its base for a timetz classification (e.g.
# "time(6) with time zone" -> "time with time zone"). Mirrors converter_postgres.
_TYPE_MODIFIER_RE = re.compile(r"\(\s*\d+\s*(?:,\s*\d+\s*)?\)")

# Number of leading MD5 hex digits used to build a per-row checksum token. 15
# hex digits = 60 bits, which stays positive in both MySQL's unsigned CONV and
# PostgreSQL's signed bigint, so equal data yields equal checksums on both.
_CHECKSUM_HEX_DIGITS = 15

# PostgreSQL / Aurora DSQL cap a function call at FUNC_MAX_ARGS = 100 arguments, so
# ``concat_ws('|', v1, ..., vN)`` (N+1 args) fails at N >= 100 with "cannot pass more
# than 100 arguments to a function". A table can legitimately have up to 255 columns
# (see the assessor's column limit), so a wide table's per-row checksum would error on
# the target. When the term count would exceed the limit, the per-row token NESTS MD5s:
# hash each group of <= _CONCAT_MAX_TERMS rendered columns, then MD5 the group hashes.
# The nesting is applied IDENTICALLY on both engines so equal data still hashes equally
# (MySQL's own argument limit is higher, but the nested shape MUST match to compare).
# Group MD5s are 32 lowercase hex chars on both engines (no '|'/'~'), so the outer
# concat needs no re-escaping and stays injective; group order is fixed, so the nested
# form is exactly as deterministic as the flat one. A count <= _CONCAT_MAX_TERMS emits
# the ORIGINAL flat SQL unchanged, so narrow tables (and their golden tests) don't move.
_CONCAT_MAX_TERMS = 96


def _quote_mysql_identifier(name: str) -> str:
    """Quote a MySQL identifier with backticks, escaping embedded backticks (the MySQL
    dialect's ``quote_identifier``)."""
    return dialect_for(SourceType.MYSQL).quote_identifier(name)


def _quote_mysql_table(name: str) -> str:
    """Quote a possibly schema-qualified table name as ``\\`schema\\`.\\`table\\```.

    Cluster-wide introspection qualifies names as ``database.table``; quoting the
    whole string as one identifier yields ``\\`database.table\\``` which MySQL
    reads as a single table in the (unset) current database -- causing "1046, No
    database selected". Split on the first dot so each part is quoted
    independently; an unqualified name quotes as before. The MySQL dialect's
    ``quote_table``.
    """
    return dialect_for(SourceType.MYSQL).quote_table(name)


def _text_mysql_identifier(name: str) -> str:
    """:func:`_quote_mysql_identifier` for the MySQL builders here, whose statements run
    through SQLAlchemy ``text()`` (:func:`~dsql_migrator.core.source_dialect.base.
    text_safe`): a ``:`` in the name reaches the source as written."""
    return text_safe(_quote_mysql_identifier(name))


def _text_mysql_table(name: str) -> str:
    """:func:`_quote_mysql_table` for a statement run through ``text()``
    (:func:`_text_mysql_identifier`)."""
    return text_safe(_quote_mysql_table(name))


def _param_safe(statement: "sql.Composable") -> "sql.Composable":
    """``statement`` with each name composed by the Full Load's
    :class:`~dsql_migrator.core.batched_import._ParamSafeIdentifier`: the form of a statement
    a normal psycopg cursor runs WITH parameters -- each page after a keyset cursor.

    Given parameters, psycopg reads the whole text for ``%`` placeholders, quoted names
    included, and turns ``%%`` back into ``%``: a table, column or key named ``pct%off``
    failed that read, ``a%sb`` became a placeholder and ``x%%y`` reached the server as
    ``x%y``. With each ``%`` of a name doubled the server receives the name itself; a name
    without one, and every other part of the statement, comes out unchanged. Only for a
    statement executed with parameters: without them nothing is read and the doubling would
    stay (a first page, or anything the PostgreSQL source shim runs without parameters).
    """
    if isinstance(statement, sql.Composed):
        return sql.Composed([_param_safe(part) for part in statement])
    if isinstance(statement, sql.Identifier) and not isinstance(
        statement, _ParamSafeIdentifier
    ):
        return _ParamSafeIdentifier(*statement._obj)
    return statement


# Cross-engine NULL sentinel for checksum/PK-token rendering. It MUST be
# backslash-free, NUL-free, and separator('|')-free so it parses to the SAME
# bytes under MySQL's backslash-escaping AND PostgreSQL's standard_conforming_
# strings (DSQL default). The old '\0' emitted a single NUL on MySQL but the
# two-char string 0x5C30 on PG, so any NULL-bearing row hashed differently on
# each engine -- the confirmed migration_edge.edge_text false-mismatch. NUL is
# also invalid in PG text, so it is correctly avoided.
# NULL sentinel. Must be UN-forgeable by a real (escaped) value: the per-value
# escape below turns every '~' into '~~', so an escaped real value never contains a
# LONE '~' followed by a non-'~'/non-'|' char. '~N' is exactly that shape, so no real
# value can produce it -- closing the old '<NULL>'-vs-literal-'<NULL>' collision.
# Backslash-free and NUL-free so it is byte-identical under MySQL backslash-escaping
# AND PostgreSQL standard_conforming_strings (see the history note that motivated it).
_NULL_SENTINEL = "~N"

# Concat-separator escape. CONCAT_WS('|', ...) joins with '|', so a value CONTAINING
# '|' could shift a delimiter across a column boundary -- CONCAT_WS('|','a|','b') and
# CONCAT_WS('|','a','|b') both yield 'a||b', a within-row token collision (false MATCH
# over unequal data). Escaping each value ('~'->'~~' then '|'->'~|') leaves the
# separator as the ONLY unescaped '|', making the concatenation injective. Backslash-
# free by design (a backslash scheme diverged between MySQL and PG before -- see the
# sentinel note). Applied IDENTICALLY on both engines so equal data still hashes equally.


def _mysql_concat_term(expr: str) -> str:
    """Wrap a MySQL render expr: escape the separator, then COALESCE NULL -> sentinel."""
    return (
        f"COALESCE(REPLACE(REPLACE({expr}, '~', '~~'), '|', '~|'), "
        f"'{_NULL_SENTINEL}')"
    )


def _pg_concat_term(expr: "sql.Composed") -> "sql.Composed":
    """PG counterpart of :func:`_mysql_concat_term` (byte-identical escaping)."""
    return sql.SQL(
        "COALESCE(replace(replace({e}, '~', '~~'), '|', '~|'), {s})"
    ).format(e=expr, s=sql.Literal(_NULL_SENTINEL))


# Aurora DSQL stores an UNCONSTRAINED ``numeric`` (no declared precision/scale) at its
# documented default of ``numeric(18,6)`` -- so a PostgreSQL-source unconstrained numeric
# lands with 6 fractional digits on the target. The checksum rounds such a column to this
# scale on both sides so equal values match (see ``_pg_checksum_expr``).
_DSQL_DEFAULT_NUMERIC_SCALE = 6
_DSQL_DEFAULT_NUMERIC_PRECISION = 18

# MySQL's largest DECIMAL scale: CAST(... AS DECIMAL(65, s)) fails above it.
_MYSQL_MAX_DECIMAL_SCALE = 30

# The values a type holds, by its name in either source engine or on Aurora DSQL.
_TYPE_FAMILIES: "dict[str, str]" = {
    name: family
    for family, names in {
        "integer": ("tinyint", "smallint", "mediumint", "int", "integer", "bigint", "int2",
                    "int4", "int8", "year", "smallserial", "serial", "bigserial"),
        "numeric": ("numeric", "decimal", "dec"),
        "money": ("money",),
        "float": ("float", "double", "double precision", "real", "float4", "float8"),
        "bit": ("bit",),
        "varbit": ("bit varying", "varbit"),
        "boolean": ("boolean", "bool"),
        "character": ("char", "character", "bpchar", "varchar", "character varying", "text",
                      "citext", "tinytext", "mediumtext", "longtext", "enum", "set"),
        "date": ("date",),
        "time": ("time", "time without time zone"),
        "timetz": ("timetz", "time with time zone"),
        "timestamp": ("timestamp", "timestamp without time zone", "datetime"),
        "timestamptz": ("timestamptz", "timestamp with time zone"),
        "bytea": ("bytea", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"),
        "uuid": ("uuid",),
        "json": ("json",),
        "jsonb": ("jsonb",),
        "inet": ("inet",),
        "cidr": ("cidr",),
        "macaddr": ("macaddr",),
        "macaddr8": ("macaddr8",),
        "oid": ("oid",),
        "hstore": ("hstore",),
        "vector": ("vector", "halfvec"),
    }.items()
    for name in names
}

_REAL_NAMES = frozenset({"real", "float4"})

# Extension types, whose name PostgreSQL may qualify with the extension's schema.
_EXTENSION_TYPES = frozenset({"citext", "hstore", "vector", "halfvec"})

# How a column is rendered (_checksum_kind), by the families of its source type and of its
# applied one. A pair that is not here has no text that is equal on both ends exactly when the
# stored value is right, or no valid statement at all: the column is left out and named.
_KIND_BY_APPLIED: "dict[str, str]" = {
    "bytea": "binary",
    **{family: family for family in (
        "boolean", "timestamp", "timestamptz", "time", "timetz", "numeric", "float", "json")},
}
_MYSQL_KINDS: "dict[str, dict[str, str]]" = {
    "integer": {"integer": "plain", "numeric": "numeric", "boolean": "boolean",
                "character": "plain"},
    "numeric": {"integer": "numeric", "numeric": "numeric", "boolean": "boolean",
                "character": "plain"},
    "bit": {"integer": "bit", "numeric": "numeric", "boolean": "boolean", "character": "bit"},
    # MySQL's text of a float is not PostgreSQL's: another exponent, and at other sizes.
    "float": {"float": "float", "integer": "float_integer", "boolean": "boolean"},
    "date": {"date": "plain", "timestamp": "timestamp", "timestamptz": "timestamptz",
             "character": "plain"},
    "timestamp": {"timestamp": "timestamp", "timestamptz": "timestamptz", "time": "time",
                  "date": "timestamp_date", "character": "text_timestamp"},
    # Durations outside 0..24h: a count of microseconds, whichever spelling was stored.
    "time": {"time": "time", "interval": "duration", "character": "duration"},
    "character": {"character": "plain", "integer": "parsed_integer", "numeric": "parsed_numeric",
                  "boolean": "parsed_boolean", "uuid": "text_uuid", "date": "parsed_date",
                  "time": "parsed_time", "timestamp": "parsed_timestamp",
                  "timestamptz": "parsed_timestamptz", "inet": "parsed_inet",
                  "cidr": "parsed_inet", "macaddr": "parsed_macaddr", "bytea": "parsed_bytea"},
    "bytea": {"bytea": "binary", "character": "text_binary", "uuid": "binary_uuid"},
    "spatial": {"bytea": "binary", "character": "text_binary"},
    # json keeps the text it was written with, and MySQL's spacing is not the CDC sink's.
    # jsonb prints one canonical text whatever wrote the row.
    "json": {"json": "json", "jsonb": "plain", "character": "plain"},
}
_PG_KINDS: "dict[str, dict[str, str]]" = {
    "integer": {"integer": "plain", "numeric": "numeric", "float": "exact_number",
                "boolean": "number", "character": "plain"},
    "numeric": {"integer": "numeric", "numeric": "numeric", "float": "exact_number",
                "boolean": "number", "character": "plain"},
    "money": {"integer": "numeric", "numeric": "numeric", "character": "plain"},
    # A numeric stores the float's shortest decimal, an integer the number that it holds.
    "float": {"float": "float", "integer": "exact_number", "numeric": "number",
              "boolean": "number", "character": "float_text"},
    "boolean": {"boolean": "boolean", "integer": "number", "numeric": "number",
                "float": "number", "character": "plain"},
    # number: a bit(1) only (_checksum_kind). The digits of a longer one are no decimal number.
    "bit": {"integer": "bit_integer", "numeric": "number", "float": "number",
            "boolean": "number", "character": "plain"},
    "varbit": {"character": "plain"},
    # Read as the applied type first (text_read_as).
    "character": {
        **dict.fromkeys(("character", "integer", "interval", "inet", "cidr", "macaddr",
                         "macaddr8"), "plain"),
        **_KIND_BY_APPLIED, "date": "timestamp", "float": "text_float", "uuid": "text_uuid",
        "jsonb": "text_json",
    },
    "date": {"date": "plain", "timestamp": "timestamp", "timestamptz": "timestamptz",
             "character": "plain"},
    "timestamp": {"timestamp": "timestamp", "timestamptz": "timestamptz",
                  "date": "timestamp_date", "time": "cast_time", "character": "plain"},
    "timestamptz": {"timestamp": "timestamp", "timestamptz": "timestamptz",
                    "date": "timestamptz_date", "time": "cast_time", "character": "plain"},
    "time": {"time": "time", "timetz": "timetz", "interval": "plain", "character": "plain"},
    "timetz": {"timetz": "timetz", "time": "cast_time", "character": "plain"},
    # As an interval's text, which a time of day prints the same: a day or a month shows.
    "interval": {"interval": "plain", "time": "plain", "character": "plain"},
    "bytea": {"bytea": "binary", "character": "plain"},
    "uuid": {"uuid": "plain", "character": "plain"},
    "json": {"json": "json", "jsonb": "text_json", "character": "plain"},
    "jsonb": {"jsonb": "plain", "character": "plain"},
    "inet": {"inet": "inet", "cidr": "plain", "character": "inet"},
    "cidr": {"cidr": "plain", "inet": "plain", "character": "plain"},
    "macaddr": {"macaddr": "plain", "character": "plain"},
    "macaddr8": {"macaddr8": "plain", "character": "plain"},
    "oid": {"oid": "plain", "integer": "plain", "character": "plain"},
    "array": {"jsonb": "array_json", "character": "plain"},
    "hstore": {"hstore": "plain", "jsonb": "array_json", "character": "plain"},
    "vector": {"vector": "plain", "jsonb": "vector_json", "character": "plain"},
}

# What a PostgreSQL character column is read as before it is rendered (text_read_as). uuid,
# jsonb and numeric have a rendering of their own.
_PG_TEXT_READ_AS = frozenset({
    "boolean", "bytea", "date", "time", "timetz", "timestamp", "timestamptz", "interval",
    "integer", "float", "inet", "cidr", "macaddr", "macaddr8",
})

# The longest MySQL text matched against a pattern below. MySQL 8.0 gives up on one of
# megabytes, which would fail the statement; no value of these types is this long.
_MYSQL_PATTERN_LENGTH = 1000

_CLOCK_PATTERN = "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{0,5}[1-9])?"
_OCTET_PATTERN = "(0|[1-9][0-9]{0,2})"
# A MySQL text that is what Aurora DSQL prints for the value it reads from it, by its kind.
_PRINTED_AS_WRITTEN = {
    "parsed_date": "[0-9]{4}-[0-9]{2}-[0-9]{2}",
    "parsed_time": _CLOCK_PATTERN,
    "parsed_timestamp": "[0-9]{4}-[0-9]{2}-[0-9]{2} " + _CLOCK_PATTERN,
    "parsed_timestamptz": "[0-9]{4}-[0-9]{2}-[0-9]{2} " + _CLOCK_PATTERN,  # in UTC
    "parsed_integer": "(0|-?[1-9][0-9]*)",
    "parsed_numeric": "-?[0-9]{1,35}([.][0-9]{1,30})?",  # what a DECIMAL(65, 30) holds
    "parsed_inet": f"({_OCTET_PATTERN}[.]){{3}}{_OCTET_PATTERN}/(0|[1-9][0-9]?)",
}

# What a MySQL row counts as in a sum of row tokens when its SQL does not read a text of it:
# more than the tokens of all rows add up to, so a sum tells whether it holds such a row.
UNREAD_TOKEN = 10**30

# A PostgreSQL text that a real or a numeric reads as a decimal number (not NaN, inf or 0x1F).
_PG_DECIMAL_PATTERN = (
    "^[[:space:]]*[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][-+]?[0-9]+)?[[:space:]]*$"
)
# A digit after a space inside a text that PostgreSQL reads as a time: a date is before it.
_PG_DATED_CLOCK_PATTERN = "[^[:space:]][[:space:]]+[0-9]"


def checksum_target_types(create_ddl: str) -> dict[str, str]:
    """``{column: applied target type}`` of an applied CREATE TABLE, for
    ``ColumnDef.target_type``: :func:`~dsql_migrator.core.converter.parse_target_column_types`,
    with the precision and scale of a ``numeric(p,s)`` kept, which the CHECKSUM compares by."""
    types = parse_target_column_types(create_ddl)
    for column, spec in parse_target_value_specs(create_ddl).items():
        # A bare numeric keeps its bare spelling (its type_sql is a description).
        if column in types and spec.type_sql.startswith("numeric("):
            types[column] = spec.type_sql
    return types


def _type_base(type_string: Optional[str]) -> str:
    """``type_string`` without its modifier, lower-cased ('' for none)."""
    return (type_string or "").split("(", 1)[0].strip().lower()


def _type_family(spelled: Optional[str]) -> Optional[str]:
    """The family (:data:`_TYPE_FAMILIES`) of the type ``spelled``, or ``None``: a domain, or a
    type the CHECKSUM has no rule for."""
    name = " ".join(_TYPE_MODIFIER_RE.sub("", spelled or "").lower().split())
    if name.endswith("[]"):
        return "array"
    if name.startswith("interval"):  # interval day to second
        return "interval"
    unqualified = name.rpartition(".")[2].strip('"')
    return _TYPE_FAMILIES.get(unqualified if unqualified in _EXTENSION_TYPES else name)


def _source_family(column: "ColumnDef", source_is_postgres: bool) -> Optional[str]:
    """The family of the type ``column`` is stored as on the source (a domain's base type)."""
    if source_is_postgres:
        if column.type_kind == "enum":
            return "character"
        return _type_family(column.base_type or column.mysql_type)
    # MySQL only: PostgreSQL has a point and a polygon of its own, which are not bytes.
    if is_spatial_mysql_type(column.mysql_type):
        return "spatial"
    # MySQL appends attributes ('float unsigned') and an ENUM's members.
    name = column.mysql_type.partition("(")[0].split()
    return _type_family(column.mysql_type) or (_type_family(name[0]) if name else None)


def _applied_family(column: "ColumnDef", source_is_postgres: bool) -> Optional[str]:
    """The family of the type ``column`` has on Aurora DSQL: its applied type, or, for a table
    whose DDL could not be read, the one Schema Conversion gives it."""
    if column.target_type:
        return _type_family(column.target_type)
    if source_is_postgres:
        from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type

        stored = column.base_type or column.mysql_type
        return _type_family(substitute_pg_unsupported_type(stored)[0] or stored)
    try:
        return _type_family(map_mysql_type(column.mysql_type)[0])
    except ValueError:
        return _type_family(column.mysql_type)


def _source_base(column: "ColumnDef") -> str:
    """The bare name of the type a PostgreSQL ``column`` is stored as (a domain's base type)."""
    return _TYPE_MODIFIER_RE.sub("", column.base_type or column.mysql_type).strip().lower()


def _applied_numeric_spec(column: "ColumnDef") -> tuple[int, int]:
    """``(precision, scale)`` of the applied numeric type; a bare one is numeric(18,6)."""
    inside = (column.target_type or "").partition("(")[2].partition(")")[0]
    parts = [part.strip() for part in inside.split(",") if part.strip()]
    try:
        return int(parts[0]), int(parts[1]) if len(parts) > 1 else 0
    except (IndexError, ValueError):
        return _DSQL_DEFAULT_NUMERIC_PRECISION, _DSQL_DEFAULT_NUMERIC_SCALE


def _decimal_scale(mysql_type: str) -> int:
    """Return the declared scale of a MySQL DECIMAL(p,s) (default 0).

    ``DECIMAL`` / ``DECIMAL(p)`` have scale 0; ``DECIMAL(p, s)`` returns ``s``.
    Used to pin a canonical fixed-scale rendering on BOTH engines so a stored-
    scale / trailing-zero difference cannot cause a cross-engine false-mismatch.
    """
    inside = mysql_type.partition("(")[2].partition(")")[0]
    parts = [p.strip() for p in inside.split(",") if p.strip()]
    if len(parts) >= 2:
        try:
            return int(parts[1])
        except ValueError:
            return 0
    return 0


def _numeric_render_scale(column: "ColumnDef", source_is_postgres: bool) -> int:
    """Fixed scale to render a ``numeric`` column at, on BOTH engines, for the checksum.

    A DECLARED scale -- ``numeric(p,s)`` / ``numeric(p)`` (== scale 0) / any MySQL
    ``DECIMAL(p[,s])`` -- is rendered at that exact scale so a stored-scale / trailing-zero
    difference can never false-mismatch cross-engine.

    An UNCONSTRAINED ``numeric`` (bare, no parens -> arbitrary precision AND scale) exists
    ONLY for a PostgreSQL source. Aurora DSQL stores such a column at its DEFAULT
    ``numeric(18,6)``, so a source value is rounded to 6 fractional digits on the target
    (0.5 -> 0.500000). Rounding BOTH sides to 6 lets an equal value match despite the
    source's arbitrary scale, while a difference WITHIN what DSQL can store is still caught
    (scale 0 -- the old bug -- hid the whole fraction -> false MATCH; raw ``::text``
    false-MISMATCHED 0.5 vs 0.500000). That >6-digit rounding is a SCHEMA decision surfaced
    at Schema Conversion (the bare-``numeric`` warning; see
    ``converter_postgres.unconstrained_numeric_note``), not a hidden Validation mask.

    An applied type with MORE decimal places than the source is compared at its own scale (a
    bare one at 6): at the source's, a difference in the places it adds was reported as a
    match. One with fewer is not: the rounding it did has to keep showing as a difference. An
    integer adds none. A character column declares no scale, and is compared at 6 or at the
    applied one.

    ``source_is_postgres`` gates the scale-6 default so it NEVER applies to a MySQL source:
    MySQL's paren-less spellings include ``bigint unsigned`` (MySQL 8.0.19+ / 8.4 / Aurora
    MySQL 3 report ``COLUMN_TYPE`` with no display width), which maps to ``numeric(20,0)``
    -- an integer.
    """
    if source_is_postgres:
        declared = column.base_type or column.mysql_type
        known = _type_family(declared) == "numeric" and "(" in declared
    else:
        declared = column.mysql_type
        known = _source_family(column, False) != "character"
    scale = _decimal_scale(declared) if known else _DSQL_DEFAULT_NUMERIC_SCALE
    if _type_family(column.target_type) == "numeric":
        scale = max(scale, _applied_numeric_spec(column)[1])
    return scale if source_is_postgres else min(scale, _MYSQL_MAX_DECIMAL_SCALE)


def has_numeric_checksum_column(table: TableDef, source_is_postgres: bool = False) -> bool:
    """Does ``table`` hold a column the CHECKSUM renders through ``round()``?

    ``numeric`` is the ONLY render family whose expression DISCARDS information: every
    other kind casts losslessly (``::text``, ``encode(...,'hex')``, ``to_char(...'US')``),
    while the numeric arm rounds to a FIXED scale on both engines
    (:func:`_numeric_render_scale`). Used to scope the stale-scale check
    (:func:`stale_numeric_render_scales`) to the only tables where a stale declared
    scale can hide a difference, so a table with no numeric column costs no extra read.
    """
    return any(
        _checksum_kind(column, source_is_postgres) in ("numeric", "parsed_numeric")
        for column in table.columns
    )


def stale_numeric_render_scales(
    table: TableDef,
    fresh_types: "Mapping[str, str]",
    source_is_postgres: bool,
) -> "list[tuple[str, str, str]]":
    """Numeric columns whose render scale disagrees with the CURRENT source type. Pure.

    Returns ``[(column, inventory_type, fresh_type)]`` -- empty when every numeric
    column still renders at the same scale.

    Why this has to be checked. The numeric arm of :func:`_pg_checksum_expr` rounds
    BOTH ends to :func:`_numeric_render_scale`, which is derived from
    ``column.mysql_type`` -- the spelling captured at Step 1 (Evaluation) and then
    persisted with the session. That rounding is DELIBERATE (a stored-scale /
    trailing-zero difference, and DSQL's ``numeric(18,6)`` default for an unconstrained
    source ``numeric``, must still compare equal) and is NOT removed here. But if the
    source column's DECLARED scale changed after Step 1 -- e.g. ``ALTER ... TYPE
    numeric(12,4)`` over a target still declared ``numeric(12,2)`` -- both ends get
    rounded to the OLD scale 2 and the extra digits are discarded on BOTH sides, so
    unequal data hashes EQUALLY. Measured on PostgreSQL 17.11 with this module's own
    builder: source ``numeric(12,4)`` 1.2345/9.8765/5.0000 vs target ``numeric(12,2)``
    1.23/9.88/5.00 both checksummed ``2909180158483770255`` (a MATCH over data that
    differs in 2 of 3 rows); rendering from the FRESH types gave
    ``2657482466277275930`` vs ``2909180158483770255``, i.e. the correct divergence.

    ``fresh_types`` maps column name -> the source's CURRENT declared type, read from
    the catalog at validation time in the SAME spelling Step 1 records (MySQL
    ``COLUMN_TYPE``; PostgreSQL ``format_type(atttypid, atttypmod)``) -- verified
    byte-identical across 151 columns / 28 tables on PostgreSQL 17.11, including
    domains, enums, arrays, ``bit varying`` and ``interval day to second(3)``. Only
    the derived SCALE is compared, never the raw strings, so a harmless spelling or
    case difference can never raise a false alarm. A column missing from
    ``fresh_types`` is skipped (nothing to compare against).
    """
    stale: list[tuple[str, str, str]] = []
    for column in table.columns:
        if _checksum_kind(column, source_is_postgres) not in ("numeric", "parsed_numeric"):
            continue
        fresh = fresh_types.get(column.name)
        if not fresh or fresh == column.mysql_type:
            continue
        recorded = _numeric_render_scale(column, source_is_postgres)
        current = _numeric_render_scale(
            column.model_copy(update={"mysql_type": fresh, "base_type": None}),
            source_is_postgres,
        )
        if recorded != current:
            stale.append((column.name, column.mysql_type, fresh))
    return stale


def text_read_as(column: "ColumnDef") -> Optional[str]:
    """The type a PostgreSQL source's character or enum column was edited to, when the CHECKSUM
    reads the text as that type, or ``None``.

    Full Load and the CDC sink send the text untyped, so Aurora DSQL parses it. One expression
    renders both ends, and the source's is still text: ``to_char`` and ``encode`` do not take
    text (42883), and '2024/01/02' or '007' is not how the stored value prints. The cast parses
    it the same way, and is the identity on the target. A value the type refuses fails the
    statement; Aurora DSQL refused that row too."""
    applied = _type_family(column.target_type)
    if applied not in _PG_TEXT_READ_AS or _source_family(column, True) != "character":
        return None
    if applied in ("integer", "float"):  # by its own name: bigint, and int for a serial
        return _type_base(column.target_type).replace("serial", "int")
    return applied


def _checksum_kind(column: "ColumnDef", source_is_postgres: bool = False) -> str:
    """The render family of ``column``: how both ends print its value for the CHECKSUM.

    One lookup in :data:`_MYSQL_KINDS` / :data:`_PG_KINDS`, by what the source type and the
    APPLIED target type hold, so a type edited in Schema Conversion is compared by the value
    that Full Load and CDC store for it. ``"float"`` (of a MySQL source), ``"json"`` and
    ``"omitted"`` are left out, and the column is named in the result
    (:func:`_checksum_omits_column`). ``"plain"`` is the engine's own text of the value.
    """
    source = _source_family(column, source_is_postgres)
    applied = _applied_family(column, source_is_postgres)
    kinds = (_PG_KINDS if source_is_postgres else _MYSQL_KINDS).get(source or "")
    if kinds is None:
        if source_is_postgres:  # Schema Conversion keeps its text
            return "plain" if applied in (None, "character") else "omitted"
        return _KIND_BY_APPLIED.get(applied or "", "plain")
    if applied is None and source_is_postgres:  # a domain: it prints as its base type
        return "plain"
    kind = kinds.get(applied or "", "omitted")
    if kind == "inet" and _type_base(column.target_type) in ("char", "character", "bpchar"):
        return "plain"  # inet does not read the padding
    if source == kind == "float" and source_is_postgres and (
        _source_base(column) not in _REAL_NAMES
        and _type_base(column.target_type) not in ("", "double precision", "float8")
    ):
        return "double_on_real"
    if source == "bit" and source_is_postgres:
        longest = {"bit_integer": 64, "number": 1}.get(kind)
        if longest is not None and _bit_length(column) > longest:
            return "omitted"
    elif source == "bit" and kind == "numeric" and not _numeric_render_scale(column, False):
        return "bit"
    return kind


def _bit_length(column: "ColumnDef") -> int:
    """The declared length of a PostgreSQL ``bit(n)`` (1 for a bare one)."""
    inside = (column.base_type or column.mysql_type).partition("(")[2].partition(")")[0]
    return int(inside) if inside.strip().isdigit() else 1


def _mysql_wall_clock(value: str) -> str:
    """``value`` (a MySQL temporal) as PostgreSQL prints a timestamp: no zeros at the end of the
    fraction, and no point without one. %f always prints six digits, so a whole second keeps
    its own zeros."""
    return (
        "TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM "
        f"DATE_FORMAT({value}, '%Y-%m-%d %H:%i:%s.%f')))"
    )


def _mysql_midnight_as_date(value: str) -> str:
    """``value`` as a date, with its time of day when that is not midnight: a date drops it."""
    return (
        "TRIM(TRAILING ' 00:00:00.000000' FROM "
        f"DATE_FORMAT({value}, '%Y-%m-%d %H:%i:%s.%f'))"
    )


def _mysql_parsed_text(column: "ColumnDef", ident: str, kind: str) -> str:
    """The text of ``column`` when Aurora DSQL prints the value it reads from it the same way,
    or NULL: Aurora DSQL is then asked how it reads the text
    (:func:`build_pg_read_texts_sql`). A pattern here only saves that question."""
    pattern = _PRINTED_AS_WRITTEN.get(kind)
    if pattern is None:
        return "NULL"
    raw = f"CAST({ident} AS CHAR)"
    printed = subject = raw
    if kind == "parsed_inet":  # which prints the /32
        printed = subject = f"CONCAT({raw}, IF(LOCATE('/', {raw}) > 0, '', '/32'))"
    elif kind == "parsed_numeric":
        printed = f"CAST({raw} AS DECIMAL(65, {_numeric_render_scale(column, False)}))"
    # MySQL 8's $ also matches before a line break at the end of the text.
    return (
        f"CASE WHEN LENGTH({raw}) <= {_MYSQL_PATTERN_LENGTH} AND {subject} REGEXP '^{pattern}$' "
        f"AND RIGHT({subject}, 1) REGEXP '[0-9]' THEN {printed} END"
    )


def _mysql_checksum_expr(column: "ColumnDef", *, key: bool = False) -> Optional[str]:
    """Inner MySQL render expression for one column (``None`` = omit from checksum).

    Normalizes each divergent type to the SAME canonical text the PG side
    produces (see :func:`_pg_checksum_expr`), by the column's :func:`_checksum_kind`. This
    renderer is used ONLY for a MySQL source, so leaving FLOAT/DOUBLE out is MySQL-only -- a
    PostgreSQL source's floats ARE value-compared (see :func:`_pg_checksum_expr`).

    A DATE / DATETIME / TIMESTAMP column is rendered through
    :meth:`~dsql_migrator.core.mysql_zero_dates.ZeroDateMapping.sql` (G150): a zero or
    invalid date becomes the value Full Load and CDC write for it before it is rendered, so
    a table whose only differences are such values matches, and any other value is
    rendered exactly as before. A primary-key or unique-key column (``key``) is rendered as
    stored, as Full Load leaves it (G154, G187,
    :func:`~dsql_migrator.core.mysql_zero_dates.zero_date_mappings`).
    """
    ident = _text_mysql_identifier(column.name)
    kind = _checksum_kind(column)
    mapping = None if key else zero_date_mapping(column)
    value = mapping.sql(ident) if mapping is not None else ident
    if kind in ("binary", "text_binary", "binary_uuid"):
        # Spatial -> ST_AsBinary (matches the loader's stored WKB); then lower-hex
        # to match PG encode(bytea,'hex'). MySQL HEX() is UPPERCASE -> LOWER().
        stored = f"ST_AsBinary({ident})" if is_spatial_mysql_type(column.mysql_type) else ident
        digits = f"LOWER(HEX({stored}))"
        if kind != "text_binary":
            return digits
        # bytea's own text: a backslash, x and the digits. CHAR(92) needs no sql_mode.
        return f"CONCAT(CHAR(92 USING utf8mb4), 'x', {digits})"
    if kind == "bit":
        # BIT(n) target is an integer; render the numeric value (matches PG int text).
        return f"CAST({ident} AS UNSIGNED)"
    if kind == "boolean":
        # TINYINT(1) target is boolean; render PG's 'true'/'false' words. The IS NULL
        # guard is REQUIRED: without it a NULL renders 'true' (NULL = 0 is UNKNOWN, so
        # the CASE falls to ELSE), which both (a) FALSE-MISMATCHES a correctly-migrated
        # NULL->NULL row (PG col::text is NULL -> the '~N' sentinel) and (b) FALSE-MATCHES
        # a source-NULL vs target-TRUE row (both 'true'). Returning NULL for a NULL input
        # routes it through the shared COALESCE(..., '~N') sentinel like every other type.
        return f"CASE WHEN {ident} IS NULL THEN NULL WHEN {ident} = 0 THEN 'false' ELSE 'true' END"
    if kind.startswith("parsed_"):
        return _mysql_parsed_text(column, ident, kind)
    if kind == "timestamp_date":
        return _mysql_midnight_as_date(value)
    if kind in ("timestamp", "timestamptz"):
        # Fixed 6-digit fraction, no zone -> matches PG to_char(... 'YYYY-MM-DD HH24:MI:SS.US').
        return f"DATE_FORMAT({value}, '%Y-%m-%d %H:%i:%s.%f')"
    if kind == "text_timestamp":
        trimmed = _mysql_wall_clock(value)
        if not key:
            return trimmed
        # A key's zero or invalid date is loaded as MySQL prints it, with every digit.
        return (
            f"CASE WHEN {zero_sql(ident)} OR {invalid_sql(ident)} "
            f"THEN CAST({ident} AS CHAR) ELSE {trimmed} END"
        )
    if kind == "time":
        # TIME_FORMAT, not DATE_FORMAT: DATE_FORMAT reads a TIME as a DATETIME (today plus
        # the time), so 24:00:00 -- which Aurora DSQL's time holds and Full Load writes --
        # printed as the next day's 00:00:00 and could never match. Identical for
        # 00:00:00..23:59:59.999999.
        return f"TIME_FORMAT({value}, '%H:%i:%s.%f')"
    if kind == "duration":
        # Signed microseconds; HOUR/MINUTE/SECOND/MICROSECOND of a negative TIME are the
        # magnitude's parts, so the sign is applied once.
        return (
            f"CAST(IF({ident} < TIME'00:00:00', -1, 1) * ((HOUR({ident}) * 3600 + "
            f"MINUTE({ident}) * 60 + SECOND({ident})) * 1000000 + MICROSECOND({ident})) "
            "AS CHAR)"
        )
    if kind == "numeric":
        # Pin the canonical scale so a stored-scale/trailing-zero difference cannot
        # diverge. CAST(... AS DECIMAL(65, s)) prints a plain fixed-scale decimal
        # with NO grouping commas (FORMAT() would add them), matching the PG
        # round(col, s)::text side byte-for-byte -- see the sweep recorded at that renderer:
        # every in-range (value, scale) pair agrees, and the only old-vs-new divergence is the
        # |round(v,s)| >= 10^65 overflow band, which MySQL cannot reach (DECIMAL caps at 65).
        scale = _numeric_render_scale(column, source_is_postgres=False)
        return f"CAST({ident} AS DECIMAL(65, {scale}))"
    if kind == "float_integer":
        # A whole number as the integer it is: MySQL prints, and casts to DECIMAL, only the
        # shortest decimal that names the float. Any other keeps its point or its exponent,
        # which no integer has (+ 0e0: of a FLOAT, MySQL prints 6 digits only).
        whole = f"CAST({ident} AS SIGNED)"
        return f"IF({ident} = {whole}, CAST({whole} AS CHAR), CAST({ident} + 0e0 AS CHAR))"
    if kind == "text_uuid":
        return (
            f"LOWER(REPLACE(REPLACE(REPLACE(CAST({ident} AS CHAR), '-', ''), '{{', ''), "
            "'}', ''))"
        )
    if kind in ("float", "json", "omitted"):
        return None
    if "zerofill" in column.mysql_type.lower() or _type_base(column.mysql_type) == "year":
        # A MySQL ZEROFILL integer is stored as a plain integer on the target (the
        # converter strips the display attribute), rendering e.g. "42". But ZEROFILL is
        # a DISPLAY attribute and CAST(col AS CHAR) applies it, emitting "00042" -- a
        # false checksum mismatch against the target's "42". Arithmetic (col + 0)
        # produces a plain numeric result that has no ZEROFILL padding, so it matches.
        # A YEAR likewise: the zero year prints as "0000", while Full Load and CDC store the
        # number 0, whatever the target type.
        return f"CAST({ident} + 0 AS CHAR)"
    if _type_base(column.mysql_type) == "json":
        # As Full Load sends it (exporter_mysql.json_text). CHAR(92) needs no sql_mode.
        return (
            f"REPLACE(CAST({ident} AS CHAR), CHAR(10 USING utf8mb4), "
            "CONCAT(CHAR(92 USING utf8mb4), 'n'))"
        )
    return f"CAST({value} AS CHAR)"


def _pg_era_timestamp(
    column: "sql.Composable", wall_clock: "sql.Composable"
) -> "sql.Composed":
    """A PostgreSQL source's timestamp with its era, or its own text when it is infinite.

    ``to_char`` prints a BC year without the era unless asked, and NULL for ``infinity``, so
    a date that lost its BC, or an infinite one stored as NULL, compared equal. A MySQL source
    has neither, and its DATE_FORMAT text has no era to match.
    """
    return sql.SQL(
        "CASE WHEN isfinite({col}) THEN to_char({clock}, 'YYYY-MM-DD HH24:MI:SS.US BC') "
        "ELSE {col}::text END"
    ).format(col=column, clock=wall_clock)


def _pg_undated(text: "sql.Composable", clock: "sql.Composable") -> "sql.Composed":
    """``clock``, read from ``text``, or the text itself when it holds a date too: a time drops
    that, and it has to show."""
    return sql.SQL(
        "CASE WHEN ({text})::text ~ {dated} THEN ({text})::text ELSE {clock} END"
    ).format(text=text, dated=sql.Literal(_PG_DATED_CLOCK_PATTERN), clock=clock)


def _pg_exact_number(value: "sql.Composable") -> "sql.Composed":
    """The number that ``value``, of any number type, holds, without zeros at the end.

    A float prints the shortest decimal that names it, 1.2345679e+09 for 1234567936, so a whole
    one is printed as the integer it is. NaN and Infinity have no integer, and Infinity no
    numeric before PostgreSQL 14."""
    return sql.SQL(
        "CASE WHEN ({col})::text IN ('NaN', 'Infinity', '-Infinity') THEN ({col})::text "
        "WHEN {col} = trunc({col}) AND {col} >= -9223372036854775808 "
        "AND {col} < 9223372036854775808 THEN ({col})::bigint::text "
        "ELSE trim_scale((({col})::text)::numeric)::text END"
    ).format(col=value)


def _pg_double_on_real(value: "sql.Composable") -> "sql.Composed":
    """The number of a double precision, or of the real that stores it.

    The two print one number with different digits, 0.10000000149011612 and 0.1: a value that a
    real holds exactly is printed as that real, and any other as itself, so a lost digit shows.
    The inner CASE keeps the cast from a value out of a real's range, which would fail the
    statement; 1e-45 rounds up to the smallest real."""
    return sql.SQL(
        "CASE WHEN {col} = CASE WHEN abs({col}) BETWEEN 1e-45 AND 3.4028234663852886e38 "
        "THEN ({col})::real END THEN {as_real} ELSE {as_is} END"
    ).format(
        col=value, as_real=_pg_exact_number(sql.SQL("({})::real").format(value)),
        as_is=_pg_exact_number(value),
    )


def _pg_printed_text(column: "ColumnDef", text: "sql.Composable") -> "sql.Composed":
    """What :func:`_pg_checksum_expr` prints for the value that ``column`` stores of ``text``, a
    text of a MySQL source. What the type drops of it, a date's time of day or a time's date,
    still shows."""
    kind = _checksum_kind(column)
    if kind == "parsed_date":
        return sql.SQL(
            "CASE WHEN CAST({text} AS timestamp) = CAST({text} AS date) "
            "THEN CAST({text} AS date)::text ELSE {text} END"
        ).format(text=text)
    family = _type_family(column.target_type)
    value = sql.SQL("CAST({} AS {})").format(
        text, sql.SQL("bigint" if family == "integer" else family)
    )
    printed = _pg_checksum_expr(column, value=value)
    return _pg_undated(text, printed) if kind == "parsed_time" else printed


def _pg_checksum_expr(
    column: "ColumnDef", source_is_postgres: bool = False,
    value: "Optional[sql.Composable]" = None,
) -> "Optional[sql.Composed]":
    """Inner PG render expression for one column, or for ``value``, one that the column holds
    (``None`` = omit from checksum).

    The byte-identical counterpart of :func:`_mysql_checksum_expr`. This renders the DSQL
    TARGET side for every migration, and ALSO the source side when the source is itself
    PostgreSQL (one PG-16 renderer serves both ends). ``source_is_postgres`` is threaded in
    only so the unconstrained-``numeric`` scale-6 rule fires for a genuine PostgreSQL-source
    bare numeric and NOT for a MySQL paren-less type such as ``bigint unsigned`` (see
    :func:`_numeric_render_scale`).
    """
    ident: "sql.Composable" = sql.Identifier(column.name) if value is None else value
    kind = _checksum_kind(column, source_is_postgres)
    read_as = text_read_as(column) if source_is_postgres else None
    if column.type_kind == "enum" and (read_as is not None or kind == "numeric"):
        ident = sql.SQL("CAST({col} AS text)").format(col=ident)  # an enum has no other cast
    stored = ident
    if read_as is not None:
        # A date as a timestamp: the time of day that it drops has to show.
        cast = "timestamp" if read_as == "date" else read_as
        ident = sql.SQL("CAST({col} AS {kind})").format(col=ident, kind=sql.SQL(cast))
    if kind in ("binary", "parsed_bytea"):
        return sql.SQL("encode({col}, 'hex')").format(col=ident)
    if kind == "parsed_macaddr":
        return sql.SQL("replace({col}::text, ':', '')").format(col=ident)
    if kind == "array_json":
        # ONE expression for both ends, as every kind of a PostgreSQL source needs: the source
        # prints an array as {audio,wireless} and the jsonb target ["audio", "wireless"].
        # to_jsonb gives the second for both, and is the identity on jsonb (live-verified on
        # Aurora DSQL). An hstore likewise.
        return sql.SQL("to_jsonb({col})::text").format(col=ident)
    if kind in ("vector_json", "text_json"):
        # The source's text is a JSON document (a pgvector value's is an array, '[1,2,3]'
        # against the target's '[1, 2, 3]'), and on the jsonb target the casts are the identity.
        return sql.SQL("(CAST(CAST({col} AS text) AS jsonb))::text").format(col=ident)
    if kind == "inet":
        # On a text target Full Load stores text(inet), which keeps the netmask
        # ('1.2.3.4/32'), and CDC stores inet's output, which drops a full one. Both read back
        # as the same inet. cidr's output always carries the mask.
        return sql.SQL("({col})::inet::text").format(col=ident)
    if kind in ("text_uuid", "binary_uuid"):
        # Replaced, not cast to uuid: a malformed value must not fail the statement.
        return sql.SQL(
            "lower(replace(replace(replace(({col})::text, '-', ''), '{{', ''), '}}', ''))"
        ).format(col=ident)
    if kind == "number":
        # The value's own digits, without zeros at the end, so a digit that a float or an
        # integer target lost shows; a boolean counts as 0 / 1. The words come first: NaN and
        # Infinity have no integer, and no numeric before PostgreSQL 14.
        return sql.SQL(
            "CASE ({col})::text WHEN 'true' THEN '1' WHEN 'false' THEN '0' "
            "WHEN 'NaN' THEN 'NaN' WHEN 'Infinity' THEN 'Infinity' "
            "WHEN '-Infinity' THEN '-Infinity' "
            "ELSE trim_scale((({col})::text)::numeric)::text END"
        ).format(col=ident)
    if kind == "exact_number":
        return _pg_exact_number(ident)
    if kind == "double_on_real":
        return _pg_double_on_real(ident)
    if kind == "text_float":
        # The text's own number, so a digit that the float lost shows. What is spelled as the
        # float prints itself (every value of the target) is the number that the float holds.
        return sql.SQL(
            "CASE WHEN ({text})::text = ({col})::text OR ({text})::text !~ {decimal} "
            "THEN {number} ELSE trim_scale((({text})::text)::numeric)::text END"
        ).format(
            text=stored, col=ident, decimal=sql.Literal(_PG_DECIMAL_PATTERN),
            number=_pg_exact_number(ident),
        )
    if kind == "float_text":
        # -0 is stored as 0: CDC's JSON events do not keep the sign of a zero.
        return sql.SQL(
            "CASE ({col})::text WHEN '-0' THEN '0' ELSE ({col})::text END"
        ).format(col=ident)
    if kind == "bit_integer":
        return sql.SQL("({col})::bigint::text").format(col=ident)  # the number the bits mean
    if kind == "timestamp_date" and source_is_postgres:
        # As a timestamp, so a time of day that the date dropped shows.
        clock = sql.SQL("CAST({col} AS timestamp)").format(col=ident)
        return _pg_era_timestamp(clock, clock)
    if kind == "timestamptz_date":
        instant = sql.SQL("CAST({col} AS timestamptz)").format(col=ident)
        return _pg_era_timestamp(instant, sql.SQL("{} AT TIME ZONE 'UTC'").format(instant))
    if kind == "cast_time":
        # An infinite timestamp has no time of day: it stays itself, not NULL.
        return sql.SQL(
            "COALESCE(to_char(CAST({col} AS time), 'HH24:MI:SS.US'), {col}::text)"
        ).format(col=ident)
    if kind == "parsed_timestamptz":
        return sql.SQL("({col} AT TIME ZONE 'UTC')::text").format(col=ident)
    if kind == "timestamptz":
        # timestamptz: AT TIME ZONE 'UTC' converts the instant to a UTC wall-clock
        # (dropping the zone) so it matches the MySQL TIMESTAMP side rendered as UTC.
        if source_is_postgres:
            return _pg_era_timestamp(ident, sql.SQL("{} AT TIME ZONE 'UTC'").format(ident))
        return sql.SQL(
            "to_char({col} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"
        ).format(col=ident)
    if kind == "timestamp":
        # Plain timestamp (from DATETIME): render DIRECTLY. AT TIME ZONE 'UTC' is NOT
        # a no-op here -- on a `timestamp without time zone` it CONVERTS to timestamptz
        # and back through the session TimeZone, shifting the wall-clock under a non-UTC
        # session. The MySQL DATE_FORMAT side is TZ-independent, so render the stored
        # wall-clock as-is (the connection also pins TimeZone=UTC as belt-and-suspenders).
        if source_is_postgres:
            return _pg_era_timestamp(ident, ident)
        return sql.SQL(
            "to_char({col}, 'YYYY-MM-DD HH24:MI:SS.US')"
        ).format(col=ident)
    if kind == "time":
        clock = sql.SQL("to_char({col}, 'HH24:MI:SS.US')").format(col=ident)
        return clock if read_as is None else _pg_undated(stored, clock)
    if kind == "duration":
        # The same signed microseconds from the interval (or its text, read as one).
        return sql.SQL(
            "(round(extract(epoch from ({col})::interval) * 1000000))::bigint::text"
        ).format(col=ident)
    if kind == "timetz":
        # timetz stores its offset. The CDC sink writes it UTC-normalized (Debezium's
        # ZonedTime is always GMT) while Full Load preserves the SOURCE offset -- the same
        # instant-of-day but a different stored offset, so an offset-sensitive ::text would
        # false-mismatch a CDC-written value against the source. Shift BOTH sides to the UTC
        # offset first (timetz AT TIME ZONE 'UTC' stays a timetz, re-expressed at +00), so an
        # equal instant renders identically regardless of which write path produced it.
        clock = sql.SQL("({col} AT TIME ZONE 'UTC')::text").format(col=ident)
        return clock if read_as is None else _pg_undated(stored, clock)
    if kind in ("numeric", "parsed_numeric"):
        # Pin the render scale on both engines. A DECLARED scale (numeric(p,s), incl.
        # numeric(p) == scale 0, and every MySQL DECIMAL(p,s)) keeps that exact scale; a
        # PostgreSQL-source UNCONSTRAINED numeric compares at DSQL's default numeric(18,6)
        # scale of 6 (that >6-digit rounding is surfaced at Schema Conversion). The
        # source-engine gate is REQUIRED so a MySQL paren-less ``bigint unsigned`` (->
        # numeric(20,0), an integer) does not wrongly gain 6 fractional digits on the
        # target while the MySQL source side stays at scale 0. See _numeric_render_scale.
        scale = _numeric_render_scale(column, source_is_postgres)
        # Rendered MASK-FREE: round() pins the scale, then numeric_out (``::text``) emits
        # the exact digits. NOT ``to_char(round(...), '<65 digit positions>')``: a FIXED-width
        # mask makes BOTH PostgreSQL and Aurora DSQL emit the OVERFLOW indicator ('####...')
        # for every |value| >= 10^65, so any two same-sign wide values hash EQUAL -- a
        # confirmed FALSE MATCH, the worst defect class here (the cut-over gate reads this
        # verdict). Measured with this builder's own SQL: two numeric(80,0) tables sharing
        # ZERO equal 66-digit values BOTH checksummed 1738510059675055814 on the live DSQL
        # target (and both the same value on local PG 17), while a 65-digit control diverged
        # correctly; with this render they diverge (1135099206046739538 vs
        # 2746917630161110524 -- identical on both engines). It is REACHABLE because
        # converter_postgres passes numeric(80,0) / numeric(100,10) through unchanged (it
        # clamps only above DSQL's documented precision maximum of 1000) and DSQL stores
        # those digits exactly. No mask WIDTH fixes it either: a BARE ``numeric`` declares no
        # precision at all, so there is nothing to size a mask from. The deleted mask's
        # docstring blamed MySQL's DECIMAL(65, s) for the 65-digit width -- that rationale
        # only ever covered a MySQL SOURCE (DECIMAL caps at precision 65, so a MySQL value
        # can never reach the overflow range); a PostgreSQL source is not bounded that way.
        #
        # Switching is SAFE for an in-flight migration: it is byte-IDENTICAL to the old
        # rendering for every value that did not overflow, so nothing starts false-MISMATCHing.
        # Over 216 (value, scale) pairs -- negatives, zero, trailing zeros, scale 0, NEGATIVE
        # scale, NaN, +/-Infinity, 10^64/10^65/10^66, a 1000-digit numeric(1000,500) -- run on
        # local PG 17 AND the live DSQL target, the ONLY 31 divergences are exactly the
        # |v| >= 10^65 overflow cases, and the two engines agree byte-for-byte on this form.
        # Against the UNCHANGED MySQL side (``CAST(col AS DECIMAL(65, s))``) it is identical
        # too, and a live ordinary numeric(30,4) DSQL table (15 values + a NULL) gave the same
        # checksum 9423634626081600268 under both forms.
        #
        # The in-range equivalence was re-measured independently: a sweep of 114 (value, scale)
        # pairs -- 19 values x 6 scales incl. 0, 2, 4, 6, 30 and NEGATIVE -2, covering 0, +/-1,
        # 0.5, -0.00001, +/-18446744073709551615, NaN, 1e63..1e66 and 64/65/66-nine runs --
        # differed old-vs-new in 31 pairs, and **every one of those 31 is |round(v,s)| >= 10^65**
        # (differences below 10^65: ZERO). So the only behaviour this changed is the overflow
        # band, which is exactly the false-MATCH band.
        #
        # It is locale-INDEPENDENT by construction -- numeric_out consults no locale, whereas
        # to_char's mask templates are the only reason ``lc_numeric`` had to be reasoned about
        # -- and CHEAPER: ~4-6x on 300k rows, with no extra scan and no per-row subquery
        # (measured 251 ms with to_char vs 51 ms with ``::text`` on a local PG 17.11; the ratio
        # is machine- and load-dependent, the direction is not).
        # ``(col)::numeric`` is a NO-OP for a real numeric and is what makes a PostgreSQL
        # ``money`` source checksummable at all: its target IS numeric (so this arm is
        # right), but ``round(money, integer)`` does not exist, and that one column crashed
        # the WHOLE table's checksum. The loader stored ``CAST(col AS numeric)`` for exactly
        # this column, so the cast reproduces the stored value rather than reinterpreting
        # it. An integer target needs it too. A MySQL source's other columns do without it
        # purely to keep their rendered SQL byte-identical -- the cast would be a harmless
        # no-op there too, but "unchanged" is a cheaper property to defend than "equivalent".
        if source_is_postgres or _applied_family(column, False) == "integer":
            return sql.SQL("round(({col})::numeric, {scale})::text").format(
                col=ident, scale=sql.Literal(scale),
            )
        return sql.SQL("round({col}, {scale})::text").format(
            col=ident, scale=sql.Literal(scale),
        )
    if kind == "float":
        # Scalar real/double precision are value-compared ONLY for a PostgreSQL source,
        # where this ONE expression renders BOTH ends (like ``array_json``) so there is no
        # cross-ENGINE text to reconcile -- only a cross-CLUSTER one, and ``to_jsonb`` of a
        # float is ``float8out``'s shortest round-tripping decimal printed PLAIN. Measured
        # byte-identical on 2000 random float8 + 2000 random float4 bit patterns (plus 0,
        # -0.0, NaN, +/-Infinity, 5e-324, 1e-45, +/-MAX, the float4 denormal min and a
        # 17-significant-digit value) stored in and re-read from local PostgreSQL 17.11 and
        # the live Aurora DSQL target: one identical md5, 0/4000 value diffs.
        #
        # ``to_jsonb(col)::text`` and NOT ``col::text``, for two reasons:
        #   - ``col::text`` renders a stored ``-0.0`` as ``-0`` (live-verified on BOTH
        #     engines -- DSQL does keep the sign bit), but the CDC path CANNOT deliver one:
        #     Kafka Connect's ``JsonConverter`` reads ``-0.0`` back through
        #     ``BigDecimal.doubleValue()``, which has no signed zero, so the sink stores
        #     ``+0.0``. A ``::text`` render would therefore FALSE-MISMATCH a CDC-written
        #     ``-0.0`` against the source's ``-0`` while matching a Full-Loaded one -- the
        #     two write paths diverging on the same value. ``to_jsonb`` renders both signed
        #     zeros as ``0`` on both engines, so the comparison is immune to it.
        #   - it is already this module's cross-engine float form (``array_json``) and the
        #     PostgreSQL Full Load float-ARRAY read path, so there is one rule, not two.
        # NaN / +/-Infinity render as the JSON strings "NaN" / "Infinity" / "-Infinity" on
        # both engines, which is what makes the CDC sink's 0-for-a-special corruption
        # (JsonConverter maps the wire's "NaN" through ``JsonNode.doubleValue()`` -> 0.0)
        # a DETECTED mismatch instead of a silent one.
        #
        # A MySQL source stays EXCLUDED and must: MySQL's own float text is not this text
        # (measured on Aurora MySQL 8.0.42 -- DOUBLE 1e30 -> "1e30" vs "1000...0", 1e15 ->
        # "1e15" vs "1000000000000000", and FLOAT 1234567890123456.7 -> "1.23457e15", only
        # ~6 significant digits), so including it would false-MISMATCH most real float data.
        # MySQL also cannot STORE a float special at all (CAST rejects it, ERROR 1690), so a
        # MySQL source has none here to detect.
        if not source_is_postgres:
            return None
        if _source_base(column) in _REAL_NAMES and (
            _type_base(column.target_type) not in ("", *_REAL_NAMES)
        ):
            # A double precision target stores the exact value, 0.10000000149011612 for 0.1.
            ident = sql.SQL("CAST({col} AS double precision)").format(col=ident)
        return sql.SQL("to_jsonb({col})::text").format(col=ident)
    if kind in ("json", "omitted"):
        return None
    return sql.SQL("{col}::text").format(col=ident)


def _checksum_omits_column(column: "ColumnDef", source_is_postgres: bool) -> bool:
    """True when the CHECKSUM cannot value-compare ``column`` and leaves it out.

    The SINGLE definition of that set, so the columns Validation DISCLOSES as
    not-value-compared (``TableValidationResult.checksum_excluded_columns``) can never
    drift from the columns the renderers actually omit. A drift either way is a
    trust bug: naming a column that WAS compared is noise, and staying silent about
    one that was NOT is the false-"every column verified" this disclosure exists to
    prevent. Asked of the renderer that actually renders the SOURCE end (the PG one
    for a PostgreSQL source, which renders both ends), so the answer is the renderers'
    own, never a second hand-maintained list of type names.
    """
    if source_is_postgres:
        return _pg_checksum_expr(column, True) is None
    return _mysql_checksum_expr(column) is None


# ---------------------------------------------------------------------------
# Checksum SQL builders (cross-engine normalized per-column rendering)
# ---------------------------------------------------------------------------


def _chunk_terms(terms: list, size: int = _CONCAT_MAX_TERMS) -> list:
    """Split ``terms`` into ordered groups of at most ``size`` (order preserved)."""
    return [terms[i : i + size] for i in range(0, len(terms), size)]


def _mysql_md5_concat(terms: list[str], *, or_null: bool = False) -> str:
    """``MD5(CONCAT_WS('|', ...))`` over ``terms``, nesting per group of
    ``_CONCAT_MAX_TERMS`` when the term count would exceed the PG/DSQL 100-argument
    limit. A count within the limit returns the ORIGINAL flat expression unchanged.
    ``or_null``: NULL when a term is NULL, which CONCAT_WS leaves out.
    """
    def _one(group: list[str]) -> str:
        if or_null:
            return "MD5(CONCAT(" + ", '|', ".join(group) + "))"
        return f"MD5(CONCAT_WS('|', {', '.join(group)}))"

    if len(terms) <= _CONCAT_MAX_TERMS:
        return _one(terms)
    return _one([_one(group) for group in _chunk_terms(terms)])


def _pg_md5_concat(terms: list) -> "sql.Composed":
    """PostgreSQL counterpart of :func:`_mysql_md5_concat` (byte-identical nesting:
    same group size, same order, lowercase hex group hashes)."""
    def _one(group: list) -> "sql.Composed":
        return sql.SQL("md5(concat_ws('|', {t}))").format(t=sql.SQL(", ").join(group))

    if len(terms) <= _CONCAT_MAX_TERMS:
        return _one(terms)
    return _one([_one(g) for g in _chunk_terms(terms)])


def _mysql_row_token(table: TableDef) -> str:
    """MySQL per-row checksum token: the integer value of the first
    ``_CHECKSUM_HEX_DIGITS`` MD5 hex digits over the row's rendered column values.

    This is the SINGLE definition of the per-row token that both the whole-table
    checksum (:func:`build_mysql_checksum_sql`), the row-diff sample
    (:func:`build_mysql_pk_token_sql`), and the bounded page checksum
    (:func:`build_mysql_page_checksum_first_sql`) reduce over -- factored out so a
    paged sub-sum can never drift from the whole-table sum (a drift would silently
    mismatch checksums). FLOAT/DOUBLE and JSON columns are omitted (no byte-identical
    cross-engine text form); an all-omitted table falls back to a constant sentinel.
    Wide tables (>= _CONCAT_MAX_TERMS rendered columns) nest MD5s per group so the
    per-row hash stays under the PG/DSQL 100-argument limit (see :func:`_mysql_md5_concat`).

    A table with :func:`parsed_columns` has the token ``md5(md5(<other columns>) | <these>)``,
    and :data:`UNREAD_TOKEN` for a row with a text that MySQL does not read.
    """
    digest = _mysql_other_columns_digest(table)
    parsed = parsed_columns(table)
    if parsed:
        digest = _mysql_md5_concat([digest, *_mysql_parsed_terms(parsed)], or_null=True)
    token = (
        f"CAST(CONV(SUBSTRING({digest}, 1, "
        f"{_CHECKSUM_HEX_DIGITS}), 16, 10) AS DECIMAL(65, 0))"
    )
    return f"COALESCE({token}, {UNREAD_TOKEN})" if parsed else token


def _is_parsed(column: ColumnDef) -> bool:
    return _checksum_kind(column).startswith("parsed_")


def parsed_columns(table: TableDef) -> list[ColumnDef]:
    """A MySQL source's text columns that Aurora DSQL reads as a value of another type."""
    return [column for column in table.columns if _is_parsed(column)]


def _mysql_other_columns_digest(table: TableDef) -> str:
    """The MD5 of the columns that are not :func:`parsed_columns`."""
    key = unmapped_columns(table)
    rendered = [
        _mysql_checksum_expr(column, key=column.name in key)
        for column in table.columns if not _is_parsed(column)
    ]
    terms = [_mysql_concat_term(expr) for expr in rendered if expr is not None]
    return _mysql_md5_concat(terms or [f"'{_NULL_SENTINEL}'"])


def _mysql_parsed_terms(columns: Sequence[ColumnDef]) -> list[str]:
    """The term of each of ``columns`` in the row token, NULL when MySQL does not read its text.
    None of these texts holds a '~' or a '|' to escape."""
    return [
        f"IF({_text_mysql_identifier(column.name)} IS NULL, '{_NULL_SENTINEL}', "
        f"{_mysql_checksum_expr(column)})"
        for column in columns
    ]


def _mysql_unread_row(table: TableDef) -> str:
    """For a row with a text that MySQL does not read, a JSON array of the digest of the other
    columns and the text of each of :func:`parsed_columns`; NULL for any other row, whose texts
    are then not copied."""
    parsed = parsed_columns(table)
    texts = ", ".join(f"CAST({_text_mysql_identifier(column.name)} AS CHAR)" for column in parsed)
    return (
        f"CASE WHEN CONCAT({', '.join(_mysql_parsed_terms(parsed))}) IS NULL "
        f"THEN JSON_ARRAY({_mysql_other_columns_digest(table)}, {texts}) END"
    )


def _pg_row_token(table: TableDef, source_is_postgres: bool = False) -> "sql.Composed":
    """PostgreSQL per-row checksum token -- the byte-identical counterpart of
    :func:`_mysql_row_token` (same MD5-prefix reduction as a positive ``bigint``).

    The single definition shared by :func:`build_pg_checksum_sql`,
    :func:`build_pg_pk_token_sql`, and the paged :func:`build_pg_page_checksum_first_sql`.
    ``source_is_postgres`` is forwarded to :func:`_pg_checksum_expr` for the numeric-scale
    rule (default ``False`` = the DSQL target of a MySQL-source migration). Wide tables
    nest MD5s per group (see :func:`_pg_md5_concat`) to stay under the 100-argument
    function limit, identically to the MySQL side.
    """
    parsed = [] if source_is_postgres else parsed_columns(table)
    rendered_pg = [
        _pg_checksum_expr(column, source_is_postgres)
        for column in table.columns if source_is_postgres or not _is_parsed(column)
    ]
    terms = [_pg_concat_term(expr) for expr in rendered_pg if expr is not None]
    digest = _pg_md5_concat(terms or [sql.Literal(_NULL_SENTINEL)])
    if parsed:
        digest = _pg_parsed_digest(digest, [_pg_checksum_expr(column) for column in parsed])
    return _pg_token(digest)


def _pg_parsed_digest(digest: "sql.Composable", printed: Sequence) -> "sql.Composed":
    return _pg_md5_concat([digest, *(_pg_concat_term(expr) for expr in printed)])


def _pg_token(digest: "sql.Composable") -> "sql.Composed":
    return sql.SQL(
        "('x' || lpad(substr({md5}, 1, {digits}), 16, '0'))::bit(64)::bigint"
    ).format(md5=digest, digits=sql.Literal(_CHECKSUM_HEX_DIGITS))


def build_mysql_unread_rows_sql(table: TableDef, where_sql: Optional[str]) -> str:
    """The rows of a MySQL checksum's statement that count as :data:`UNREAD_TOKEN`, each as
    :func:`_mysql_unread_row` gives it. ``where_sql`` is the cursor of a keyset page ('' for the
    first one), whose other rows come back as NULL, or ``None`` for the whole table."""
    row = _mysql_unread_row(table)
    if where_sql is None:
        where, page = f" WHERE {row} IS NOT NULL", ""
    else:
        where = f" WHERE {where_sql}" if where_sql else ""
        page = f" ORDER BY {_mysql_key_order(table)} LIMIT :page"
    return f"SELECT {row} FROM {_text_mysql_table(table.name)}{where}{page}"


def build_pg_read_texts_sql(table: TableDef) -> sql.Composed:
    """The sum of the row tokens that rows of :func:`build_mysql_unread_rows_sql` have on Aurora
    DSQL when it stores what it reads from their texts. One array per value of the rows; no
    table is read."""
    parsed = parsed_columns(table)
    texts = [sql.Identifier(f"t{i}") for i in range(len(parsed))]
    digest = _pg_parsed_digest(
        sql.SQL("digest"), [_pg_printed_text(c, t) for c, t in zip(parsed, texts)]
    )
    return sql.SQL("SELECT SUM({token}) FROM unnest({arrays}) AS r(digest, {texts})").format(
        token=_pg_token(digest),
        arrays=sql.SQL(", ").join([sql.SQL("%s::text[]")] * (1 + len(parsed))),
        texts=sql.SQL(", ").join(texts),
    )


def build_mysql_checksum_sql(table: TableDef) -> str:
    """Build an order-independent MySQL checksum query for ``table`` (read-only).

    Each row is reduced to the integer value of the first
    ``_CHECKSUM_HEX_DIGITS`` hex digits of an MD5 over its column values; the
    per-row values are summed (order-independent). Each column is rendered with
    the engine-normalized :func:`_mysql_checksum_expr` (so equal data hashes
    equally cross-engine) inside ``COALESCE(..., <sentinel>)`` so ``NULL`` columns
    map to the shared sentinel and never silently drop out of the concatenation.
    FLOAT/DOUBLE and JSON columns are omitted (``_mysql_checksum_expr`` returns
    ``None`` -- neither has a byte-identical cross-engine text form).
    """
    table_sql = _text_mysql_table(table.name)
    return (
        f"SELECT COALESCE(SUM({_mysql_row_token(table)}), 0) FROM {table_sql}"
    )


def build_pg_checksum_sql(
    table: TableDef, source_is_postgres: bool = False
) -> sql.Composed:
    """Build an order-independent PostgreSQL checksum query for ``table``.

    Mirrors :func:`build_mysql_checksum_sql`: the first ``_CHECKSUM_HEX_DIGITS``
    MD5 hex digits of each row are summed as a positive ``bigint``. Each column is
    rendered with the engine-normalized :func:`_pg_checksum_expr` inside
    ``COALESCE(..., <sentinel>)`` (FLOAT/DOUBLE and JSON columns are omitted). Identifiers
    are composed with :class:`psycopg.sql.Identifier` so a column/table name can
    never break out of the SQL (Requirement 9.4). All access is a single
    ``SELECT`` (read-only). ``source_is_postgres`` selects the numeric-scale rule (see
    :func:`_numeric_render_scale`); the caller passes ``True`` only for a PostgreSQL source.
    """
    return sql.SQL(
        "SELECT COALESCE(SUM({token}), 0) FROM {table}"
    ).format(
        token=_pg_row_token(table, source_is_postgres),
        table=_pg_table_identifier(table.name),
    )


def build_mysql_pk_token_sql(table: TableDef, pk_column: str) -> str:
    """Build a bounded ``(pk, per-row token)`` MySQL query for the row-diff sample.

    Selects each row's primary key and the SAME per-row MD5/CONV token used inside
    :func:`build_mysql_checksum_sql`'s ``SUM`` -- so a token match here means the
    exact row equality the table-level checksum trusts -- ordered by primary key
    and bounded by ``:sample_size`` (``ORDER BY pk LIMIT N``), then, for a table with
    :func:`parsed_columns`, :func:`_mysql_unread_row`. No ``COUNT(*)`` and
    no full materialization: the engine streams in PK order and stops at the LIMIT,
    reading only the first N rows via the primary-key index. Read-only.

    A DATE / DATETIME / TIMESTAMP key is selected as stored, the key Full Load wrote: a key
    column's zero or invalid date is not mapped (G154,
    :func:`~dsql_migrator.core.mysql_zero_dates.zero_date_mappings`). A FLOAT or
    DOUBLE(M,D) key is ordered by its qualified column, which the alias of a key named ``pk``
    does not replace.
    """
    table_sql = _text_mysql_table(table.name)
    pk_sql = _text_mysql_identifier(pk_column)
    value = _mysql_key_value(table, pk_column)
    order = pk_sql if value == pk_sql else f"{table_sql}.{pk_sql}"
    unread = f", {_mysql_unread_row(table)}" if parsed_columns(table) else ""
    return (
        f"SELECT {value} AS pk, {_mysql_row_token(table)} AS tok{unread} FROM {table_sql} "
        f"ORDER BY {order} LIMIT :sample_size"
    )


def build_pg_pk_token_sql(
    table: TableDef, pk_column: str, sample_size: int, source_is_postgres: bool = False
) -> sql.Composed:
    """Build the bounded ``(pk, per-row token)`` PostgreSQL counterpart.

    Mirrors :func:`build_mysql_pk_token_sql` using the same per-row token as
    :func:`build_pg_checksum_sql`. Identifiers are composed with
    :class:`psycopg.sql.Identifier` and the bound is a :class:`psycopg.sql.Literal`
    so nothing can break out of the SQL (Requirement 9.4). A single read-only
    ``SELECT`` ordered by primary key and bounded by ``LIMIT`` -- no scan, no count.
    ``source_is_postgres`` selects the numeric-scale rule (see :func:`_numeric_render_scale`).

    For a PostgreSQL source both ends run this, and the key comes back as TEXT
    (``pk::text``), the same on both, as :func:`build_pg_pk_first_page_sql`'s does: loaded
    natively, a ``time`` key of ``24:00:00`` raised psycopg's DataError on either end. A
    ``numeric`` or ``inet`` key is rendered as the row's token renders that column
    (:func:`_pg_checksum_expr`), at one scale on both ends: Aurora DSQL stores a bare
    ``numeric`` as numeric(18,6), so its ``1.000000`` never equalled the source's ``1``. It is
    still sorted as itself, on the column qualified by its table. For a MySQL source only a
    time key is read as text (a MySQL TIME of 24:00:00 is written as one), and
    ``validator._norm_pk`` spells the MySQL driver's value the same way, and a char(n) key,
    without its padding; any other key is
    compared with the MySQL driver's value, as before. A MySQL FLOAT's ``real`` is read as the
    number that it holds, as the source's is: psycopg returns its shortest decimal.
    """
    table_sql = _pg_table_identifier(table.name)
    pk = sql.Identifier(pk_column)
    column = next((c for c in table.columns if c.name == pk_column), None)
    if source_is_postgres or _is_text_read_key(column):
        selected: sql.Composable = sql.SQL("{}::text").format(pk)
        if source_is_postgres and column is not None and (
            _checksum_kind(column, True)
            in ("numeric", "number", "exact_number", "double_on_real", "float_text", "inet")
        ):
            selected = _pg_checksum_expr(column, True) or selected
        order: sql.Composable = _pg_qualified_order(table_sql, (pk_column,))
    elif (
        column is not None
        and is_single_precision_float(column.mysql_type)
        and _type_base(column.target_type) in ("", *_REAL_NAMES)
    ):
        selected = sql.SQL("CAST({} AS double precision)").format(pk)
        order = _pg_qualified_order(table_sql, (pk_column,))
    else:
        selected = order = pk
    return sql.SQL(
        "SELECT {selected} AS pk, {token} AS tok FROM {table} ORDER BY {order} LIMIT {limit}"
    ).format(
        selected=selected, token=_pg_row_token(table, source_is_postgres),
        table=table_sql, order=order, limit=sql.Literal(sample_size),
    )


def _mysql_key_value(table: TableDef, column_name: str) -> str:
    """A key column as MySQL returns its value exactly: the column itself, or a DOUBLE expression
    of it (:func:`~dsql_migrator.core.source_dialect.mysql.is_printed_inexactly`)."""
    ident = _text_mysql_identifier(column_name)
    column = next((c for c in table.columns if c.name == column_name), None)
    if column is not None and is_printed_inexactly(column.mysql_type):
        return f"{ident} * 1e0"
    return ident


def _is_text_read_key(column: Optional[ColumnDef]) -> bool:
    """Whether a MySQL source's key is stored as a ``time``, or as a ``char(n)``, which psycopg
    returns padded and MySQL does not."""
    if column is None:
        return False
    stored = _type_base(column.target_type or column.mysql_type)
    return stored in ("char", "character", "bpchar") or _checksum_kind(column) in (
        "time", "parsed_time")


# ---------------------------------------------------------------------------
# Bounded keyset PK-page SQL builders (full reconciliation, streaming)
# ---------------------------------------------------------------------------
#
# Reconciliation streams EVERY primary key from both engines in ascending order
# and merges them, so a whole table is never materialized (stream, never
# materialize). Each page reads only the next ``page_size`` PKs via the
# primary-key index (``WHERE pk > :last ORDER BY pk LIMIT N`` -- keyset, not
# OFFSET), exactly like the exporter's keyset stream. Only the PK column is
# selected (never row values, Property 7).


def build_mysql_pk_first_page_sql(table: TableDef, pk_column: str) -> str:
    """First keyset page of source primary keys (ascending, bounded by ``:page``)."""
    pk_sql = _text_mysql_identifier(pk_column)
    table_sql = _text_mysql_table(table.name)
    return f"SELECT {pk_sql} AS pk FROM {table_sql} ORDER BY {pk_sql} LIMIT :page"


def build_mysql_pk_next_page_sql(table: TableDef, pk_column: str) -> str:
    """Subsequent keyset page of source primary keys after ``:last`` (ascending)."""
    pk_sql = _text_mysql_identifier(pk_column)
    table_sql = _text_mysql_table(table.name)
    return (
        f"SELECT {pk_sql} AS pk FROM {table_sql} WHERE {pk_sql} > :last "
        f"ORDER BY {pk_sql} LIMIT :page"
    )


def _nonnull_flags(nonnull_columns: Sequence[str]) -> sql.Composable:
    """``, (c1 IS NOT NULL), (c2 IS NOT NULL)`` -- one boolean per proof column."""
    return sql.SQL("").join(
        sql.SQL(", ({} IS NOT NULL)").format(sql.Identifier(column))
        for column in nonnull_columns
    )


def build_pg_pk_first_page_sql(
    table: TableDef, pk_column: str, page_size: int,
    nonnull_columns: Sequence[str] = (),
) -> sql.Composed:
    """First keyset page of target primary keys (ascending, bounded by ``page_size``).

    Each key comes back as TEXT (``pk::text``), and the caller binds the page's last one
    back as ``%(last)s`` (:func:`build_pg_pk_next_page_sql`): an untyped parameter the
    server parses into the column's own type, so the cursor names exactly the key it read,
    as :func:`build_pg_composite_page_sql`'s does (G141). Bound natively, a ``real`` key
    went back as psycopg's float of its shortest decimal -- a float8 below the stored
    float4 for some values -- and the next page read that row again. The ORDER BY is
    qualified by the table, so a key column named ``pk`` still sorts as itself, not as the
    text it is returned as.

    Identifiers compose with :class:`psycopg.sql.Identifier` and the bound is a
    :class:`psycopg.sql.Literal` so nothing can break out of the SQL (Req 9.4).

    ``nonnull_columns`` (TARGET ONLY -- never passed on the PostgreSQL-source shim) adds
    one ``(c IS NOT NULL)`` boolean per excluded column after the key, so the SAME page
    that counts the rows also proves the excluded columns NULL. Empty: the statement is
    byte-identical to the one without the proof.
    """
    return _pg_pk_page_sql(table, pk_column, page_size, nonnull_columns, first=True)


def build_pg_pk_next_page_sql(
    table: TableDef, pk_column: str, page_size: int,
    nonnull_columns: Sequence[str] = (),
) -> sql.Composed:
    """Subsequent keyset page of target primary keys after the ``last`` placeholder.

    The keyset value -- the previous page's last key, as the text it came back as -- is
    bound as a query parameter (``%(last)s``) at execute time, so a billion-row table
    reuses one prepared statement across all pages; its names are therefore param-safe
    (:func:`_param_safe`). ``nonnull_columns``: as :func:`build_pg_pk_first_page_sql`
    (TARGET ONLY).
    """
    return _pg_pk_page_sql(table, pk_column, page_size, nonnull_columns, first=False)


def _pg_pk_page_sql(
    table: TableDef, pk_column: str, page_size: int,
    nonnull_columns: Sequence[str], *, first: bool,
) -> sql.Composed:
    """``SELECT pk::text AS pk[, flags] FROM t [WHERE pk > %(last)s] ORDER BY t.pk LIMIT n``."""
    table_sql = _pg_table_identifier(table.name)
    cursor = (
        sql.SQL("")
        if first
        else sql.SQL(" WHERE {} > {}").format(
            sql.Identifier(pk_column), sql.Placeholder("last")
        )
    )
    statement = sql.SQL(
        "SELECT {pk}::text AS pk{flags} FROM {table}{cursor} ORDER BY {order} LIMIT {limit}"
    ).format(
        pk=sql.Identifier(pk_column),
        flags=_nonnull_flags(nonnull_columns),
        table=table_sql,
        cursor=cursor,
        order=_pg_qualified_order(table_sql, (pk_column,)),
        limit=sql.Literal(page_size),
    )
    return statement if first else _param_safe(statement)


def build_pg_count_sql(
    table_name: str, nonnull_columns: Sequence[str] = ()
) -> sql.Composed:
    """``SELECT COUNT(*)[, COUNT(c1), ...] FROM table``.

    One statement: the count of a table with no primary key on the side read (and a
    PostgreSQL source's count of a composite key, which a source has no 300 s limit for).
    Each ``COUNT(c)`` (TARGET ONLY) counts the rows holding a value in an excluded column
    (the NULL proof) in the same scan as the row count. Empty: byte-identical to the plain
    row count.
    """
    if not nonnull_columns:
        return sql.SQL("SELECT COUNT(*) FROM {table}").format(
            table=_pg_table_identifier(table_name)
        )
    return sql.SQL("SELECT COUNT(*){counts} FROM {table}").format(
        counts=sql.SQL("").join(
            sql.SQL(", COUNT({})").format(sql.Identifier(column))
            for column in nonnull_columns
        ),
        table=_pg_table_identifier(table_name),
    )


# ---------------------------------------------------------------------------
# Bounded keyset page-checksum SQL builders (single-column PK, streaming)
# ---------------------------------------------------------------------------
#
# The whole-table checksum is ONE ``SELECT SUM(md5-prefix) FROM table`` -- a single
# unbounded scan that, on a large table, exceeds Aurora DSQL's hard 300s transaction
# limit, so a big table could never produce a checksum. These builders sum the SAME
# per-row token over one keyset page at a time (``WHERE pk > :last ORDER BY pk LIMIT
# N`` -- the same keyset stream reconciliation uses); the caller accumulates the
# per-page sub-sums in Python. Because the token is per-row and SUM is
# order-independent, the accumulated total EQUALS the whole-table checksum exactly,
# while every statement stays bounded (one page) and memory stays at one row. Each
# page returns ``(sub_sum, last_pk, row_count)``: ``sub_sum`` folds into the running
# total, ``MAX(page_pk)`` is the next keyset boundary, and ``COUNT(*) < N`` signals the
# last page. That boundary is bound back so it names exactly the key it read (G141): on
# PostgreSQL / Aurora DSQL it comes back as text and is bound untyped, on MySQL the
# validator binds it as MySQL compares it (``source_dialect.mysql._cursor_value``: a TIME
# as its duration text, a BIT as the integer its bits hold). These serve a single-column
# key; a composite key has its own builders below (G138), and only a side with no primary
# key keeps the whole-table single statement.


def _mysql_keyset_key(table: TableDef, pk_column: str) -> str:
    """What a MySQL keyset page compares and advances ``pk_column`` by: the column itself,
    or for an ENUM / SET its stored number, ``CAST(col AS UNSIGNED)``.

    MySQL sorts an ENUM by its member index and a SET by its bitmask, but MAX() and ``>``
    over the label compare STRINGS: a page's MAX(page_pk) was not its last key and ``pk >
    :last`` skipped and re-read rows past it whenever the members are not declared in
    alphabetical order. By the number, MAX, ``>`` and the ORDER BY agree. ``CAST(col AS
    UNSIGNED)`` is that number exactly (a BIGINT UNSIGNED); ``col + 0`` is a DOUBLE, which
    rounds a SET's bitmask past bit 53 and turns bit 63 negative, so a SET of 54+ members
    skipped rows (a false MISMATCH). No index serves ``CAST(col AS UNSIGNED) > :last``
    (every page reads the key from its start), which a one-column ENUM key bounds anyway:
    at most 65,535 members, one row each. (The Full Load reader reads a key led by an ENUM
    member by member, which its composite keys of any size need -- see
    source_dialect/mysql.py.)
    """
    pk_sql = _text_mysql_identifier(pk_column)
    column = next((c for c in table.columns if c.name == pk_column), None)
    if column is not None and mysql_enum_set_members(column.mysql_type) is not None:
        return f"CAST({pk_sql} AS UNSIGNED)"
    return pk_sql


def _mysql_page_boundary(table: TableDef, pk_column: str) -> str:
    """The page's last key as a MySQL page checksum selects it: ``MAX(page_pk)``, for a
    FLOAT or DOUBLE(M,D) key ``MAX(page_pk * 1e0)`` (see :func:`_mysql_key_value`), or for a
    DATE / DATETIME / TIMESTAMP key ``MAX(CAST(page_pk AS CHAR))`` (G155).

    MAX() of a date holding a day the month does not have ('2020-02-31', which MySQL stores
    under ALLOW_INVALID_DATES) is NULL, and under a strict mode a valid date before it: the
    next page then started from the first row again, until the pages read more rows than
    COUNT(*) and the checksum fell back to one whole-table statement. The text MySQL prints
    for such a key -- 'YYYY-MM-DD[ HH:MM:SS[.f]]', of one width in a column, zero parts
    included, a TIMESTAMP in the session's UTC -- sorts as the values do, so its MAX is the
    page's last key exactly, and the cursor binds it back as stored (the source session
    allows such a date: ``introspector._MYSQL_SESSION_INIT_COMMAND``).
    """
    column = next((c for c in table.columns if c.name == pk_column), None)
    if temporal_base(column) is not None:
        return "MAX(CAST(page_pk AS CHAR))"
    if column is not None and is_printed_inexactly(column.mysql_type):
        return "MAX(page_pk * 1e0)"
    return "MAX(page_pk)"


def build_mysql_page_checksum_first_sql(table: TableDef, pk_column: str) -> str:
    """First keyset page of the MySQL checksum: ``(sub_sum, last_pk, row_count)``."""
    pk_sql = _text_mysql_identifier(pk_column)
    table_sql = _text_mysql_table(table.name)
    return (
        f"SELECT COALESCE(SUM(page_tok), 0), {_mysql_page_boundary(table, pk_column)}, "
        "COUNT(*) FROM ("
        f"SELECT {_mysql_keyset_key(table, pk_column)} AS page_pk, "
        f"{_mysql_row_token(table)} AS page_tok "
        f"FROM {table_sql} ORDER BY {pk_sql} LIMIT :page) ckpage"
    )


def build_mysql_page_checksum_next_sql(table: TableDef, pk_column: str) -> str:
    """Subsequent keyset page of the MySQL checksum after ``:last`` (ascending)."""
    pk_sql = _text_mysql_identifier(pk_column)
    key_sql = _mysql_keyset_key(table, pk_column)
    table_sql = _text_mysql_table(table.name)
    return (
        f"SELECT COALESCE(SUM(page_tok), 0), {_mysql_page_boundary(table, pk_column)}, "
        "COUNT(*) FROM ("
        f"SELECT {key_sql} AS page_pk, {_mysql_row_token(table)} AS page_tok "
        f"FROM {table_sql} WHERE {key_sql} > :last ORDER BY {pk_sql} LIMIT :page) ckpage"
    )


def build_pg_page_checksum_first_sql(
    table: TableDef, pk_column: str, page_size: int, source_is_postgres: bool = False
) -> sql.Composed:
    """First keyset page of the PostgreSQL/DSQL checksum: ``(sub_sum, last_pk, count)``.

    The last (max) PK of the ascending page is taken as
    ``(array_agg(page_pk::text ORDER BY page_pk))[COUNT(*)]`` rather than ``MAX(page_pk)``:
    a ``uuid`` PK is orderable but has NO ``max()`` aggregate in PostgreSQL/DSQL
    (``function max(uuid) does not exist``), which would abort the keyset checksum for
    a uuid single-PK. array_agg + ORDER BY works for any orderable PK type (int / uuid /
    text / timestamp) and equals ``MAX`` for the common integer case. It comes back as
    TEXT, which the caller binds back untyped, so the server parses it into the column's
    own type (G141; see :func:`build_pg_pk_first_page_sql`).

    Identifiers compose with :class:`psycopg.sql.Identifier` and the bound is a
    :class:`psycopg.sql.Literal` so nothing can break out of the SQL (Req 9.4).
    """
    return sql.SQL(
        "SELECT COALESCE(SUM(page_tok), 0), "
        "(array_agg(page_pk::text ORDER BY page_pk))[COUNT(*)], COUNT(*) FROM ("
        "SELECT {pk} AS page_pk, {token} AS page_tok FROM {table} "
        "ORDER BY {pk} LIMIT {limit}) ckpage"
    ).format(
        pk=sql.Identifier(pk_column),
        token=_pg_row_token(table, source_is_postgres),
        table=_pg_table_identifier(table.name),
        limit=sql.Literal(page_size),
    )


def build_pg_page_checksum_next_sql(
    table: TableDef, pk_column: str, page_size: int, source_is_postgres: bool = False
) -> sql.Composed:
    """Subsequent keyset page of the PostgreSQL/DSQL checksum after the ``last`` param.

    The keyset value -- the previous page's last key, as text -- is bound as ``%(last)s``
    at execute time, so a billion-row table reuses one prepared statement across all pages;
    its names are therefore param-safe (:func:`_param_safe`).
    """
    return _param_safe(sql.SQL(
        "SELECT COALESCE(SUM(page_tok), 0), "
        "(array_agg(page_pk::text ORDER BY page_pk))[COUNT(*)], COUNT(*) FROM ("
        "SELECT {pk} AS page_pk, {token} AS page_tok FROM {table} WHERE {pk} > {last} "
        "ORDER BY {pk} LIMIT {limit}) ckpage"
    ).format(
        pk=sql.Identifier(pk_column),
        token=_pg_row_token(table, source_is_postgres),
        table=_pg_table_identifier(table.name),
        last=sql.Placeholder("last"),
        limit=sql.Literal(page_size),
    ))


# ---------------------------------------------------------------------------
# Bounded keyset pages over a COMPOSITE key (G138)
# ---------------------------------------------------------------------------
#
# Each side reads its own rows in its own key order -- Aurora DSQL by one range of its
# primary key per key prefix (:func:`_pg_keyset_window`, G143), a PostgreSQL source by the
# row-value cursor ``(k0, k1, ...) > (:last_0, :last_1, ...)``, a MySQL source by the Full
# Load reader's own cursor (``MySQLSourceDialect.keyset_after_sql``) -- and only the two
# TOTALS are compared, exactly as for a single-column key. Pages never line up across the
# engines (they sort text differently), and need not: the per-row token is the one
# :func:`_mysql_row_token` / :func:`_pg_row_token` define and SUM is order-independent,
# so the pages of one side add up to that side's whole-table checksum. Every statement
# reads a bounded window wherever it starts, so none reaches Aurora DSQL's 300 s
# transaction limit.


def pk_paging_columns(table: TableDef) -> tuple[str, ...]:
    """The key ``table`` is paged by on its own side: its primary key, in key order, when
    every key column is one of ``table.columns``; else ``()`` (read in one statement)."""
    names = {column.name for column in table.columns}
    key = tuple(table.primary_key)
    return key if key and all(column in names for column in key) else ()


def build_pg_composite_page_sql(
    table: TableDef,
    key: Sequence[str],
    page_size: int,
    source_is_postgres: bool = False,
    *,
    checksum: bool,
    nonnull_columns: Sequence[str] = (),
    first: bool,
    row_value: bool = False,
) -> sql.Composed:
    """One keyset page of a PostgreSQL / Aurora DSQL table over the composite ``key``.

    Returns ONE row: ``(sub_sum, row_count, last_k0, ..., last_kN, nonnull_0, ...)``.
    ``sub_sum`` is the page's :func:`_pg_row_token` sum (``0`` with ``checksum=False``,
    which reads the key columns only); ``last_ki`` is the page's last key, each column as
    TEXT, which the caller binds back as ``%(last_i)s``: an untyped parameter the server
    parses into the column's own type, so the cursor names exactly the key it read (a
    native binding lost rows of an interval key); ``nonnull_j`` counts the rows holding a
    value in ``nonnull_columns[j]`` (the NULL proof, TARGET ONLY).

    The window's columns are generated aliases (``ck_k{i}``, ``ck_tok``, ``ck_nn{j}``), so
    no column of the table is shadowed. A page after the cursor reads one range of the
    primary key per key prefix on Aurora DSQL (:func:`_pg_keyset_window`, G143); with
    ``row_value`` -- a PostgreSQL source -- it reads after the row-value cursor ``(k0, ...)
    > (%(last_0)s, ...)``, one index range there, in exactly one ``FROM {table}``, which
    :func:`~dsql_migrator.core.validator._from_only` rewrites for a PostgreSQL inheritance
    parent. The first page is the same on both. A page after the cursor is executed with
    its parameters, so its names are param-safe (:func:`_param_safe`).
    """
    table_sql = _pg_table_identifier(table.name)
    aliases = [sql.Identifier(f"ck_k{i}") for i in range(len(key))]
    window = [
        sql.SQL("{} AS {}").format(sql.Identifier(column), alias)
        for column, alias in zip(key, aliases)
    ]
    if checksum:
        window.append(
            sql.SQL("{} AS ck_tok").format(_pg_row_token(table, source_is_postgres))
        )
    window.extend(
        sql.SQL("({} IS NOT NULL) AS {}").format(
            sql.Identifier(column), sql.Identifier(f"ck_nn{j}")
        )
        for j, column in enumerate(nonnull_columns)
    )
    in_order = sql.SQL(", ").join(aliases)
    totals = [
        sql.SQL("COALESCE(SUM(ck_tok), 0)") if checksum else sql.SQL("0"),
        sql.SQL("COUNT(*)"),
    ]
    totals.extend(
        sql.SQL("(array_agg({}::text ORDER BY {}))[COUNT(*)]").format(alias, in_order)
        for alias in aliases
    )
    totals.extend(
        sql.SQL("COUNT(*) FILTER (WHERE {})").format(sql.Identifier(f"ck_nn{j}"))
        for j in range(len(nonnull_columns))
    )
    statement = sql.SQL("SELECT {totals} FROM ({window}) ckpage").format(
        totals=sql.SQL(", ").join(totals),
        window=_pg_keyset_window(
            sql.SQL(", ").join(window), table_sql, key, aliases, page_size,
            None if first else _pg_last_key(key), row_value=row_value,
        ),
    )
    return statement if first else _param_safe(statement)


def _pg_last_key(key: Sequence[str]) -> list[sql.Placeholder]:
    """``%(last_0)s, %(last_1)s, ...``: the cursor, one placeholder per key column."""
    return [sql.Placeholder(f"last_{i}") for i in range(len(key))]


def _pg_keyset_window(
    select: sql.Composable,
    table_sql: sql.Composable,
    key: Sequence[str],
    names: Sequence[sql.Composable],
    limit: int,
    after: "Optional[Sequence[sql.Composable]]" = None,
    *,
    row_value: bool = False,
) -> sql.Composed:
    """The first ``limit`` rows of ``table_sql`` after the key ``after``, in key order, each
    read as ``select`` -- from the first row when there is no ``after``.

    ``after`` holds one composable per key column (placeholders, or literals for a query to
    run) and ``names`` are the window's names for the key columns. Each read is ordered by
    the key columns qualified by the table, so it sorts the native columns, in their
    collations, as its bounds compare them.

    After a composite cursor, Aurora DSQL reads one range of its primary key per key prefix,
    deepest first, each cut at ``limit``, and keeps the first ``limit`` of their rows in key
    order (G143). For ``(k0, k1)``::

        (SELECT ... WHERE k0 = :0 AND k1 > :1 ORDER BY k0, k1 LIMIT n)
        UNION ALL (SELECT ... WHERE k0 > :0 ORDER BY k0, k1 LIMIT n)
        ORDER BY k0, k1 LIMIT n

    A key is after the cursor exactly when it shares the cursor's first ``j`` values and is
    greater in the next one, for one ``j``, so these are the rows the row value ``(k0, k1) >
    (:0, :1)`` names, in the same order. Aurora DSQL serves an equality prefix with one
    strict range as a start key on its primary key, but the row value only as a filter over
    the whole key from its first row (measured live, in every binding): each page also read
    every row before it, so the pages of a large table read O(rows²) rows and a late page
    could run past the 300 s transaction age. Each range reads at most ``limit`` rows
    wherever the page starts (one before the last is sorted again), so a page reads about
    ``limit`` rows and never more than one page per key column. A bound appears in several
    ranges and stays untyped, never cast to ``text``: an integer part then has no operator
    (``bigint > text``) and a ``char(n)`` part no start key. ``row_value`` keeps the row
    value, which PostgreSQL serves as one index range, for a PostgreSQL source; a one-column
    key is one range either way.
    """
    order = _pg_qualified_order(table_sql, key)

    def _read(where: sql.Composable) -> sql.Composed:
        return sql.SQL("SELECT {} FROM {}{} ORDER BY {} LIMIT {}").format(
            select, table_sql, where, order, sql.Literal(limit)
        )

    if not after:
        return _read(sql.SQL(""))
    if row_value or len(key) == 1:
        return _read(
            sql.SQL(" WHERE ({}) > ({})").format(
                sql.SQL(", ").join(sql.Identifier(column) for column in key),
                sql.SQL(", ").join(after),
            )
        )
    ranges = []
    for depth in reversed(range(len(key))):
        bounds = [
            sql.SQL("{} = {}").format(sql.Identifier(column), value)
            for column, value in zip(key[:depth], after)
        ]
        bounds.append(sql.SQL("{} > {}").format(sql.Identifier(key[depth]), after[depth]))
        ranges.append(
            sql.SQL("({})").format(
                _read(sql.SQL(" WHERE {}").format(sql.SQL(" AND ").join(bounds)))
            )
        )
    return sql.SQL("{} ORDER BY {} LIMIT {}").format(
        sql.SQL(" UNION ALL ").join(ranges), sql.SQL(", ").join(names), sql.Literal(limit)
    )


def _pg_qualified_order(table_sql: sql.Composable, key: Sequence[str]) -> sql.Composed:
    """``"s"."t"."k0", "s"."t"."k1"``: each key column qualified by its table."""
    return sql.SQL(", ").join(
        sql.SQL("{}.{}").format(table_sql, sql.Identifier(column)) for column in key
    )


def _mysql_key_order(table: TableDef) -> str:
    """```db`.`t`.`k0`, `db`.`t`.`k1```: the primary key, each column table-qualified."""
    table_sql = _text_mysql_table(table.name)
    return ", ".join(
        f"{table_sql}.{_text_mysql_identifier(column)}" for column in table.primary_key
    )


def build_mysql_composite_page_sql(table: TableDef, where_sql: str = "") -> str:
    """One keyset page of a MySQL source's checksum over a composite key: one
    ``(sub_sum, row_count)`` row over the next ``:page`` rows in key order.

    ``where_sql`` is the cursor the dialect wrote for the page
    (:meth:`~dsql_migrator.core.source_dialect.mysql.MySQLSourceDialect.keyset_after_sql`,
    or ``<lead> = :last_0`` for the first page of a walked ENUM member), embedded
    verbatim; empty for the first page. The token is :func:`_mysql_row_token`.
    """
    table_sql = _text_mysql_table(table.name)
    where = f" WHERE {where_sql}" if where_sql else ""
    return (
        "SELECT COALESCE(SUM(ck_tok), 0), COUNT(*) FROM ("
        f"SELECT {_mysql_row_token(table)} AS ck_tok FROM {table_sql}{where} "
        f"ORDER BY {_mysql_key_order(table)} LIMIT :page) ckpage"
    )


def build_mysql_composite_boundary_sql(table: TableDef, where_sql: str = "") -> str:
    """The last key of a FULL page of :func:`build_mysql_composite_page_sql` (same
    ``where_sql``): ``... ORDER BY <key> LIMIT 1 OFFSET :off`` with ``:off`` = page - 1.

    MySQL has no ``array_agg``, so the page's last key is a second statement in the same
    snapshot -- a range over the primary key, like the page -- run only for a full page.
    The key columns come back as the Full Load reader selects them, and it binds them to its
    next cursor the same way.
    """
    table_sql = _text_mysql_table(table.name)
    where = f" WHERE {where_sql}" if where_sql else ""
    keys = ", ".join(_mysql_key_value(table, column) for column in table.primary_key)
    return (
        f"SELECT {keys} FROM {table_sql}{where} "
        f"ORDER BY {_mysql_key_order(table)} LIMIT 1 OFFSET :off"
    )


# Base MySQL integer types eligible for reconciliation: a single-column,
# integer-like PK gives a well-defined ascending merge order on both engines.
_INTEGER_BASE_TYPES = frozenset(
    {"tinyint", "smallint", "mediumint", "int", "integer", "bigint"}
)


def integer_pk_column(table: TableDef) -> Optional[str]:
    """Return ``table``'s single integer primary-key column, or ``None``.

    The ascending keyset order of an integer-like key is identical and well-defined on
    both MySQL and DSQL (text/collation ordering can differ across engines). A composite,
    missing, or non-integer PK returns ``None``.

    A PostgreSQL DOMAIN is judged by its base type (``base_type``, set only for a
    domain), as the Full Load reader's shard-key check is: a key on a domain over
    bigint is an integer key, which both engines order numerically. An integer key whose
    target type was changed to text is not one: Aurora DSQL orders it as text (1, 10, 2),
    and the merge would report rows that are there as missing and extra.
    """
    if len(table.primary_key) != 1:
        return None
    pk = table.primary_key[0]
    column = next((c for c in table.columns if c.name == pk), None)
    if column is None:
        return None
    if (column.target_type or "").split("(", 1)[0].strip().lower() in _CHARACTER_TARGET_KINDS:
        return None
    # Strip a display width ("int(11)" -> "int") and modifiers ("int unsigned"
    # -> "int") to the base type token.
    stored = column.base_type or column.mysql_type
    base = stored.strip().lower().split("(")[0].split()[0]
    return pk if base in _INTEGER_BASE_TYPES else None


def is_binary_uuid_key(table: TableDef, pk_column: str) -> bool:
    """Whether the key ``pk_column`` is a MySQL BINARY or VARBINARY that is a uuid on Aurora
    DSQL. Both ends order it by its bytes."""
    column = next((c for c in table.columns if c.name == pk_column), None)
    return (
        column is not None
        and _type_base(column.mysql_type) in ("binary", "varbinary")
        and _type_family(column.target_type) == "uuid"
    )


def reconcilable_pk_column(table: TableDef) -> Optional[str]:
    """``table``'s single-column primary key that both ends order alike, or ``None``: an
    integer (:func:`integer_pk_column`), or bytes held as a uuid
    (:func:`is_binary_uuid_key`)."""
    pk = single_pk_column(table)
    return pk if pk and is_binary_uuid_key(table, pk) else integer_pk_column(table)


def single_pk_column(table: TableDef) -> Optional[str]:
    """Return ``table``'s single-column primary key of ANY type, or ``None``.

    Unlike :func:`integer_pk_column` (restricted to integer PKs so a CROSS-engine
    ascending merge order is well defined), this accepts any single-column PK
    (uuid/varchar/binary/...), because COUNTING the target by bounded keyset paging
    needs only a self-consistent order ON THE TARGET, not a cross-engine one. A
    composite or missing PK returns ``None`` (a composite key is paged by its own
    builders, :func:`pk_paging_columns`; only a missing one is read in one statement).
    """
    if len(table.primary_key) != 1:
        return None
    pk = table.primary_key[0]
    return pk if any(c.name == pk for c in table.columns) else None


def _orphan_predicates(
    fk: ForeignKeyDef, child_alias: str
) -> "tuple[sql.Composed, sql.Composed]":
    """Return ``(not_null, join_predicate)`` for one FK, qualified by ``child_alias``.

    ``not_null`` is ``<alias>.<col> IS NOT NULL AND ...`` over the FK columns (a null key
    is not a referential violation), and ``join_predicate`` is ``p.<ref> = <alias>.<col>
    AND ...`` matching parent to child. Shared by the single-scan and keyset-paged orphan
    builders so their orphan semantics can never drift. Identifiers are composed with
    :class:`psycopg.sql.Identifier` (Requirement 9.4).

    For a MATCH FULL key (G152) only an all-NULL key is exempt: ``not_null`` is then ``(<col>
    IS NOT NULL OR ...)``, so a row with some key columns NULL -- which matches no parent row
    (``=`` against NULL is never true) -- counts as an orphan, the row PostgreSQL refuses
    for such a key. For one column the two rules are the same.
    """
    not_null = sql.SQL(" OR " if fk.match_full else " AND ").join(
        sql.SQL("{alias}.{column} IS NOT NULL").format(
            alias=sql.SQL(child_alias), column=sql.Identifier(column)
        )
        for column in fk.columns
    )
    if fk.match_full and len(fk.columns) > 1:
        not_null = sql.SQL("({})").format(not_null)
    join_predicate = sql.SQL(" AND ").join(
        sql.SQL("p.{ref} = {alias}.{col}").format(
            ref=sql.Identifier(ref), alias=sql.SQL(child_alias), col=sql.Identifier(col)
        )
        for col, ref in zip(fk.columns, fk.referenced_columns)
    )
    return not_null, join_predicate


def build_orphan_count_sql(child_table: str, fk: ForeignKeyDef) -> sql.Composed:
    """Build a target query counting orphan child rows for one foreign key.

    A row is an orphan when all of its foreign-key columns are non-null (a null
    key is not a referential violation; for a MATCH FULL key only an all-null one,
    :func:`_orphan_predicates`) yet no parent row matches on the
    referenced columns. Identifiers are composed with
    :class:`psycopg.sql.Identifier` (Requirement 9.4) and the statement is a
    single read-only ``SELECT``.

    A single unbounded scan: used ONLY for a child with no primary key on Aurora DSQL; a
    keyed child is orphan-counted over BOUNDED keyset pages
    (:func:`build_pg_orphan_page_first_sql`, :func:`build_pg_composite_orphan_page_sql`)
    so a billion-row child never runs one transaction past DSQL's ~300s limit -- exactly
    as count/checksum do.
    """
    # Split a schema-qualified name into "schema"."table" (NOT one quoted
    # "schema.table" identifier, which would reference a table that doesn't exist):
    # the same composition the COUNT/checksum/reconcile queries use.
    child = _pg_table_identifier(child_table)
    parent = _pg_table_identifier(fk.referenced_table)
    not_null, join_predicate = _orphan_predicates(fk, "c")
    return sql.SQL(
        "SELECT COUNT(*) FROM {child} AS c WHERE {not_null} AND NOT EXISTS ("
        "SELECT 1 FROM {parent} AS p WHERE {join_predicate})"
    ).format(
        child=child,
        not_null=not_null,
        parent=parent,
        join_predicate=join_predicate,
    )


def build_orphan_listing_sql(
    child_table: str,
    fk: ForeignKeyDef,
    pk_columns: Sequence[str] = (),
    limit: int = 100,
    *,
    page_size: Optional[int] = None,
    after: "Optional[Sequence[sql.Composable]]" = None,
) -> sql.Composed:
    """A query that LISTS the child rows of ``fk`` whose parent row is not on the target.

    Shown to the operator when Aurora DSQL's validation of a foreign key fails (G142), next
    to the orphan count: it selects the child's primary-key columns (in key order) and the
    foreign-key columns of each orphan, ``limit`` at a time, so the rows can be found and
    fixed. The orphan rule is the count's (:func:`_orphan_predicates`): a row with a NULL
    in a foreign-key column is no orphan (MATCH SIMPLE; under MATCH FULL only an all-NULL
    key). A child with no primary key lists its foreign-key columns only.

    With ``page_size`` and a primary key it reads ONE keyset window of the child, the way
    the orphan count pages it (:func:`_pg_keyset_window`: one range per key prefix on a
    composite key, G143): the ``page_size`` rows after ``after`` (the window's start,
    exclusive, one composable per key column -- placeholders, or literals for a query to
    run; ``None`` from the first row), pinned in a MATERIALIZED CTE before the anti-join.
    Given the window where the count found the first orphan, it reads that page only, so a
    very large child is never scanned in one statement (Aurora DSQL ends a transaction at
    300 s). Without it, it is one scan of the whole child. Tables and columns are
    identifiers; the only literals are ``limit``, ``page_size`` and the caller's ``after``.
    The query is shown to the operator, never run by the tool, so its names are written as
    they are -- not :func:`_param_safe`, even with placeholders for ``after``.
    """
    child = _pg_table_identifier(child_table)
    parent = _pg_table_identifier(fk.referenced_table)
    columns = list(dict.fromkeys([*pk_columns, *fk.columns]))
    ref = sql.Identifier(fk.referenced_columns[0])
    if page_size and pk_columns:
        not_null, join_predicate = _orphan_predicates(fk, "pg")
        return sql.SQL(
            "WITH pg AS MATERIALIZED ({window}) SELECT {listed} FROM pg LEFT JOIN {parent} "
            "AS p ON {join_predicate} WHERE {not_null} AND p.{ref} IS NULL "
            "ORDER BY {listed_order} LIMIT {limit}"
        ).format(
            window=_pg_keyset_window(
                sql.SQL(", ").join(sql.Identifier(column) for column in columns),
                child, pk_columns, [sql.Identifier(column) for column in pk_columns],
                int(page_size), after,
            ),
            listed=sql.SQL(", ").join(
                sql.SQL("pg.{}").format(sql.Identifier(column)) for column in columns
            ),
            parent=parent,
            join_predicate=join_predicate,
            not_null=not_null,
            ref=ref,
            listed_order=sql.SQL(", ").join(
                sql.SQL("pg.{}").format(sql.Identifier(column)) for column in pk_columns
            ),
            limit=sql.Literal(int(limit)),
        )
    not_null, join_predicate = _orphan_predicates(fk, "c")
    order = list(pk_columns) or list(fk.columns)
    return sql.SQL(
        "SELECT {columns} FROM {child} AS c LEFT JOIN {parent} AS p ON {join_predicate} "
        "WHERE {not_null} AND p.{ref} IS NULL ORDER BY {order} LIMIT {limit}"
    ).format(
        columns=sql.SQL(", ").join(
            sql.SQL("c.{}").format(sql.Identifier(column)) for column in columns
        ),
        child=child,
        parent=parent,
        join_predicate=join_predicate,
        not_null=not_null,
        ref=ref,
        order=sql.SQL(", ").join(
            sql.SQL("c.{}").format(sql.Identifier(column)) for column in order
        ),
        limit=sql.Literal(int(limit)),
    )


def _build_pg_orphan_page_sql(
    child_table: str, fk: ForeignKeyDef, pk_column: str, page_size: int, *, first: bool
) -> sql.Composed:
    """One keyset page of the orphan count for ``fk``: ``(orphan_sub_count, last_pk, count)``.

    The child's PK window is paged UNCONDITIONALLY (``WHERE pk > :last ORDER BY pk LIMIT
    N`` -- the same keyset stream the count/checksum use) and the orphan predicate is
    folded into a ``COUNT(*) FILTER`` so the keyset boundary advances over NON-orphan rows
    too. If the ``WHERE`` had dropped non-orphans, the ``MAX(pk)`` of a page could skip a
    PK range and under-count; selecting every row in the window and FILTERing the count
    keeps the boundary exact. The caller accumulates ``orphan_sub_count`` in Python,
    advances ``:last`` from ``array_agg`` (the last/max PK of the ascending window, which
    works for any orderable PK type -- ``uuid`` has no ``max()`` aggregate), returned as
    text and bound back untyped, so the server parses it into the column's own type (G141;
    see :func:`build_pg_pk_first_page_sql`), and stops when ``count < page_size``.
    Identifiers/bounds compose safely (Requirement 9.4); a page after the cursor is executed
    with its parameters, so its names are param-safe (:func:`_param_safe`).
    """
    child = _pg_table_identifier(child_table)
    parent = _pg_table_identifier(fk.referenced_table)
    # The orphan predicate is applied to the paged subquery (alias ``pg``).
    not_null, join_predicate = _orphan_predicates(fk, "pg")
    # The FK columns are selected in the window so the FILTER can read them; the PK is
    # aliased ``page_pk`` for the keyset advance. A FK column that IS the PK is harmless
    # here -- it is selected under both ``page_pk`` and its own name.
    fk_cols = sql.SQL(", ").join(sql.Identifier(col) for col in fk.columns)
    where_clause = (
        sql.SQL("")
        if first
        else sql.SQL("WHERE {pk} > {last} ").format(
            pk=sql.Identifier(pk_column), last=sql.Placeholder("last")
        )
    )
    # The window is pinned in a MATERIALIZED CTE and scanned twice: once for the orphan
    # count as a LEFT JOIN anti-join, once for the keyset boundary + row count. That keeps
    # the boundary EXACT (it still advances over non-orphan rows) while letting the planner
    # hash-join the parent instead of probing it per row.
    #
    # WHY, measured on a live ap-northeast-2 cluster over a 100k-row window of a 3M-row
    # child: the previous form -- COUNT(*) FILTER (WHERE ... NOT EXISTS ...) -- took 59.2s
    # (0.59 ms/row); this one takes 2.19s (0.022 ms/row), a 27x reduction, and returns
    # BYTE-IDENTICAL results. FILTER was the whole cost: it makes the correlated NOT EXISTS
    # a per-row scalar expression, so the anti-join optimisation is unavailable. Neither the
    # page size (identical ms/row at 5k..250k, and 500k exceeds DSQL's 300s transaction
    # limit) nor the array_agg boundary trick (0.21s on its own) was the cost -- both were
    # measured and ruled out.
    #
    # This matters because the foreign-key pass is the pre-cut-over gate: on an 8.5M-row
    # schema with 15 foreign keys it projected to ~153 min, and for a CDC migration that
    # runs at CUT OVER, after the source is already frozen. Now ~6 min.
    #
    # array_agg stays for the boundary: max() has no uuid overload (verified live --
    # "function max(uuid) does not exist"), and it costs 0.21s per page. The boundary comes
    # back as text, bound back untyped (G141).
    statement = sql.SQL(
        "WITH pg AS MATERIALIZED ("
        "SELECT {pk} AS page_pk, {fk_cols} FROM {child} {where}"
        "ORDER BY {pk} LIMIT {limit}) "
        "SELECT (SELECT COUNT(*) FROM pg LEFT JOIN {parent} AS p ON {join_predicate} "
        "WHERE {not_null} AND {parent_null}), "
        "(SELECT (array_agg(page_pk::text ORDER BY page_pk))[COUNT(*)] FROM pg), "
        "(SELECT COUNT(*) FROM pg)"
    ).format(
        not_null=not_null,
        parent=parent,
        join_predicate=join_predicate,
        # The anti-join's "no parent row matched" test. Any referenced column is enough
        # (they are the parent's key, so all-or-nothing), and it must be NOT NULL in the
        # parent, which a referenced key always is.
        parent_null=sql.SQL("p.{ref} IS NULL").format(
            ref=sql.Identifier(fk.referenced_columns[0])
        ),
        pk=sql.Identifier(pk_column),
        fk_cols=fk_cols,
        child=child,
        where=where_clause,
        limit=sql.Literal(page_size),
    )
    return statement if first else _param_safe(statement)


def build_pg_orphan_page_first_sql(
    child_table: str, fk: ForeignKeyDef, pk_column: str, page_size: int
) -> sql.Composed:
    """First keyset page of the orphan count for ``fk`` (see :func:`_build_pg_orphan_page_sql`)."""
    return _build_pg_orphan_page_sql(
        child_table, fk, pk_column, page_size, first=True
    )


def build_pg_orphan_page_next_sql(
    child_table: str, fk: ForeignKeyDef, pk_column: str, page_size: int
) -> sql.Composed:
    """Subsequent keyset page of the orphan count after the ``last`` placeholder."""
    return _build_pg_orphan_page_sql(
        child_table, fk, pk_column, page_size, first=False
    )


def build_pg_composite_orphan_page_sql(
    child_table: str,
    fk: ForeignKeyDef,
    key: Sequence[str],
    page_size: int,
    *,
    first: bool,
) -> sql.Composed:
    """One keyset page of the orphan count for ``fk`` over the child's composite ``key``.

    Returns ONE row: ``(orphan_sub_count, row_count, last_k0, ..., last_kN)``. The window
    is :func:`_build_pg_orphan_page_sql`'s MATERIALIZED CTE (the anti-join measured 27x
    faster live than a FILTER over NOT EXISTS) over the rows after the cursor only -- one
    range of the primary key per key prefix (:func:`_pg_keyset_window`, G143) -- so its
    boundary also moves past rows that are not orphans; each boundary column comes back as
    text and is bound back as ``%(last_i)s``, as :func:`build_pg_composite_page_sql` does
    (so a page after the cursor names everything param-safe, :func:`_param_safe`). A
    foreign-key column that is also a key column is selected under its own name too, for
    the anti-join.
    """
    child = _pg_table_identifier(child_table)
    parent = _pg_table_identifier(fk.referenced_table)
    not_null, join_predicate = _orphan_predicates(fk, "pg")
    aliases = [sql.Identifier(f"ck_k{i}") for i in range(len(key))]
    window = [
        sql.SQL("{} AS {}").format(sql.Identifier(column), alias)
        for column, alias in zip(key, aliases)
    ]
    window.extend(sql.Identifier(column) for column in fk.columns)
    in_order = sql.SQL(", ").join(aliases)
    boundaries = sql.SQL(", ").join(
        sql.SQL("(SELECT (array_agg({}::text ORDER BY {}))[COUNT(*)] FROM pg)").format(
            alias, in_order
        )
        for alias in aliases
    )
    statement = sql.SQL(
        "WITH pg AS MATERIALIZED ({window}) "
        "SELECT (SELECT COUNT(*) FROM pg LEFT JOIN {parent} AS p ON {join_predicate} "
        "WHERE {not_null} AND {parent_null}), "
        "(SELECT COUNT(*) FROM pg), {boundaries}"
    ).format(
        window=_pg_keyset_window(
            sql.SQL(", ").join(window), child, key, aliases, page_size,
            None if first else _pg_last_key(key),
        ),
        parent=parent,
        join_predicate=join_predicate,
        not_null=not_null,
        parent_null=sql.SQL("p.{ref} IS NULL").format(
            ref=sql.Identifier(fk.referenced_columns[0])
        ),
        boundaries=boundaries,
    )
    return statement if first else _param_safe(statement)
