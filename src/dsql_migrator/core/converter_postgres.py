# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL-source DDL reconstruction for the schema converter.

Kept in its own module -- not tangled into ``converter.py``'s MySQL-source logic -- per
the per-engine separation principle. The migration TARGET is Aurora DSQL (PostgreSQL-16
wire), so a PostgreSQL source is near-identity: this rebuilds a PostgreSQL ``CREATE
TABLE`` from the reflected :class:`TableDef` (whose column types are the EXACT PostgreSQL
strings captured by ``PostgresSourceDialect.enrich`` via ``format_type`` -- e.g.
``text[]``, ``numeric(12,2)``, ``timestamp with time zone``, ``uuid``, ``jsonb``). The
converter parses this with ``read="postgres"`` and re-enters the shared DSQL-constraint
phase (FK removal, primary-key strategy, ``CREATE INDEX ASYNC``) unchanged.

It emits columns (name + exact type + NOT NULL) and the primary key. Column DEFAULTs ARE
carried across (like the MySQL path), but NOT through this text: the converter attaches
each one after the parse, as the source's own ``pg_get_expr`` text, so it reaches the target
byte for byte (``converter._apply_pg_column_defaults``). Re-rendering a default through
sqlglot broke common ones (``CURRENT_TIME`` -> ``CURRENT_TIME()``, ``date_part(...)`` ->
an invalid ``EXTRACT(CAST(...) FROM ...)``). A generated column's computed value and a
``serial``/identity ``nextval`` are the exclusions -- for the KEY column ``nextval`` is the
identity mechanism the primary-key strategy governs, not a literal default; on any other
column it is a reported loss (see :func:`pg_column_default_sql`).
"""

from __future__ import annotations

import functools
import re
from typing import TYPE_CHECKING, Literal, Optional, Sequence

import sqlglot

from dsql_migrator.core.dsql_limits import (
    DSQL_MAX_CHAR_LENGTH,
    DSQL_MAX_VARCHAR_LENGTH,
    DSQL_NUMERIC_MAX_PRECISION,
    DSQL_NUMERIC_MAX_SCALE,
)
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.source_dialect import PostgresSourceDialect

if TYPE_CHECKING:
    from dsql_migrator.core.catalog_postgres import StandaloneSequence
    from dsql_migrator.core.source_time_zone import SourceZone

_PG = PostgresSourceDialect()

# A serial/identity column's DEFAULT is ``nextval('<seq>'::regclass)`` -- the identity
# mechanism, governed by the primary-key strategy (and advanced by 'Sync identity
# sequences' at cut over), NOT a value to re-emit as a literal DEFAULT.
_PG_NEXTVAL_DEFAULT_RE = re.compile(r"nextval\s*\(", re.IGNORECASE)
# A DEFAULT that IS the sequence's next value (a serial's), as pg_get_expr prints it --
# ``nextval('s'::regclass)``, or the late-binding ``nextval(('s'::text)::regclass)`` of an
# old dump -- not an expression that formats one ('ORD-' || lpad(nextval(...)::text, ...)).
_PG_BARE_NEXTVAL_RE = re.compile(
    r"^\s*nextval\s*\(\s*(?:'(?:[^']|'')+'(?:\s*::\s*regclass)?"
    r"|\(\s*'(?:[^']|'')+'\s*::\s*text\s*\)\s*::\s*regclass)\s*\)\s*$",
    re.IGNORECASE,
)
# A trailing cast to a number type, which still yields the sequence's value:
# ``(nextval('s'::regclass))::integer`` for an int key fed by a bigint sequence.
_PG_NUMBER_CAST_SUFFIX_RE = re.compile(
    r"^(?P<inner>.*?)\s*::\s*(?:smallint|integer|bigint|int2|int4|int8|int|numeric|decimal)"
    r"(?:\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?\s*$",
    re.IGNORECASE | re.DOTALL,
)


def _wrapped_in_parentheses(text: str) -> bool:
    """Whether ``text`` is one parenthesised expression (``(a)``, not ``(a) + (b)``)."""
    if not (text.startswith("(") and text.endswith(")")):
        return False
    depth, in_string = 0, False
    for index, ch in enumerate(text):
        if ch == "'":
            in_string = not in_string
        elif not in_string and ch == "(":
            depth += 1
        elif not in_string and ch == ")":
            depth -= 1
            if depth == 0 and index != len(text) - 1:
                return False
    return depth == 0


def pg_is_bare_nextval(default: Optional[str]) -> bool:
    """Whether ``default`` is the sequence's next value itself (a serial's): ``nextval(
    '<sequence>'::regclass)``, the late-binding ``nextval(('<sequence>'::text)::regclass)``,
    either under a cast to a number type (``(nextval(...))::integer``). Not an expression
    that formats or computes from it."""
    text = (default or "").strip()
    while True:
        if _PG_BARE_NEXTVAL_RE.match(text):
            return True
        cast = _PG_NUMBER_CAST_SUFFIX_RE.match(text)
        if cast is not None and cast.group("inner").strip():
            text = cast.group("inner").strip()
        elif _wrapped_in_parentheses(text):
            text = text[1:-1].strip()
        else:
            return False


def pg_column_default_sql(
    column: ColumnDef, *, is_key_column: bool = False
) -> "tuple[Optional[str], Optional[str]]":
    """Return ``(default_sql, drop_reason)`` for a PostgreSQL source column's DEFAULT.

    ``default_sql`` is the text to place after ``DEFAULT`` in the target ``CREATE TABLE``:
    the source default VERBATIM (``pg_get_expr`` output is PostgreSQL already), which the
    converter attaches after its parse so sqlglot never re-renders it -- a re-render turned
    ``CURRENT_TIME`` into the invalid ``CURRENT_TIME()``, dropped the time zone of a
    3-argument ``date_trunc`` and the precision of ``CURRENT_TIMESTAMP(0)``. The only
    rewrite is an enum default, which becomes its plain label (the column becomes text).
    ``None`` means emit no default. ``drop_reason`` is set ONLY
    when a PRESENT default could not be carried (so the caller warns, Property 6); it is
    ``None`` both when there is nothing to carry (no default / generated column) and when
    the default IS carried.

    PostgreSQL -> DSQL is near-identity, so a source default is carried by default (MySQL
    carries them too). The two exclusions -- a generated column's computed value and a
    serial/identity ``nextval`` -- match the MySQL path. A default that does not parse as a
    PostgreSQL expression is dropped (with a reason) rather than emitted: the tool's own
    readers of the applied DDL (column types, key, generated columns -- what Full Load
    follows) parse the whole CREATE TABLE, so one default they cannot read would blind them
    to the entire table.

    A ``nextval`` is never re-emitted, but whether that omission is SILENT now depends on
    ``is_key_column``. For a PRIMARY-KEY column the omission really is governed elsewhere --
    the primary-key strategy turns it into ``GENERATED ... AS IDENTITY``, where a DEFAULT
    would be rejected, and cut-over's "Sync identity sequences" advances it. For any OTHER
    column nothing governs it: it lands on the target with neither identity nor default, so
    a reason is returned. The gate is the primary key rather than
    ``table.auto_increment_column`` on purpose -- that field is set by PostgreSQL
    enrichment, so keying on it would turn an un-enriched inventory's key column into a
    wrongly-worded warning, while the primary key is always present on the ``TableDef``.
    """
    raw = (column.default or "").strip()
    if column.generated:
        return None, None
    # BOTH sequence spellings, treated identically: a ``serial``'s ``nextval`` DEFAULT and a
    # PG10+ ``GENERATED ... AS IDENTITY``. The latter has no pg_attrdef default at all, so
    # testing the default alone silently missed the spelling PostgreSQL 10+ RECOMMENDS --
    # only the legacy one was covered. Checked BEFORE the empty-default return for that
    # reason: an identity column arrives with ``default`` None.
    if raw and not column.identity and _PG_NEXTVAL_DEFAULT_RE.search(raw) and not pg_is_bare_nextval(raw):
        # An expression that FORMATS a sequence value (an order number): no identity can
        # reproduce it, key or not, so nothing governs it -- it must be re-attached.
        sequence = pg_nextval_sequence(raw)
        quoted = _PG.quote_table(sequence) if sequence else "<sequence>"
        return None, (
            f"formats a value from sequence {sequence or '(unknown)'} (DEFAULT {raw}), and "
            "that sequence is not created on Aurora DSQL, so the column is created with no "
            "default and an INSERT that omits it gets no value. After apply, create the "
            "sequence -- with the statement Evaluation's PG_STANDALONE_SEQUENCE item gives "
            "when no column owns it (the source's CACHE, bounds and next value kept), else "
            f"CREATE SEQUENCE {quoted} CACHE 1 START WITH <its next value> (CACHE 1 hands "
            "the numbers out one at a time and in order, as a gap-free number needs) -- "
            "then move it past the source's value before cut over and re-attach this DEFAULT "
            "with ALTER TABLE ... SET DEFAULT; an identity would not reproduce the formatting."
        )
    if column.identity or (raw and _PG_NEXTVAL_DEFAULT_RE.search(raw)):
        if is_key_column:
            return None, None
        return None, (
            "takes its value from a sequence (serial / identity), which is not carried "
            "over: its sequence is not created on Aurora DSQL, and the primary-key "
            "strategy generates values only for the key column. The target column is "
            "created with no default, so an INSERT that omits it writes NULL instead of "
            "the next number. Supply the value from the application, or have Aurora DSQL "
            "generate it with an identity: " + pg_identity_fallback([column]) + "."
        )
    if not raw:
        return None, None
    # Validate the default parses as a PostgreSQL expression in isolation, so a malformed
    # one is dropped with a warning instead of leaving the emitted CREATE TABLE unreadable
    # to the applied-DDL readers. (Over realistic pg_get_expr output this SELECT-context
    # check agrees with the DEFAULT-clause context those readers parse.)
    if not _pg_default_parses(raw):
        return None, (
            f"source default ({raw}) is not a PostgreSQL expression the converter can "
            "carry, so the column is created without a default; set it in the application "
            "or add it with ALTER TABLE after apply."
        )
    # A default that references a type DSQL does not have is itself invalid there, even
    # after the COLUMN is remodelled. The UNSUPPORTED type warning tells the operator to
    # change the column to text; the cast inside the default (`DEFAULT CAST('image' AS
    # ecommerce.media_type)`, or the `'image'::ecommerce.media_type` spelling) survives that
    # edit and the CREATE TABLE still fails -- with nothing having mentioned the default.
    # So drop it and say why: the value is stated in the reason, which is what the operator
    # needs to re-add it once the column has a supported type.
    # A converted ENUM column is now text, so its default -- which PostgreSQL stores as
    # `'pending'::ecommerce.order_status` -- CAN be carried after all: strip the cast to
    # the enum's own type and keep the literal. Before the labels were introspected the
    # column stayed an enum and the default had to be dropped with a "re-add it as a plain
    # text literal" note; the tool can now do exactly that itself.
    if column.type_kind == "enum" and column.enum_labels:
        literal = _pg_enum_default_literal(raw, column.enum_labels)
        if literal is not None:
            return literal, None
    raw, function_reason = _pg_default_functions(raw)
    if function_reason is not None:
        return None, function_reason
    # Judged by what the COLUMN becomes, not by how the default is spelled: an array
    # column becomes jsonb, whatever its DEFAULT looks like (ARRAY['user'::text] has no
    # cast to catch, and is still rejected for a jsonb column).
    substitute = substitute_pg_unsupported_type(column.mysql_type, type_kind=column.type_kind)[0]
    if substitute == "jsonb":
        if _PG_EMPTY_ARRAY_DEFAULT_RE.match(raw):
            return "'[]'::jsonb", None  # what Full Load writes for an empty array
        return None, (
            f"source default ({raw}) is an array, and the column becomes jsonb, so the "
            "default is not carried. Re-add it as JSON after apply (e.g. ALTER TABLE ... "
            "ALTER COLUMN ... SET DEFAULT '[\"user\"]'::jsonb): Full Load writes the "
            "column's arrays as JSON arrays."
        )
    bad_type = _pg_default_unsupported_type(raw)
    if bad_type is not None:
        example = (
            "a number" if (substitute or "").startswith("numeric") else "a plain text literal"
        )
        return None, (
            f"source default ({raw}) casts to '{bad_type}', a PostgreSQL type Aurora DSQL "
            "does not support as a column type, so the default is not carried -- it would "
            "keep failing even after the column itself is remodelled. Re-add it with the "
            f"remodelled type (e.g. {example}) in the DDL or with ALTER TABLE after apply."
        )
    return raw, None


# A clock DEFAULT as pg_get_expr prints it (G149): an instant -- now() and its siblings,
# CURRENT_TIMESTAMP[(p)] -- or the session's wall clock, date or time of day --
# LOCALTIMESTAMP[(p)], CURRENT_DATE, CURRENT_TIME[(p)], LOCALTIME[(p)] -- bare, or cast to a
# date or time type, ((now())::date), with a precision or not -- now()::timestamp(0) prints
# as (now())::timestamp(0) without time zone (G166), now()::timestamptz(0) as
# (now())::timestamp(0) with time zone (G184: rounded, then stored in the column's zone).
_PG_CLOCK_CAST_RE = re.compile(
    r"\(\s*(?P<clock>[^()]*(?:\(\s*\d?\s*\))?)\s*\)\s*::\s*"
    r"(?P<cast>date|(?P<cast_base>time|timestamp)"
    r"(?:\s*\(\s*(?P<cast_precision>\d)\s*\))?\s+with(?:out)?\s+time\s+zone)",
    re.IGNORECASE,
)
# date_trunc of a clock (G184), as pg_get_expr prints date_trunc('second', now()):
# date_trunc('second'::text, now()). The three-argument form names its zone and is left alone.
_PG_DATE_TRUNC_RE = re.compile(
    r"date_trunc\s*\(\s*(?P<unit>'[A-Za-z]+'(?:\s*::\s*text)?)\s*,\s*(?P<clock>[^(),]*"
    r"(?:\(\s*\d?\s*\))?)\s*\)",
    re.IGNORECASE,
)
_PG_CLOCK_RE = re.compile(
    r"(?P<function>now|transaction_timestamp|statement_timestamp|clock_timestamp)\s*\(\s*\)"
    r"|(?P<keyword>current_timestamp|localtimestamp|current_date|current_time|localtime)"
    r"(?:\s*\(\s*(?P<precision>\d)\s*\))?",
    re.IGNORECASE,
)
# What each clock (or cast) gives: a wall clock, a date or a time of day.
_PG_CLOCK_KINDS = {
    "current_date": "date",
    "current_time": "time",
    "localtime": "time",
    "date": "date",
    "time without time zone": "time",
}
# A column type without a time zone, by what it holds.
_PG_ZONELESS_COLUMN_KINDS = {
    "timestamp without time zone": "timestamp",
    "timestamp": "timestamp",
    "date": "date",
    "time without time zone": "time",
    "time": "time",
}


def pg_zoned_clock_default(
    default_sql: str, pg_type: str, zone: "Optional[SourceZone]"
) -> Optional[str]:
    """``default_sql`` -- a carried DEFAULT -- written in the source's time ``zone`` (G149),
    or ``None`` to carry it as it is.

    On a column without a time zone (``timestamp``, ``date``, ``time``) a clock DEFAULT is
    the SESSION's wall clock: ``now()`` / ``CURRENT_TIMESTAMP`` cast to the column in the
    session's ``TimeZone``, ``LOCALTIMESTAMP`` / ``CURRENT_DATE`` / ``LOCALTIME`` read in it.
    The source's sessions run in the zone Evaluation read; an Aurora DSQL session's is UTC
    unless it sets another, so under a zone that is not UTC the clock is written as that
    zone's -- ``(now() AT TIME ZONE 'Asia/Seoul')``, its date or its time of day -- keeping
    the function (``clock_timestamp()`` stays the time of each row) and the precision
    (``LOCALTIMESTAMP(0)`` is ``CURRENT_TIMESTAMP(0)``'s wall clock). A ``timestamp with time
    zone`` / ``time with time zone`` column holds the instant and is left alone, as is any
    other expression: only a bare clock, one cast to a date or time type, or date_trunc of
    one (G184: ``date_trunc('second', (now() AT TIME ZONE 'Asia/Seoul'))``, its date on a
    date column) is rewritten -- :func:`pg_unzoned_clock_default` tells the rest."""
    if zone is None or not zone.shifts:
        return None
    column_kind = _PG_ZONELESS_COLUMN_KINDS.get(normalize_pg_base_type(pg_type or ""))
    if column_kind is None:
        return None
    text = default_sql.strip()
    trunc = _PG_DATE_TRUNC_RE.fullmatch(text)
    if trunc is not None:
        truncated = _PG_CLOCK_RE.fullmatch(trunc.group("clock").strip())
        keyword = ((truncated.group("keyword") if truncated else "") or "").lower()
        if truncated is None or keyword in ("current_date", "current_time", "localtime"):
            return None
        precision = truncated.group("precision")
        instant = (
            f"{truncated.group('function')}()" if truncated.group("function")
            else f"CURRENT_TIMESTAMP({precision})" if precision else "now()"
        )
        rewritten = f"date_trunc({trunc.group('unit')}, {zone.clock_sql(instant)})"
        return rewritten if column_kind == "timestamp" else f"({rewritten}::{column_kind})"
    cast = _PG_CLOCK_CAST_RE.fullmatch(text)
    clock = _PG_CLOCK_RE.fullmatch(cast.group("clock").strip() if cast else text)
    if clock is None:
        return None
    function, keyword = clock.group("function"), (clock.group("keyword") or "").lower()
    if function is not None:
        instant = f"{function}()"
    elif keyword == "current_date":
        instant = "now()"
    else:
        precision = clock.group("precision")
        instant = f"CURRENT_TIMESTAMP({precision})" if precision else "now()"
    reads = {_PG_CLOCK_KINDS.get(keyword, "timestamp")}
    rounded = cast.group("cast_precision") if cast is not None else None
    if cast is not None:
        base = (cast.group("cast_base") or "").lower()
        reads.add(
            _PG_CLOCK_KINDS.get(f"{base} without time zone" if base else "date", "timestamp")
        )
    kinds = reads | {column_kind}
    if "time" in kinds:
        # A time of day is stored only in a time column, from a clock or a time.
        if column_kind != "time" or "date" in kinds:
            return None
        # A cast's precision rounds the zone's time of day as the source's rounds its own.
        if rounded:
            return f"({zone.clock_sql(instant)}::time({rounded}))"
        return zone.time_sql(instant)
    clock = f"({zone.clock_sql(instant)}::timestamp({rounded}))" if rounded else None
    if "date" in kinds:
        return f"({clock}::date)" if clock else zone.date_sql(instant)
    return clock or zone.clock_sql(instant)


def pg_unzoned_clock_default(
    default_sql: str, pg_type: str, zone: "Optional[SourceZone]"
) -> bool:
    """Whether ``default_sql`` -- a carried DEFAULT on a column without a time zone -- reads
    the clock in the session's zone but is carried as written under a source ``zone`` that
    is not UTC (G184): clock arithmetic (``now() + '1 day'::interval``, ``CURRENT_DATE +
    1``), the three-argument date_trunc (its timestamptz is stored in the session's zone)
    and any other form :func:`pg_zoned_clock_default` does not rewrite. One that names a zone
    itself (AT TIME ZONE, timezone()) does not depend on the session's. Pure."""
    from dsql_migrator.core.source_time_zone import _PG_QUOTED_RE, _PG_VIEW_CLOCK_RE

    if zone is None or not zone.shifts:
        return False
    if _PG_ZONELESS_COLUMN_KINDS.get(normalize_pg_base_type(pg_type or "")) is None:
        return False
    masked = _PG_QUOTED_RE.sub(" ", default_sql or "")
    if _PG_VIEW_CLOCK_RE.search(masked) is None:
        return False
    if re.search(r"\bat\s+time\s+zone\b|\btimezone\s*\(", masked, re.IGNORECASE):
        return False
    return pg_zoned_clock_default(default_sql, pg_type, zone) is None


@functools.lru_cache(maxsize=16384)
def _pg_default_parses(raw: str) -> bool:
    """Whether a DEFAULT parses as a PostgreSQL expression. Cached: Evaluation's
    DEFAULT_DROPPED and Schema Conversion resolve every default of every table, and the
    same few spellings repeat across thousands of columns."""
    try:
        sqlglot.parse_one(f"SELECT {raw}", read="postgres")
    except sqlglot.errors.SqlglotError:
        return False
    return True


# An empty array DEFAULT as pg_get_expr prints it: '{}'::text[], ARRAY[]::integer[].
_PG_EMPTY_ARRAY_DEFAULT_RE = re.compile(r"^\s*(?:'\{\}'|ARRAY\[\s*\])\s*::\s*[^']+\[\]\s*$", re.IGNORECASE)
# uuid-ossp's random UUID, as a DEFAULT names it (bare when the extension sits on the
# search_path, else schema-qualified): Aurora DSQL has no uuid-ossp, and its built-in
# gen_random_uuid() returns the same thing, a version-4 UUID.
_UUID_V4_DEFAULT_RE = re.compile(
    r'(?<![\w$."])(?:(?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*)\s*\.\s*)?uuid_generate_v4\s*\(\s*\)',
    re.IGNORECASE,
)
# pgcrypto's gen_random_uuid(), schema-qualified (pg_get_expr qualifies it because a
# database upgraded from PostgreSQL 12 or earlier still calls the extension's copy, not the
# built-in one): Aurora DSQL's built-in gen_random_uuid() returns the same version-4 UUID.
_QUALIFIED_GEN_RANDOM_UUID_RE = re.compile(
    r'(?<![\w$."])(?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*)\s*\.\s*gen_random_uuid\s*\(\s*\)',
    re.IGNORECASE,
)
# The other uuid-ossp generators (time-based or name-based): no Aurora DSQL equivalent.
_UUID_OSSP_OTHER_RE = re.compile(
    r"(?<![\w$])(uuid_generate_v1mc|uuid_generate_v1|uuid_generate_v3|uuid_generate_v5|"
    r"uuid_nil|uuid_ns_\w+)\s*\(",
    re.IGNORECASE,
)
# A schema-qualified function call; pg_get_expr qualifies a function that is not on the
# search_path, which a built-in (pg_catalog) never needs.
_QUALIFIED_CALL_RE = re.compile(
    r'(?<![\w$."])((?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*))\s*\.\s*((?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*))\s*\('
)
_SQL_STRING_RE = re.compile(r"'(?:[^']|'')*'")


def _pg_default_functions(raw: str) -> "tuple[str, Optional[str]]":
    """``(default, None)`` with uuid-ossp's ``uuid_generate_v4()`` made Aurora DSQL's
    ``gen_random_uuid()``, or ``(raw, reason)`` for a default that calls a function the
    target does not have: another uuid-ossp generator, or a schema-qualified function
    outside pg_catalog (an extension's or the application's own). Carried verbatim, either
    made the CREATE TABLE fail at apply."""
    translated = _QUALIFIED_GEN_RANDOM_UUID_RE.sub(
        "gen_random_uuid()", _UUID_V4_DEFAULT_RE.sub("gen_random_uuid()", raw)
    )
    code = _SQL_STRING_RE.sub("''", translated)  # never a name inside a string literal
    other = _UUID_OSSP_OTHER_RE.search(code)
    if other is not None:
        return raw, (
            f"source default ({raw}) calls {other.group(1)}(), a uuid-ossp function Aurora "
            "DSQL does not have, so the column is created without a default. Generate the "
            "value in the application, or use gen_random_uuid() (a random version-4 UUID) "
            "with ALTER TABLE ... SET DEFAULT after apply if that is acceptable."
        )
    for match in _QUALIFIED_CALL_RE.finditer(code):
        schema = match.group(1).strip('"')
        if schema.lower() != "pg_catalog":
            name = f"{match.group(1)}.{match.group(2)}"
            return raw, (
                f"source default ({raw}) calls {name}(), a function outside pg_catalog that "
                "Aurora DSQL does not have unless you create it, so the column is created "
                "without a default. Generate the value in the application, or create an "
                "equivalent and add the default with ALTER TABLE ... SET DEFAULT after apply."
            )
    return translated, None


# PostgreSQL spellings of bigint, the only type Aurora DSQL allows an identity on.
_PG_BIGINT_TYPES = frozenset({"bigint", "int8"})


# ``nextval('<sequence>'::regclass)`` as PostgreSQL renders a sequence DEFAULT: the literal
# names the sequence, quoted parts as written (an unquoted part is already folded).
# (or the late-binding ``nextval(('<sequence>'::text)::regclass)`` of an old dump).
_NEXTVAL_RE = re.compile(
    r"\bnextval\s*\(\s*(?:'((?:[^']|'')+)'(?:\s*::\s*regclass)?"
    r"|\(\s*'((?:[^']|'')+)'\s*::\s*text\s*\)\s*::\s*regclass)\s*\)",
    re.IGNORECASE,
)


def pg_nextval_sequence(default: Optional[str]) -> Optional[str]:
    """The sequence a ``nextval(...)`` DEFAULT calls (``schema.name`` or a bare ``name``,
    quotes removed), or ``None``. Pure."""
    match = _NEXTVAL_RE.search(default or "")
    if match is None:
        return None
    literal = (match.group(1) or match.group(2)).replace("''", "'")
    parts = re.findall(r'"((?:[^"]|"")*)"|([^."]+)', literal)
    names = [quoted.replace('""', '"') if quoted else bare for quoted, bare in parts]
    return ".".join(names) if names else None


def pg_identity_fallback(columns: "Sequence[ColumnDef]") -> str:
    """How to have Aurora DSQL generate these sequence-fed columns' values with an identity:
    the clause both Schema Conversion's note on a non-key ``serial`` / identity column and
    Evaluation's ``NON_KEY_SEQUENCE`` finding give, so the two steps say the same thing.

    Column-aware, because the bare "add an identity to the column on the target" could not
    be followed on the most common column of all. Aurora DSQL allows an identity only on a
    ``bigint`` column, and ``ALTER TABLE ... ADD GENERATED ... AS IDENTITY`` needs the
    column NOT NULL already (PostgreSQL refuses it otherwise) -- while Aurora DSQL's ALTER
    TABLE can neither change a column's type nor SET NOT NULL. So only a NOT NULL bigint
    column can get one after apply; any other -- a plain ``serial`` is ``integer`` -- has to
    be declared ``bigint ... AS IDENTITY`` in the target DDL before applying. Either way the
    identity then has to be restarted past the loaded values
    (:data:`~dsql_migrator.core.converter.IDENTITY_RESTART_ADVICE`).
    """
    from dsql_migrator.core.converter import IDENTITY_RESTART_ADVICE, _IDENTITY_CACHE_SIZE

    identity = f"GENERATED BY DEFAULT AS IDENTITY (CACHE {_IDENTITY_CACHE_SIZE})"
    later: list[ColumnDef] = []
    reasons: list[str] = []
    for column in columns:
        if normalize_pg_base_type(column.mysql_type) not in _PG_BIGINT_TYPES:
            reasons.append(f"'{column.name}' ({column.mysql_type}) is not bigint")
        elif column.nullable:
            reasons.append(f"'{column.name}' is nullable")
        else:
            later.append(column)
    parts: list[str] = []
    if later:
        names = ", ".join(f"'{c.name}'" for c in later)
        parts.append(
            f"{names} can get one after apply (ALTER TABLE ... ALTER COLUMN ... ADD "
            f"{identity})"
        )
    if reasons:
        one = len(reasons) == 1
        parts.append(
            f"{', '.join(reasons)}, and Aurora DSQL allows an identity only on a bigint "
            "NOT NULL column and can change neither a column's type nor its NOT NULL after "
            f"apply, so declare {'it' if one else 'them'} bigint {identity} in the target "
            "DDL before applying (an identity column holds no NULL)"
        )
    text = "; ".join(parts) + "; then " + IDENTITY_RESTART_ADVICE
    # CACHE 1 is the source's own default: one value at a time, in order. Said, because the
    # clause above silently traded that for throughput.
    text += (
        f" (CACHE {_IDENTITY_CACHE_SIZE} serves concurrent inserts faster but hands each "
        "session a block, so values arrive out of order with large gaps; CACHE 1 hands them "
        "out one at a time and in order, as the source does -- though an aborted or retried "
        "transaction still uses one up, there as here -- and Aurora DSQL accepts only those "
        "two kinds of size)"
    )
    return text


# Aurora DSQL's sequence rules, from its CREATE SEQUENCE documentation: CACHE must be stated
# and only 1 or >= 65536 is accepted, and a sequence is always bigint (``AS`` accepts only
# BIGINT), so the defaults it falls back to are bigint's.
_BIGINT_MIN = -(2**63)
_BIGINT_MAX = 2**63 - 1


def pg_sequence_next_value(sequence: "StandaloneSequence") -> Optional[int]:
    """The value the source sequence's next ``nextval()`` would return, or ``None`` when that
    cannot be told: the user may not read the sequence, or it is exhausted (at its bound
    with NO CYCLE, so ``nextval()`` already fails on the source).

    ``last_value`` is the last value written to disk, which a cached sequence may have
    reserved ahead of what it handed out, so starting after it can skip values but never
    repeats one. When nothing has been drawn since the sequence was created or reset
    (``is_called`` False) ``last_value`` IS the next value; when it could not be read at
    all, neither is the next one.
    """
    if not sequence.readable or sequence.last_value is None:
        return None
    if sequence.is_called is False:
        return sequence.last_value
    following = sequence.last_value + sequence.increment
    if sequence.min_value <= following <= sequence.max_value:
        return following
    if sequence.cycle:
        return sequence.min_value if sequence.increment > 0 else sequence.max_value
    return None


def dsql_create_sequence_sql(sequence: "StandaloneSequence") -> str:
    """The Aurora DSQL ``CREATE SEQUENCE`` that continues ``sequence`` after its source value.

    Follows the documented syntax, ``CREATE SEQUENCE name CACHE cache [INCREMENT BY ...]
    [MINVALUE ...] [MAXVALUE ...] [CYCLE] [START WITH ...]``. CACHE is 1 when the source
    hands out one value at a time (its own CACHE 1, the PostgreSQL default) and 65536 --
    the smallest cached size Aurora DSQL accepts -- when the source already caches, since
    such an application already tolerates gaps. The source's bounds are kept when they are
    not bigint's defaults, so an ``integer`` sequence keeps failing at 2147483647 instead of
    handing a column a value it cannot hold. When the next value cannot be read the START
    WITH clause holds a placeholder, which fails loudly if pasted as is rather than starting
    at 1 over values the source already used.
    """
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE

    cache = 1 if sequence.cache_size <= 1 else _IDENTITY_CACHE_SIZE
    parts = [f"CREATE SEQUENCE {_PG.quote_table(sequence.name)} CACHE {cache}"]
    if sequence.increment != 1:
        parts.append(f"INCREMENT BY {sequence.increment}")
    lowest, highest = (1, _BIGINT_MAX) if sequence.increment > 0 else (_BIGINT_MIN, -1)
    if sequence.min_value != lowest:
        parts.append(f"MINVALUE {sequence.min_value}")
    if sequence.max_value != highest:
        parts.append(f"MAXVALUE {sequence.max_value}")
    if sequence.cycle:
        parts.append("CYCLE")
    start = pg_sequence_next_value(sequence)
    parts.append(f"START WITH {start}" if start is not None else "START WITH <next value>")
    return " ".join(parts) + ";"


# A type reference inside a DEFAULT, in either PostgreSQL spelling: the `::type` cast and
# the `CAST(... AS type)` form the converter's own re-render produces. The name may be
# schema-qualified and quoted.
_PG_DEFAULT_CAST_RE = re.compile(
    r"(?:::|\bCAST\s*\([^()]*?\bAS\s+)\s*"
    # The type name, with the second words of PostgreSQL's multi-word types (a modifier
    # may sit between: timestamp(6) with time zone), then any array brackets. Reading only
    # the first word took "double precision" for an unsupported "double" (dropping a valid
    # default) and "character varying[]" for a supported "character" (keeping an array
    # default the jsonb column then rejects).
    r"(?P<name>[\w.\"]+)(?:\s*\([^()]*\))?"
    r"(?P<rest>\s+(?:precision|varying|with(?:out)?\s+time\s+zone))?(?:\s*\([^()]*\))?"
    r"(?P<array>(?:\s*\[\s*\])*)",
    re.IGNORECASE,
)


# Casts that appear INSIDE expressions but are never column types, so the column-type
# support test does not apply to them. ``regclass`` is the one that matters: PostgreSQL
# renders a sequence default as ``nextval('s'::regclass)``. That path returns earlier, but
# a default could legitimately cast to one of these for another reason, and dropping it
# would be a false positive on a default DSQL would have accepted.
_PG_EXPRESSION_ONLY_CAST_TYPES = frozenset(
    {"regclass", "regtype", "regproc", "regprocedure", "regoper", "regnamespace", "oid"}
)


# A default that is just one of the enum's own labels, in either cast spelling:
#   'pending'::ecommerce.order_status        |  CAST('pending' AS ecommerce.order_status)
_PG_ENUM_DEFAULT_RE = re.compile(
    r"""^\s*(?:
          '(?P<a>(?:[^']|'')*)'\s*::\s*[\w."]+
        | CAST\s*\(\s*'(?P<b>(?:[^']|'')*)'\s*AS\s+[\w."]+\s*\)
        )\s*$""",
    re.IGNORECASE | re.VERBOSE,
)


def _pg_enum_default_literal(
    raw: str, enum_labels: "Sequence[str]"
) -> "Optional[str]":
    """Return the plain text literal for an enum-typed default, or ``None``.

    Only when the value is one of the type's OWN labels, so an expression that merely
    happens to cast to some type is not rewritten, and a default outside the converted
    CHECK's value set is not silently turned into a value the CHECK would reject.
    """
    match = _PG_ENUM_DEFAULT_RE.match(raw or "")
    if match is None:
        return None
    quoted = match.group("a") if match.group("a") is not None else match.group("b")
    if quoted is None:
        return None
    if quoted.replace("''", "'") not in set(enum_labels):
        return None
    return f"'{quoted}'"


def _pg_default_unsupported_type(raw: str) -> "Optional[str]":
    """The first type a DEFAULT casts to that DSQL does not support, or ``None``. Pure.

    Reuses the same support test the COLUMN types go through, so the two cannot disagree
    about what DSQL accepts. Only reports a type that is genuinely unsupported: a default
    casting to ``VARCHAR``/``numeric``/``timestamp`` is normal (the converter's own
    re-render emits those) and must not be dropped.
    """
    for match in _PG_DEFAULT_CAST_RE.finditer(raw or ""):
        base = match.group("name").strip().strip('"')
        if not base or base.lower() in _PG_EXPRESSION_ONLY_CAST_TYPES:
            continue
        name = base + " ".join([""] + (match.group("rest") or "").split())
        if match.group("array"):
            name += "[]"
        if unsupported_dsql_reason(name) is not None:
            return name
    return None


# PostgreSQL base types Aurora DSQL supports AS COLUMN TYPES, normalized (lower-case,
# type modifiers + whitespace collapsed). Source of truth: the Aurora DSQL User Guide
# "Supported data types" page (numeric / character / date-time / miscellaneous tables).
# NOTE arrays are supported only at QUERY RUNTIME, not as column types (see below), so
# they are NOT in this set. dsql_lint confirms `array_type` is an unfixable error, and
# the docs list geometric/pgvector (and, by omission, xml/money/bit/enum/composite/range)
# as unsupported column types. The network types (inet, cidr, macaddr, macaddr8) ARE on
# that page, native with "Index support: Yes" (its own example keys a table on an inet
# column), so they pass through as themselves; until v0.1.592 they were re-typed to text.
_DSQL_SUPPORTED_PG_BASE_TYPES = frozenset(
    {
        # Numeric
        "smallint", "int2",
        "integer", "int", "int4",
        "bigint", "int8",
        "real", "float4",
        "double precision", "float8",
        "numeric", "decimal", "dec",
        # Character
        "character", "char",
        "character varying", "varchar",
        "bpchar", "text",
        # Date / time
        "date",
        "time", "time without time zone",
        "time with time zone", "timetz",
        "timestamp", "timestamp without time zone",
        "timestamp with time zone", "timestamptz",
        "interval",
        # Miscellaneous
        "boolean", "bool",
        "bytea", "uuid", "json", "jsonb",
        # Network
        "inet", "cidr", "macaddr", "macaddr8",
    }
)

# A length/precision/scale modifier anywhere in a format_type string:
# "(50)", "(12,2)", "(6)" -- e.g. numeric(12,2), character varying(50),
# timestamp(6) with time zone.
_TYPE_MODIFIER_RE = re.compile(r"\(\s*\d+\s*(?:,\s*\d+\s*)?\)")

# Aurora DSQL numeric limits (core/dsql_limits.py holds the figures and their sources). While
# they said 38/37 a PostgreSQL numeric(40,10) -- well within both engines -- was silently
# narrowed to numeric(38,10) and lost digits, while the warning asserted a DSQL maximum that
# no longer exists. A numeric(p,s) beyond 1000 is still REJECTED at CREATE TABLE, so the
# clamp itself is kept.
_DSQL_NUMERIC_MAX_PRECISION = DSQL_NUMERIC_MAX_PRECISION
_DSQL_NUMERIC_MAX_SCALE = DSQL_NUMERIC_MAX_SCALE
_NUMERIC_SPEC_RE = re.compile(
    r"^\s*(numeric|decimal|dec)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)\s*$", re.IGNORECASE
)
# A bare numeric with NO precision/scale at all: "numeric", "decimal", "dec".
_BARE_NUMERIC_RE = re.compile(r"^\s*(numeric|decimal|dec)\s*$", re.IGNORECASE)

# Aurora DSQL's default storage for an unconstrained numeric (documented). 18 total
# digits, 6 fractional -> 12 integer digits.
_DSQL_DEFAULT_NUMERIC = "numeric(18,6)"
_DSQL_DEFAULT_NUMERIC_SCALE = 6
_DSQL_DEFAULT_NUMERIC_INT_DIGITS = 12


def unconstrained_numeric_note(pg_type: str) -> "Optional[str]":
    """Warn that a bare PostgreSQL ``numeric``/``decimal`` (no declared precision/scale)
    is stored by Aurora DSQL at its default ``numeric(18,6)``.

    Returns the warning message, or ``None`` when ``pg_type`` is not a bare numeric. A
    bare ``numeric`` is arbitrary-precision on PostgreSQL but the target caps it at 6
    fractional digits (and 12 integer digits), so a value beyond that is rounded (or, for
    the integer part, rejected) on load. :func:`clamp_pg_numeric` covers only a DECLARED
    precision/scale that exceeds DSQL's 1000/1000 limits; this covers the common no-parens
    form, which would otherwise migrate with NO signal that its precision is capped
    (Property 6: no silent precision loss). Values within 12 integer / 6 fractional digits
    are unaffected.
    """
    if _BARE_NUMERIC_RE.match(pg_type or "") is None:
        return None
    return (
        f"PostgreSQL '{pg_type.strip()}' declares no precision/scale, so Aurora DSQL stores "
        f"it at its default {_DSQL_DEFAULT_NUMERIC}: values with more than "
        f"{_DSQL_DEFAULT_NUMERIC_SCALE} fractional digits are rounded, and values needing "
        f"more than {_DSQL_DEFAULT_NUMERIC_INT_DIGITS} integer digits will not fit (rounded "
        "or rejected on load). If this column needs a different precision/scale, set an "
        "explicit numeric(p,s) target in Schema Conversion (Aurora DSQL accepts precision "
        "and scale up to 1000); otherwise "
        f"{_DSQL_DEFAULT_NUMERIC} is used and Validation compares at that scale."
    )


def clamp_pg_numeric(pg_type: str) -> "tuple[str, Optional[str]]":
    """Clamp a PostgreSQL ``numeric(p[,s])`` to what Aurora DSQL accepts.

    Returns ``(type_string, warning)``. When the declared precision or scale (>1000)
    exceeds DSQL's limits the spec is reduced and a warning describes the lost range/
    places; otherwise the type is returned verbatim with ``None``. The MySQL path clamps
    the same way (:func:`~dsql_migrator.core.converter._clamp_numeric_spec`); without this
    a PostgreSQL ``numeric(40,10)`` would be emitted verbatim and DSQL would reject the
    whole ``CREATE TABLE`` at apply time with no prior signal. A bare ``numeric`` (no
    precision) is left untouched here -- DSQL stores it at its default ``numeric(18,6)``;
    that precision cap is surfaced separately by :func:`unconstrained_numeric_note`.
    Non-numeric types pass through.
    """
    match = _NUMERIC_SPEC_RE.match(pg_type or "")
    if match is None:
        return pg_type, None
    base = match.group(1)
    precision = int(match.group(2))
    scale = int(match.group(3)) if match.group(3) is not None else None
    notes: list[str] = []
    if precision > _DSQL_NUMERIC_MAX_PRECISION:
        notes.append(
            f"precision {precision} exceeds the Aurora DSQL maximum of "
            f"{_DSQL_NUMERIC_MAX_PRECISION}"
        )
        precision = _DSQL_NUMERIC_MAX_PRECISION
    if scale is not None and scale > _DSQL_NUMERIC_MAX_SCALE:
        notes.append(
            f"scale {scale} exceeds the Aurora DSQL maximum of {_DSQL_NUMERIC_MAX_SCALE}"
        )
        scale = _DSQL_NUMERIC_MAX_SCALE
    if scale is not None and scale > precision:
        notes.append(f"scale was further reduced to {precision} to fit the precision")
        scale = precision
    if not notes:
        return pg_type, None
    spec = f"{precision}" if scale is None else f"{precision},{scale}"
    clamped = f"{base}({spec})"
    return clamped, (
        f"{pg_type} was reduced to {clamped} for Aurora DSQL ("
        + "; ".join(notes)
        + "); values beyond the reduced precision/scale will be rounded or rejected."
    )


# Aurora DSQL's DECLARED-LENGTH ceilings for the character types (core/dsql_limits.py holds
# the figures and the errors DSQL returns past them). PostgreSQL allows up to ~1 GB, so a
# source column above these ceilings made the WHOLE CREATE TABLE fail at apply with nothing
# having warned -- and `dsql_lint` does not catch it either (0 diagnostics on
# VARCHAR(100000)).
_DSQL_MAX_VARCHAR_LENGTH = DSQL_MAX_VARCHAR_LENGTH
_DSQL_MAX_CHAR_LENGTH = DSQL_MAX_CHAR_LENGTH

# `character varying(n)`/`varchar(n)` and `character(n)`/`char(n)`, capturing n. Deliberately
# NOT matching a bare spelling (no modifier): no declared length can exceed a ceiling. A
# bare varchar is created as text instead (pg_is_unbounded_varchar), and a bare bpchar is
# kept; the value's size is the oversized-LOB check's business, not the DDL's.
_PG_CHAR_SPEC_RE = re.compile(
    r"^\s*(character\s+varying|varchar|character|char|bpchar)\s*\(\s*(\d+)\s*\)\s*$",
    re.IGNORECASE,
)


def clamp_pg_character(pg_type: str) -> "tuple[str, Optional[str]]":
    """Clamp a PostgreSQL character type whose DECLARED LENGTH exceeds DSQL's ceiling.

    Returns ``(type_string, warning)``, mirroring :func:`clamp_pg_numeric`.

    The replacement is ``text``, NOT the ceiling length: emitting ``varchar(65535)`` for a
    source ``varchar(200000)`` would make DSQL REJECT values the source legitimately holds
    (a silent data loss discovered only mid-load), whereas ``text`` accepts up to DSQL's
    1 MiB per-value limit -- strictly more of the source's range, and PostgreSQL's own
    ``varchar(n)`` is ``text`` plus a length check. What IS lost is that length check, and
    for ``character(n)`` the blank padding; the warning says so.

    Types within the ceiling pass through verbatim, as does a bare/unbounded spelling.
    """
    match = _PG_CHAR_SPEC_RE.match(pg_type or "")
    if match is None:
        return pg_type, None
    base = match.group(1).lower()
    length = int(match.group(2))
    is_fixed = base in {"character", "char", "bpchar"}
    ceiling = _DSQL_MAX_CHAR_LENGTH if is_fixed else _DSQL_MAX_VARCHAR_LENGTH
    if length <= ceiling:
        return pg_type, None
    padding = (
        " The blank padding of a fixed-length character column is not reproduced either "
        "(text stores what the source already padded, but comparisons no longer ignore "
        "trailing spaces)."
        if is_fixed
        else ""
    )
    return "text", (
        f"{pg_type} was converted to text: Aurora DSQL does not accept a declared "
        f"{'char' if is_fixed else 'varchar'} length above {ceiling} bytes, so the column "
        "as declared would have made the whole CREATE TABLE fail at apply. text keeps more "
        "of the source's range (values up to Aurora DSQL's 1 MiB per-value limit) than the "
        f"clamped {ceiling}-byte length would, but the length limit itself is no longer "
        f"enforced on the target -- re-add it as a CHECK (length(col) <= {length}) if the "
        f"application relies on it.{padding}"
    )


def _pg_over_long_character(pg_type: str) -> "Optional[tuple[str, int]]":
    """``("varchar", 65535)`` / ``("char", 4096)`` when ``pg_type`` is a character type whose
    declared length is above Aurora DSQL's ceiling (:func:`clamp_pg_character` converts such
    a column to text), else ``None``. What a domain over one is judged by
    (:func:`pg_domain_verdict`): the domain over the declared length is refused as the
    column would be. Pure."""
    match = _PG_CHAR_SPEC_RE.match(pg_type or "")
    if match is None:
        return None
    fixed = match.group(1).lower() in {"character", "char", "bpchar"}
    ceiling = _DSQL_MAX_CHAR_LENGTH if fixed else _DSQL_MAX_VARCHAR_LENGTH
    return ("char" if fixed else "varchar", ceiling) if int(match.group(2)) > ceiling else None


# The DSQL type each unsupported PostgreSQL type is SUBSTITUTED with, and why that
# substitution is safe on the DATA path (not just the DDL). Every target here is one
# ``_pg_read_expression`` already knows how to read the source value into:
#   an array  -> jsonb    read as CAST(to_jsonb(col) AS text)
#   money     -> numeric  read as CAST(col AS numeric)  (its locale-formatted text is lossy)
#   the rest  -> text     read as CAST(col AS text)     (the type's canonical form)
# Emitting the source type verbatim instead -- which is what the tool used to do, on the
# stated ground that "v1 does not auto-substitute" -- guaranteed a FAILED apply
# ("datatype text[] not supported"), for a remodel the tool itself was recommending and the
# loader was already prepared for. `bytea` is deliberately NOT a fallback: the loader reads
# a bit string as its TEXT, so binding it to bytea stored the ASCII digits of "10101010"
# rather than the byte 0xAA.
_PG_SUBSTITUTE_TARGET = {
    # Declared, not bare: Aurora DSQL stores a bare numeric as numeric(18,6), which refused
    # every amount from 10^12 up. money is an int64 of the locale's minor unit, so 19
    # integer digits (no decimals) to 4 decimals covers every lc_monetary.
    "money": "numeric(23,4)",
    "xml": "text",
    "bit": "text",
    "bit varying": "text",
    "varbit": "text",
    "tsvector": "text",
    "tsquery": "text",
    "point": "text",
    "line": "text",
    "lseg": "text",
    "box": "text",
    "path": "text",
    "polygon": "text",
    "circle": "text",
}


def substitute_pg_unsupported_type(
    pg_type: str,
    *,
    type_kind: "Optional[str]" = None,
) -> "tuple[Optional[str], Optional[str]]":
    """The DSQL type to emit instead of a DSQL-unsupported one, with a warning.

    Returns ``(target_type, note)``, or ``(None, None)`` when the type needs no
    substitution or none is safe. The note states the type CHANGE the application has to
    follow -- the substitution keeps the data, not the type.

    A user-defined kind is excluded: an enum is handled by its own text+CHECK path, and a
    composite / range NAME cannot be read off the type string reliably enough to pick a
    target (a range IS handled, by base name, below).
    """
    if not pg_type:
        return None, None
    if type_kind in ("enum", "composite", "domain"):
        return None, None
    stripped = pg_type.strip()
    if stripped.endswith("[]"):
        return "jsonb", (
            f"Column type {stripped} was converted to jsonb: Aurora DSQL has no array "
            "column type. The values are preserved as a JSON array (Full Load reads them "
            "with to_jsonb), and jsonb is queryable with the JSON operators -- but the "
            "application must stop using array operators/indexing on this column. A child "
            "table keyed by this row's primary key is the alternative if you need to index "
            "or join on the elements."
        )
    base = normalize_pg_base_type(stripped)
    if base in _PG_RANGE_TYPES:
        return "text", (
            f"Column type {stripped} was converted to text: Aurora DSQL has no range "
            "column type. The value is preserved in its canonical form (e.g. '[1,5)'), so "
            "nothing is lost, but range operators (@>, &&, lower(), upper()) no longer "
            "work -- parse it in the application, or split it into two bound columns."
        )
    target = _PG_SUBSTITUTE_TARGET.get(base)
    if target is None:
        return None, None
    detail = (
        "the exact amount is preserved; its locale-formatted text is not used"
        if base == "money"
        else "the value is preserved in its canonical text form"
    )
    return target, (
        f"Column type {stripped} was converted to {target}: Aurora DSQL does not support "
        f"{base} as a column type. {detail[0].upper() + detail[1:]}, but the type changed, "
        "so any operator or function specific to it must be replaced in the application."
    )


def pg_is_unbounded_varchar(pg_type: str) -> bool:
    """True for a PostgreSQL ``character varying`` / ``varchar`` with no length (not an
    array of one). Schema Conversion creates such a column as ``text``
    (:func:`_ddl_column_type`): PostgreSQL treats the two the same way, but Aurora DSQL
    caps a value at 65,535 bytes in a ``varchar`` and at 1 MiB in a ``text``
    (live-verified). A bare ``bpchar`` is not one: it trims trailing blanks, so it is kept.
    Pure."""
    return " ".join((pg_type or "").lower().split()) in ("character varying", "varchar")


def _ddl_column_type(pg_type: str) -> str:
    """The type string to emit in the rebuilt ``CREATE TABLE`` (usually verbatim).

    PostgreSQL -> DSQL is near-identity, so types are emitted as-is, except that a
    DSQL-unsupported type gets its substitute, an over-long ``varchar(n)`` / ``char(n)`` or
    an over-precise ``numeric(p,s)`` is clamped, and a ``character varying`` with no length
    is created as ``text`` (:func:`pg_is_unbounded_varchar`). The other exception is
    an ``interval`` carrying a ``(N)`` precision, in either shape:

    - fields-qualified with a precision (``interval second(3)``, ``interval day to
      second(6)``): sqlglot's ``postgres`` reader -- which the converter uses to re-parse
      this DDL -- cannot parse the fields + precision combination at all, so it would
      abort the whole table; and
    - precision-only (``interval(6)`` / ``interval(3)``): sqlglot DOES parse it, but its
      ``postgres`` renderer emits the UNPARSABLE ``INTERVAL 6`` (the ``(N)`` becomes a
      bare integer argument), which DSQL/PostgreSQL then reject with a syntax error.

    Both are fixed by dropping the ``(N)`` fractional-seconds precision (keeping any
    fields qualifier): the renderer emits a plain ``INTERVAL`` (or ``INTERVAL SECOND``),
    which DSQL accepts, and the data is preserved (source values are already rounded to
    the declared precision). Plain ``interval`` (no modifier) is unaffected.
    """
    # Substitute a DSQL-unsupported type with the target the tool recommends FIRST, so the
    # emitted DDL APPLIES instead of failing ("datatype text[] not supported"). It has to
    # precede the bit-varying alias rewrite below, which returns early -- otherwise a bit
    # string kept a type DSQL does not have. The data path already reads the source value
    # into these targets -- see substitute_pg_unsupported_type.
    substituted = substitute_pg_unsupported_type(pg_type)[0]
    if substituted is not None:
        return substituted
    # A varchar with no length is text to PostgreSQL, but Aurora DSQL caps its value at
    # 65,535 bytes against text's 1 MiB, so a longer value the source holds would be
    # quarantined by Full Load and dead-lettered by CDC. The converter's per-table note
    # (_pg_unbounded_varchar_note) says the type changed. Not a substitution: the column
    # keeps every operator, so an index predicate or a view over it is unaffected.
    if pg_is_unbounded_varchar(pg_type):
        return "text"
    lowered = pg_type.lower()
    if lowered.startswith("interval"):
        return _TYPE_MODIFIER_RE.sub("", pg_type).rstrip()
    if lowered.startswith("bit varying"):
        # sqlglot's postgres reader cannot parse the two-word "bit varying"[(n)]
        # (ParseError at "varying") -- and format_type ALWAYS spells varbit that way, so
        # a real varbit column would abort the whole table via the unparsable fallback and
        # collateral-damage its sibling columns. Emit the equivalent one-word alias
        # "varbit"[(n)], which sqlglot parses. The column is still flagged UNSUPPORTED
        # (bit strings are not a DSQL column type): unsupported_dsql_reason reads the
        # ORIGINAL column.mysql_type, so the surfaced warning still names "bit varying".
        return "varbit" + pg_type[len("bit varying"):]
    # Clamp an over-length character(n)/varchar(n) for the same reason as the numeric
    # clamp below: emit DDL DSQL accepts, and surface the change as a warning.
    clamped_character = clamp_pg_character(pg_type)[0]
    if clamped_character != pg_type:
        return clamped_character
    # Clamp an over-precision numeric(p,s) so the emitted DDL is valid for DSQL (the
    # warning is surfaced separately by the converter -- see convert_table's PG branch).
    return clamp_pg_numeric(pg_type)[0]


def normalize_pg_base_type(pg_type: str) -> str:
    """Reduce a ``format_type`` string to its base type for a support lookup.

    Strips length/precision modifiers wherever they appear and lower-cases/collapses
    whitespace, so ``NUMERIC(12,2)`` -> ``numeric``, ``character varying(50)`` ->
    ``character varying``, ``timestamp(6) with time zone`` -> ``timestamp with time zone``.
    """
    return " ".join(_TYPE_MODIFIER_RE.sub("", pg_type).lower().split())


# The FAITHFUL DSQL remodel target per unsupported PostgreSQL type family, appended to
# the warning so the operator knows WHAT to use instead -- not just "unsupported".
# Chosen for round-trip fidelity, NOT a blanket bytea: a type with a canonical text form
# -> text; a currency -> numeric; an array -> jsonb (queryable) or a child table. bytea
# is only natural for a genuinely binary type (e.g. spatial WKB), so it is not used as a
# general fallback here. The column type still changes, so the application must adapt --
# hence a warning to remodel deliberately rather than a silent auto-substitution.
_PG_UNSUPPORTED_REMODEL = {
    "xml": "text",
    "money": "numeric(23,4) (preserves the exact amount; avoid locale-formatted text)",
    # NOT bytea: the loader reads a bit string as its text, so binding it to bytea
    # stored the ASCII digits of "10101010" rather than the byte 0xAA -- silent
    # corruption a green DONE hid, catchable only by a CHECKSUM validation. Advise only
    # what the data path can faithfully produce.
    "bit": "text (the bit string, e.g. '10101010')",
    "bit varying": "text (the bit string)",
    "varbit": "text (the bit string)",
    "tsvector": "text",
    "tsquery": "text",
    "point": "text, or separate numeric columns for the coordinates",
    "line": "text",
    "lseg": "text",
    "box": "text",
    "path": "text",
    "polygon": "text",
    "circle": "text",
    "vector": "jsonb or text (pgvector is an extension Aurora DSQL does not provide)",
    "halfvec": "jsonb or text (pgvector is an extension Aurora DSQL does not provide)",
    # Its text ('{1:1,3:2}/5') is no JSON, so text only.
    "sparsevec": "text (pgvector is an extension Aurora DSQL does not provide)",
    "hstore": "text ('\"color\"=>\"red\"'), or as jsonb to read its keys with ->> (hstore is an "
              "extension Aurora DSQL does not provide)",
}
# The types above an EXTENSION defines, advised by NAME whatever schema it was installed in:
# format_type qualifies a type that is not on the search path ('ext.vector(3)'), which then
# got the advice for a user-defined type (G173).
_PG_EXTENSION_REMODEL_TYPES = frozenset({"vector", "halfvec", "sparsevec", "hstore"})

# Range / multirange types (int4range, tsrange, ... and the PG14+ multirange variants):
# their canonical text form round-trips, or split into lower/upper bound columns.
_PG_RANGE_TYPES = frozenset(
    {
        "int4range", "int8range", "numrange", "tsrange", "tstzrange", "daterange",
        "int4multirange", "int8multirange", "nummultirange", "tsmultirange",
        "tstzmultirange", "datemultirange",
    }
)


def _pg_remodel_target(base: str, *, type_kind: Optional[str] = None) -> Optional[str]:
    """The remodel target :func:`unsupported_dsql_reason` names for an unsupported base type
    (normalized), or ``None`` when it knows none (a user-defined type, an extension's type
    it has no advice for). Pure."""
    if base in _PG_RANGE_TYPES:
        return (
            "text (its canonical form, e.g. '[1,5)'), or two columns for the lower and "
            "upper bounds"
        )
    bare = base.rpartition(".")[2]
    if bare in _PG_EXTENSION_REMODEL_TYPES:
        # An extension's type is a base type: an enum or composite so named is not one.
        return _PG_UNSUPPORTED_REMODEL[bare] if type_kind is None else None
    return _PG_UNSUPPORTED_REMODEL.get(base)


def _pg_type_schema(name: str) -> Optional[str]:
    """The schema a ``format_type`` name is qualified with, as it is written there (``app``
    of ``app.email``, ``"My App"`` of ``"My App".email``), or ``None`` for an unqualified
    name (a type on the source's search_path, such as one in public). Pure."""
    quoted = False
    cut = -1
    for index, char in enumerate(name):
        if char == '"':
            quoted = not quoted
        elif char == "." and not quoted:
            cut = index
    return name[:cut] if cut > 0 else None


def pg_domain_base_to_create(base_type: Optional[str]) -> Optional[str]:
    """The base type to create a domain on Aurora DSQL with: its own, or ``text`` for a
    ``character varying`` with no length, as such a column is created
    (:func:`pg_is_unbounded_varchar`: the same values, and more room for a long one). Pure."""
    return "text" if base_type and pg_is_unbounded_varchar(base_type) else base_type


def _pg_domain_create_how(
    pg_type: str, base_type: Optional[str], *, inner_domains: "Sequence[str]" = ()
) -> str:
    """How to create a domain on Aurora DSQL before the Apply, for the notes that say to:
    with its source definition, for example ``CREATE DOMAIN app.email AS text CHECK
    (...)``, after its schema -- which a new cluster does not have until the Apply creates
    it with the tables (``CREATE SCHEMA IF NOT EXISTS``), so the CREATE DOMAIN alone fails
    there (3F000). ``base_type`` ``None``: written ``<base type>``. A domain over a domain
    (``inner_domains``, innermost first) is created inner first: each schema the chain uses,
    in order, then each domain over the one below it, starting ``inner first, ``. A base of
    ``character varying`` with no length is written ``text``, with the reason. Pure."""
    chain = [*inner_domains, pg_type]
    base = pg_domain_base_to_create(base_type)
    why = (
        f" (text instead of {base_type}: on Aurora DSQL a varchar value holds at most 65,535 "
        "bytes, a text one 1 MiB)"
        if base != base_type
        else ""
    )
    create = "; ".join(
        f"CREATE DOMAIN {name} AS {over} CHECK (...)"
        for name, over in zip(chain, [base or "<base type>", *inner_domains])
    )
    schemas = list(dict.fromkeys(name for name in map(_pg_type_schema, chain) if name))
    first = "inner first, " if inner_domains else ""
    if not schemas:
        return (
            f"{first}with its definition from the source (psql's \\dD+ shows it), for "
            f"example {create}{why}"
        )
    return (
        f"{first}with its definition from the source (psql's \\dD+ shows it), in its schema, "
        "which a new Aurora DSQL cluster does not have until the Apply creates it: for "
        "example "
        + "".join(f"CREATE SCHEMA IF NOT EXISTS {schema}; " for schema in schemas)
        + create
        + why
    )


def _pg_domain_note(
    pg_type: str, base_type: Optional[str], *, inner_domains: "Sequence[str]" = ()
) -> str:
    """The note on a column of a domain Aurora DSQL can create (see
    :func:`unsupported_dsql_reason`); for a domain over a domain (``inner_domains``,
    innermost first), on every domain of the chain, inner first. Pure."""
    how = _pg_domain_create_how(pg_type, base_type, inner_domains=inner_domains)
    if inner_domains:
        return (
            f"'{pg_type}' is a user-defined DOMAIN over another domain. Aurora DSQL supports "
            "CREATE DOMAIN, so this column can keep its type -- but the domains do not exist "
            "on the target yet and the converter does not create them, so the CREATE TABLE "
            f"would be rejected as-is. Create each domain on Aurora DSQL before you apply, "
            f"{how}. Or replace the column's type with "
            f"{pg_domain_base_to_create(base_type) or '<base type>'}, the type "
            "they are built on, and re-add their CHECKs on the column."
        )
    return (
        f"'{pg_type}' is a user-defined DOMAIN. Aurora DSQL supports CREATE DOMAIN, so "
        "this column can keep its type -- but the domain does not exist on the target "
        "yet and the converter does not create it, so the CREATE TABLE would be "
        f"rejected as-is. Create the domain on Aurora DSQL first, {how}. Or replace the "
        "column's type with the domain's base type and re-add its CHECK on the column."
    )


def unsupported_dsql_reason(
    pg_type: Optional[str],
    *,
    type_kind: Optional[str] = None,
    enum_labels: "Sequence[str]" = (),
) -> Optional[str]:
    """Return why a PostgreSQL column type is unsupported on Aurora DSQL, else ``None``.

    Arrays (any ``...[]``) are unsupported as column types; otherwise a base type outside
    DSQL's documented supported set (geometric, xml, money, bit, enum/composite/range,
    pgvector, ...) is unsupported. Returns a human-readable reason that names the
    FAITHFUL remodel target for the type (e.g. array -> jsonb, xml -> text, money ->
    numeric) so the operator knows what to change it to -- or ``None`` when the type is
    DSQL-supported (int/bigint/numeric/text/varchar/uuid/json[b]/bytea/boolean/date-time/
    interval/inet/cidr/macaddr[8]). PG->DSQL is otherwise near-identity, so supported
    types pass through verbatim. The column is NOT auto-substituted (the app must adapt to
    the new type); the user remodels deliberately -- Property 6 (no silent loss / no
    silent degradation).
    """
    if not pg_type:
        return None
    if "[]" in pg_type:
        return (
            f"Aurora DSQL does not support array column types ('{pg_type}'). Store the "
            "array as jsonb (queryable with the JSON operators) or in a child table keyed "
            "by this row's primary key, and adapt the application before migrating this "
            "column."
        )
    base = normalize_pg_base_type(pg_type)
    # interval[fields][(p)] is supported (dsql_lint: 0 errors). format_type spells the
    # fields inline ("interval day to second", "interval second(3)"), so a bare-token
    # allowlist can't capture them -- match on the leading token instead.
    if base == "interval" or base.startswith("interval "):
        return None
    if base in _DSQL_SUPPORTED_PG_BASE_TYPES:
        return None
    target = _pg_remodel_target(base, type_kind=type_kind)
    if target is not None:
        return (
            f"Aurora DSQL does not support the PostgreSQL type '{pg_type}' as a column "
            f"type. Store it as {target}, and adapt the application before migrating this "
            "column."
        )
    # A USER-DEFINED type. ``format_type`` returns only its NAME, so the message used to
    # hedge across every kind ("a PostgreSQL enum -> text; a composite type -> ...") and
    # never stated the real reason. With ``type_kind`` from pg_type.typtype it can.
    #
    # Note the wording rule: "enum" is a KIND, not a type name. PostgreSQL has no type
    # spelled ``enum`` (``CREATE TABLE t (c enum)`` -> 'type "enum" does not exist'), so
    # this says "a user-defined enumerated type", never "the type 'enum'".
    if type_kind == "domain":
        # Not unsupported at all: Aurora DSQL DOES support CREATE DOMAIN (live-verified --
        # created, used as a column type, and an out-of-range value rejected by the
        # domain's CHECK). The domain itself still has to be created on the target, which
        # the caller's own DDL does not do yet, so it is reported as an ACTION rather than
        # as a loss. This is the text for a domain over a type Aurora DSQL supports, without
        # its base type (pg_domain_reason gives it with); one over a type it lacks gets
        # pg_domain_reason's, which reads the base type.
        return _pg_domain_note(pg_type, None)
    no_create_type = (
        "Aurora DSQL has no CREATE TYPE, so the type cannot be created on the target and "
        "any column declared with it is rejected"
    )
    if type_kind == "enum":
        labels = ", ".join(enum_labels)
        values = (
            f" Its allowed values, in the type's own sort order, are: {labels}."
            if enum_labels
            else ""
        )
        return (
            f"'{pg_type}' is a user-defined ENUMERATED type (CREATE TYPE ... AS ENUM). "
            f"{no_create_type}. Remodel the column to text with a CHECK over the same "
            "values -- or, since Aurora DSQL supports CREATE DOMAIN, to a domain over text "
            f"carrying that CHECK, which keeps a single named type.{values} Note that enum "
            "ordering is the declaration order above, NOT alphabetical, so an ORDER BY on "
            "this column changes unless you sort on an explicit ranking."
        )
    if type_kind in ("composite", "range", "multirange"):
        how = {
            "composite": "separate columns for its fields, or jsonb",
            "range": "text (its canonical form, e.g. '[1,5)'), or two columns for the "
            "lower and upper bounds",
            "multirange": "jsonb, or a child table with one row per range",
        }[type_kind]
        return (
            f"'{pg_type}' is a user-defined {type_kind.upper()} type. {no_create_type}. "
            f"Store it as {how}, and adapt the application before migrating this column."
        )
    # Kind unknown (an un-enriched inventory), so the honest message names what it can and
    # lists the possibilities rather than asserting one.
    return (
        f"Aurora DSQL does not support the PostgreSQL type '{pg_type}' as a column type. "
        "If it is a user-defined type, Aurora DSQL has no CREATE TYPE, so it cannot be "
        "created there: remodel the column (an enumerated type -> text with a CHECK over "
        "its values; a composite type -> separate columns or jsonb). See the Aurora DSQL "
        "supported data types."
    )


PgDomainVerdict = Literal["creatable", "base_unsupported", "base_unknown"]

# PostgreSQL's system types (pg_catalog) Aurora DSQL lacks, as format_type prints them, for
# telling a domain over one from a domain over a type of the user's. The ranges and
# multiranges are _PG_RANGE_TYPES; the rest have a remodel target above.
_PG_SYSTEM_TYPES = frozenset(
    {
        '"char"', "name", "oid", "pg_lsn", "jsonpath", "xid", "xid8", "cid", "tid",
        "aclitem", "regclass", "regtype", "regproc", "regprocedure", "regoper",
        "regoperator", "regconfig", "regdictionary", "regnamespace", "regrole",
        "regcollation", "txid_snapshot", "pg_snapshot", "int2vector", "oidvector",
        "refcursor",
    }
)


def pg_domain_verdict(column: ColumnDef) -> PgDomainVerdict:
    """Whether a DOMAIN column's domain can be created on Aurora DSQL, by its base type.

    Aurora DSQL supports CREATE DOMAIN (live-verified with a CHECK, NOT NULL, a DEFAULT, a
    named constraint, as a primary key, and over another domain), so a domain over a type it
    supports is ``"creatable"``: the column keeps its type once the domain exists there. One
    over a type Aurora DSQL lacks (an array, money, xml, an extension's type such as cube or
    citext, a system type such as oid) cannot be created: ``"base_unsupported"``. A domain
    over a domain is judged by ``base_type``, the type the chain is finally built on.
    ``"base_unknown"`` is a base this tool did not read -- a type of the user's, possibly a
    domain itself (a chain deeper than the 16 levels the inventory reads, or one in a saved
    session from a build that read one level) -- or no base at all. A domain over varchar or
    char whose declared length is above what Aurora DSQL accepts
    (:func:`_pg_over_long_character`) is ``"base_unsupported"`` too: its base type's name is
    supported, but not at that length. For a column whose ``type_kind`` is ``"domain"``.
    Pure.
    """
    base = column.base_type
    if not base:
        return "base_unknown"
    if _pg_over_long_character(base) is not None:
        return "base_unsupported"
    if unsupported_dsql_reason(base) is None:
        return "creatable"
    from dsql_migrator.core.prerequisites_postgres import (
        CDC_CARRIED_EXTENSION_TYPES,
        cdc_drops_extension_type,
    )

    # The name as format_type prints it, without a modifier (geometry(Point,4326)).
    name = normalize_pg_base_type(base).split("(", 1)[0].strip()
    if (
        "[]" in base
        or _pg_remodel_target(normalize_pg_base_type(base)) is not None
        # An extension's type by name, as CDC judges it (a domain over cube, earthdistance's
        # earth, citext, hstore, PostGIS geometry): no stand-in, but no type of the user's
        # either -- in whatever schema the extension was installed.
        or cdc_drops_extension_type(column)
        or name.rpartition(".")[2] in CDC_CARRIED_EXTENSION_TYPES
        # A PostgreSQL system type, which format_type never qualifies (oid, pg_lsn).
        or name in _PG_SYSTEM_TYPES
    ):
        return "base_unsupported"
    return "base_unknown"


def pg_storage_type(column: ColumnDef) -> str:
    """The type a PostgreSQL-source column is stored as: a domain's base type when it has
    one, else the column's own. What a key or an index on the column is judged by: Aurora
    DSQL refuses a key or an index on a domain over bytea or jsonb as it does on the base
    type (live-verified), and indexes a domain over text. Pure."""
    if column.type_kind == "domain" and column.base_type:
        return column.base_type
    return column.mysql_type


def pg_value_limit_type(column: ColumnDef) -> str:
    """The type whose Aurora DSQL per-value limit a PostgreSQL-source column gets: a
    domain's base type, as the domain is created on Aurora DSQL as on the source (a domain
    over a bare varchar keeps varchar's 65,535 bytes), else the type the conversion
    creates the column as (:func:`_ddl_column_type`: a bare varchar column is created as
    text, so it gets text's 1 MiB). Pure."""
    if column.type_kind == "domain" and column.base_type:
        return column.base_type
    return _ddl_column_type(column.mysql_type)


def pg_value_limit_text(column: ColumnDef) -> str:
    """The Aurora DSQL per-value limit of a PostgreSQL-source column, as Evaluation and the
    conversion note print it (:func:`pg_value_limit_type`'s). A domain over a ``character
    varying`` with no length has two: which one depends on the base the domain is created
    with on Aurora DSQL, and the notes say to use text (:func:`_pg_domain_create_how`).
    Pure."""
    from dsql_migrator.core.prerequisites import _format_limit, dsql_value_limit_bytes

    limit = _format_limit(dsql_value_limit_bytes(pg_value_limit_type(column)))
    if column.type_kind == "domain" and pg_is_unbounded_varchar(column.base_type or ""):
        return f"{limit}, or 1 MiB if you create the domain over text"
    return limit


def pg_domain_base_clause(column: ColumnDef) -> str:
    """A DOMAIN column's type described by its base: ``a domain over text``, and for a
    domain Aurora DSQL cannot create, why and what to do. A domain over a domain names the
    chain down to its base: ``a domain over app.email, itself a domain over text``; over a
    base this tool does not know, it is told to change the column's type, never to create
    the base as a domain. Pure."""
    base = column.base_type
    if not base:
        return "a user-defined domain type"
    over = "a domain over " + ", itself a domain over ".join(
        [*reversed(column.inner_domains), base]
    )
    verdict = pg_domain_verdict(column)
    if verdict == "creatable":
        return over
    if verdict == "base_unsupported":
        over_long = _pg_over_long_character(base)
        if over_long is not None:
            kind, ceiling = over_long
            return (
                f"{over}, a declared length above the {ceiling} bytes Aurora "
                f"DSQL accepts for {kind}, so the domain cannot be created there as it is"
            )
        return (
            f"{over}, which Aurora DSQL does not support, so the domain "
            "cannot be created there"
        )
    if column.inner_domains:
        # The inventory read the chain down to this type, so it is not a domain -- a type of
        # the user's such as an enum, which Aurora DSQL cannot create (no CREATE TYPE) --
        # unless the chain is deeper than the 16 levels it reads, and then this is not the
        # innermost domain. Either way not "create both domains there, <base> first".
        return (
            f"{over}, which Aurora DSQL does not support, or which is a domain deeper than "
            "the 16 levels this tool reads: change the column's type in Schema Conversion"
        )
    return (
        f"{over}, a type this tool did not read: if {base} is itself a domain "
        "over a type Aurora DSQL supports, create both domains there, "
        f"{base} first, before you apply; otherwise change the column's type in Schema "
        "Conversion"
    )


def pg_domain_reason(column: ColumnDef) -> str:
    """The note on a DOMAIN column: for one Aurora DSQL can create, that it has to be
    created there first, with its base type (:func:`unsupported_dsql_reason`'s domain text
    has none); for one it cannot, why, and the column's type to change instead. Pure."""
    verdict = pg_domain_verdict(column)
    if verdict == "creatable" or not column.base_type:
        return _pg_domain_note(
            column.mysql_type, column.base_type, inner_domains=column.inner_domains
        )
    clause = pg_domain_base_clause(column)
    if verdict == "base_unsupported":
        target = substitute_pg_unsupported_type(column.base_type)[0] or (
            # As text, CDC writes the JSON of a domain over hstore where Full Load writes its text.
            "jsonb" if normalize_pg_base_type(column.base_type).rpartition(".")[2] == "hstore"
            else "text"
        )
        return (
            f"'{column.mysql_type}' is {clause}: change the column's type in Schema "
            f"Conversion (for example to {target}) before you apply."
        )
    return f"'{column.mysql_type}' is {clause} (for example to text)."


def build_pg_source_ddl(table: TableDef) -> str:
    """Build a PostgreSQL ``CREATE TABLE`` string for ``table`` (columns + PK).

    This is the text the converter PARSES, so it carries only what sqlglot may re-render:
    names, types, ``NOT NULL`` and the primary key. Column DEFAULTs and STORED generated
    expressions are source text sqlglot changes when it re-renders it, so the converter
    attaches them verbatim after the parse instead (``_apply_pg_column_defaults`` /
    ``_apply_pg_generated_columns``).

    Identifiers are double-quoted via the PostgreSQL dialect (injection-safe, and a
    ``schema.table`` name renders as ``"schema"."table"``). Foreign keys and secondary
    indexes are intentionally not emitted (foreign keys are removed for DSQL and
    preserved as metadata by the caller; indexes are rendered separately as ``CREATE
    INDEX ASYNC``). Raises ``ValueError`` if the table has no columns.
    """
    if not table.columns:
        raise ValueError(f"table {table.name!r} has no columns to convert")

    column_clauses: list[str] = []
    for column in table.columns:
        # column.mysql_type holds the EXACT PostgreSQL type string (from enrich's
        # format_type); emit it near-verbatim (_ddl_column_type substitutes or clamps a
        # type Aurora DSQL refuses, creates a bare varchar as text and massages an interval
        # precision sqlglot can't parse) so the postgres reader parses it.
        # A user-defined ENUM cannot exist on Aurora DSQL (no CREATE TYPE), so the column
        # is declared `text` here and the allowed values are re-added as a
        # CHECK ... IN (...) after the parse -- the same faithful port MySQL's ENUM has
        # always had. Only possible now that the labels are introspected; before, the
        # domain was simply lost and the DDL named a type that could not be created, so
        # the whole CREATE TABLE failed at apply.
        column_type = (
            "text"
            if column.type_kind == "enum" and column.enum_labels
            else _ddl_column_type(column.mysql_type)
        )
        clause = f"{_PG.quote_identifier(column.name)} {column_type}"
        if not column.nullable:
            clause += " NOT NULL"
        column_clauses.append(clause)

    if table.primary_key:
        pk_columns = ", ".join(
            _PG.quote_identifier(name) for name in table.primary_key
        )
        column_clauses.append(f"PRIMARY KEY ({pk_columns})")

    body = ", ".join(column_clauses)
    return f"CREATE TABLE {_PG.quote_table(table.name)} ({body})"


__all__ = [
    "build_pg_source_ddl",
    "clamp_pg_numeric",
    "dsql_create_sequence_sql",
    "normalize_pg_base_type",
    "pg_column_default_sql",
    "pg_domain_base_clause",
    "pg_domain_reason",
    "pg_domain_verdict",
    "pg_identity_fallback",
    "pg_sequence_next_value",
    "pg_storage_type",
    "pg_unzoned_clock_default",
    "pg_zoned_clock_default",
    "unsupported_dsql_reason",
]
