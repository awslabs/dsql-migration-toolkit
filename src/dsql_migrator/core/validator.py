# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Consistency validation of migrated data (design.md "6. Validator").

The :class:`Validator` compares a migrated DSQL target against its MySQL source
and produces a :class:`~dsql_migrator.core.models.ValidationReport`
(Requirement 6). It implements:

- Per-table row-count comparison (Requirement 6.1).
- Sample/checksum-based data comparison (Requirement 6.2): in
  :attr:`~dsql_migrator.core.models.ValidationMode.CHECKSUM` mode an
  order-independent per-table checksum is computed on both sides and compared, so
  a reported match means the data itself is equal FOR EVERY COMPARED COLUMN. Note
  JSON columns -- and, for a MySQL source only, FLOAT/DOUBLE -- are NOT value-compared
  (no byte-identical cross-engine form -- see the checksum note below), nor are some columns
  whose target type was edited (:func:`_checksum_kind`); each table lists
  them in ``checksum_excluded_columns`` so a match is not read as "every column verified".
- Optional orphan-record check (Requirement 6.3): Aurora DSQL now enforces foreign
  keys, and the tool re-creates them through the explicit "Apply foreign keys" action
  after the load (at cut over for a CDC migration) -- not automatically. Each key is
  added ``NOT VALID`` and Aurora DSQL then validates the rows already loaded (G142), so
  this check is the EARLY WARNING for that validation -- a child row with no matching
  parent fails it -- and the integrity safety net when the user chose to strip foreign
  keys instead. It counts, for each preserved foreign-key rule
  (:class:`~dsql_migrator.core.models.ForeignKeyDef`), the child rows on the target
  whose (non-null) key has no matching parent row.
- Validation report including mismatches (Requirement 6.4).
- As-of-watermark validation with drift reporting (Requirement 6.5): when a
  :class:`~dsql_migrator.core.models.Watermark` is supplied, per-table source row
  counts are taken from the watermark snapshot (the consistency point) and the
  current source GTID is compared to the watermark's to report changes since the
  snapshot (Property 11).

Two correctness properties are central here:

- **Validation soundness (Property 9).** ``matched``/``is_match`` are computed so
  that a reported match can never hide an unequal row count or checksum: a table
  is ``matched`` only when its counts are equal and (in CHECKSUM mode) its
  checksums are equal, and the report ``is_match`` only when every table matched
  and no orphans were found. This is sound by construction
  (:meth:`~dsql_migrator.core.models.ValidationReport.build`).
- **Read-only source (Property 1).** Every source statement is a ``SELECT`` or
  transaction-control statement issued inside a single
  ``START TRANSACTION WITH CONSISTENT SNAPSHOT`` ... ``COMMIT`` (the same
  read-only-guarded engine used by introspection/export). The target is only
  ever read with ``SELECT`` as well.

Dependencies are injectable -- the source engine factory (like
:class:`~dsql_migrator.core.introspector.SourceIntrospector`) and the target
connection factory (like :mod:`dsql_migrator.core.batched_import`) -- so unit
tests never reach a real MySQL or DSQL cluster.

Cross-engine checksum note: the default MySQL and PostgreSQL checksum SQL
(:func:`build_mysql_checksum_sql` / :func:`build_pg_checksum_sql`) both reduce a
row to an order-independent sum of a 60-bit MD5 prefix, chosen to stay in a
positive range on both engines. Per-column text rendering is now engine-
NORMALIZED so equal data hashes equally on both sides: the NULL sentinel, bytea /
spatial WKB, BIT(n), boolean, and the temporal (timestamp / timestamptz / time)
and DECIMAL type-classes each render to the SAME canonical text on MySQL and
PostgreSQL (driven by the same converter classification the Full Load loader used
to STORE the value). A MySQL text column whose applied type is another one is used as text
when that is what Aurora DSQL prints for the value; Aurora DSQL is asked how it reads any
other text (:func:`build_pg_read_texts_sql`). The exceptions are JSON, and FLOAT / DOUBLE for a MySQL source
only: no byte-identical cross-engine text form exists (MySQL writes a float's exponent in
another form and at other sizes than PostgreSQL; MySQL's canonical JSON differs
from the CDC sink's compact serialization), so those columns are intentionally
EXCLUDED from the checksum concatenation entirely (:func:`_checksum_kind` returns
``"float"``/``"json"`` and the renderers return ``None`` for them). A PostgreSQL
source's scalar float columns ARE value-compared: there the ONE PG renderer produces
both ends, so ``to_jsonb(col)::text`` -- measured byte-identical across 4000 random
float8/float4 bit patterns and every special on PostgreSQL 17.11 and live Aurora DSQL
-- compares them. IMPORTANT: a difference confined to a NON-KEY excluded column's
value is therefore NOT detected by any mode -- the row count is unchanged by an
in-place value edit and reconciliation compares primary-key presence, not values. To
keep that honest rather than a silent blind spot, each :class:`TableValidationResult`
records the omitted columns in ``checksum_excluded_columns`` and the report/UI surface
them, so a CHECKSUM match is read as "every column EXCEPT these was value-compared",
not "every column verified". The checksum itself stays SOUND (a reported match always
means the two computed checksums were equal over the compared columns).
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, Protocol, Sequence

import psycopg
from psycopg import sql
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from dsql_migrator.core.batched_import import _iter_batches
from dsql_migrator.core.connection_errors import driver_message
from dsql_migrator.core.exporter import ExportError
from dsql_migrator.core.exporter_mysql import _float_function
from dsql_migrator.core.introspector import (
    SOURCE_ROW_SECURITY_HINT,
    _default_engine_factory,
)
from dsql_migrator.core.occ import is_occ_conflict
from dsql_migrator.core.models import (
    ColumnDef,
    DriftReport,
    ForeignKeyDef,
    OrphanFinding,
    ReconcileResult,
    RowDiffFinding,
    RowDiffKind,
    RowDiffSample,
    SourceConnectionConfig,
    SourceType,
    TableDef,
    TargetConnectionConfig,
    UncheckedForeignKey,
    ValidationMode,
    ValidationReport,
    Watermark,
    TableValidationResult,
    drift_is_determinable,
)
from dsql_migrator.core.target_connection import (
    TRANSACTION_AGE_LIMIT_SQLSTATE,
    DsqlConnector,
    _safe_close,
    is_dropped_connection,
    is_dsql_statement_limit,
    is_server_unavailable,
)
from dsql_migrator.core.target_introspector import (
    read_overlay_column_facts,
    read_target_primary_key,
)
from dsql_migrator.core.source_dialect import SourceDialect, dialect_for
from dsql_migrator.core.source_dialect.base import error_candidates, keyset_param_names
from dsql_migrator.core.source_dialect.mysql import _cursor_value
from dsql_migrator.core.validator_postgres import PgSourceConnection
from dsql_migrator.core.watermark import COMMIT, read_binlog_status_row

# The pure cross-engine SQL builders + PK-classification helpers were extracted to
# validation_sql.py for maintainability. Re-exported here so existing imports
# (`from dsql_migrator.core.validator import build_mysql_checksum_sql`, used by tests)
# and this module's own DB-access layer keep resolving unchanged.
from dsql_migrator.core.validation_sql import (  # noqa: F401
    _checksum_kind,
    _checksum_omits_column,
    _mysql_checksum_expr,
    _param_safe,
    _pg_checksum_expr,
    _pg_table_identifier,
    _source_family,
    _mysql_keyset_key,
    _text_mysql_table,
    _type_base,
    UNREAD_TOKEN,
    build_mysql_checksum_sql,
    build_mysql_composite_boundary_sql,
    build_mysql_composite_page_sql,
    build_mysql_page_checksum_first_sql,
    build_mysql_page_checksum_next_sql,
    build_mysql_pk_first_page_sql,
    build_mysql_pk_next_page_sql,
    build_mysql_pk_token_sql,
    build_mysql_unread_rows_sql,
    build_orphan_count_sql,
    build_pg_checksum_sql,
    build_pg_composite_orphan_page_sql,
    build_pg_composite_page_sql,
    build_pg_count_sql,
    build_pg_orphan_page_first_sql,
    build_pg_orphan_page_next_sql,
    build_pg_page_checksum_first_sql,
    build_pg_page_checksum_next_sql,
    build_pg_pk_first_page_sql,
    build_pg_pk_next_page_sql,
    build_pg_pk_token_sql,
    build_pg_read_texts_sql,
    has_numeric_checksum_column,
    integer_pk_column,
    is_binary_uuid_key,
    parsed_columns,
    pk_paging_columns,
    reconcilable_pk_column,
    stale_numeric_render_scales,
    text_read_as,
)

_LOGGER = logging.getLogger(__name__)


class _SourceConnection(Protocol):
    """Minimal SQLAlchemy-style source connection used by the read helpers."""

    def execute(self, statement: object, parameters: object = ...) -> object: ...


# A source engine factory builds a read-only-guarded SQLAlchemy engine for a
# connection config (default reuses the introspector's MySQL factory).
SourceEngineFactory = Callable[[SourceConnectionConfig], Engine]

# A target connection factory opens one psycopg-style DSQL connection for a
# target config. Injectable so tests never reach a real cluster.
TargetConnectionFactory = Callable[[TargetConnectionConfig], Any]


def _bytes_key_text(value: object) -> str:
    """A binary key as Aurora DSQL's text of the uuid it is stored as. Of another length, no row
    has it there: the text of a bytea."""
    data = bytes(value)  # type: ignore[call-overload]
    return str(uuid.UUID(bytes=data)) if len(data) == 16 else f"\\x{data.hex()}"


def _norm_pk(value: object) -> str:
    """Canonical primary-key string for cross-engine set comparison (int-safe).

    MySQL and psycopg can return a PK as ``int`` / ``Decimal`` / ``str`` depending
    on the column type; normalizing integral values to a plain base-10 string keeps
    a PK that is present on both sides from being spuriously classified as
    missing/extra purely due to representation (mirrors ``max_pk_source``). A number with a
    fraction keeps it: ``int()`` would make one key of 1.25 and 1.75.

    A MySQL TIME key (the driver's ``timedelta``) is spelled as the target's text of the
    time of day it was stored as (``01:00:00.5``, ``24:00:00``; see
    :func:`~dsql_migrator.core.validation_sql.build_pg_pk_token_sql`): ``str()`` printed
    ``1:00:00.500000``, which no target key ever equalled. A uuid is its text: ``int()``
    takes one too.
    """
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, timedelta) and timedelta(0) <= value <= timedelta(days=1):
        seconds, micros = divmod(value // timedelta(microseconds=1), 10**6)
        hours, rest = divmod(seconds, 3600)
        clock = f"{hours:02d}:{rest // 60:02d}:{rest % 60:02d}"
        return clock + (f".{micros:06d}".rstrip("0") if micros else "")
    try:
        whole = int(value)  # type: ignore[call-overload]
    except (TypeError, ValueError, OverflowError):
        return str(value)
    if isinstance(value, Decimal) and value != whole:
        return f"{value.normalize():f}"
    if isinstance(value, float) and value != whole:
        return str(value)
    return str(whole)


def _tokens_by_key(rows: "Iterable[Sequence[object]]") -> dict[str, str]:
    """``{key: token}`` of ``(key, token)`` rows.

    Keys that read the same (a PostgreSQL source's ``1.0000001`` and ``1.0000002``, both
    ``1.000000`` at the numeric(18,6) Aurora DSQL stored them at) keep every row's token,
    joined, so the key differs from a side that holds one row for it: the row-diff sample
    names the key instead of the last row hiding the others."""
    tokens: dict[str, str] = {}
    for row in rows:
        key, token = _norm_pk(row[0]), str(row[1])
        tokens[key] = f"{tokens[key]}+{token}" if key in tokens else token
    return tokens


# ---------------------------------------------------------------------------
# Source reads (SQLAlchemy, read-only)
# ---------------------------------------------------------------------------


def _source_count(connection: _SourceConnection, table_name: str) -> int:
    """Return ``COUNT(*)`` for a source table (read-only ``SELECT``)."""
    statement = text(
        f"SELECT COUNT(*) FROM {_text_mysql_table(table_name)}"
    )
    value = connection.execute(statement).scalar()  # type: ignore[attr-defined]
    return int(value) if value is not None else 0


class PagedReadError(RuntimeError):
    """A keyset-paged read that cannot be trusted (G138): a page did not move past its
    cursor, or a side's pages did not read the rows ``COUNT(*)`` counts in the same
    snapshot -- raised as soon as they read more (G140), so a cursor that goes back and
    forth ends in bounded time. Raised, so the table is graded "not compared" (its error),
    never a match -- except on a MySQL source, whose checksum is then read in one exact
    statement instead (:func:`_source_checksum`, a one-column key too since G141);
    ``reason`` (what went wrong, without the advice for a failed table) says why in the
    log."""

    def __init__(self, message: str, *, reason: Optional[str] = None) -> None:
        super().__init__(message)
        self.reason = reason or message


def _stalled(side: str) -> PagedReadError:
    return PagedReadError(
        f"A keyset page of the {side} did not move past the key it was read after, so "
        "the read would repeat that page forever: the database compares the primary key "
        "differently from the read's cursor. The table is not compared.",
        reason="a full page did not move past the key it was read after",
    )


def _rows_disagree(side: str, paged: int, counted: int) -> PagedReadError:
    return PagedReadError(
        f"The {side}'s keyset pages read {paged:,} rows, but COUNT(*) in the same "
        f"snapshot counts {counted:,}, so the {side} checksum cannot be trusted and the "
        "table is not compared. Re-run Validation once writes to this table have stopped; "
        "if it repeats, the source compares the primary key differently from the read's "
        "cursor.",
        reason=f"the pages read {paged:,} rows, COUNT(*) counts {counted:,}",
    )


def _rows_overrun(side: str, paged: int, counted: int) -> PagedReadError:
    return PagedReadError(
        f"The {side}'s keyset pages had read {paged:,} rows, more than the {counted:,} "
        f"COUNT(*) counts in the same snapshot, so the read was stopped: the {side} compares "
        "the primary key differently from the read's cursor, which read rows again. The "
        "table is not compared.",
        reason=f"the pages had read {paged:,} rows, more than the {counted:,} COUNT(*) counts",
    )


# Appended to Aurora DSQL's 54000 on a table it holds with no primary key, which Validation
# can only read in one statement per side (G138): the error alone does not say what to do.
KEYLESS_TABLE_LIMIT_HINT = (
    "Aurora DSQL holds this table with no primary key, so Validation counts and checksums "
    "it in one statement, which Aurora DSQL stops after 300 seconds. Re-create the table "
    "with a primary key (Schema Conversion) and reload it, or turn its chip off under "
    "Objects to validate."
)


def _unreadable_text_hint(exc: BaseException, table: TableDef) -> Optional[str]:
    """What to do when a PostgreSQL source's text column, edited to another type, holds a value
    that type refuses: the CHECKSUM reads it as that type, so the statement fails for the whole
    table. ``None`` for any other error."""
    names: dict[str, list[str]] = {}
    for column in table.columns:
        kind = _checksum_kind(column, True)
        if kind == "text_json":
            read_as: Optional[str] = "jsonb"
        elif kind == "numeric" and _source_family(column, True) == "character":
            read_as = "numeric"
        else:
            read_as = text_read_as(column)
        if read_as is not None:
            names.setdefault(read_as, []).append(column.name)
    # Class 22, data exception: what a cast raises for a value it cannot read.
    if not names or not any(
        str(getattr(candidate, "sqlstate", None) or "").startswith("22")
        for candidate in error_candidates(exc)
    ):
        return None
    edited = "; ".join(f"{', '.join(columns)} are {kind}" for kind, columns in names.items())
    return (
        f"Column(s) {edited} on Aurora DSQL, and a source value there is "
        "not one that the type accepts, so CHECKSUM cannot compare this table. Full Load "
        "and CDC leave such a row out. Correct the value on the source, reload the table if "
        "the row is still missing, then choose Re-check."
    )


def _first_row(result: object) -> Optional[tuple]:
    """The first row of a source result (as a tuple), or ``None`` for an empty one."""
    for row in result:  # type: ignore[attr-defined]
        return tuple(row)
    return None


# The rows of one statement of the source's checksum that MySQL did not read: the sum of their
# tokens, given the statement's cursor and parameters (build_mysql_unread_rows_sql) and how
# many they are.
UnreadRows = Callable[[Optional[str], "Mapping[str, object]", int], int]

# A question to Aurora DSQL about unread texts: at most these rows and bytes (or one row).
_UNREAD_BATCH_ROWS = 5000
_UNREAD_BATCH_BYTES = 1024 * 1024


def _tokens_read_by_target(
    connection: Any, table: TableDef, rows: "Sequence[Sequence[object]]"
) -> int:
    """The sum of the tokens that ``rows`` of
    :func:`~dsql_migrator.core.validation_sql.build_mysql_unread_rows_sql` have on Aurora DSQL
    when it stores what it reads from their texts, or -1, which no rows have, when it refuses
    one: no row can hold that text."""
    cursor = connection.cursor()
    try:
        cursor.execute(build_pg_read_texts_sql(table), [list(values) for values in zip(*rows)])
        return int(cursor.fetchone()[0])
    except psycopg.DataError:
        return -1
    finally:
        _safe_close(cursor)


def _unread_rows(
    source_connection: _SourceConnection, target_connection: Any, table: TableDef,
    on_page: Optional[Callable[[], None]] = None,
) -> UnreadRows:
    """The :data:`UnreadRows` of ``table``, read from the source in its snapshot, streamed, and
    added up on Aurora DSQL in batches, each with a beat of ``on_page``."""

    def unread(where_sql: Optional[str], params: "Mapping[str, object]", missing: int) -> int:
        total = 0
        result = source_connection.execute(  # type: ignore[call-arg]
            text(build_mysql_unread_rows_sql(table, where_sql)), dict(params),
            execution_options={"stream_results": True, "max_row_buffer": 10},
        )
        try:
            rows = ({"row": row[0]} for row in result if row[0] is not None)
            for batch in _iter_batches(rows, _UNREAD_BATCH_ROWS, _UNREAD_BATCH_BYTES):
                if on_page is not None:
                    on_page()
                missing -= len(batch)
                total += _tokens_read_by_target(
                    target_connection, table, [json.loads(row["row"]) for row in batch]
                )
        finally:
            result.close()  # type: ignore[attr-defined]
        if missing > 0:  # MySQL gives NULL for a text over max_allowed_packet
            raise RuntimeError(
                f"MySQL did not return the texts of at least {missing:,} row(s), which are "
                "larger than the source's max_allowed_packet when written as JSON, so the table "
                "is not compared. Raise max_allowed_packet on the source, for example to 64 MB, "
                "then choose Re-check."
            )
        return total

    return unread


def _sum_of_tokens(
    value: object, unread: Optional[UnreadRows], where_sql: Optional[str],
    params: "Mapping[str, object]",
) -> int:
    """``value``, the sum of row tokens of one statement of a MySQL source, with those of the
    rows that MySQL did not read."""
    total = int(value or 0)  # type: ignore[call-overload]
    if unread is None or total < UNREAD_TOKEN:
        return total
    count, read = divmod(total, UNREAD_TOKEN)
    return read + unread(where_sql, params, count)


def _source_checksum(
    connection: _SourceConnection, table: TableDef, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    dialect: Optional[SourceDialect] = None,
    expected_rows: Optional[int] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """Return the MySQL source checksum for ``table`` as a string (read-only).

    Accumulated over bounded keyset pages -- a single-column PK by
    :func:`_source_checksum_keyset`, a composite one by
    :func:`_source_checksum_composite_mysql` -- so a billion-row source is never summed in
    one statement and the liveness heartbeat beats per page. A table with no primary key
    keeps the single whole-table statement (MySQL has no per-statement transaction limit).
    ``expected_rows`` is the live ``COUNT(*)`` of the same snapshot that the pages must
    add up to: a composite key's (``None``: counted here) and, when the caller read it, a
    one-column key's (G141). Pages that cannot be trusted fall back to the one statement.
    ``unread`` adds the rows that a statement's sum counts as
    :data:`~dsql_migrator.core.validation_sql.UNREAD_TOKEN`; without it they stay a difference.
    """
    key = pk_paging_columns(table)
    if not key:
        return _mysql_whole_table_checksum(connection, table, on_page, unread)
    if len(key) == 1:
        try:
            return _source_checksum_keyset(
                connection, table, key[0], page_size, on_page=on_page,
                expected_rows=expected_rows, unread=unread,
            )
        except PagedReadError as exc:
            return _mysql_checksum_fallback(connection, table, exc, on_page, unread)
    return _source_checksum_composite_mysql(
        connection, table, page_size, dialect or dialect_for(SourceType.MYSQL),
        on_page=on_page, expected_rows=expected_rows, unread=unread,
    )


def _mysql_whole_table_checksum(
    connection: _SourceConnection, table: TableDef,
    on_page: Optional[Callable[[], None]] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """The whole-table MySQL checksum in ONE statement (:func:`build_mysql_checksum_sql`).

    The statement is one unit of work, so it beats ``on_page`` right before and right after
    it (G141): the liveness heartbeat is stamped as it starts and as it ends, and a Stop
    pressed before it, or while it runs, takes effect as it returns. Nothing beats while it
    runs -- a beat from a timer would vouch for a wedged statement too -- so a table whose
    one statement outlasts the job's stall window is still reaped.
    """
    if on_page is not None:
        on_page()
    value = connection.execute(text(build_mysql_checksum_sql(table))).scalar()  # type: ignore[attr-defined]
    if on_page is not None:
        on_page()
    return str(_sum_of_tokens(value, unread, None, {}))


def _mysql_checksum_fallback(
    connection: _SourceConnection, table: TableDef, exc: PagedReadError,
    on_page: Optional[Callable[[], None]] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """The one exact whole-table statement in place of keyset pages that cannot be trusted
    (MySQL has no transaction limit), with why in the log."""
    _LOGGER.warning(
        "Validation: the source's keyset pages of %s cannot be trusted (%s); its "
        "checksum is read in one statement instead.",
        table.name, exc.reason,
    )
    return _mysql_whole_table_checksum(connection, table, on_page, unread)


# The source's own PRIMARY index, read once before a composite key's paged checksum (G138):
# the pages ask for the key in ascending, whole-column order, which the index serves only
# when every part of it is ascending and whole. A DESC part (MySQL 8.0+) or a prefix part
# (``name(4)``, required for a TEXT / BLOB key column) turns every page into a scan of
# everything after its cursor plus a filesort -- measured 29x one whole-table statement at
# 1M rows, quadratic in the table -- and an index MySQL does not keep sorted (HASH) has no
# order at all. Catalog only, keyed on schema + table: no scan, no lock.
_MYSQL_PRIMARY_INDEX_SQL = (
    "SELECT COLUMN_NAME, COLLATION, SUB_PART FROM information_schema.STATISTICS "
    "WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = :name AND INDEX_NAME = 'PRIMARY' "
    "ORDER BY SEQ_IN_INDEX"
)


def _mysql_key_pages_in_order(connection: _SourceConnection, table: TableDef) -> bool:
    """Can a MySQL source's composite key be paged in its own order? One catalog read.

    True only when the live PRIMARY index is the key Step 1 recorded, every part ascending
    and whole. Otherwise the checksum keeps the single whole-table statement: MySQL has no
    transaction limit, and the statement is exact whatever the key.
    """
    key = [column.lower() for column in table.primary_key]
    schema, separator, name = table.name.partition(".")
    if separator and schema and name:
        statement = _MYSQL_PRIMARY_INDEX_SQL.format(schema=":schema")
        params: dict[str, object] = {"schema": schema, "name": name}
    else:
        statement = _MYSQL_PRIMARY_INDEX_SQL.format(schema="DATABASE()")
        params = {"name": table.name}
    parts = [tuple(row) for row in connection.execute(text(statement), params)]  # type: ignore[attr-defined]
    return [str(part[0]).lower() for part in parts] == key and all(
        str(part[1] or "").upper() == "A" and part[2] is None for part in parts
    )


def _source_checksum_composite_mysql(
    connection: _SourceConnection,
    table: TableDef,
    page_size: int,
    dialect: SourceDialect,
    on_page: Optional[Callable[[], None]] = None,
    expected_rows: Optional[int] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """Accumulate a MySQL source's checksum over bounded keyset pages of its composite key.

    The pages are read with the Full Load reader's OWN cursor
    (``keyset_key_members`` / ``keyset_walk`` / ``keyset_after_sql``), so an ENUM or SET key
    column, a key led by an ENUM and MySQL 5.7 are paged exactly as the load read them, in
    MySQL's own key order and collation (:func:`_mysql_composite_pages`). Only the total
    is compared with the target's, which pages in ITS order: the per-row token is order-
    independent, so both add up to their whole-table checksums.

    The pages must read exactly the ``COUNT(*)`` of the same snapshot (``expected_rows``, or
    counted here BEFORE the first page), and they stop as soon as they read more (G140), so
    a cursor that goes back and forth ends in bounded time. A read that cannot be trusted
    -- a stalled cursor, more or fewer rows than counted (:class:`PagedReadError`) -- falls
    back to the single whole-table statement, which is exact (MySQL has no transaction
    limit), and says so in the log. So does a key that cannot be paged in its order
    (:func:`_mysql_key_pages_in_order`) or that the dialect cannot write a cursor for.
    """
    if not _mysql_key_pages_in_order(connection, table):
        return _mysql_whole_table_checksum(connection, table, on_page, unread)
    try:
        members = dialect.keyset_key_members(connection, table)
        if expected_rows is None:
            expected_rows = _source_count(connection, table.name)
        total = _mysql_composite_pages(
            connection, table, page_size, dialect, members, on_page=on_page,
            expected_rows=expected_rows, unread=unread,
        )
    except ExportError:
        # The dialect cannot write a cursor that keeps this key's order (an ENUM member it
        # cannot place, members it cannot read exactly, two members the source compares as
        # equal). The source has no transaction limit: one exact statement instead.
        return _mysql_whole_table_checksum(connection, table, on_page, unread)
    except PagedReadError as exc:
        return _mysql_checksum_fallback(connection, table, exc, on_page, unread)
    return str(total)


def _mysql_composite_pages(
    connection: _SourceConnection,
    table: TableDef,
    page_size: int,
    dialect: SourceDialect,
    members: "Mapping[str, tuple[str, tuple[str, ...]]]",
    on_page: Optional[Callable[[], None]] = None,
    *,
    expected_rows: int,
    unread: Optional[UnreadRows] = None,
) -> int:
    """The checksum of a MySQL table over its composite key, one page at a time.

    The order and the state machine are :func:`~dsql_migrator.core.exporter.keyset_stream`'s
    (a parity test pins them together): the first page has no cursor; a key the dialect
    walks (led by an ENUM) is read one member at a time -- ``<lead> = :member`` for a
    member's first page, the dialect's cursor within it -- and moves to the next member
    after a short page, ending after the last. Per page: the aggregate
    (:func:`build_mysql_composite_page_sql`), and only for a FULL page its last key
    (:func:`build_mysql_composite_boundary_sql`), both in the snapshot.

    The pages must read exactly ``expected_rows`` (the snapshot's ``COUNT(*)``): a page that
    takes them past it raises :class:`PagedReadError` at once (G140), so a cursor that
    re-reads rows -- a cycle of pages longer than one, which the stall check cannot see --
    ends after at most ``expected_rows / page_size + 1`` full pages; fewer at the end
    raises too.
    """
    key = list(table.primary_key)
    walk = dialect.keyset_walk(table, members)
    lead_sql = dialect.text_identifier(key[0])
    lead_name = keyset_param_names(len(key))[0]
    total = rows = 0
    last: Optional[tuple] = None
    member: Optional[int] = None
    member_start = False
    while True:
        if on_page is not None:
            on_page()
        if member_start:
            where_sql, params = f"{lead_sql} = :{lead_name}", {lead_name: walk[member]}  # type: ignore[index]
        elif last is None:
            where_sql, params = "", {}
        else:
            where_sql, params = dialect.keyset_after_sql(table, last, members)
        page_params = {**params, "page": page_size}
        page = _first_row(connection.execute(  # type: ignore[attr-defined]
            text(build_mysql_composite_page_sql(table, where_sql)), page_params,
        ))
        count = int(page[1] or 0) if page is not None else 0
        total += _sum_of_tokens(page and page[0], unread, where_sql, page_params)
        rows += count
        if rows > expected_rows:
            raise _rows_overrun("source", rows, expected_rows)
        exhausted = count < page_size
        boundary: Optional[tuple] = None
        if not exhausted:
            boundary = _first_row(connection.execute(  # type: ignore[attr-defined]
                text(build_mysql_composite_boundary_sql(table, where_sql)),
                {**params, "off": page_size - 1},
            ))
            if boundary is None:
                raise PagedReadError(
                    "The last key of a full keyset page of the source could not be read, "
                    "so the read cannot go on. The table is not compared.",
                    reason="the last key of a full page could not be read",
                )
            if boundary == last:
                raise _stalled("source")
            if member is not None and boundary[0] != walk[member]:  # type: ignore[index]
                raise ExportError("a member's page holds another member's rows")
        if walk is None:
            if exhausted:
                break
            last = boundary
            continue
        if member is None:
            if exhausted:
                break
            if boundary[0] not in walk:  # type: ignore[index]
                raise ExportError("a key value is not one of the members")
            member = walk.index(boundary[0])  # type: ignore[index]
        if exhausted:
            member += 1
            if member == len(walk):
                break
            member_start = True
        else:
            member_start = False
            last = boundary
    if rows != expected_rows:
        raise _rows_disagree("source", rows, expected_rows)
    return total


def _source_checksum_keyset(
    connection: _SourceConnection, table: TableDef, pk_column: str, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    expected_rows: Optional[int] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """Accumulate the source checksum over bounded keyset pages (single-column PK).

    Each page sums the SAME per-row token as :func:`build_mysql_checksum_sql` over
    only ``page_size`` rows (``WHERE pk > :last ORDER BY pk LIMIT N``; an ENUM / SET key
    by its stored number, the order MySQL sorts it in); the per-page
    sub-sums are folded into a Python integer. Because the token is per-row and SUM is
    order-independent, the accumulated total equals the whole-table checksum exactly,
    with every statement bounded and memory at one row. Reads only the PK + token.

    ``:last`` -- the page's ``MAX(page_pk)`` -- is bound as MySQL compares it (G141,
    ``source_dialect.mysql._cursor_value``, the Full Load reader's binding): a TIME as its
    duration text, which PyMySQL writes an hour early when it is negative and not whole
    hours, and a BIT as the integer its bits hold, where PyMySQL's bytes compare as a
    character string; a DATE / DATETIME / TIMESTAMP as the text MySQL prints for it (G155,
    :func:`~dsql_migrator.core.validation_sql._mysql_page_boundary`). A full page that does
    not move past its cursor, or whose last key comes back NULL, raises
    :class:`PagedReadError`, and so do pages that read more rows than ``expected_rows``
    (the snapshot's live ``COUNT(*)``, when the caller read it) -- as soon as they do -- or,
    at the end, a different number; :func:`_source_checksum` then reads the checksum in one
    statement.
    """
    first_sql = text(build_mysql_page_checksum_first_sql(table, pk_column))
    next_sql = text(build_mysql_page_checksum_next_sql(table, pk_column))
    column_type = next(
        (c.mysql_type for c in table.columns if c.name.lower() == pk_column.lower()), None
    )
    total = rows = 0
    last: object = None
    while True:
        if on_page is not None:
            on_page()
        where_sql, params = "", {"page": page_size}
        if last is not None:
            where_sql = f"{_mysql_keyset_key(table, pk_column)} > :last"
            params = {"last": _cursor_value(column_type, last), "page": page_size}
        result = connection.execute(  # type: ignore[attr-defined]
            first_sql if last is None else next_sql, params
        )
        row = None
        for candidate in result:  # single (sub_sum, last_pk, count) row
            row = candidate
            break
        if row is None:
            break
        sub_sum, last_pk, count = row[0], row[1], row[2]
        total += _sum_of_tokens(sub_sum, unread, where_sql, params)
        rows += int(count or 0)
        if expected_rows is not None and rows > expected_rows:
            raise _rows_overrun("source", rows, expected_rows)
        if count is None or int(count) < page_size:
            break
        if last_pk is None:
            # A full page whose last key came back NULL (G155): bound as None, the next
            # statement would read from the first page again.
            raise PagedReadError(
                "The last key of a full keyset page of the source could not be read, so the "
                "read cannot go on. The table is not compared.",
                reason="the last key of a full page could not be read",
            )
        if last_pk == last:
            raise _stalled("source")
        last = last_pk
    if expected_rows is not None and rows != expected_rows:
        raise _rows_disagree("source", rows, expected_rows)
    return str(total)


def _source_pk_tokens(
    connection: _SourceConnection, table: TableDef, pk_column: str, sample_size: int,
    target_connection: Any = None,
) -> dict[str, str]:
    """Return up to ``sample_size`` ``{pk: token}`` entries for the source (read-only).

    Bounded by ``LIMIT :sample_size`` -- at most ``sample_size`` rows are read, in
    PK order, via the primary-key index. Both PK and token are stringified for
    cross-engine comparison against the target, a FLOAT or DOUBLE key as Full Load writes it
    into a numeric or a text type, and a binary key held as a uuid by that uuid. A row that
    MySQL did not read has the token of what Aurora DSQL reads from its texts.
    """
    statement = text(build_mysql_pk_token_sql(table, pk_column))
    rows = connection.execute(statement, {"sample_size": sample_size})  # type: ignore[attr-defined]
    if target_connection is not None and parsed_columns(table):
        rows = [
            (key, token if row is None
             else _tokens_read_by_target(target_connection, table, [json.loads(row)]))
            for key, token, row in rows
        ]
    column = next((c for c in table.columns if c.name == pk_column), None)
    spell: Optional[Callable[[Any], object]] = None
    if is_binary_uuid_key(table, pk_column):
        spell = _bytes_key_text
    elif column:
        spell = _float_function(column.mysql_type, _type_base(column.target_type))
    if spell:
        rows = ((spell(row[0]), row[1]) for row in rows)
    return _tokens_by_key(rows)


# The source's CURRENT declared column types for ONE table, in the SAME spelling Step 1
# (Evaluation) records -- MySQL ``COLUMN_TYPE`` (not ``DATA_TYPE``: it keeps the
# precision/scale/unsigned detail the render depends on, the same choice
# ``introspector.enrich_columns`` makes) and PostgreSQL
# ``format_type(atttypid, atttypmod)`` (the same expression ``_pg_enrich_columns`` and
# ``cdc_catalog_drift.read_live_catalog`` use). Catalog-only and keyed on
# schema+table: no table scan, no lock, one round trip -- read inside the validation
# snapshot, so it keeps the source read-only (Property 1).
_MYSQL_COLUMN_TYPES_SQL = (
    "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS "
    "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :name"
)
_PG_COLUMN_TYPES_SQL = (
    "SELECT a.attname, format_type(a.atttypid, a.atttypmod) "
    "FROM pg_catalog.pg_attribute a "
    "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "WHERE c.relname = :name AND n.nspname = :schema "
    "AND a.attnum > 0 AND NOT a.attisdropped"
)


def _source_declared_column_types(
    connection: _SourceConnection, table_name: str, *, source_is_postgres: bool
) -> dict[str, str]:
    """Read ``{column: current declared type}`` for ``table_name`` from the source.

    The ONE catalog read behind :func:`_stale_inventory_error`, serving BOTH of its
    checks: the column-NAME set (a source column the Step-1 inventory never knew about,
    which neither side would compare -- see :func:`uncompared_source_columns`) and the
    numeric render scale (see
    :func:`~dsql_migrator.core.validation_sql.stale_numeric_render_scales`). Both
    introspection modes qualify every table as ``schema.object``
    (``introspector._assemble_inventory``), so the name is split on the first dot; an
    UNqualified name returns ``{}`` (nothing to compare, no gate) rather than guessing a
    schema. An empty result for a qualified name (the table was renamed/dropped on the
    source) also returns ``{}`` and is not treated as drift -- the very next statement
    reads that table's row count and fails loudly on its own, which is the clearer
    report.
    """
    schema, separator, name = table_name.partition(".")
    if not (separator and schema and name):
        return {}
    statement = _PG_COLUMN_TYPES_SQL if source_is_postgres else _MYSQL_COLUMN_TYPES_SQL
    result = connection.execute(  # type: ignore[attr-defined]
        text(statement), {"schema": schema, "name": name}
    )
    return {str(row[0]): str(row[1]) for row in result}


def uncompared_source_columns(
    table: TableDef,
    fresh_types: "Mapping[str, str]",
    migration_excluded: "Iterable[str]" = (),
) -> tuple[str, ...]:
    """Source columns this validation compares on NEITHER side. Pure.

    Both the source AND the target checksum are rendered from the SAME Step-1
    (Evaluation) column list (``table.columns``), so a column ADDED on the source after
    Step 1 is absent from both renders -- the two checksums agree over data that
    differs, a FALSE MATCH that releases the cut-over gate (measured live: a PostgreSQL
    17.11 source whose inventory said ``['id','a']`` checksummed 987905485956210544 on
    both ends while the target's column ``b`` was NULL for every row; rendering the
    fresh column list diverged correctly). Row counts cannot see it either -- an added
    column changes no count -- so nothing in the report contradicts the match.

    ``migration_excluded`` are the columns the OPERATOR chose to leave behind (the
    oversized-LOB exclusion, ``ValidationInputs.excluded_columns``). ``run_validation``
    strips those from ``table.columns`` before the Validator runs precisely so a column
    with no target data cannot false-mismatch, so they are legitimately uncompared and
    must NOT be reported here -- the finished report discloses them separately via
    :func:`with_migration_excluded_columns`.

    Only this direction is reported. A column the inventory has but the source no longer
    does is already surfaced: the checksum render names it, so the SOURCE query fails
    ``UndefinedColumn`` and the table is graded unverified by the per-table error path
    (measured: ``'ProgrammingError: (psycopg.errors.UndefinedColumn) column "b" does not
    exist'``). Reporting a subset difference in that direction would also false-alarm on
    a partial catalog read, which this function must never do.
    """
    compared = {column.name for column in table.columns}
    return tuple(
        sorted(set(fresh_types) - compared - set(migration_excluded))
    )


def _stale_inventory_error(
    connection: _SourceConnection,
    table: TableDef,
    mode: ValidationMode,
    source_dialect: SourceDialect,
    *,
    migration_excluded: "Iterable[str]" = (),
) -> Optional[str]:
    """Why this table's comparison cannot be trusted, or ``None`` when it can.

    Two ways the Step-1 (Evaluation) inventory -- which is persisted with the session and
    NOT re-introspected -- can make the comparison lie, both closed by the SAME single
    catalog read of the source's CURRENT columns:

    1. **A column the inventory does not know about** (any mode). Both checksums render
       from the inventory's column list, so a source-added column is compared by neither
       end and row counts cannot see it either -- see
       :func:`uncompared_source_columns`.
    2. **A numeric column whose declared scale moved** (CHECKSUM only). The CHECKSUM
       renders a ``numeric`` column by ROUNDING both ends to the scale declared at
       Step 1. That rounding is deliberate and stays (a stored-scale / trailing-zero
       difference, and DSQL's ``numeric(18,6)`` default, must still compare equal) -- but
       a source column whose scale GREW has its extra digits rounded away on BOTH sides,
       so unequal data hashes EQUALLY (measured; see
       :func:`~dsql_migrator.core.validation_sql.stale_numeric_render_scales`).

    Either way the table is graded UNVERIFIED using the existing per-table ``error``
    field -- the representation every other "could not be compared" case already uses, so
    ``matched`` is False, the run reports "N table(s) could not be compared", and
    ``cutover_release_state`` stays ``blocked`` (it blocks on ``errored_tables``) until
    the operator refreshes Step 1. Fail closed, never fail silent.

    Cost: ONE catalog round trip per table per run, on the ALREADY-OPEN source
    connection, keyed on schema+table -- no scan, no lock, no per-row work. It replaces
    the read that was previously issued only for a CHECKSUM-mode table with a numeric
    column; a CHECKSUM run of that shape therefore adds nothing, and every other run
    adds exactly one catalog read per table (negligible beside the paged count/checksum
    scans that same table already costs). An empty result -- the source user cannot read
    the catalog, or the table was renamed/dropped -- adds no gate; the very next
    statement reads that table and fails loudly on its own. A catalog read that RAISES
    propagates to :meth:`Validator._validate_table` and grades the table unverified, so
    a denied read fails closed.
    """
    source_is_postgres = _source_is_postgres(source_dialect)
    fresh_types = _source_declared_column_types(
        connection, table.name, source_is_postgres=source_is_postgres
    )
    if not fresh_types:
        return None
    uncompared = uncompared_source_columns(table, fresh_types, migration_excluded)
    if uncompared:
        names = ", ".join(f"'{name}'" for name in uncompared)
        return (
            "The source has column(s) the Step 1 (Evaluation) inventory does not know "
            f"about, so NEITHER side compared them -- {names}. Both the source and the "
            "target are rendered from the column list recorded at Evaluation, and a row "
            "count cannot see an added column either, so a match here would be reported "
            "over data that may differ entirely. Re-run Step 1 (Evaluation) to refresh "
            "the inventory, make sure the target table has the column and its data, "
            "then re-run Validation."
        )
    if mode is not ValidationMode.CHECKSUM or not has_numeric_checksum_column(
        table, source_is_postgres
    ):
        return None
    stale = stale_numeric_render_scales(table, fresh_types, source_is_postgres)
    if not stale:
        return None
    detail = "; ".join(
        f"'{column}' was {recorded}, is now {current}"
        for column, recorded, current in stale
    )
    return (
        "The source column type changed since Step 1 (Evaluation), so the "
        f"checksum cannot be trusted for this table -- {detail}. The checksum compares "
        "both sides at the scale recorded at Evaluation, which would round the extra "
        "digits away on BOTH ends and report a match over data that differs. Re-run "
        "Step 1 (Evaluation) to refresh the inventory (and re-check the target column's "
        "type in Step 2), then re-run Validation."
    )


def _source_gtid(connection: _SourceConnection) -> Optional[str]:
    """Read the current source ``@@GLOBAL.gtid_executed`` for drift, or ``None``.

    A failure (e.g. GTID mode off or restricted) degrades gracefully to ``None``
    so validation still produces a report.
    """
    try:
        value = connection.execute(
            text("SELECT @@GLOBAL.gtid_executed")
        ).scalar()  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001 - drift info is optional; degrade gracefully
        return None
    if value is None:
        return None
    text_value = str(value)
    return text_value or None


def _source_binlog_position(
    connection: _SourceConnection,
) -> tuple[Optional[str], Optional[int]]:
    """Read the source's current binlog ``(file, position)``, or ``(None, None)``.

    The drift fallback for a source without GTID -- which is the normal case on RDS
    MySQL 8.0, where GTID cannot be enabled. Read-only (``SHOW BINARY LOG STATUS``
    on 8.2+/8.4, else ``SHOW MASTER STATUS``) and best-effort: any failure degrades
    to ``(None, None)`` so validation still produces a report, exactly like
    :func:`_source_gtid`.
    """
    row = read_binlog_status_row(connection)
    if not row:
        return None, None
    file_name = row.get("File") or None
    position = row.get("Position")
    try:
        return file_name, (int(position) if position is not None else None)
    except (TypeError, ValueError):  # non-numeric position: unusable for comparison
        return file_name, None


# ---------------------------------------------------------------------------
# Target reads (psycopg, read-only)
# ---------------------------------------------------------------------------


# Reconnect budget for the target read path. A DSQL connection is force-closed at
# the ~1h maximum connection duration, and a fresh reconnect can transiently hit
# DSQL's new-connection rate limit, so allow a few attempts with a short backoff.
_TARGET_RECONNECT_MAX_ATTEMPTS = 4
_TARGET_RECONNECT_BASE_DELAY_SECONDS = 0.5

# "The target connection is gone" (class 08 / no SQLSTATE, or a session the server ended:
# 57P01 / 57P02 / 57P03, G141) is defined once, in the target connection layer; the read path
# replaces the connection and replays the statement on it. Kept under its historical private
# name, which the read path below calls.
_is_dropped_connection = is_dropped_connection


# Once no connection to an end of a run could be opened for this long, over at least this many
# attempts (three tables' worth), the tables that are left do not each wait for their own. The
# end can answer again, so it is still tried, once, when its last failure is
# _OUTAGE_RETRY_SECONDS old. A table that loses the connection it is compared on always gets
# all its attempts: it has work to lose, and there is at most one per worker.
_OUTAGE_SECONDS = 120.0
_OUTAGE_ATTEMPTS = 3 * _TARGET_RECONNECT_MAX_ATTEMPTS
_OUTAGE_RETRY_SECONDS = 10.0


_TARGET_END = "Aurora DSQL"


class EndpointUnreachable(RuntimeError):
    """No connection to one end of a run, Aurora DSQL or the source, could be opened.

    :meth:`Validator.validate` raises it for the first connection of a run, before a table is
    compared. Later in a run only the table that needed the connection is not compared, with
    ``table_error`` as its error."""

    def __init__(self, end: str, cause: str) -> None:
        # The cause first: a job keeps the first 300 characters of its error.
        super().__init__(
            f"No table was compared, because no connection to {end} could be opened: {cause}. "
            "Test the connection on the Connect screen, then run Validation again."
        )
        self.is_target = end == _TARGET_END
        self.table_error = (
            f"No connection to {end} could be opened for this table ({cause}). "
            f"{_RECHECK_CONNECTION_HINT}"
        )


# libpq's address and severity before the server's own words.
_CONNECT_PREFIX = re.compile(
    r'^(connection failed: )?(connection to server at "[^"]*"( \([^)]*\))?, port \d+ failed: )?'
    r"(FATAL: +)?"
)


def _connect_cause(exc: BaseException) -> str:
    """Why a connection was not opened: the first line of the driver's text, without what the
    sentence around it says (the driver's class, SQLAlchemy's name for it, the address)."""
    line = driver_message(exc).splitlines()[0]
    return _CONNECT_PREFIX.sub("", line).rstrip(". ") or type(exc).__name__


_RECHECK_CONNECTION_HINT = (
    "Choose Re-check. If it fails again, test the connection on the Connect screen."
)


def _open_retrying(
    connect: Callable[[], Any],
    is_lost: Callable[[BaseException], bool],
    *,
    max_attempts: int = _TARGET_RECONNECT_MAX_ATTEMPTS,
    base_delay: float = _TARGET_RECONNECT_BASE_DELAY_SECONDS,
    sleep: Optional[Callable[[float], None]] = None,
) -> Any:
    """``connect()``, tried again after an error that ``is_lost`` calls a lost connection,
    with the attempts and the backoff of a reconnect."""
    attempt = 0
    while True:
        try:
            return connect()
        except Exception as exc:  # noqa: BLE001 - classified by is_lost
            attempt += 1
            if attempt >= max_attempts or not is_lost(exc):
                raise
            delay = base_delay * attempt
            if delay:
                (sleep or time.sleep)(delay)


def _target_unanswered(exc: BaseException) -> bool:
    """A target error that a new attempt can clear: a lost connection or Aurora DSQL's XX000.
    Not an :class:`EndpointUnreachable`, although its text names the lost connection, and not
    a stop."""
    return not isinstance(exc, (EndpointUnreachable, ValidationCancelled)) and (
        _is_dropped_connection(exc) or is_server_unavailable(exc)
    )


class _Endpoint:
    """One end of a run, shared by its tables: the attempts to connect to it, and whether it
    still answers any (see :data:`_OUTAGE_SECONDS`). Every attempt, a reconnect's too, looks at
    the run's stop first, and again when it failed: a stop waits for one attempt at most."""

    def __init__(self, name: str, cancel: CancelCheck = lambda: False) -> None:
        self.name = name
        self._cancel = cancel
        self._lock = threading.Lock()
        self._failures = 0  # since the last connection that opened
        self._first_failure = self._last_failure = 0.0
        self._cause = ""

    def attempt(self, connect: Callable[[], Any], *, in_use: bool = False) -> Any:
        """``connect()`` once; during an outage, :class:`EndpointUnreachable` without a try
        when the last one failed less than :data:`_OUTAGE_RETRY_SECONDS` ago. ``in_use``: the
        connection replaces one that a table was compared on, and is always tried."""
        self._stop_here()
        began = time.monotonic()
        with self._lock:
            if (
                not in_use
                and self._failures >= _OUTAGE_ATTEMPTS
                and self._last_failure - self._first_failure >= _OUTAGE_SECONDS
                and began - self._last_failure < _OUTAGE_RETRY_SECONDS
            ):
                raise EndpointUnreachable(self.name, self._cause)
        try:
            opened = connect()
        except Exception as exc:  # noqa: BLE001 - counted, then the caller's to handle
            with self._lock:
                if not self._failures:
                    self._first_failure = began
                self._failures += 1
                self._last_failure = time.monotonic()
                self._cause = _connect_cause(exc)
            self._stop_here()
            raise
        with self._lock:
            self._failures = 0
        return opened

    def _stop_here(self) -> None:
        if self._cancel():
            raise ValidationCancelled("Validation cancelled while it connected to a database.")

    @contextmanager
    def opening(self) -> Iterator[None]:
        """Any error of the block but a stop is this end's :class:`EndpointUnreachable`."""
        try:
            yield
        except (EndpointUnreachable, ValidationCancelled):
            raise
        except Exception as exc:  # noqa: BLE001 - whatever stopped the connection
            raise EndpointUnreachable(self.name, _connect_cause(exc)) from exc


_EXECUTE_SENTINEL = object()


_TABLE_SAVEPOINT = "SAVEPOINT dsql_migrator_validate_table"


def _open_table_savepoint(connection) -> bool:
    """Open the per-table savepoint; ``False`` (none opened) on a lost connection."""
    if getattr(connection, "invalidated", False):
        return False
    try:
        connection.execute(text(_TABLE_SAVEPOINT))
    except Exception:  # noqa: BLE001 - the table's own reads report the connection's state
        return False
    return True


def _rollback_to_table_savepoint(connection) -> None:
    """Undo a table's reads (all of them read-only) so a failed one leaves the snapshot
    transaction usable, then release the savepoint: ROLLBACK TO keeps it established, so a
    run over thousands of tables would otherwise nest one subtransaction per table on the
    source until the final COMMIT. Best effort: a lost connection fails the next table's
    reads with its own error, as before."""
    try:
        connection.execute(text("ROLLBACK TO SAVEPOINT dsql_migrator_validate_table"))
        connection.execute(text("RELEASE SAVEPOINT dsql_migrator_validate_table"))
    except Exception:  # noqa: BLE001 - the next table reports the connection's state
        pass


def _commit_snapshot(connection: _SourceConnection) -> None:
    """End a source snapshot. A lost connection has ended its own already."""
    if not getattr(connection, "invalidated", False):
        connection.execute(text(COMMIT))


class _ReconnectingTargetConnection:
    """Target-connection proxy that transparently reconnects on a transient
    (aged-out / dropped) DSQL connection and re-runs the in-flight statement.

    Validation's target reads -- count, checksum, keyset PK pages, orphan count --
    are read-only and idempotent, and the keyset pagers advance from the last PK, so
    a connection force-closed at DSQL's ~1h maximum connection duration (or dropped by
    a transient network / TLS event) partway through validating a large table is
    replaced with a fresh connection (which re-mints a short-lived IAM token) and only
    the failing statement is re-run -- the pager resumes from its last PK rather than
    rescanning. Without this, a >1h validation of a billion-row table (its keyset
    count + PK reconcile) permanently errors that table and blocks the cut-over gate;
    this is the same aged-connection class already hardened on the WRITE paths
    (``schema_applier._run_ddls_reconnecting`` and the batched loader's pool), which
    the read path lacked.

    Transparent: it quacks like a psycopg connection (``cursor()`` / ``close()``), so
    every ``_target_*`` read helper is unchanged. Only a connection-level transient
    error (SQLSTATE class ``08`` / no-SQLSTATE) or a session the server ended (57P01 / 57P02 /
    57P03, G141), both :func:`~dsql_migrator.core.target_connection.is_dropped_connection`,
    triggers a reconnect; Aurora DSQL's XX000
    (server unavailable) re-runs the statement on the same connection, which Aurora DSQL
    keeps; any real query / constraint error propagates unchanged. The underlying
    connection is opened EAGERLY, with the same retries, so a target that cannot be reached
    surfaces here and not in the first read. ``reconnect`` (default: ``factory``) opens the
    connection that replaces one lost in use.
    """

    def __init__(
        self,
        factory: Callable[[], Any],
        *,
        reconnect: Optional[Callable[[], Any]] = None,
        max_attempts: int = _TARGET_RECONNECT_MAX_ATTEMPTS,
        base_delay: float = _TARGET_RECONNECT_BASE_DELAY_SECONDS,
        sleep: Optional[Callable[[float], None]] = None,
    ) -> None:
        self._factory = factory
        self._reconnect = reconnect or factory
        # The statement that runs began on an open connection. False for a table after the
        # one whose reconnect failed (one worker reads all tables through one object).
        self._in_use = False
        self._max_attempts = max(1, int(max_attempts))
        self._base_delay = max(0.0, float(base_delay))
        # None -> time.sleep, looked up dynamically at call time so tests can patch it.
        self._sleep = sleep
        self._connection: Any = _open_retrying(
            factory,
            _target_unanswered,
            max_attempts=self._max_attempts,
            base_delay=self._base_delay,
            sleep=sleep,
        )

    def _live(self) -> Any:
        if self._connection is None:
            self._connection = self._reconnect() if self._in_use else self._factory()
        return self._connection

    def _discard(self) -> None:
        if self._connection is not None:
            _safe_close(self._connection)
            self._connection = None

    def cursor(self) -> "_ReconnectingCursor":
        return _ReconnectingCursor(self)

    def rollback(self) -> None:
        """Roll back the live connection; nothing to do once a drop discarded it.

        Every target connection is autocommit, so this is normally a no-op. A caller that
        replays a read after a 40001 (the foreign-key pass's orphan count) calls it first,
        as it would on a plain connection.
        """
        if self._connection is not None:
            self._connection.rollback()

    def close(self) -> None:
        self._discard()


class _ReconnectingCursor:
    """Cursor proxy for :class:`_ReconnectingTargetConnection`.

    ``execute`` runs on the owner's live connection; on a transient connection drop it
    discards the dead connection, reconnects (short bounded backoff), and re-runs the
    SAME statement on a fresh underlying cursor -- safe because every target read here
    is idempotent and the keyset pages carry their own ``WHERE pk > :last`` bound. On an
    XX000 it re-runs it on the same connection, within the same budget.
    ``fetchone`` / ``fetchall`` delegate to the live underlying cursor.
    """

    def __init__(self, owner: "_ReconnectingTargetConnection") -> None:
        self._owner = owner
        self._cursor: Any = None

    def execute(self, statement: Any, parameters: Any = _EXECUTE_SENTINEL) -> Any:
        attempt = 0
        self._owner._in_use = self._owner._connection is not None
        while True:
            # _live() (the DSQL connect factory) and .cursor() are INSIDE the try: the
            # failure this budget exists for -- "a fresh reconnect can transiently hit
            # DSQL's new-connection rate limit" (see the constants above) -- happens in
            # exactly those two calls. With them outside, that failure escaped after 1 of
            # 4 attempts, the table was reported as errored with a raw driver message,
            # and the cut-over gate shut on a transient event the retry was meant to absorb.
            cursor = None
            try:
                connection = self._owner._live()
                cursor = connection.cursor()
                if parameters is _EXECUTE_SENTINEL:
                    cursor.execute(statement)
                else:
                    cursor.execute(statement, parameters)
                self._cursor = cursor
                return cursor
            except Exception as exc:  # noqa: BLE001 - reconnect on a transient drop
                _safe_close(cursor)
                attempt += 1
                if _target_unanswered(exc) and attempt < self._owner._max_attempts:
                    if _is_dropped_connection(exc):
                        # Discard the dead connection so the next _live() re-mints a
                        # fresh one (new IAM token). An XX000 keeps it: Aurora DSQL keeps
                        # the session open. Either way, replay the SAME statement.
                        self._owner._discard()
                    delay = self._owner._base_delay * attempt
                    if delay:
                        (self._owner._sleep or time.sleep)(delay)
                    continue
                raise

    def fetchone(self) -> Any:
        return self._cursor.fetchone()

    def fetchall(self) -> Any:
        return self._cursor.fetchall()

    def close(self) -> None:
        if self._cursor is not None:
            _safe_close(self._cursor)
            self._cursor = None


def _target_scalar(connection: Any, statement: Any) -> object:
    """Execute a read-only ``SELECT`` on the target and return the first column."""
    cursor = connection.cursor()
    try:
        cursor.execute(statement)
        row = cursor.fetchone()
    finally:
        _safe_close(cursor)
    if row is None:
        return None
    return row[0]


@dataclass
class _NullProofAccumulator:
    """The column-exclusion NULL proof of ONE table, filled by the target count pass.

    ``columns`` is the SQL order (the excluded columns the tool writes as NULL first,
    then the legacy ones, whose rows take the target DEFAULT); ``counts[i]`` is the
    number of rows holding a value in ``columns[i]``. ``complete`` is set only at the
    natural end of the pass, so a pass that stopped early never reads as a proof.
    ``failed`` is set when a proof-bearing target statement raised.
    """

    columns: tuple[str, ...]
    legacy: frozenset[str]
    counts: list[int] = field(default_factory=list)
    complete: bool = False
    failed: Optional[BaseException] = None
    retried: bool = False
    reason: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.counts:
            self.counts = [0] * len(self.columns)

    def reset(self) -> None:
        self.counts = [0] * len(self.columns)
        self.complete = False
        self.failed = None

    def add_page(self, rows: Any) -> None:
        for index in range(len(self.columns)):
            self.counts[index] += sum(1 for row in rows if row[index + 1])

    def add_counts(self, counts: "Sequence[int]") -> None:
        """Add one pass's per-column counts (a composite key's pages sum them in SQL)."""
        for index, count in enumerate(counts):
            self.counts[index] += int(count)


@dataclass
class _PagedTotals:
    """What the pages of one composite-key pass added up to."""

    rows: int = 0
    checksum: int = 0
    flags: list[int] = field(default_factory=list)


def _composite_pages_pg(
    connection: Any,
    table: TableDef,
    key: "Sequence[str]",
    page_size: int,
    *,
    checksum: bool,
    source_is_postgres: bool = False,
    nonnull_columns: "Sequence[str]" = (),
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
    side: str = "target",
    expected_rows: Optional[int] = None,
) -> _PagedTotals:
    """Page a PostgreSQL / Aurora DSQL table by the composite ``key`` and add the pages up.

    One statement per page (:func:`build_pg_composite_page_sql`): at most ``page_size``
    rows after the cursor, read by the primary key's index, the page's last key back as
    text and bound back untyped. Serves the Aurora DSQL target -- one range per key prefix,
    since Aurora DSQL reads a row value only as a filter over the key from its first row
    (G143) -- and, through the shim (``FROM ONLY`` for an inheritance parent), a PostgreSQL
    source: ``side="source"``, the row-value cursor ``(k0, ...) > (%(last_0)s, ...)``, one
    range there. Stops on a short page; a full page whose last key equals its
    cursor raises :class:`PagedReadError` instead of reading it forever (``side`` names the
    side in its message), and so does a page that takes the rows read past
    ``expected_rows`` (the source's ``COUNT(*)`` in the same snapshot, when given -- G140),
    so a cursor that re-reads rows ends in bounded time. ``nonnull_columns`` are summed per
    page (the NULL proof); with ``proof`` a failed statement is recorded on it and the
    counts land there at the natural end only.
    """
    first_sql = build_pg_composite_page_sql(
        table, key, page_size, source_is_postgres,
        checksum=checksum, nonnull_columns=nonnull_columns, first=True,
    )
    next_sql = build_pg_composite_page_sql(
        table, key, page_size, source_is_postgres,
        checksum=checksum, nonnull_columns=nonnull_columns, first=False,
        row_value=side == "source",
    )
    totals = _PagedTotals(flags=[0] * len(nonnull_columns))
    last: Optional[tuple] = None
    while True:
        if on_page is not None:
            on_page()
        cursor = connection.cursor()
        try:
            if last is None:
                cursor.execute(first_sql)
            else:
                cursor.execute(
                    next_sql, {f"last_{i}": value for i, value in enumerate(last)}
                )
            row = cursor.fetchone()
        except Exception as exc:
            if proof is not None:
                proof.failed = exc
            raise
        finally:
            _safe_close(cursor)
        count = int(row[1] or 0) if row is not None else 0
        if row is not None:
            totals.checksum += int(row[0] or 0)
            totals.rows += count
            for index, value in enumerate(row[2 + len(key):2 + len(key) + len(nonnull_columns)]):
                totals.flags[index] += int(value or 0)
        if expected_rows is not None and totals.rows > expected_rows:
            raise _rows_overrun(side, totals.rows, expected_rows)
        if count < page_size:
            if proof is not None:
                proof.add_counts(totals.flags)
                proof.complete = True
            return totals
        boundary = tuple(row[2:2 + len(key)])  # type: ignore[index]
        if boundary == last:
            raise _stalled(side)
        last = boundary


def _target_count(
    connection: Any, table_name: str,
    proof: Optional[_NullProofAccumulator] = None,
) -> int:
    """Return ``COUNT(*)`` for a target table (read-only ``SELECT``).

    A single unbounded scan: used ONLY for a table with no primary key on the side read
    (see :func:`_bounded_target_count`) -- on a very large one it can still hit Aurora
    DSQL's 300s transaction limit, and the table is then an error, never a match -- and
    for a PostgreSQL SOURCE's count of a composite key (no limit there; the paged checksum
    is held to it). With ``proof`` the same scan also counts ``COUNT(c)`` per excluded
    column.
    """
    if proof is None:
        statement = sql.SQL("SELECT COUNT(*) FROM {table}").format(
            table=_pg_table_identifier(table_name)
        )
        value = _target_scalar(connection, statement)
        return int(value) if value is not None else 0
    cursor = connection.cursor()
    try:
        cursor.execute(build_pg_count_sql(table_name, proof.columns))
        row = cursor.fetchone()
    except Exception as exc:
        proof.failed = exc
        raise
    finally:
        _safe_close(cursor)
    if row is None:
        proof.complete = True
        return 0
    proof.counts = [int(value or 0) for value in row[1:]]
    proof.complete = True
    return int(row[0]) if row[0] is not None else 0


def _target_count_keyset(
    connection: Any, table: TableDef, pk_column: str, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
) -> int:
    """Exact target row count via BOUNDED keyset paging on a single-column PK.

    A single ``SELECT COUNT(*)`` scans the whole target in ONE transaction and, on a
    large table, exceeds Aurora DSQL's hard 300s transaction limit ("transaction age
    limit of 300s exceeded"), so a big table could otherwise never be validated. This
    pages the PK index (``WHERE pk > :last ORDER BY pk LIMIT N`` -- the same keyset
    stream reconciliation uses) and sums the per-page row counts, so every statement
    stays well under the limit and memory stays at one page. Reads only the PK column
    (Property 7); works for any orderable single-column PK (int/uuid/varchar/binary).
    The keys come back as text and the page's last one is bound back untyped, so the
    server parses it into the column's own type (G141): bound as psycopg's float, a
    ``real`` key re-read a boundary row, which an equal number of missing rows hid -- a
    false MATCH. With ``proof`` each page also carries one ``(c IS NOT NULL)`` flag per
    excluded column (never a value), summed into the proof.
    """
    columns = proof.columns if proof is not None else ()
    first_sql = build_pg_pk_first_page_sql(table, pk_column, page_size, columns)
    next_sql = build_pg_pk_next_page_sql(table, pk_column, page_size, columns)
    total = 0
    last: object = None
    while True:
        if on_page is not None:
            on_page()
        cursor = connection.cursor()
        try:
            if last is None:
                cursor.execute(first_sql)
            else:
                cursor.execute(next_sql, {"last": last})
            rows = cursor.fetchall()
        except Exception as exc:
            if proof is not None:
                proof.failed = exc
            raise
        finally:
            _safe_close(cursor)
        total += len(rows)
        if proof is not None:
            proof.add_page(rows)
        if len(rows) < page_size:
            if proof is not None:
                proof.complete = True
            return total
        if rows[-1][0] == last:
            raise _stalled("target")
        last = rows[-1][0]


def _bounded_target_count(
    connection: Any, table: TableDef, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
    *,
    key: "Optional[Sequence[str]]" = None,
) -> int:
    """Target row count over bounded keyset pages of ``key``; ``COUNT(*)`` without one.

    ``key`` is the key the side read enforces as unique -- for the Aurora DSQL target the
    live primary key Validation reads per table (G138); ``None`` pages by ``table``'s own
    primary key. A single column is paged ``pk > :last`` (:func:`_target_count_keyset`), a
    composite key by one range of the key per key prefix (:func:`_target_count_composite`,
    G143). Only a table with no primary key keeps the unbounded ``COUNT(*)``, which can
    still exceed Aurora DSQL's 300 s limit on a very large table (then an error, never a
    match). ``proof`` rides on every branch.
    """
    key = pk_paging_columns(table) if key is None else tuple(key)
    if len(key) == 1:
        return _target_count_keyset(
            connection, table, key[0], page_size, on_page=on_page, proof=proof
        )
    if key:
        return _target_count_composite(
            connection, table, key, page_size, on_page=on_page, proof=proof
        )
    return _target_count(connection, table.name, proof=proof)


def _target_count_composite(
    connection: Any, table: TableDef, key: "Sequence[str]", page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
) -> int:
    """Exact target row count over bounded keyset pages of a composite ``key`` (G138).

    The composite counterpart of :func:`_target_count_keyset`: the pages read the key
    columns only, and with ``proof`` one ``(c IS NOT NULL)`` count per excluded column,
    summed into the proof (complete only at the natural end).
    """
    return _composite_pages_pg(
        connection, table, key, page_size, checksum=False,
        nonnull_columns=proof.columns if proof is not None else (),
        on_page=on_page, proof=proof,
    ).rows


def _target_checksum(
    connection: Any, table: TableDef, page_size: int, source_is_postgres: bool = False,
    on_page: Optional[Callable[[], None]] = None,
    *,
    key: "Optional[Sequence[str]]" = None,
    expected_rows: Optional[int] = None,
    side: str = "target",
) -> str:
    """Return the target checksum for ``table`` as a string (read-only).

    Accumulated over BOUNDED keyset pages of ``key`` (the key the side read enforces;
    ``None``: ``table``'s own primary key) -- a single column by
    :func:`_target_checksum_keyset`, a composite key by :func:`_composite_pages_pg` -- so a
    large DSQL table never sums in one transaction: a single ``SELECT SUM(...)`` scan would
    exceed DSQL's hard 300s transaction limit and the table could never produce a checksum.
    Only a table with no primary key keeps the single-scan ``build_pg_checksum_sql``.

    ``source_is_postgres`` is forwarded to the PG checksum builders for the numeric-scale
    rule; it is ``True`` both when rendering the DSQL target of a PostgreSQL-source
    migration AND when this same function renders a PostgreSQL SOURCE (via
    :func:`_source_checksum_for`), so both ends of a PG migration agree. ``expected_rows``
    (a PostgreSQL source's count of the same snapshot, G141) bounds a one-column key's
    pages and ``side`` names the side in their errors; Aurora DSQL has no count to hold its
    pages to (a PostgreSQL source's composite key is held to its own in
    :func:`_source_checksum_for`).
    """
    key = pk_paging_columns(table) if key is None else tuple(key)
    if len(key) == 1:
        return _target_checksum_keyset(
            connection, table, key[0], page_size, source_is_postgres,
            on_page=on_page, expected_rows=expected_rows, side=side,
        )
    if key:
        return str(_composite_pages_pg(
            connection, table, key, page_size, checksum=True,
            source_is_postgres=source_is_postgres, on_page=on_page,
        ).checksum)
    value = _target_scalar(
        connection, build_pg_checksum_sql(table, source_is_postgres)
    )
    return "0" if value is None else str(value)


def _target_checksum_and_count(
    connection: Any, table: TableDef, key: "Sequence[str]", page_size: int,
    source_is_postgres: bool = False,
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
) -> tuple[str, int]:
    """``(checksum, row count)`` of a target table in ONE pass over its composite ``key``.

    In CHECKSUM mode the checksum pages already count their rows, so the composite key's
    row count and NULL proof come from them (G138): one paged read of the table, not two.
    """
    totals = _composite_pages_pg(
        connection, table, key, page_size, checksum=True,
        source_is_postgres=source_is_postgres,
        nonnull_columns=proof.columns if proof is not None else (),
        on_page=on_page, proof=proof,
    )
    return str(totals.checksum), totals.rows


def _target_checksum_keyset(
    connection: Any,
    table: TableDef,
    pk_column: str,
    page_size: int,
    source_is_postgres: bool = False,
    on_page: Optional[Callable[[], None]] = None,
    *,
    expected_rows: Optional[int] = None,
    side: str = "target",
) -> str:
    """Accumulate the target checksum over bounded keyset pages (single-column PK).

    The DSQL counterpart of :func:`_source_checksum_keyset`: each ``page_size``-row
    page sums the SAME per-row token as :func:`build_pg_checksum_sql` (so the
    accumulated total equals the whole-table checksum), keyset-advanced by
    ``MAX(page_pk)`` and terminated when a page returns fewer than ``page_size`` rows.
    Every statement stays well under DSQL's 300s limit; memory stays at one row. A
    connection force-closed at DSQL's ~1h limit is handled by the reconnecting proxy
    that wraps ``connection`` -- the failing page replays from its ``WHERE pk > :last``.

    The page's last key comes back as text and is bound back untyped, so the server parses
    it into the column's own type and a ``real`` key's boundary row is not read twice
    (G141, :func:`build_pg_page_checksum_next_sql`). A full page whose last key equals its
    cursor raises :class:`PagedReadError` (``side`` names the side), and so do pages that
    read more rows than ``expected_rows`` -- a PostgreSQL source's count of the same
    snapshot, when given -- as soon as they do, or at the end a different number.
    """
    first_sql = build_pg_page_checksum_first_sql(
        table, pk_column, page_size, source_is_postgres
    )
    next_sql = build_pg_page_checksum_next_sql(
        table, pk_column, page_size, source_is_postgres
    )
    total = rows = 0
    last: object = None
    while True:
        if on_page is not None:
            on_page()
        cursor = connection.cursor()
        try:
            if last is None:
                cursor.execute(first_sql)
            else:
                cursor.execute(next_sql, {"last": last})
            row = cursor.fetchone()
        finally:
            _safe_close(cursor)
        if row is None:
            break
        sub_sum, last_pk, count = row[0], row[1], row[2]
        total += int(sub_sum) if sub_sum is not None else 0
        rows += int(count or 0)
        if expected_rows is not None and rows > expected_rows:
            raise _rows_overrun(side, rows, expected_rows)
        if count is None or int(count) < page_size:
            break
        if last_pk == last:
            raise _stalled(side)
        last = last_pk
    if expected_rows is not None and rows != expected_rows:
        raise _rows_disagree(side, rows, expected_rows)
    return str(total)


def _target_pk_tokens(
    connection: Any,
    table: TableDef,
    pk_column: str,
    sample_size: int,
    source_is_postgres: bool = False,
) -> dict[str, str]:
    """Return up to ``sample_size`` ``{pk: token}`` entries for the target (read-only).

    Bounded by ``LIMIT`` -- at most ``sample_size`` rows are read, in PK order, via
    the primary-key index. PK and token stringified for cross-engine comparison.
    ``source_is_postgres`` is forwarded to the PG token builder for the numeric-scale rule
    (and the key read as text, :func:`build_pg_pk_token_sql`).
    """
    cursor = connection.cursor()
    try:
        cursor.execute(
            build_pg_pk_token_sql(table, pk_column, sample_size, source_is_postgres)
        )
        return _tokens_by_key(cursor.fetchall())
    finally:
        _safe_close(cursor)


def _diff_pks(
    source_connection: _SourceConnection,
    target_connection: Any,
    table: TableDef,
    sample_size: int,
    source_dialect: SourceDialect,
    *,
    from_only: bool = False,
) -> Optional[RowDiffSample]:
    """Sample which primary keys diverge between source and target for ``table``.

    Reads at most ``sample_size`` ``(pk, token)`` rows from each side in PK order
    (``ORDER BY pk LIMIT N`` -- bounded, no scan), then classifies by set
    difference: source-only -> ``MISSING_ON_TARGET``; target-only ->
    ``EXTRA_ON_TARGET``; present on both with differing tokens -> ``VALUE_MISMATCH``.
    Findings are capped at ``sample_size`` (``truncated`` flags the cap). Returns
    ``None`` for a composite/missing primary key (skipped, never scanned). Logs
    PK values + checksum tokens only -- never row values (Property 7); a natural-key
    PK is the operator's risk and the feature is dev-gated/default-off.
    """
    if len(table.primary_key) != 1:
        return None  # composite/missing PK: skip rather than fall back to a scan
    pk_column = table.primary_key[0]

    source_tokens = _source_pk_tokens_for(
        source_dialect, source_connection, table, pk_column, sample_size,
        from_only=from_only, target_connection=target_connection,
    )
    target_tokens = _target_pk_tokens(
        target_connection, table, pk_column, sample_size,
        source_is_postgres=_source_is_postgres(source_dialect),
    )

    findings: list[RowDiffFinding] = []
    for pk in sorted(set(source_tokens) | set(target_tokens)):
        if len(findings) >= sample_size:
            break
        in_source = pk in source_tokens
        in_target = pk in target_tokens
        if in_source and not in_target:
            findings.append(RowDiffFinding(
                pk=pk, kind=RowDiffKind.MISSING_ON_TARGET,
                source_checksum=source_tokens[pk],
            ))
        elif in_target and not in_source:
            findings.append(RowDiffFinding(
                pk=pk, kind=RowDiffKind.EXTRA_ON_TARGET,
                target_checksum=target_tokens[pk],
            ))
        elif source_tokens[pk] != target_tokens[pk]:
            findings.append(RowDiffFinding(
                pk=pk, kind=RowDiffKind.VALUE_MISMATCH,
                source_checksum=source_tokens[pk], target_checksum=target_tokens[pk],
            ))

    # truncated: the sample windows were full on either side, so divergences may
    # exist beyond the first N PKs (the sample explains, it does not bound).
    truncated = (
        len(findings) >= sample_size
        or len(source_tokens) >= sample_size
        or len(target_tokens) >= sample_size
    )
    return RowDiffSample(
        pk_column=pk_column,
        sample_size=sample_size,
        truncated=truncated,
        findings=findings,
    )


# ---------------------------------------------------------------------------
# Full PK-set reconciliation (streaming keyset merge, bounded memory)
# ---------------------------------------------------------------------------
#
# Default rows fetched per keyset page during reconciliation. Bounded so memory
# stays at one page per side regardless of table size (large-scale design).
_RECONCILE_PAGE_SIZE = 5000

# How many diverging PKs to record per side in a ReconcileResult sample. The full
# divergence COUNT is always exact; only the listed example PKs are capped.
_RECONCILE_SAMPLE_CAP = 50


def _iter_source_pks(
    connection: _SourceConnection, table: TableDef, pk_column: str, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
) -> "Iterator[int | bytes]":
    """Yield every source PK in ascending order via bounded keyset pagination.

    Reads one ``page_size``-row page at a time (``WHERE pk > :last ORDER BY pk
    LIMIT N``), advancing the keyset, so the table is never materialized. Only
    the PK column is read (Property 7): an integer, or the bytes of a key that is a uuid
    on the target. Read-only.
    """
    read: Callable = bytes if is_binary_uuid_key(table, pk_column) else int
    first_sql = text(build_mysql_pk_first_page_sql(table, pk_column))
    next_sql = text(build_mysql_pk_next_page_sql(table, pk_column))
    last: object = None
    while True:
        if on_page is not None:
            on_page()
        if last is None:
            result = connection.execute(first_sql, {"page": page_size})
        else:
            result = connection.execute(next_sql, {"last": last, "page": page_size})
        count = 0
        for row in result:  # type: ignore[attr-defined]
            count += 1
            last = row[0]
            yield read(row[0])
        if count < page_size:
            return


# A boolean key's text, as the integer the source holds. A MySQL TINYINT(1) key is a boolean
# on Aurora DSQL, whose text (``pk::text``) is exactly 'false' / 'true' -- MySQL's 0 / 1, in
# the order both sides sort it (Full Load refuses any other TINYINT(1) value for a boolean).
# No integer type's text is either word.
_BOOLEAN_KEY_INTEGERS = {"false": 0, "true": 1}


def _pk_integer(key_text: str) -> "int | Decimal":
    """A one-column key read as text (G141) as the integer reconciliation merges: an
    integer key's digits, a boolean key's 'false' / 'true' as 0 / 1, and the number an edited
    type prints with decimal places or an exponent ('7.00', '1e+15')."""
    integer = _BOOLEAN_KEY_INTEGERS.get(key_text)
    if integer is not None:
        return integer
    try:
        return int(key_text)
    except ValueError:
        number = Decimal(key_text)
        # A fraction is no source key: it stays itself, so the merge reports it as extra.
        return int(number) if number.is_finite() and number == int(number) else number


def _uuid_bytes(key_text: str) -> bytes:
    """The bytes of a uuid key read as text."""
    return bytes.fromhex(key_text.replace("-", ""))


def _iter_target_pks(
    connection: Any, table: TableDef, pk_column: str, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    proof: Optional[_NullProofAccumulator] = None,
) -> "Iterator[int | Decimal | bytes]":
    """Yield every target PK in ascending order via bounded keyset pagination.

    Mirrors :func:`_iter_source_pks` on the psycopg target: one bounded page per
    round-trip, keyset-advanced, so a billion-row table never lands in RAM. The keys come
    back as text (G141), the cursor as it came, each yielded as :func:`_pk_integer`: a
    boolean key (a MySQL TINYINT(1) on Aurora DSQL) as 0 / 1, and a uuid of a binary source
    key as its bytes. ``proof`` (TARGET ONLY) is completed only when the consumer exhausts the
    stream.
    """
    read: Callable = _uuid_bytes if is_binary_uuid_key(table, pk_column) else _pk_integer
    columns = proof.columns if proof is not None else ()
    first_sql = build_pg_pk_first_page_sql(table, pk_column, page_size, columns)
    next_sql = build_pg_pk_next_page_sql(table, pk_column, page_size, columns)
    last: object = None
    while True:
        if on_page is not None:
            on_page()
        cursor = connection.cursor()
        try:
            if last is None:
                cursor.execute(first_sql)
            else:
                cursor.execute(next_sql, {"last": last})
            rows = cursor.fetchall()
        except Exception as exc:
            if proof is not None:
                proof.failed = exc
            raise
        finally:
            _safe_close(cursor)
        if proof is not None:
            proof.add_page(rows)
        for row in rows:
            last = row[0]
            yield read(row[0])
        if len(rows) < page_size:
            if proof is not None:
                proof.complete = True
            return


# ---------------------------------------------------------------------------
# Source-read dispatch (by source engine)
# ---------------------------------------------------------------------------
#
# MySQL source reads use build_mysql_* over the SQLAlchemy text() path. A PostgreSQL
# source reuses the SAME PG-16 readers as the DSQL target (build_pg_* + _target_* /
# _bounded_target_count) -- both ends are PostgreSQL, so one renderer serves both sides --
# via a PgSourceConnection shim that runs them through the guarded SQLAlchemy connection
# (read-only guard + snapshot preserved). The target read path is unchanged.


def _source_is_postgres(dialect: SourceDialect) -> bool:
    return dialect.source_type is SourceType.POSTGRES


def _from_only(statement: Any, table: "sql.Identifier") -> Any:
    """``statement`` with each ``FROM <table>`` read as ``FROM ONLY <table>`` (G25).

    Rewrites the psycopg ``Composed`` the PG readers build (``... FROM {table} ...``, the
    table always right after a ``FROM`` chunk) -- never text -- and REFUSES a statement in
    which it finds none: a reader whose SQL changed must fail the table, never compare an
    inheritance parent's children unnoticed. A page after a cursor names the table
    param-safe (:func:`~dsql_migrator.core.validation_sql._param_safe`), which counts too."""
    hits = 0
    tables = (table, _param_safe(table))

    def _walk(node: Any) -> Any:
        nonlocal hits
        if not isinstance(node, sql.Composed):
            return node
        parts: list = []
        previous: Any = None
        for part in node:
            if (
                part in tables
                and isinstance(previous, sql.SQL)
                and previous.as_string(None).rstrip().upper().endswith(" FROM")
            ):
                parts.append(sql.SQL("ONLY "))
                hits += 1
            else:
                part = _walk(part)
            parts.append(part)
            previous = part
        return sql.Composed(parts)

    rewritten = _walk(statement)
    if not hits:
        raise RuntimeError(
            "the source read could not be limited to the table's own rows (FROM ONLY), "
            "so its inheritance child tables' rows would be compared with it"
        )
    return rewritten


class _OwnRowsCursor:
    """A PG source cursor whose statements read ONE table's own rows (:func:`_from_only`)."""

    def __init__(self, inner: Any, table: "sql.Identifier") -> None:
        self._inner = inner
        self._table = table

    def execute(self, statement: Any, params: Any = None) -> None:
        self._inner.execute(_from_only(statement, self._table), params)

    def fetchone(self) -> Any:
        return self._inner.fetchone()

    def fetchall(self) -> Any:
        return self._inner.fetchall()

    def close(self) -> None:
        self._inner.close()


class _OwnRowsSource:
    """The PG source shim for an inheritance parent: ``FROM ONLY`` on every read (G25)."""

    def __init__(self, inner: Any, table_name: str) -> None:
        self._inner = inner
        self._table = _pg_table_identifier(table_name)

    def cursor(self) -> _OwnRowsCursor:
        return _OwnRowsCursor(self._inner.cursor(), self._table)


def _pg_source(connection: _SourceConnection, table: TableDef, from_only: bool) -> Any:
    """The PG readers' connection for ``table``: the shim, reading only the table's own rows
    when ``from_only`` (an inheritance parent, see :meth:`Validator._compare_table`)."""
    shim = PgSourceConnection(connection)
    return _OwnRowsSource(shim, table.name) if from_only else shim


def _source_row_count_live(
    dialect: SourceDialect,
    connection: _SourceConnection,
    table: TableDef,
    page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    from_only: bool = False,
) -> int:
    """Exact live source count: PG keyset-bounds it (single PK) like the target; MySQL
    (no per-txn limit) uses a plain ``COUNT(*)`` as before, and so does a PostgreSQL
    composite key: the source has no 300 s limit, and that ONE independent statement is what
    the composite key's paged checksum is held to (G138). ``from_only``: a PostgreSQL
    inheritance parent's own rows (:func:`_pg_source`), as on every PG source read here."""
    if _source_is_postgres(dialect):
        # Never a NULL proof here: the proof columns are TARGET ONLY.
        source = _pg_source(connection, table, from_only)
        if len(pk_paging_columns(table)) > 1:
            return _target_count(source, table.name)
        return _bounded_target_count(source, table, page_size, on_page=on_page)
    return _source_count(connection, table.name)


def _source_checksum_for(
    dialect: SourceDialect,
    connection: _SourceConnection,
    table: TableDef,
    page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    from_only: bool = False,
    expected_rows: Optional[int] = None,
    unread: Optional[UnreadRows] = None,
) -> str:
    """Source checksum for either engine, beating ``on_page`` once per keyset page.

    ``on_page`` must reach the keyset loops: a single-column-PK CHECKSUM table scans
    page after page with no other statement in between, so without it the liveness
    heartbeat falls silent for the whole scan and the watchdog can reap a healthy run
    (see :meth:`Validator.set_page_hook`).

    A composite key is paged too, in the source's own key order (G138), and its pages must
    add up to the source's ``COUNT(*)`` in the same snapshot: ``expected_rows`` when the
    caller read it live, else counted here before the first page (one statement); the
    pages stop as soon as they read more (G140). A one-column key's pages are held to
    ``expected_rows`` too, when the caller read it live (G141). A PostgreSQL source's table
    is then an error (:class:`PagedReadError`); a MySQL source falls back to one exact
    statement (:func:`_source_checksum`).
    """
    if _source_is_postgres(dialect):
        source = _pg_source(connection, table, from_only)
        key = pk_paging_columns(table)
        if len(key) > 1:
            if expected_rows is None:
                expected_rows = _target_count(source, table.name)
            totals = _composite_pages_pg(
                source, table, key, page_size, checksum=True,
                source_is_postgres=True, on_page=on_page, side="source",
                expected_rows=expected_rows,
            )
            if totals.rows != expected_rows:
                raise _rows_disagree("source", totals.rows, expected_rows)
            return str(totals.checksum)
        return _target_checksum(
            source, table, page_size, source_is_postgres=True, on_page=on_page, key=key,
            expected_rows=expected_rows, side="source",
        )
    return _source_checksum(
        connection, table, page_size, on_page=on_page, dialect=dialect,
        expected_rows=expected_rows, unread=unread,
    )


def _iter_source_pks_for(
    dialect: SourceDialect,
    connection: _SourceConnection,
    table: TableDef,
    pk_column: str,
    page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    from_only: bool = False,
) -> "Iterator[int]":
    if _source_is_postgres(dialect):
        # Never a NULL proof here: the proof columns are TARGET ONLY.
        return _iter_target_pks(
            _pg_source(connection, table, from_only), table, pk_column, page_size,
            on_page=on_page,
        )
    return _iter_source_pks(connection, table, pk_column, page_size, on_page=on_page)


def _source_pk_tokens_for(
    dialect: SourceDialect,
    connection: _SourceConnection,
    table: TableDef,
    pk_column: str,
    sample_size: int,
    *,
    from_only: bool = False,
    target_connection: Any = None,
) -> dict[str, str]:
    if _source_is_postgres(dialect):
        return _target_pk_tokens(
            _pg_source(connection, table, from_only), table, pk_column, sample_size,
            source_is_postgres=True,
        )
    return _source_pk_tokens(
        connection, table, pk_column, sample_size, target_connection=target_connection
    )


# Poll the cancel check every this-many merge steps during reconciliation. Small
# enough that a cancel takes effect within a few thousand rows even on a huge
# table, large enough that the check adds no measurable overhead.
_RECONCILE_CANCEL_POLL_EVERY = 4096


def reconcile_pk_streams(
    pk_column: str,
    source_pks: "Iterator[int]",
    target_pks: "Iterator[int]",
    *,
    sample_cap: int = _RECONCILE_SAMPLE_CAP,
    should_cancel: Optional["CancelCheck"] = None,
    spell: "Callable[[Any], str]" = str,
) -> ReconcileResult:
    """Merge two ascending PK streams into a :class:`ReconcileResult` (pure).

    Both inputs MUST yield primary keys of one type (integers, or bytes) in ascending order
    (the keyset streams do); ``spell`` is a key's text in the samples. A classic sorted-merge
    walks both at once with O(1) extra memory beyond the bounded sample lists: a PK on the source but not the target is
    ``missing_on_target`` (a lost / not-yet-replicated row); a PK on the target
    but not the source is ``extra_on_target`` (a delete CDC has not applied). The
    divergence COUNTS are exact and unbounded-safe; only the example PK lists are
    capped at ``sample_cap`` (``sample_truncated`` flags the cap). The table is
    ``consistent`` only when both divergence counts are zero.

    ``should_cancel`` (polled every few thousand merged rows) makes a cancel
    responsive WITHIN a single large table: the reconciliation of one big table is
    the longest unit of work, so without this a cooperative stop would wait for
    the whole table. When it fires, :class:`ValidationCancelled` is raised.

    Kept pure (takes iterators, returns a model) so it is unit-testable without
    any database and so the same merge powers both engines.
    """
    cancel = should_cancel or (lambda: False)
    source_count = 0
    target_count = 0
    missing = 0  # source-only
    extra = 0  # target-only
    missing_sample: list[str] = []
    extra_sample: list[str] = []

    sentinel = object()
    s = next(source_pks, sentinel)
    t = next(target_pks, sentinel)
    steps = 0
    while s is not sentinel or t is not sentinel:
        steps += 1
        if steps % _RECONCILE_CANCEL_POLL_EVERY == 0 and cancel():
            raise ValidationCancelled(
                "Validation cancelled during record reconciliation."
            )
        if t is sentinel or (s is not sentinel and s < t):  # type: ignore[operator]
            source_count += 1
            missing += 1
            if len(missing_sample) < sample_cap:
                missing_sample.append(spell(s))
            s = next(source_pks, sentinel)
        elif s is sentinel or (t is not sentinel and t < s):  # type: ignore[operator]
            target_count += 1
            extra += 1
            if len(extra_sample) < sample_cap:
                extra_sample.append(spell(t))
            t = next(target_pks, sentinel)
        else:  # s == t: present on both, advance both
            source_count += 1
            target_count += 1
            s = next(source_pks, sentinel)
            t = next(target_pks, sentinel)

    return ReconcileResult(
        pk_column=pk_column,
        source_count=source_count,
        target_count=target_count,
        missing_on_target=missing,
        extra_on_target=extra,
        missing_sample=missing_sample,
        extra_sample=extra_sample,
        sample_truncated=missing > len(missing_sample) or extra > len(extra_sample),
        consistent=missing == 0 and extra == 0,
    )


def _target_orphan_count(
    connection: Any, table: TableDef, fk: ForeignKeyDef, page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    key: "Optional[Sequence[str]]" = None,
) -> int:
    """Return the number of orphan child rows for ``fk`` on the target.

    Accumulated over BOUNDED keyset pages of the child's ``key`` (the key the target
    enforces; ``None``: ``table``'s own primary key) -- :func:`target_orphan_count_keyset`
    for a single column, :func:`target_orphan_count_composite` for a composite key -- so a
    billion-row child never runs the orphan scan in one transaction: a single unbounded
    ``COUNT(*) ... NOT EXISTS`` would exceed Aurora DSQL's hard 300s transaction limit,
    exactly the failure mode the count/checksum keyset pagers already avoid. Only a child
    with no primary key keeps the single scan (:func:`build_orphan_count_sql`).
    """
    key = pk_paging_columns(table) if key is None else tuple(key)
    if len(key) == 1:
        return target_orphan_count_keyset(
            connection, table.name, fk, key[0], page_size, on_page=on_page
        )
    if key:
        return target_orphan_count_composite(
            connection, table.name, fk, key, page_size, on_page=on_page
        )
    value = _target_scalar(connection, build_orphan_count_sql(table.name, fk))
    return int(value) if value is not None else 0


def target_orphan_count_composite(
    connection: Any,
    child_table: str,
    fk: ForeignKeyDef,
    key: "Sequence[str]",
    page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    page_row: Optional[Callable[[Any, Optional[dict]], Any]] = None,
    on_orphans: Optional[Callable[[Optional[tuple]], None]] = None,
) -> int:
    """Accumulate the orphan count over bounded keyset pages of a composite ``key`` (G138).

    Each page (:func:`build_pg_composite_orphan_page_sql`) reports ``(orphan_sub_count,
    row_count, last key as text...)`` over a window filtered by the cursor only, so the
    boundary advances over non-orphan rows too and no key range is skipped. Shared by
    Validation's orphan check and the cut-over foreign-key pre-check (heartbeat per page);
    a full page whose last key equals its cursor raises :class:`PagedReadError`.
    ``page_row(statement, parameters)`` runs one page and returns its row in place of a
    cursor of ``connection``: the pre-check passes its replay, so a conflict re-reads
    that page alone (G139). ``on_orphans`` hears the cursor of the first page holding an
    orphan (the key tuple as text, or ``None`` for the first page), once (G142).
    """
    first_sql = build_pg_composite_orphan_page_sql(child_table, fk, key, page_size, first=True)
    next_sql = build_pg_composite_orphan_page_sql(child_table, fk, key, page_size, first=False)

    def _cursor_row(statement: Any, parameters: Optional[dict]) -> Any:
        cursor = connection.cursor()
        try:
            if parameters is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, parameters)
            return cursor.fetchone()
        finally:
            _safe_close(cursor)

    run_page = page_row if page_row is not None else _cursor_row
    total = 0
    last: Optional[tuple] = None
    told = False
    while True:
        if on_page is not None:
            on_page()
        if last is None:
            row = run_page(first_sql, None)
        else:
            row = run_page(next_sql, {f"last_{i}": value for i, value in enumerate(last)})
        if row is None:
            return total
        found = int(row[0] or 0)
        total += found
        if found and not told and on_orphans is not None:
            told = True
            on_orphans(last)
        if int(row[1] or 0) < page_size:
            return total
        boundary = tuple(row[2:2 + len(key)])
        if boundary == last:
            raise _stalled("target")
        last = boundary


def target_orphan_count_keyset(
    connection: Any,
    child_table: str,
    fk: ForeignKeyDef,
    pk_column: str,
    page_size: int,
    on_page: Optional[Callable[[], None]] = None,
    *,
    page_row: Optional[Callable[[Any, Optional[dict]], Any]] = None,
    on_orphans: Optional[Callable[[Optional[tuple]], None]] = None,
) -> int:
    """Accumulate the orphan count over bounded keyset pages (single-column PK).

    The orphan counterpart of :func:`_target_count_keyset` / :func:`_target_checksum_keyset`:
    each ``page_size``-row page reports ``(orphan_sub_count, last_pk, row_count)`` where
    the sub-count is a ``COUNT(*) FILTER`` over the orphan predicate but the page window
    itself is UNFILTERED, so ``last_pk`` (the window's max PK) advances the keyset over
    non-orphan rows too and no PK range is skipped. Sub-counts fold into a Python integer;
    the loop stops when a page returns fewer than ``page_size`` rows. Bounded per page, so
    it stays well under DSQL's 300s limit; a connection aged out at ~1h is handled by the
    reconnecting proxy wrapping ``connection`` (the page replays from ``WHERE pk > :last``).
    ``last_pk`` comes back as text, bound back untyped, in the column's own type (G141).

    Shared by Validation's orphan check and the Full Load's foreign-key pre-gate (VAL-3),
    with the hooks :func:`target_orphan_count_composite` has: ``page_row(statement,
    parameters)`` runs one page (``parameters`` ``None`` for the first) and returns its row
    in place of a cursor of ``connection`` -- the pre-gate passes its replay, so a conflict
    re-reads that page alone from its own bound, never the pages already counted (G139);
    ``on_orphans`` hears the cursor of the first page holding an orphan (``(last,)``, or
    ``None`` for the first page), once (G142).
    """
    first_sql = build_pg_orphan_page_first_sql(child_table, fk, pk_column, page_size)
    next_sql = build_pg_orphan_page_next_sql(child_table, fk, pk_column, page_size)

    def _cursor_row(statement: Any, parameters: Optional[dict]) -> Any:
        cursor = connection.cursor()
        try:
            if parameters is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, parameters)
            return cursor.fetchone()
        finally:
            _safe_close(cursor)

    run_page = page_row if page_row is not None else _cursor_row
    total = 0
    last: object = None
    told = False
    while True:
        # A page is a real unit of work (a 3M-row child is ~600 round trips for ONE key):
        # liveness per page, never only per key.
        if on_page is not None:
            on_page()
        if last is None:
            row = run_page(first_sql, None)
        else:
            row = run_page(next_sql, {"last": last})
        if row is None:
            return total
        sub_count, last_pk, count = row[0], row[1], row[2]
        found = int(sub_count) if sub_count is not None else 0
        total += found
        if found and not told and on_orphans is not None:
            told = True
            on_orphans(None if last is None else (last,))
        if count is None or int(count) < page_size:
            return total
        # A full page that did not move past its cursor would repeat forever (as in
        # target_orphan_count_composite and the count/checksum pagers).
        if last_pk == last:
            raise _stalled("target")
        last = last_pk


# ---------------------------------------------------------------------------
# Validator
# ---------------------------------------------------------------------------


def _default_target_connection_factory(target: TargetConnectionConfig) -> Any:
    """Open a default autocommit/TLS/IAM DSQL connection via :class:`DsqlConnector`.

    The IAM token is generated and kept confidential by the connector
    (Property 7 / Requirement 5.4).
    """
    return DsqlConnector(target).connect()


# A cancel check polled between tables and once per page of a table's scans: returns True
# once a cooperative stop has been requested (e.g. the JobManager handle's ``cancelled``
# flag).
CancelCheck = Callable[[], bool]

# A progress callback invoked with a table name, how many tables are compared so far, and
# the total table count -- so the UI can show "i of N tables compared" while a long run
# streams (one table after the other: before each, several at a time: after each).
# Best-effort: the validator
# ignores any exception it raises so reporting never breaks the comparison.
ProgressCallback = Callable[[str, int, int], None]


class ValidationCancelled(RuntimeError):
    """Raised when a validation run is cooperatively cancelled mid-way.

    Validation stops at the next page of a table's scans or the next table boundary
    (its consistent-snapshot transaction is still closed cleanly) and raises this
    instead of returning a partial :class:`~dsql_migrator.core.models.ValidationReport`,
    so a cancelled run is never mistaken for a completed comparison. The caller maps it
    to a CANCELLED job state, not a failure.
    """


class Validator:
    """Validates a migrated DSQL target against its MySQL source (Requirement 6).

    The source engine factory and target connection factory are injectable so
    unit tests never reach a real MySQL or DSQL cluster; the defaults use the
    read-only-guarded MySQL engine and an IAM-authenticated
    :class:`~dsql_migrator.core.target_connection.DsqlConnector` connection.
    """

    def __init__(
        self,
        *,
        source_engine_factory: Optional[SourceEngineFactory] = None,
        target_connection_factory: Optional[TargetConnectionFactory] = None,
        row_diff_sample_size: int = 0,
        reconcile_page_size: int = _RECONCILE_PAGE_SIZE,
        migration_excluded_columns: Optional[Mapping[str, "Iterable[str]"]] = None,
        null_proof_columns: Optional[Mapping[str, "Iterable[str]"]] = None,
        legacy_proof_columns: Optional[Mapping[str, "Iterable[str]"]] = None,
        null_proof_blocks_match: bool = False,
    ) -> None:
        """Create a validator with optional injected source/target factories.

        ``row_diff_sample_size`` (default ``0`` == OFF) enables the dev-only
        row-level diff: for any table that does NOT match, up to this many
        diverging primary keys are sampled (``ORDER BY pk LIMIT N``) and attached
        to the result as a :class:`RowDiffSample`. It runs only for mismatched
        tables, only at validation time, never on the export/import hot path, and
        is bounded so a large table is never scanned. Logs PK + checksum tokens
        only -- never row values (Property 7).

        ``reconcile_page_size`` is the keyset page size used by the full PK-set
        reconciliation (Property 7: PK values only); kept injectable so a test can
        force multi-page streaming with a tiny table.

        ``migration_excluded_columns`` ({table: column names}) are the columns the
        OPERATOR chose to leave out of the migration (the oversized-LOB exclusion).
        ``run_validation`` already strips them from each ``TableDef`` before the
        comparison, so the validator would otherwise see them as source columns compared
        by neither side; passing them here keeps :func:`uncompared_source_columns` from
        false-alarming on a deliberate, already-disclosed omission. Taken at
        construction (the factory has the run's inputs in hand) so it is set once and
        read-only -- safe for the parallel path, and no fake validator signature changes.

        ``null_proof_columns`` ({table: column names}) are the excluded columns the tool
        writes as NULL and that exist on the target; ``legacy_proof_columns`` the legacy
        entries (rows take the target DEFAULT). The target pass that produces each
        table's row count also counts the rows holding a value there (TARGET ONLY, no
        extra scan). With ``null_proof_blocks_match`` (a Full Load type) a value in a
        NULL column makes the table not matched; legacy counts never do.
        """
        self._migration_excluded_columns: dict[str, frozenset[str]] = {
            name: frozenset(columns)
            for name, columns in (migration_excluded_columns or {}).items()
        }
        self._null_proof_columns: dict[str, tuple[str, ...]] = {
            name: tuple(sorted(set(columns)))
            for name, columns in (null_proof_columns or {}).items()
            if columns
        }
        self._legacy_proof_columns: dict[str, tuple[str, ...]] = {
            name: tuple(sorted(set(columns)))
            for name, columns in (legacy_proof_columns or {}).items()
            if columns
        }
        self._null_proof_blocks_match = bool(null_proof_blocks_match)
        self._source_engine_factory = source_engine_factory or _default_engine_factory
        self._target_connection_factory = (
            target_connection_factory or _default_target_connection_factory
        )
        self._row_diff_sample_size = max(0, int(row_diff_sample_size))
        self._reconcile_page_size = max(1, int(reconcile_page_size))
        self._page_hook: Optional[Callable[[], None]] = None

    def set_page_hook(self, hook: Optional[Callable[[], None]]) -> None:
        """Register a callback invoked once per BOUNDED PAGE of every scan.

        Exists so a caller can report job liveness (and notice a stop) DURING a single
        very large table: the per-table ``on_progress`` hook fires only between tables,
        so one 10M-row CHECKSUM table -- thousands of paged round trips -- was a single
        silence gap and any validation past the job watchdog's window was reaped as a
        stall, leaving a green MATCH report under a red Failed step badge.

        A page is a real unit of work, so stamping from it cannot mask a wedged scan.
        """
        self._page_hook = hook

    def _page(self) -> None:
        """Invoke the registered page hook, if any. Never raises."""
        hook = self._page_hook
        if hook is None:
            return
        try:
            hook()
        except Exception:  # noqa: BLE001 - advisory; never break a scan
            pass

    def _page_or_stop(self, should_cancel: CancelCheck) -> Callable[[], None]:
        """The per-page beat of one table's scans: the page hook, then the run's cancel
        check, so a Stop takes effect within one page of a large table (G138) -- every
        pager, single-column key included -- instead of at the next table boundary."""

        def _beat() -> None:
            self._page()
            if should_cancel():
                raise ValidationCancelled(
                    "Validation cancelled while a table was being read."
                )

        return _beat

    def validate(
        self,
        source: SourceConnectionConfig,
        target: TargetConnectionConfig,
        tables: list[TableDef],
        mode: ValidationMode = ValidationMode.ROW_COUNT,
        *,
        watermark: Optional[Watermark] = None,
        check_orphans: bool = False,
        reconcile: bool = False,
        should_cancel: Optional[CancelCheck] = None,
        on_progress: Optional[ProgressCallback] = None,
        max_workers: int = 1,
        deep_only_on_count_mismatch: bool = False,
        quarantined_by_table: Optional[Mapping[str, int]] = None,
    ) -> ValidationReport:
        """Compare ``tables`` between source and target and return a report.

        Per-table row counts are compared (Requirement 6.1); in
        :attr:`ValidationMode.CHECKSUM` mode an order-independent checksum is also
        compared (Requirement 6.2). When ``reconcile`` is set, every primary key
        is streamed from both sides and merged to find the EXACT missing/extra
        rows (the pre-cut-over "no mismatched records" check), bounded so a large
        table is never materialized. When ``check_orphans`` is set, each table's
        preserved foreign keys are checked for orphan child rows on the target
        (Requirement 6.3). When ``watermark`` is supplied, per-table source row
        counts are taken from the watermark snapshot and the current source GTID
        is compared to the watermark's to report drift (Requirement 6.5 /
        Property 11). All source access is read-only inside one consistent-
        snapshot transaction (Property 1); the target is only read.

        A failure comparing ONE table (e.g. it does not exist on the target, or a
        query errors) is isolated to that table's :class:`TableValidationResult`
        ``error`` and never aborts the whole run, so the report still surfaces
        every other table and the bad table is shown as a failed check ("table
        errors") instead of crashing Validation.

        ``should_cancel`` (when given) is polled BEFORE each table, once per page of
        each table's scans (G138) and around each attempt to connect; once it returns ``True``
        the run stops there -- within one page of a large table -- and raises
        :class:`ValidationCancelled` (the consistent-snapshot transaction and
        connections are still closed cleanly via ``finally``), so a cancelled run
        never returns a partial report mistaken for a completed comparison.

        ``max_workers`` bounds table-level parallelism (default ``1`` ==
        sequential, the historical behavior). With ``> 1`` the tables are compared
        concurrently across a bounded thread pool, EACH worker opening its OWN
        source connection + consistent-snapshot transaction and its own target
        connection (a DB connection/transaction is not shareable across threads).
        Per-table comparison is independent -- each table is internally consistent
        within its own snapshot -- so cross-table snapshot identity is not needed
        for a correct per-table verdict; this cuts a large multi-table run's wall
        clock from the sum of per-table scans toward the slowest single table.
        Drift (a whole-source signal) is still read once on the main thread. A
        cancel still stops promptly: queued tables are skipped and the pool drains.

        ``deep_only_on_count_mismatch`` (default ``False``) is a speed optimization
        for the common case where most tables already match: the cheap row counts
        always run, but the EXPENSIVE checks (CHECKSUM-mode checksum and full PK
        reconciliation) run only for a table whose counts DIFFER. A count-matched
        table then reports ``checksum_match``/``reconcile`` as ``None`` (not run --
        an honest "verified by count", never a false equality claim), so soundness
        holds: ``matched`` only reflects checks that actually ran. This skips the
        per-row scans on the tables that need them least, cutting wall clock sharply
        on a healthy migration while still deep-checking every table that looks off.
        """
        cancel = should_cancel or (lambda: False)
        workers = max(1, int(max_workers))
        if workers > 1 and len(tables) > 1:
            return _with_quarantine_counts(
                self._validate_parallel(
                    source, target, tables, mode,
                    watermark=watermark, check_orphans=check_orphans,
                    reconcile=reconcile, cancel=cancel, on_progress=on_progress,
                    max_workers=workers,
                    deep_only_on_count_mismatch=deep_only_on_count_mismatch,
                ),
                quarantined_by_table,
            )

        def _report_progress(table_name: str, index: int, total: int) -> None:
            if on_progress is None:
                return
            try:
                on_progress(table_name, index, total)
            except Exception:  # noqa: BLE001 - progress is advisory; never break a run
                pass

        source_dialect = dialect_for(source.source_type)
        source_end, target_end = self._ends(source_dialect, cancel)
        items: list[TableValidationResult] = []
        orphan_findings: list[OrphanFinding] = []
        orphan_unchecked: list[UncheckedForeignKey] = []
        # Each table's live target key, read once by its comparison and reused by its
        # orphan check (G138).
        live_keys: dict[str, tuple[str, ...]] = {}
        current_gtid: Optional[str] = None
        with ExitStack() as opened:
            source_connection = self._open_source(opened, source, source_dialect, source_end)
            # Drift coordinates are MySQL binlog/GTID concepts. On a PostgreSQL
            # source these probes are SQL syntax errors that would ABORT the
            # shared snapshot transaction (PostgreSQL fails the whole txn on any
            # statement error), poisoning every subsequent table read -- so skip
            # them for PG (these MySQL binlog/GTID drift coordinates do not exist
            # for a PostgreSQL source, which uses LSN watermarks, so drift stays
            # "undeterminable"). MySQL runs them as before on the same snapshot.
            current_gtid: Optional[str] = None
            current_binlog_file: Optional[str] = None
            current_binlog_position: Optional[int] = None
            if not _source_is_postgres(source_dialect):
                current_gtid = _source_gtid(source_connection)
                # Also capture file:pos -- the drift fallback when the source has
                # no GTID (the normal case on RDS MySQL 8.0).
                current_binlog_file, current_binlog_position = (
                    _source_binlog_position(source_connection)
                )
            target_connection = self._open_target(target, target_end)
            # PostgreSQL aborts the whole snapshot transaction on any failed
            # statement, so one table whose read is refused (its row-level
            # security, say) failed every table after it with 25P02. Each table
            # reads inside a savepoint that is rolled back after it: the snapshot
            # (taken at the transaction's first read) stays, and so does the next
            # table's read. MySQL keeps its transaction through an error.
            savepoints = _source_is_postgres(source_dialect)
            try:
                total = len(tables)
                for index, table in enumerate(tables, start=1):
                    # Cooperative stop at the table boundary: cleanly exit
                    # (COMMIT + dispose run in the finally blocks) and
                    # signal the cancellation rather than return a partial.
                    if cancel():
                        raise ValidationCancelled(
                            "Validation cancelled before completing all "
                            "tables."
                        )
                    # How many tables are compared, as in the parallel run: not this one yet.
                    _report_progress(table.name, index - 1, total)
                    if getattr(source_connection, "invalidated", False):
                        # An earlier table lost it, and its snapshot with it. A table is
                        # compared within one snapshot, so the next one can have a new one.
                        try:
                            source_connection = self._open_source(
                                opened, source, source_dialect, source_end
                            )
                        except EndpointUnreachable as exc:
                            items.append(self._not_reached(table, exc, check_orphans))
                            continue
                    # Best effort, like the rollback: a lost connection makes
                    # the table's own reads fail with their own error, as before,
                    # instead of the SAVEPOINT aborting the whole run.
                    in_savepoint = savepoints and _open_table_savepoint(
                        source_connection
                    )
                    item = self._validate_table(
                        source_connection,
                        target_connection,
                        table,
                        mode,
                        watermark,
                        reconcile,
                        cancel,
                        source_dialect,
                        deep_only_on_count_mismatch=(
                            deep_only_on_count_mismatch
                        ),
                        live_keys=live_keys,
                    )
                    if in_savepoint:
                        _rollback_to_table_savepoint(source_connection)
                    if check_orphans:
                        found, unchecked, item = self._check_orphans(
                            target_connection, table, item, cancel, live_keys
                        )
                        orphan_findings.extend(found)
                        orphan_unchecked.extend(unchecked)
                    items.append(item)
            finally:
                _safe_close(target_connection)

        drift = _build_drift(
            watermark, current_gtid, current_binlog_file, current_binlog_position,
            source_is_postgres=_source_is_postgres(source_dialect),
        )
        snapshot_timestamp = (
            watermark.snapshot_timestamp if watermark is not None else None
        )
        return _with_quarantine_counts(
            ValidationReport.build(
                mode=mode,
                items=items,
                orphan_findings=orphan_findings,
                orphan_check_performed=check_orphans,
                drift=drift,
                snapshot_timestamp=snapshot_timestamp,
                reconcile_requested=reconcile,
                orphan_unchecked=orphan_unchecked,
            ),
            quarantined_by_table,
        )

    def _validate_parallel(
        self,
        source: SourceConnectionConfig,
        target: TargetConnectionConfig,
        tables: list[TableDef],
        mode: ValidationMode,
        *,
        watermark: Optional[Watermark],
        check_orphans: bool,
        reconcile: bool,
        cancel: CancelCheck,
        on_progress: Optional[ProgressCallback],
        max_workers: int,
        deep_only_on_count_mismatch: bool = False,
    ) -> ValidationReport:
        """Compare ``tables`` concurrently, one bounded worker per in-flight table.

        Both ends are connected to once before the first table: a run that cannot reach one
        of them ends with that one error, not with a wait and an error per table. Each table
        is an independent unit (its own source snapshot + target connection), so they run
        across a :class:`ThreadPoolExecutor` capped at ``max_workers``. Results are
        reassembled in the ORIGINAL table order (the report must read deterministically
        regardless of completion order). Drift is a whole-source signal, so the current GTID
        is read once on its own short-lived snapshot here. A cooperative cancel skips
        not-yet-started tables; a per-table failure, a connection that cannot be opened
        included, stays isolated to that table's result.
        """
        from concurrent.futures import ThreadPoolExecutor

        source_dialect = dialect_for(source.source_type)
        ends = self._ends(source_dialect, cancel)
        with ExitStack() as opened:
            self._open_source(opened, source, source_dialect, ends[0])
            opened.callback(_safe_close, self._open_target(target, ends[1]))

        total = len(tables)
        # Slot results by original index so completion order never reorders the report.
        results: list[Optional[TableValidationResult]] = [None] * total
        orphans_by_index: list[list[OrphanFinding]] = [[] for _ in range(total)]
        unchecked_by_index: list[list[UncheckedForeignKey]] = [[] for _ in range(total)]
        # Progress is reported as tables COMPLETE (not start) under concurrency, so the
        # count rises monotonically; guard the shared counter + callback with a lock.
        progress_lock = threading.Lock()
        done_count = 0

        def _run_one(index: int, table: TableDef) -> None:
            nonlocal done_count
            if cancel():
                return
            item, orphans, unchecked = self._validate_one_table_isolated(
                source, target, table, mode, watermark, reconcile, check_orphans,
                cancel, ends, deep_only_on_count_mismatch=deep_only_on_count_mismatch,
            )
            results[index] = item
            orphans_by_index[index] = orphans
            unchecked_by_index[index] = unchecked
            if on_progress is not None:
                with progress_lock:
                    done_count += 1
                    try:
                        on_progress(table.name, done_count, total)
                    except Exception:  # noqa: BLE001 - advisory; never break a run
                        pass

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(_run_one, index, table)
                for index, table in enumerate(tables)
            ]
            for future in futures:
                future.result()  # re-raise a worker exception (e.g. unexpected fatal)

        if cancel():
            raise ValidationCancelled(
                "Validation cancelled before completing all tables."
            )

        items = [r for r in results if r is not None]
        orphan_findings: list[OrphanFinding] = []
        for found in orphans_by_index:
            orphan_findings.extend(found)
        orphan_unchecked = [fk for found in unchecked_by_index for fk in found]

        current_gtid, current_binlog_file, current_binlog_position = (
            self._read_source_position(source)
        )
        drift = _build_drift(
            watermark, current_gtid, current_binlog_file, current_binlog_position,
            source_is_postgres=source.source_type is SourceType.POSTGRES,
        )
        snapshot_timestamp = (
            watermark.snapshot_timestamp if watermark is not None else None
        )
        return ValidationReport.build(
            mode=mode,
            items=items,
            orphan_findings=orphan_findings,
            orphan_check_performed=check_orphans,
            drift=drift,
            snapshot_timestamp=snapshot_timestamp,
            reconcile_requested=reconcile,
            orphan_unchecked=orphan_unchecked,
        )

    def _validate_one_table_isolated(
        self,
        source: SourceConnectionConfig,
        target: TargetConnectionConfig,
        table: TableDef,
        mode: ValidationMode,
        watermark: Optional[Watermark],
        reconcile: bool,
        check_orphans: bool,
        cancel: CancelCheck,
        ends: "tuple[_Endpoint, _Endpoint]",
        deep_only_on_count_mismatch: bool = False,
    ) -> "tuple[TableValidationResult, list[OrphanFinding], list[UncheckedForeignKey]]":
        """Compare ONE table on its own source snapshot + target connection.

        The self-contained unit the parallel path runs per worker: open a fresh
        source engine/connection in a consistent-snapshot transaction (so each
        worker is internally consistent and read-only -- Property 1), open a fresh
        target connection, compare the one table, and -- when requested -- its
        orphans, then close everything cleanly. A connection that cannot be opened makes
        this table alone not compared; a later failure is isolated inside
        :meth:`_validate_table` and :meth:`_check_orphans`.
        """
        source_dialect = dialect_for(source.source_type)
        source_end, target_end = ends
        orphans: list[OrphanFinding] = []
        unchecked: list[UncheckedForeignKey] = []
        live_keys: dict[str, tuple[str, ...]] = {}
        with ExitStack() as opened:
            try:
                source_connection = self._open_source(
                    opened, source, source_dialect, source_end
                )
                target_connection = self._open_target(target, target_end)
            except EndpointUnreachable as exc:
                return self._not_reached(table, exc, check_orphans), orphans, unchecked
            opened.callback(_safe_close, target_connection)
            item = self._validate_table(
                source_connection, target_connection, table,
                mode, watermark, reconcile, cancel, source_dialect,
                deep_only_on_count_mismatch=deep_only_on_count_mismatch,
                live_keys=live_keys,
            )
            if check_orphans:
                orphans, unchecked, item = self._check_orphans(
                    target_connection, table, item, cancel, live_keys
                )
        return item, orphans, unchecked

    @staticmethod
    def _ends(
        source_dialect: SourceDialect, cancel: CancelCheck
    ) -> "tuple[_Endpoint, _Endpoint]":
        """The source and the target of one run."""
        return (
            _Endpoint(f"the source {source_dialect.engine_display_name}", cancel),
            _Endpoint(_TARGET_END, cancel),
        )

    def _open_target(
        self, target: TargetConnectionConfig, end: _Endpoint
    ) -> _ReconnectingTargetConnection:
        """A target connection, or :class:`EndpointUnreachable` (a stop:
        :class:`ValidationCancelled`)."""

        def connect(in_use: bool = False) -> Any:
            return end.attempt(lambda: self._target_connection_factory(target), in_use=in_use)

        with end.opening():
            return _ReconnectingTargetConnection(connect, reconnect=lambda: connect(in_use=True))

    def _open_source(
        self,
        opened: ExitStack,
        source: SourceConnectionConfig,
        source_dialect: SourceDialect,
        end: _Endpoint,
    ) -> Any:
        """The connection of a :meth:`_source_snapshot` that ``opened`` closes, opened with
        the retries of a target connection, or the errors of :meth:`_open_target`."""
        with end.opening():
            return _open_retrying(
                lambda: end.attempt(
                    lambda: opened.enter_context(self._source_snapshot(source, source_dialect))
                ),
                lambda exc: not isinstance(exc, (EndpointUnreachable, ValidationCancelled))
                and source_dialect.is_transient_error(exc),
            )

    def _not_reached(
        self, table: TableDef, exc: EndpointUnreachable, check_orphans: bool
    ) -> TableValidationResult:
        """The result of a table that got no connection: not compared, never a match."""
        item = TableValidationResult.not_compared(
            table.name, exc.table_error, target_unreachable=exc.is_target,
            **self._proof_not_determined(table, "table_error"),
        )
        if check_orphans and any(fk.created_on_target for fk in table.foreign_keys):
            item = _with_orphan_failure(item, "no connection could be opened")
        return item

    @contextmanager
    def _source_snapshot(
        self, source: SourceConnectionConfig, source_dialect: SourceDialect
    ) -> Iterator[Any]:
        """The source connection both comparison paths read in: one consistent-snapshot
        transaction, read-only (Property 1).

        Builds the source engine, opens one connection in AUTOCOMMIT, starts the dialect's
        snapshot transaction and yields the connection. On the way out -- returned, raised or
        stopped -- it COMMITs that transaction (unless the connection was lost), closes the
        connection and disposes of the engine, in that order.

        The transaction only read, so an error of any of these steps loses nothing, while
        raising it would discard every table's result (or replace the error / the Stop that
        is propagating): it is logged. A connection that was idle while the target was read
        can turn out to be lost only here, and closing one that is lost fails too: SQLAlchemy
        sends a ROLLBACK and, on MySQL, resets the session first.
        """
        source_engine = self._source_engine_factory(source)
        closing: list[Callable[[], Any]] = [source_engine.dispose]
        try:
            opened = source_engine.connect()
            closing.insert(0, lambda: opened.__exit__(None, None, None))
            source_connection = opened.__enter__().execution_options(
                isolation_level="AUTOCOMMIT"
            )
            source_connection.execute(text(source_dialect.snapshot_start_sql))
            closing.insert(0, lambda: _commit_snapshot(source_connection))
            yield source_connection
        finally:
            for close in closing:
                try:
                    close()
                except Exception as exc:  # noqa: BLE001 - see above
                    _LOGGER.info(
                        "The source snapshot could not be closed: %s", _safe_error_message(exc)
                    )

    def _read_source_position(
        self, source: SourceConnectionConfig
    ) -> tuple[Optional[str], Optional[str], Optional[int]]:
        """Read the source's current ``(gtid, binlog_file, binlog_position)`` once.

        Used by the parallel path, where no shared main-thread snapshot exists. Both
        coordinates are read on the SAME short-lived connection so they describe the
        same instant. The binlog pair is the drift fallback for a source without GTID
        -- the normal case on RDS MySQL 8.0, where a GTID-only comparison could never
        determine drift at all. Best-effort and read-only: any failure degrades to
        ``None`` values (drift becomes "undeterminable"), never aborting the run.
        """
        # Drift coordinates are MySQL binlog/GTID; a PostgreSQL source has neither (it
        # uses LSN watermarks), and the probes are MySQL-only SQL, so skip them entirely
        # (drift "undeterminable"). (Unlike the serial path this uses a throwaway
        # connection, so it wouldn't poison table reads -- but skipping avoids two doomed
        # queries.)
        if source.source_type is SourceType.POSTGRES:
            return None, None, None
        engine = self._source_engine_factory(source)
        try:
            with engine.connect() as raw_connection:
                connection = raw_connection.execution_options(
                    isolation_level="AUTOCOMMIT"
                )
                gtid = _source_gtid(connection)
                binlog_file, binlog_position = _source_binlog_position(connection)
                return gtid, binlog_file, binlog_position
        except Exception:  # noqa: BLE001 - drift is advisory
            return None, None, None
        finally:
            engine.dispose()

    def _validate_table(
        self,
        source_connection: _SourceConnection,
        target_connection: Any,
        table: TableDef,
        mode: ValidationMode,
        watermark: Optional[Watermark],
        reconcile: bool,
        should_cancel: CancelCheck,
        source_dialect: SourceDialect,
        deep_only_on_count_mismatch: bool = False,
        *,
        live_keys: "Optional[dict[str, tuple[str, ...]]]" = None,
    ) -> TableValidationResult:
        """Compare one table, isolating any failure to this table's result.

        Delegates to :meth:`_compare_table`; if comparing this one table raises
        (e.g. it is missing on the target, or a query errors), the exception is
        caught and surfaced as the result's ``error`` (a failed "table errors"
        check) so one bad table never aborts the whole validation run. The
        message is rendered log-safe (no row values / credentials, Property 7).
        A :class:`ValidationCancelled` is NOT a per-table failure -- it is a
        cooperative stop, so it propagates to abort the whole run cleanly.
        ``live_keys`` collects the table's live target key (see :meth:`_compare_table`).
        """
        try:
            return self._compare_table(
                source_connection,
                target_connection,
                table,
                mode,
                watermark,
                reconcile,
                should_cancel,
                source_dialect,
                deep_only_on_count_mismatch=deep_only_on_count_mismatch,
                live_keys=live_keys,
            )
        except ValidationCancelled:
            raise  # cooperative stop: abort the run, not a per-table error
        except Exception as exc:  # noqa: BLE001 - isolate per-table failure
            error = _safe_error_message(exc)
            lost = _lost_end(exc, source_dialect)
            target_unreachable = lost == _TARGET_END
            if isinstance(exc, EndpointUnreachable):
                error, target_unreachable = exc.table_error, exc.is_target
            elif lost is not None:
                error = (
                    f"{error} — The connection to {lost} was lost while this table was "
                    f"compared. {_RECHECK_CONNECTION_HINT}"
                )
            # The source refused a read its row-level security would have filtered (the
            # session runs with row_security = off): the driver text does not say what to do.
            # Looked up defensively -- this handler isolates one table, so it must not raise.
            refusal = getattr(source_dialect, "is_row_security_refusal", None)
            if callable(refusal) and refusal(exc):
                error = f"{error} — {SOURCE_ROW_SECURITY_HINT}"
            elif (
                getattr(exc, "sqlstate", None) == TRANSACTION_AGE_LIMIT_SQLSTATE
                and live_keys is not None
                and live_keys.get(table.name) == ()
            ):
                # Read in one statement because Aurora DSQL holds it with no primary key:
                # the 300 s limit will stop it again; say how to get it compared.
                error = f"{error} — {KEYLESS_TABLE_LIMIT_HINT}"
            elif mode is ValidationMode.CHECKSUM and _source_is_postgres(source_dialect):
                hint = _unreadable_text_hint(exc, table)
                if hint is not None:
                    error = f"{error} — {hint}"
            return TableValidationResult.not_compared(
                table.name, error, target_unreachable=target_unreachable,
                **self._proof_not_determined(table, "table_error"),
            )

    def _proof_for(self, table: TableDef) -> Optional[_NullProofAccumulator]:
        """A fresh NULL-proof accumulator for ``table``, or ``None`` without proof columns."""
        overlay = self._null_proof_columns.get(table.name, ())
        legacy = tuple(
            c for c in self._legacy_proof_columns.get(table.name, ()) if c not in overlay
        )
        if not overlay and not legacy:
            return None
        return _NullProofAccumulator(columns=overlay + legacy, legacy=frozenset(legacy))

    def _proof_not_determined(self, table: TableDef, reason: str) -> dict:
        if self._proof_for(table) is None:
            return {}
        return {"proof_state": "not_determined", "proof_reason": reason}

    @staticmethod
    def _with_proof_fallback(
        run: Callable[[Optional[_NullProofAccumulator]], Any],
        proof: Optional[_NullProofAccumulator],
    ) -> Any:
        """Run the ONE proof-bearing target pass, isolating a proof failure.

        A failure of a proof-bearing statement never costs the row count or the
        verdict: one ``40001`` (a connection that touched the table before a
        concurrent overlay/restore ALTER gets exactly one schema conflict) re-runs the
        pass with the proof; any other failure re-runs it once WITHOUT the proof, which
        supplies the count, and the proof is "not determined". A failure the proof did
        not cause propagates unchanged: the source side, a cancel, and a lost target
        connection or Aurora DSQL's XX000 (the proof is not its cause, so dropping the
        proof would only lose it) -- which gets the same one retry WITH the proof, then
        errors the table as it does without exclusions -- and Aurora DSQL's statement
        limits (54000 at 300 s, 53200), which a re-run without the proof would only meet
        again after the same wait.
        """
        if proof is None:
            return run(None)
        while True:
            try:
                return run(proof)
            except ValidationCancelled:
                raise
            except Exception as exc:  # noqa: BLE001 - classified below
                if proof.failed is None:
                    raise
                # A session the server ended is a lost connection too (G141).
                transient = _is_dropped_connection(exc) or is_server_unavailable(exc)
                if (is_occ_conflict(exc) or transient) and not proof.retried:
                    proof.retried = True
                    proof.reset()
                    continue
                if transient or is_dsql_statement_limit(exc):
                    # An Aurora DSQL statement limit (54000 / 53200) is no proof failure:
                    # the same scan without the proof meets the same limit (G138).
                    raise
                proof.reset()
                proof.reason = "query_error"
                return run(None)

    def _proof_fields(self, proof: Optional[_NullProofAccumulator]) -> dict:
        """The result's proof fields; ``excluded_values_block`` per the policy."""
        if proof is None:
            return {}
        if proof.reason is None and not proof.complete:
            proof.reason = "incomplete"
        if proof.reason is not None:
            return {"proof_state": "not_determined", "proof_reason": proof.reason}
        overlay_counts = {
            c: n for c, n in zip(proof.columns, proof.counts) if c not in proof.legacy
        }
        legacy_counts = {
            c: n for c, n in zip(proof.columns, proof.counts) if c in proof.legacy
        }
        return {
            "excluded_nonnull_counts": overlay_counts,
            "legacy_nonnull_counts": legacy_counts,
            "proof_state": "complete",
            "excluded_values_block": self._null_proof_blocks_match
            and any(n > 0 for n in overlay_counts.values()),
        }

    def _compare_table(
        self,
        source_connection: _SourceConnection,
        target_connection: Any,
        table: TableDef,
        mode: ValidationMode,
        watermark: Optional[Watermark],
        reconcile: bool,
        should_cancel: CancelCheck,
        source_dialect: SourceDialect,
        deep_only_on_count_mismatch: bool = False,
        *,
        live_keys: "Optional[dict[str, tuple[str, ...]]]" = None,
    ) -> TableValidationResult:
        """Compare one table's row count (and, in CHECKSUM mode, its checksum).

        The source row count comes from the watermark snapshot when available
        (as-of the consistency point, Requirement 6.5); otherwise it is read
        live. ``matched`` is computed soundly: equal counts, (in CHECKSUM mode)
        equal checksums, AND -- when reconciliation ran -- no missing/extra
        records (Property 9).

        Each side is read in bounded keyset pages of a key THAT side enforces as unique
        (G138): the source by its primary key, Aurora DSQL by its live primary key, read
        once here and recorded in ``live_keys`` (when given) for the orphan check. A
        composite key is paged too, and only per-side totals are compared; only a side with
        no primary key is read in one statement.

        When ``deep_only_on_count_mismatch`` is set, the expensive checksum and PK
        reconciliation are skipped for a table whose counts already AGREE (they
        leave ``checksum_match``/``reconcile`` as ``None`` -- not run, never a
        false equality); a count DISAGREEMENT still triggers the full deep checks
        so the exact diverging rows are found. Soundness is preserved: ``matched``
        only credits checks that actually ran.

        Before anything is compared, a table whose Step-1 inventory has gone stale is
        graded UNVERIFIED via the per-table ``error`` (see :func:`_stale_inventory_error`):
        a source column the inventory does not know about is compared by NEITHER side
        (and changes no row count), and a CHECKSUM numeric render scale that moved would
        round a real difference away on both ends. Checked FIRST so the untrustworthy
        table costs no scan at all.
        """
        stale_inventory_error = _stale_inventory_error(
            source_connection,
            table,
            mode,
            source_dialect,
            migration_excluded=self._migration_excluded_columns.get(
                table.name, frozenset()
            ),
        )
        if stale_inventory_error is not None:
            return TableValidationResult.not_compared(
                table.name,
                stale_inventory_error,
                **self._proof_not_determined(table, "table_error"),
            )
        # G25: a PostgreSQL inheritance parent is compared by its OWN rows -- the rows the
        # Full Load copied and CDC captures (each child table is compared as itself). Read
        # live, in the validation snapshot like the catalog read above, never from the Step 1
        # inventory: a table partitioned since then must not compare as empty.
        from_only = source_dialect.reads_own_rows_only(source_connection, table.name)
        # Every scan of this table beats the page hook and polls the stop once per page.
        page = self._page_or_stop(should_cancel)
        # G138: a side is paged only by a key that SIDE enforces as unique -- a page boundary
        # inside a run of duplicates of a key the side does not enforce skips one of them, a
        # false MATCH when it is the extra row (measured: 10 target rows counted as 9). So the
        # target is paged by its LIVE primary key, read here once per table on the open
        # connection: the source's key unless the target was re-keyed (Schema Conversion's
        # Composite key, an edited key, a target made by hand). A read that fails raises
        # (the table errors) instead of assuming the source's key; a table Aurora DSQL holds
        # without a primary key is read in one statement. The source always pages by its own
        # primary key.
        target_key = read_target_primary_key(target_connection, table.name)
        if live_keys is not None:
            live_keys[table.name] = target_key

        source_count_live = _exact_watermark_count(watermark, table.name) is None
        source_row_count = self._source_row_count(
            source_connection, table, watermark, source_dialect,
            self._reconcile_page_size,
            on_page=page,
            from_only=from_only,
        )
        # The TARGET count must be BOUNDED on Aurora DSQL: a single COUNT(*) scans the
        # whole table in one transaction and, at scale, exceeds DSQL's hard 300s limit,
        # so a large table could never report MATCH. We prefer the exact count that
        # reconciliation ALREADY streams (keyset-paged) for an integer PK the target
        # enforces; in CHECKSUM mode a composite target key takes it from its checksum
        # pages; otherwise we keyset-page the count ourselves by the target's key; COUNT(*)
        # is used only for a target table with no primary key. In deep-only mode the count
        # is needed UP FRONT to decide whether to run the deep checks; otherwise it is
        # deferred so an already-streamed count is reused with no second scan.
        #
        # The column-exclusion NULL proof rides on EXACTLY the one pass that produces
        # ``target_row_count`` (the up-front count in deep-only mode, else the composite
        # checksum pages, else reconcile's target stream, else the deferred count), so it
        # adds no target pass.
        proof = self._proof_for(table)
        target_row_count: Optional[int] = None
        row_count_match: Optional[bool] = None
        if deep_only_on_count_mismatch:
            target_row_count = self._with_proof_fallback(
                lambda acc: _bounded_target_count(
                    target_connection, table, self._reconcile_page_size,
                    on_page=page, proof=acc, key=target_key,
                ),
                proof,
            )
            row_count_match = source_row_count == target_row_count

        # Fast path: when asked to deep-check only on a count mismatch, a table whose
        # counts agree skips the per-row checksum + reconciliation scans entirely.
        # The result honestly reports those as not-run (None), so a "match" here
        # means "verified by row count" -- exactly the ROW_COUNT contract.
        run_deep = not (deep_only_on_count_mismatch and row_count_match)

        source_is_postgres = _source_is_postgres(source_dialect)
        source_checksum: Optional[str] = None
        target_checksum: Optional[str] = None
        checksum_match: Optional[bool] = None
        checksum_excluded_columns: list[str] = []
        if mode is ValidationMode.CHECKSUM and run_deep:
            # The source key's pages are held to the live count of this snapshot (a
            # composite key's, G140; a one-column key's, G141).
            source_checksum = _source_checksum_for(
                source_dialect, source_connection, table, self._reconcile_page_size,
                on_page=page, from_only=from_only,
                expected_rows=source_row_count if source_count_live else None,
                unread=_unread_rows(source_connection, target_connection, table, page),
            )
            if len(target_key) > 1 and target_row_count is None:
                # The composite target key's checksum pages count their rows and carry
                # the NULL proof: one paged read of the target, not two.
                target_checksum, target_row_count = self._with_proof_fallback(
                    lambda acc: _target_checksum_and_count(
                        target_connection, table, target_key,
                        self._reconcile_page_size, source_is_postgres,
                        on_page=page, proof=acc,
                    ),
                    proof,
                )
                row_count_match = source_row_count == target_row_count
            else:
                target_checksum = _target_checksum(
                    target_connection, table, self._reconcile_page_size,
                    source_is_postgres=source_is_postgres,
                    on_page=page, key=target_key,
                )
            checksum_match = source_checksum == target_checksum
            # Columns the checksum could not value-compare (no byte-identical
            # cross-engine text form): JSON always, and FLOAT/DOUBLE only for a MySQL
            # source (a PostgreSQL source renders BOTH ends with the same to_jsonb
            # expression, so its floats ARE compared), plus some edited target types
            # (validation_sql._checksum_kind). Asked of the renderers via
            # _checksum_omits_column so this list cannot drift from what they omit.
            # Recorded so a MATCH is surfaced as "every column EXCEPT these was
            # value-compared" -- a non-key value diff confined to such a column is
            # invisible to every mode.
            checksum_excluded_columns = [
                column.name
                for column in table.columns
                if _checksum_omits_column(column, source_is_postgres)
            ]

        # Full PK-set reconciliation (the "no mismatched records" check): stream
        # every PK from both sides and merge. Only for a single-column PK of a
        # well-defined cross-engine order (integer, bytes held as a uuid); others fall back to
        # count/checksum (reconcile stays None). Bounded keyset paging -- never a
        # full materialization (Property 7: PK values only). Its target stream is the
        # table's row count only when the target enforces that same key (G138); a
        # re-keyed target is counted by its own key below.
        reconcile_result: Optional[ReconcileResult] = None
        pk_column = reconcilable_pk_column(table)
        reuse_reconcile_count = (
            pk_column is not None
            and target_key == (pk_column,)
            and target_row_count is None
        )
        if reconcile and run_deep and pk_column is not None:
            # A proof failure re-creates BOTH streams: the source re-reads the same
            # consistent snapshot (buffered pages), the target without the proof.
            reconcile_result = self._with_proof_fallback(
                lambda acc: reconcile_pk_streams(
                    pk_column,
                    _iter_source_pks_for(
                        source_dialect, source_connection, table, pk_column,
                        self._reconcile_page_size, on_page=page,
                        from_only=from_only,
                    ),
                    _iter_target_pks(
                        target_connection, table, pk_column,
                        self._reconcile_page_size, on_page=page, proof=acc,
                    ),
                    should_cancel=should_cancel,
                    spell=_bytes_key_text if is_binary_uuid_key(table, pk_column) else str,
                ),
                proof if reuse_reconcile_count else None,
            )

        # Default path: the target count was deferred so it could reuse reconcile's
        # exact keyset-streamed count (no second scan); when reconcile did not run
        # (non-integer PK, reconcile off, CHECKSUM-only) or the target is re-keyed,
        # keyset-page it directly by the target's key -- a single unbounded COUNT(*) is
        # used only for a target table with no primary key.
        if target_row_count is None:
            target_row_count = (
                reconcile_result.target_count
                if reconcile_result is not None and reuse_reconcile_count
                else self._with_proof_fallback(
                    lambda acc: _bounded_target_count(
                        target_connection, table, self._reconcile_page_size,
                        on_page=page, proof=acc, key=target_key,
                    ),
                    proof,
                )
            )
            row_count_match = source_row_count == target_row_count

        proof_fields = self._proof_fields(proof)
        matched = (
            row_count_match
            and (checksum_match is not False)
            and (reconcile_result is None or reconcile_result.consistent)
            and not proof_fields.get("excluded_values_block", False)
        )

        # Dev-only diagnostic: for a table that did NOT match, sample which PKs
        # diverge. Bounded (LIMIT N), mismatched-tables-only, validation-time-only
        # -- never the hot path, never a full scan. Off when sample size is 0.
        row_diff_sample: Optional[RowDiffSample] = None
        if not matched and self._row_diff_sample_size > 0:
            row_diff_sample = _diff_pks(
                source_connection, target_connection, table,
                self._row_diff_sample_size, source_dialect, from_only=from_only,
            )

        return TableValidationResult(
            table=table.name,
            source_row_count=source_row_count,
            target_row_count=target_row_count,
            row_count_match=row_count_match,
            source_checksum=source_checksum,
            target_checksum=target_checksum,
            checksum_match=checksum_match,
            checksum_excluded_columns=checksum_excluded_columns,
            matched=matched,
            row_diff_sample=row_diff_sample,
            reconcile=reconcile_result,
            # Record whether record-level reconciliation COULD run for this table (a
            # single integer PK), independent of whether it actually did. When
            # reconciliation was requested but this is False for every table, a
            # row-count match must not be released as a clean, record-verified pass.
            reconcile_applicable=pk_column is not None,
            deep_checks_skipped=not run_deep,
            **proof_fields,
        )

    @staticmethod
    def _source_row_count(
        source_connection: _SourceConnection,
        table: TableDef,
        watermark: Optional[Watermark],
        source_dialect: SourceDialect,
        page_size: int,
        on_page: Optional[Callable[[], None]] = None,
        from_only: bool = False,
    ) -> int:
        """Return the as-of source row count for ``table``.

        Uses the watermark's recorded snapshot count only when it is exact; the
        Full Load watermark stores approximate (scan-free) estimates to spare the
        source, so validation re-counts the source live (exact) for a correct
        row-count comparison. The exact count therefore runs only at validation
        time, never during the migration itself, and is dispatched per source engine
        (MySQL ``COUNT(*)``; PostgreSQL keyset-bounded like the target).
        """
        exact = _exact_watermark_count(watermark, table.name)
        if exact is not None:
            return exact
        return _source_row_count_live(
            source_dialect, source_connection, table, page_size, on_page=on_page,
            from_only=from_only,
        )

    def _check_orphans(
        self,
        target_connection: Any,
        table: TableDef,
        item: TableValidationResult,
        should_cancel: CancelCheck,
        live_keys: "Mapping[str, tuple[str, ...]]",
    ) -> "tuple[list[OrphanFinding], list[UncheckedForeignKey], TableValidationResult]":
        """Check each preserved foreign key on ``table`` for orphan child rows.

        Returns ``(findings, unchecked, item)``: one :class:`OrphanFinding` per foreign key
        that has at least one orphan on the target (clean keys produce no finding). Each FK
        is counted over the SAME bounded keyset paging the count/checksum use, by the
        child's live target key (the comparison's read, G138), so a large child never runs
        the orphan scan past DSQL's 300s transaction limit.

        Isolated per foreign key (G138): an FK whose parent table is not on Aurora DSQL
        (outside the migrated tables, or missing) cannot be counted and is reported as
        UNCHECKED, which leaves the data verdict alone; any other failure marks only this
        table not matched, with every failed key in its ``orphan_check_error`` (``item``
        comes back updated) -- kept apart from the comparison's ``error`` (G140), so its
        counts and data verdicts stay visible -- and the remaining keys, and the run, go
        on. A stop still stops the run.
        """
        findings: list[OrphanFinding] = []
        unchecked: list[UncheckedForeignKey] = []
        # A PostgreSQL 18 NOT ENFORCED key is not created on Aurora DSQL (G152): the source
        # never checked it, so a row it would refuse is no divergence. Nor is a PERIOD key
        # (G163): its rule is range containment, which an equality count misreads.
        foreign_keys = [fk for fk in table.foreign_keys if fk.created_on_target]
        if not foreign_keys:
            return findings, unchecked, item
        page = self._page_or_stop(should_cancel)
        failures: list[str] = []
        try:
            key = (
                live_keys[table.name]
                if table.name in live_keys
                else read_target_primary_key(target_connection, table.name)
            )
        except ValidationCancelled:
            raise
        except Exception as exc:  # noqa: BLE001 - this table's orphan check only
            return findings, unchecked, _with_orphan_failure(
                item,
                "the table's primary key on Aurora DSQL could not be read "
                f"({_safe_error_message(exc)})",
            )
        for fk in foreign_keys:
            try:
                orphan_count = _target_orphan_count(
                    target_connection, table, fk, self._reconcile_page_size,
                    on_page=page, key=key,
                )
            except ValidationCancelled:
                raise
            except Exception as exc:  # noqa: BLE001 - isolated per foreign key
                if not _target_table_present(target_connection, fk.referenced_table):
                    unchecked.append(
                        UncheckedForeignKey(
                            table=table.name,
                            foreign_key=fk.name,
                            referenced_table=fk.referenced_table,
                        )
                    )
                else:
                    failures.append(
                        f"foreign key {fk.name} -> {fk.referenced_table} "
                        f"({_safe_error_message(exc)})"
                    )
                continue
            if orphan_count > 0:
                findings.append(
                    OrphanFinding(
                        table=table.name,
                        foreign_key=fk.name,
                        referenced_table=fk.referenced_table,
                        orphan_count=orphan_count,
                    )
                )
        if failures:
            item = _with_orphan_failure(item, "; ".join(failures))
        return findings, unchecked, item


def _exact_watermark_count(watermark: Optional[Watermark], table_name: str) -> Optional[int]:
    """The watermark's recorded count of ``table_name`` when it is EXACT, else ``None``.

    ``is not None``, not merely present: an entry can be None for "unknown" (a
    never-analyzed PostgreSQL table). Such a watermark is always approximate, so this is
    unreachable for it today -- but returning None as a count would make the row-count
    comparison silently compare against nothing.
    """
    if (
        watermark is not None
        and not watermark.row_counts_approximate
        and watermark.table_row_counts.get(table_name) is not None
    ):
        return watermark.table_row_counts[table_name]
    return None


def _target_table_present(connection: Any, table_name: str) -> bool:
    """Is ``table_name`` on the target? One catalog read; ``True`` when it cannot be told."""
    try:
        exists, _facts = read_overlay_column_facts(connection, table_name, [])
    except Exception:  # noqa: BLE001 - unknown: the orphan check's own failure stands
        return True
    return bool(exists)


def _with_orphan_failure(
    item: TableValidationResult, message: str
) -> TableValidationResult:
    """``item`` marked not matched by its orphan check's failure, which is recorded in
    ``orphan_check_error`` -- never in ``error`` (G140): the comparison finished, so its
    counts, its row-count / CHECKSUM verdicts and its own error (if any) stay as they were,
    and a real mismatch is still shown as one. ``message`` names what could not be counted
    ("foreign key <fk> -> <parent> (<why>)", one per key, or the unreadable primary key)."""
    return item.model_copy(update={"matched": False, "orphan_check_error": message})


def format_binlog_coordinate(
    file_name: Optional[str], position: Optional[int]
) -> Optional[str]:
    """Render a binlog coordinate as ``file:position``, or ``None`` if incomplete.

    Both halves are required: a file without a position cannot be compared, and a
    position without a file is meaningless (positions restart per file).
    """
    if not file_name or position is None:
        return None
    return f"{file_name}:{position}"


def binlog_advanced(
    watermark_file: Optional[str],
    watermark_position: Optional[int],
    current_file: Optional[str],
    current_position: Optional[int],
) -> Optional[bool]:
    """Whether the source advanced, comparing binlog coordinates. Pure.

    Returns ``None`` when either coordinate is incomplete (undeterminable).

    Only EQUALITY is needed, not ordering, which keeps this correct without having to
    reason about rotation: the position restarts at the top of each new binlog file,
    so a later file can hold a SMALLER position and any "is it greater" comparison of
    the raw values would be wrong. So: same file -> the position must be identical to
    count as unchanged; different file -> the log rotated (or was reset), which only
    happens if the server kept writing. Either way an inequality means the source did
    not stand still, which is exactly the question being asked. A coordinate that
    moved backwards (restored/rebuilt source, ``RESET MASTER``) therefore also reads
    as drift -- correctly, since it is certainly not "unchanged since the snapshot".
    """
    if not watermark_file or watermark_position is None:
        return None
    if not current_file or current_position is None:
        return None
    if watermark_file == current_file:
        return current_position != watermark_position
    # Different files -> the log rotated (or was reset), which means writes happened.
    return True


def _with_quarantine_counts(
    report: ValidationReport, quarantined_by_table: Optional[Mapping[str, int]]
) -> ValidationReport:
    """Attach per-table permanently-dropped row counts to a finished report.

    Applied once at the end of :meth:`Validator.validate` (both the serial and parallel
    paths) rather than threaded through every comparison layer: the counts come from the
    migration job, not from comparing the databases, so they are metadata ABOUT the run
    rather than an input to it. Keeping them out of the comparison also keeps
    ``_compare_table`` a pure source-vs-target function.

    Deliberately does NOT touch ``matched`` or the report's own verdict: the rows really
    are missing from the target, so a table that dropped rows must keep failing. This
    only records WHY, so the UI can separate an expected gap from unexplained loss --
    the operator previously had to reconstruct that by hand from the error log.

    Returns the report unchanged when there are no counts to attach.
    """
    if not quarantined_by_table:
        return report
    updated = [
        item.model_copy(
            update={"rows_quarantined": quarantined_by_table.get(item.table, 0) or 0}
        )
        for item in report.items
    ]
    return report.model_copy(update={"items": updated})


def with_migration_excluded_columns(
    report: ValidationReport,
    excluded_by_table: Optional[Mapping[str, "Iterable[str]"]],
) -> ValidationReport:
    """Record the operator's migration-excluded columns on a finished report.

    Stamped on afterwards for the same reason as :func:`_with_quarantine_counts`: the
    exclusion is metadata ABOUT the run (the operator ticked it on the Data Migration
    step), not an input to comparing the two databases, and ``_compare_table`` cannot
    see it -- ``run_validation`` strips those columns from the ``TableDef`` before the
    Validator ever runs, precisely so a column with no target data cannot produce a
    false mismatch.

    Without this the report's only omission disclosure is
    ``checksum_excluded_columns``, computed from the ALREADY-stripped column list, so an
    excluded column was neither compared NOR listed -- the report printed "Data
    identical: yes (N/N tables matched)" with no trace that a column holds no data on
    the target. Deliberately does NOT touch ``matched``: skipping the column is correct,
    only the silence was wrong.

    Returns the report unchanged when nothing was excluded.
    """
    if not excluded_by_table:
        return report
    updated = [
        item.model_copy(
            update={
                "migration_excluded_columns": sorted(
                    excluded_by_table.get(item.table) or ()
                )
            }
        )
        for item in report.items
    ]
    return report.model_copy(update={"items": updated})


def with_null_proof_metadata(
    report: ValidationReport,
    *,
    absent: Optional[Mapping[str, "Iterable[str]"]] = None,
    unknown: "Iterable[str]" = (),
) -> ValidationReport:
    """Stamp what the live catalog read found BEFORE the comparison onto a report.

    ``absent``: excluded columns not on the Aurora DSQL table (never named in any SQL,
    nothing was written there). ``unknown``: tables whose catalog could not be read, so
    their excluded columns were not proven -- "not determined" (catalog_unreadable)
    unless the comparison already recorded a proof state. Never touches ``matched``.
    """
    absent = {t: sorted(c) for t, c in (absent or {}).items() if c}
    unknown = set(unknown)
    if not absent and not unknown:
        return report
    updated = []
    for item in report.items:
        update: dict = {}
        if item.table in absent:
            update["proof_absent_columns"] = absent[item.table]
        if item.table in unknown and item.proof_state is None:
            update["proof_state"] = "not_determined"
            update["proof_reason"] = "catalog_unreadable"
        updated.append(item.model_copy(update=update) if update else item)
    return report.model_copy(update={"items": updated})


def _build_drift(
    watermark: Optional[Watermark],
    current_gtid: Optional[str],
    current_binlog_file: Optional[str] = None,
    current_binlog_position: Optional[int] = None,
    *,
    source_is_postgres: bool = False,
) -> Optional[DriftReport]:
    """Build a drift report from the watermark and the source's current position.

    Returns ``None`` when no watermark was supplied (drift is undefined without a
    consistency point). GTID is preferred when BOTH sides have one; otherwise this
    falls back to comparing binlog ``file:position`` (Requirement 6.5 / Property 11).

    The fallback is the normal path on the primary supported source: RDS MySQL 8.0
    cannot enable GTID, so a GTID-only comparison reported "could not be determined"
    on every single run -- the section could never say anything. The watermark already
    captures file:pos (``SHOW MASTER STATUS`` returns it alongside the GTID, and CDC
    already resumes from it), so the coordinate needed to answer the question was
    being collected and then ignored.
    """
    if watermark is None:
        return None
    watermark_gtid = watermark.gtid_executed
    watermark_binlog = format_binlog_coordinate(
        watermark.binlog_file, watermark.binlog_position
    )
    current_binlog = format_binlog_coordinate(
        current_binlog_file, current_binlog_position
    )

    if watermark_gtid is not None and current_gtid is not None:
        drifted = watermark_gtid != current_gtid
        return DriftReport(
            watermark_gtid=watermark_gtid,
            current_gtid=current_gtid,
            drifted=drifted,
            detail=(
                "Source advanced since the snapshot (GTID changed)."
                if drifted
                else "No source changes since the snapshot."
            ),
            basis="gtid",
            watermark_binlog=watermark_binlog,
            current_binlog=current_binlog,
        )

    advanced = binlog_advanced(
        watermark.binlog_file,
        watermark.binlog_position,
        current_binlog_file,
        current_binlog_position,
    )
    if advanced is not None:
        return DriftReport(
            watermark_gtid=watermark_gtid,
            current_gtid=current_gtid,
            drifted=advanced,
            detail=(
                "Source advanced since the snapshot (binlog position moved from "
                f"{watermark_binlog} to {current_binlog})."
                if advanced
                else "No source changes since the snapshot (binlog position "
                f"unchanged at {watermark_binlog})."
            ),
            basis="binlog",
            watermark_binlog=watermark_binlog,
            current_binlog=current_binlog,
        )

    return DriftReport(
        watermark_gtid=watermark_gtid,
        current_gtid=current_gtid,
        drifted=False,
        # Nothing was comparable, so `drifted=False` is a default, not a verdict.
        determinable=False,
        # ``source_is_postgres`` only words the undeterminable case. The summary line was
        # made engine-neutral earlier, but THIS is the text a PostgreSQL operator reads on
        # the sign-off report and in the screen's technical detail -- and it explained the
        # verdict with two coordinates their database does not have, so it read as a
        # malfunction rather than a deliberate abstention.
        detail=(
            (
                "A PostgreSQL source has no GTID or binlog position, and drift by WAL LSN "
                "is deliberately not computed: an idle PostgreSQL source advances its LSN "
                "on its own (autovacuum, checkpoints, logical-decoding bookkeeping), so "
                "that comparison would report drift on a source nobody wrote to. Freeze "
                "writes before cut over and confirm quiescence on the source."
            )
            if source_is_postgres
            else (
                "Neither a GTID nor a binlog position was available on both sides, so "
                "drift since the snapshot could not be determined."
            )
        ),
        basis="",
        watermark_binlog=watermark_binlog,
        current_binlog=current_binlog,
    )


# PostgreSQL source errors that Full Load retries, but that stop only the statement: 57014
# (canceled, for example by the server's statement_timeout) and 53400 (a configured limit,
# for example temp_file_limit). The session goes on, and a new one meets the same limit.
_SOURCE_STATEMENT_STOPPED_SQLSTATES = frozenset({"57014", "53400"})


def _lost_end(exc: BaseException, source_dialect: SourceDialect) -> Optional[str]:
    """The end of the run whose connection ``exc`` lost, or ``None`` for any other error. The
    source is read through SQLAlchemy, which wraps the driver's error; the target is not."""
    if isinstance(exc, SQLAlchemyError):
        lost = source_dialect.is_transient_error(exc) and not any(
            getattr(candidate, "sqlstate", None) in _SOURCE_STATEMENT_STOPPED_SQLSTATES
            for candidate in error_candidates(exc)
        )
        return f"the source {source_dialect.engine_display_name}" if lost else None
    return _TARGET_END if _is_dropped_connection(exc) else None


def _safe_error_message(exc: BaseException) -> str:
    """Render a per-table comparison failure as a short, log-safe message.

    Keeps only the exception type and its message text (the first line), so a
    table whose comparison failed is explained ("relation does not exist",
    "connection reset") without leaking a multi-line driver dump or any row
    values / credentials into the report (Property 7).
    """
    detail = driver_message(exc).splitlines()[0].strip()
    name = type(exc).__name__
    return name if detail == name else f"{name}: {detail}"


# ---------------------------------------------------------------------------
# Report rendering / export
# ---------------------------------------------------------------------------


def _render_table_line(item: TableValidationResult) -> str:
    """Render one per-table validation result as a readable text line."""
    # A table that could not be compared at all is reported as an error line.
    if item.error is not None:
        return f"- {item.table}: ERROR -- {item.error} [ERROR]"

    # G141: a table not matched only because its orphan check could not run is no data
    # MISMATCH (its counts and checksum say so beside it).
    verdict = (
        "MATCH" if item.matched
        else "NOT MATCHED" if item.orphan_check_only
        else "MISMATCH"
    )
    parts = [
        f"- {item.table}: source={item.source_row_count} "
        f"target={item.target_row_count} "
        f"(row count {'match' if item.row_count_match else 'MISMATCH'})"
    ]
    if item.checksum_match is not None:
        parts.append(
            f"checksum {'match' if item.checksum_match else 'MISMATCH'}"
        )
    reconcile = item.reconcile
    if reconcile is not None:
        parts.append(
            f"records {'consistent' if reconcile.consistent else 'INCONSISTENT'} "
            f"(missing={reconcile.missing_on_target}, extra={reconcile.extra_on_target})"
        )
    proof = _proof_line(item)
    if proof:
        parts.append(proof)
    if item.orphan_check_error:
        # G140: the reason this table is not matched although its data may be (listed
        # under the orphan check below).
        parts.append("orphan check could not run")
    parts.append(f"[{verdict}]")
    line = ", ".join(parts)

    # Name the diverging PKs from the full reconciliation (PK values only --
    # never row values, Property 7): missing on target (lost / not-yet-replicated
    # rows) and extra on target (a source delete CDC has not applied).
    if reconcile is not None and not reconcile.consistent:
        sub = [line]
        if reconcile.missing_sample:
            sub.append(f"    missing on target (pk={reconcile.pk_column}): "
                       f"{reconcile.missing_sample}")
        if reconcile.extra_sample:
            sub.append(f"    extra on target (pk={reconcile.pk_column}): "
                       f"{reconcile.extra_sample}")
        if reconcile.sample_truncated:
            sub.append("    (sample truncated -- more diverging PKs exist)")
        line = "\n".join(sub)

    # Dev row-diff sample (only present when enabled and the table mismatched):
    # name the diverging PKs (PK + checksum tokens only -- never row values).
    sample = item.row_diff_sample
    if sample is not None:
        sub = [line, f"  diff sample (pk={sample.pk_column}, top-{sample.sample_size}):"]
        if not sample.findings:
            sub.append("    (no divergence within the sampled PK window)")
        for f in sample.findings:
            toks = []
            if f.source_checksum is not None:
                toks.append(f"src={f.source_checksum}")
            if f.target_checksum is not None:
                toks.append(f"tgt={f.target_checksum}")
            tok_str = f" [{' '.join(toks)}]" if toks else ""
            sub.append(f"    {f.pk} {f.kind.value}{tok_str}")
        if sample.truncated:
            sub.append("    (sample truncated -- more divergences may exist beyond the window)")
        return "\n".join(sub)
    return line


_PROOF_REASON_TEXT = {
    "query_error": "the count with the NULL check failed; the row count was taken without it",
    "catalog_unreadable": "the Aurora DSQL catalog could not be read",
    "table_error": "the table could not be compared",
    "incomplete": "the target pass did not cover every row",
}


def proof_reason_text(reason: Optional[str]) -> str:
    """Why a NULL proof is not determined, in words (never "stopped": a stop discards the run)."""
    return _PROOF_REASON_TEXT.get(reason or "", "unknown reason")


def _proof_line(item: TableValidationResult) -> str:
    """The per-table NULL-proof clause of the text report ('' without proof columns)."""
    if item.proof_state == "not_determined":
        return f"excluded proof: not determined ({proof_reason_text(item.proof_reason)})"
    if item.proof_state != "complete":
        return ""
    values = {c: n for c, n in item.excluded_nonnull_counts.items() if n}
    if values:
        return "excluded VALUES: " + ", ".join(f"{c}={n}" for c, n in sorted(values.items()))
    if item.excluded_nonnull_counts:
        return "excluded NULL: proven"
    return ""


def _render_drift_lines(drift: Optional[DriftReport]) -> list[str]:
    """Render the drift-since-watermark section as readable text lines.

    ``drifted`` is only meaningful when a coordinate was actually comparable. With no
    basis it defaults to ``False``, which this section used to print as the flat
    "Drifted: no" -- an unconditional all-clear on the one line an operator reads to
    confirm a pre-cut-over write freeze held. That is the state of EVERY PostgreSQL-source
    run (the MySQL GTID/binlog probes are deliberately skipped there: they would break
    the shared snapshot), so the strongest claim in the section was also the one with no
    evidence behind it. Determinability is :func:`~dsql_migrator.core.models.
    drift_is_determinable`, the rule the UI's ``format_drift`` uses, and the GTID rows are
    dropped when they carry nothing.
    """
    if drift is None:
        return [
            "Drift since snapshot: not available "
            "(validation ran without a watermark)."
        ]
    if not drift_is_determinable(drift):
        return [
            "Drift since snapshot:",
            "- Drifted: could not be determined (no comparable source coordinate)",
            f"- {drift.detail}",
        ]
    return [
        "Drift since snapshot:",
        f"- Watermark GTID: {drift.watermark_gtid or 'unavailable'}",
        f"- Current source GTID: {drift.current_gtid or 'unavailable'}",
        f"- Drifted: {'yes' if drift.drifted else 'no'}",
        f"- {drift.detail}",
    ]


def _render_proof_lines(report: ValidationReport) -> list[str]:
    """The NULL-proof sub-lines under the excluded-columns line of the text report."""
    proven: list[str] = []
    values: list[str] = []
    undetermined: list[str] = []
    legacy: list[str] = []
    legacy_null: list[str] = []
    absent: list[str] = []
    for item in report.items:
        if item.proof_state == "complete":
            found = {c: n for c, n in item.excluded_nonnull_counts.items() if n}
            if found:
                values.append(
                    f"{item.table} (" + ", ".join(
                        f"{c}: {n} rows" for c, n in sorted(found.items())
                    ) + ")"
                )
            elif item.excluded_nonnull_counts:
                proven.append(f"{item.table} ({', '.join(sorted(item.excluded_nonnull_counts))})")
            # Omit-only: a non-NULL count means the rows took the target DEFAULT; a 0
            # count means the column is NULL in every row (nothing to convert).
            kept = {c: n for c, n in item.legacy_nonnull_counts.items() if n}
            if kept:
                legacy.append(
                    f"{item.table} (" + ", ".join(
                        f"{c}: {n} non-NULL" for c, n in sorted(kept.items())
                    ) + ")"
                )
            null_legacy = sorted(c for c, n in item.legacy_nonnull_counts.items() if not n)
            if null_legacy:
                legacy_null.append(f"{item.table} ({', '.join(null_legacy)})")
        elif item.proof_state == "not_determined":
            undetermined.append(f"{item.table} ({proof_reason_text(item.proof_reason)})")
        if item.proof_absent_columns:
            absent.append(f"{item.table} ({', '.join(item.proof_absent_columns)})")
    lines = []
    if proven:
        lines.append(f"  - NULL in every row (proven): {'; '.join(proven)}")
    if values:
        lines.append(f"  - HOLD VALUES (expected NULL): {'; '.join(values)}")
    if undetermined:
        lines.append(f"  - NULL proof not determined: {'; '.join(undetermined)}")
    if legacy:
        lines.append(
            "  - Excluded omit-only (rows hold the target DEFAULT, not NULL): "
            f"{'; '.join(legacy)}"
        )
    if legacy_null:
        lines.append(f"  - Excluded omit-only, NULL in every row: {'; '.join(legacy_null)}")
    if absent:
        lines.append(
            f"  - Not on the Aurora DSQL table (nothing written): {'; '.join(absent)}"
        )
    return lines


def render_text_report(report: ValidationReport) -> str:
    """Render a :class:`ValidationReport` as a human-readable text summary.

    Includes the overall match verdict, the as-of snapshot timestamp, the
    per-table comparison, any orphan findings, and the drift-since-watermark
    section (Requirements 6.4, 6.5).
    """
    lines = ["Validation Report", "=================", ""]
    lines.append(f"Mode: {report.mode.value}")
    lines.append(f"Overall: {'MATCH' if report.is_match else 'MISMATCH'}")
    as_of = (
        report.snapshot_timestamp.isoformat()
        if report.snapshot_timestamp is not None
        else "live source (no watermark)"
    )
    lines.append(f"As-of (snapshot): {as_of}")
    lines.append("")

    # Cut-over readiness: the three checks summarized up front.
    errored = [item for item in report.items if item.error is not None]
    reconciled = [item for item in report.items if item.reconcile is not None]
    inconsistent = [item for item in reconciled if not item.reconcile.consistent]  # type: ignore[union-attr]
    lines.append("Cut-over readiness:")
    # The data-match LABEL is mode-aware: ROW_COUNT mode never reads non-PK column
    # VALUES, so "Data identical" would overstate what was verified -- it is "Row counts
    # match". Only CHECKSUM mode value-compares, so only it earns "Data identical". (The
    # NiceGUI readiness panel already draws this distinction; the downloadable text report
    # used to print "Data identical" unconditionally.)
    is_checksum = report.mode is ValidationMode.CHECKSUM
    match_label = "Data identical" if is_checksum else "Row counts match"
    # G141: a table not matched only because its orphan check could not run counts with the
    # data that matched (the Orphan check line below says why it is not matched), as on the
    # Validation step's readiness panel. Orphan rows have their own line too.
    matched_count = sum(1 for i in report.items if i.matched)
    orphan_only = sum(1 for i in report.items if i.orphan_check_only)
    data_ok = matched_count + orphan_only == len(report.items)
    lines.append(
        f"- {match_label}: {'yes' if data_ok else 'NO'} "
        f"({matched_count}/{len(report.items)} tables matched"
        + (
            f"; the comparison of {orphan_only} more matched, but the orphan check could not "
            "run"
            if orphan_only
            else ""
        )
        + ")"
    )
    # Honesty caveat (Property 9): some columns have no byte-identical cross-engine form,
    # so the CHECKSUM omits them -- a difference confined to such a NON-KEY column is
    # invisible to every mode. Surface them so "Data identical: yes" is read as "every
    # column EXCEPT these", not "every column verified". The set is engine-dependent (see
    # _checksum_omits_column), so the line names the COLUMNS and not a type list.
    excluded_by_table = {
        item.table: item.checksum_excluded_columns
        for item in report.items
        if item.checksum_excluded_columns
    }
    if excluded_by_table:
        detail = "; ".join(
            f"{table} ({', '.join(cols)})" for table, cols in excluded_by_table.items()
        )
        lines.append(
            "- Columns NOT value-compared (no byte-identical cross-engine form, "
            f"a non-key value diff there is undetected): {detail}"
        )
    # The operator's own exclusions: a permanent data gap, not a rendering limit, so it
    # is stated in EVERY mode and worded as "holds no data" rather than "not compared".
    # Without it a reader of this report -- the pre-cut-over sign-off artifact -- cannot
    # tell that a column was deliberately left behind.
    migration_excluded = {
        item.table: item.migration_excluded_columns
        for item in report.items
        if item.migration_excluded_columns
    }
    if migration_excluded:
        detail = "; ".join(
            f"{table} ({', '.join(cols)})"
            for table, cols in migration_excluded.items()
        )
        lines.append(
            "- Columns EXCLUDED from the migration (not written by the tool, so not "
            f"value-compared): {detail}"
        )
        lines.extend(_render_proof_lines(report))
    # Tables that reconciliation was REQUESTED for but could not cover (composite /
    # non-integer PK, not errored, not fast-sweep-skipped): compared by count/checksum
    # only. Computed INLINE here -- core must not import the UI's ``reconcile_skipped_
    # tables`` helper (that would invert the ui->core dependency); this mirrors its logic.
    reconcile_requested = report.reconcile_requested or bool(reconciled)
    reconcile_skipped = (
        [
            item.table
            for item in report.items
            if item.reconcile is None
            and item.error is None
            and not item.deep_checks_skipped
        ]
        if reconcile_requested
        else []
    )
    compared_by = "count and checksum" if is_checksum else "row count only"
    if reconciled:
        total_missing = sum(i.reconcile.missing_on_target for i in reconciled)  # type: ignore[union-attr]
        total_extra = sum(i.reconcile.extra_on_target for i in reconciled)  # type: ignore[union-attr]
        lines.append(
            f"- No missing or extra records: {'yes' if not inconsistent else 'NO'} "
            f"({total_missing} missing on target, {total_extra} extra on target)"
        )
        # Footnote the composite/non-integer-PK tables that ran but were NOT reconciled,
        # so "no missing or extra records" is not read as covering every table.
        if reconcile_skipped:
            lines.append(
                f"    note: {len(reconcile_skipped)} table(s) not record-reconciled "
                f"(composite/non-integer primary key), compared by {compared_by}: "
                f"{', '.join(reconcile_skipped)}"
            )
    elif reconcile_requested:
        # Reconciliation was requested but NO table was eligible (every PK is
        # composite/non-integer). A row-count/checksum match does NOT prove the record
        # sets match, so this must not read as a clean pass.
        lines.append(
            "- No missing or extra records: NOT verified -- record-level "
            "reconciliation was requested but could not run for any table "
            "(no single integer primary key); tables compared by "
            f"{compared_by}: {', '.join(reconcile_skipped)}"
        )
    else:
        lines.append(
            "- No missing or extra records: not checked (reconciliation off)"
        )
    lines.append(
        f"- No table errors: {'yes' if not errored else 'NO'} "
        f"({len(errored)} table(s) errored)"
    )
    if report.orphan_findings:
        lines.append(
            f"- No orphan rows: NO ({len(report.orphan_findings)} foreign key(s) with orphan "
            "rows, listed below)"
        )
    lines.append("")

    lines.append(f"Tables ({len(report.items)}):")
    if report.items:
        lines.extend(_render_table_line(item) for item in report.items)
    else:
        lines.append("- (no tables compared)")
    lines.append("")

    unchecked = report.orphan_unchecked if report.orphan_check_performed else []
    failed = (
        [item for item in report.items if item.orphan_check_error]
        if report.orphan_check_performed
        else []
    )
    notes = []
    if failed:
        notes.append(f"could not run for {len(failed)} table(s), so they are not matched")
    if unchecked:
        notes.append(
            f"{len(unchecked)} foreign key(s) not checked: their parent table is not "
            "on Aurora DSQL"
        )
    lines.append(
        f"Orphan check: {'performed' if report.orphan_check_performed else 'skipped'}"
        + (f" ({'; '.join(notes)})" if notes else "")
    )
    lines.extend(
        f"- could not run: {item.table}: {item.orphan_check_error}" for item in failed
    )
    lines.extend(
        f"- not checked: {fk.table}.{fk.foreign_key} -> {fk.referenced_table}"
        for fk in unchecked
    )
    if report.orphan_findings:
        lines.append(f"Orphan findings ({len(report.orphan_findings)}):")
        lines.extend(
            f"- {finding.table}.{finding.foreign_key} -> "
            f"{finding.referenced_table}: {finding.orphan_count} orphan(s)"
            for finding in report.orphan_findings
        )
    else:
        lines.append("Orphan findings: none")
    lines.append("")

    lines.extend(_render_drift_lines(report.drift))
    return "\n".join(lines)


def export_report(report: ValidationReport, fmt: str = "json") -> str:
    """Export a validation report as ``"json"`` or ``"text"``.

    JSON is produced from the Pydantic model (machine-readable, downloadable);
    text is a readable summary. Raises ``ValueError`` for unknown formats.
    """
    normalized = fmt.lower()
    if normalized == "json":
        return report.model_dump_json(indent=2)
    if normalized == "text":
        return render_text_report(report)
    raise ValueError(f"unsupported report format: {fmt!r} (use 'json' or 'text')")


__all__ = [
    "Validator",
    "ValidationCancelled",
    "PagedReadError",
    "KEYLESS_TABLE_LIMIT_HINT",
    "target_orphan_count_composite",
    "target_orphan_count_keyset",
    "CancelCheck",
    "SourceEngineFactory",
    "TargetConnectionFactory",
    "build_mysql_checksum_sql",
    "build_pg_checksum_sql",
    "build_mysql_pk_token_sql",
    "build_pg_pk_token_sql",
    "build_mysql_pk_first_page_sql",
    "build_mysql_pk_next_page_sql",
    "build_pg_pk_first_page_sql",
    "build_pg_pk_next_page_sql",
    "build_mysql_page_checksum_first_sql",
    "build_mysql_page_checksum_next_sql",
    "build_pg_page_checksum_first_sql",
    "build_pg_page_checksum_next_sql",
    "build_orphan_count_sql",
    "integer_pk_column",
    "reconcile_pk_streams",
    "render_text_report",
    "export_report",
]
