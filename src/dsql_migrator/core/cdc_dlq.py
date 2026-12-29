# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Parse MSK Connect sink dead-letter (DLQ) log lines into error records.

The custom DSQL sink (``connectors/dsql-sink``) logs each permanently-rejected
record to the connector's CloudWatch worker log group as one of::

    Quarantined record to DLQ (topic=<t>, partition=<p>, offset=<o>): <reason>
    Dropping unapplicable record (no DLQ configured) topic=<t>, partition=<p>, offset=<o>: <reason>

This module turns those lines into credential-free
:class:`~dsql_migrator.core.cdc.CdcConnectorError` records (affected table from
the topic, the failure reason, the Kafka offset, and an optional SQLSTATE). On a
DSQL apply failure the sink appends the rendered SQL **template** to the reason
(``... | sql: INSERT INTO ... VALUES (?, ?) ON CONFLICT ...``): column names with
``?`` placeholders only, so it still carries **no row values and no credentials**
(Property 7) -- there is also no *source* SQL since CDC is row-based.

The reason may also carry the failed row's **primary key** (``... | pk: id=14``)
so an engineer can locate the exact source row to fix (a quarantined event is
never retried automatically -- see ``DsqlSinkTask``). PK **column names** are
always included; PK **values** only for surrogate keys (integer / UUID). A natural
key value that may be sensitive (e.g. an email or account-number PK) is withheld
(``email=<withheld>``), so this still carries no arbitrary row values (Property 7).

The result feeds the single downloadable error log and the UI's DLQ depth /
per-table "Quarantined" surface.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Mapping, Optional

from dsql_migrator.core.cdc import (
    CDC_DEFAULT_TOPIC_PREFIX,
    CdcConnectorError,
    SchemaDriftKind,
    classify_schema_drift,
)
from dsql_migrator.core.models import CdcDlqLedgerEntry
from dsql_migrator.core.value_range import UNFIT_VALUE_SQLSTATES, unfit_columns_from_reason

# One regex handles both the "Quarantined record to DLQ (...)" and the
# "Dropping unapplicable record (...) ..." forms: the ``)`` before the colon is
# optional so both shapes match. ``topic`` stops at the first comma/space/paren.
_DLQ_LINE = re.compile(
    r"(?:Quarantined record to DLQ|Dropping unapplicable record)"
    r".*?topic=(?P<topic>[^,\s)]+)"
    r".*?partition=(?P<partition>\d+)"
    r".*?offset=(?P<offset>\d+)\)?:\s*(?P<reason>.*)",
    re.IGNORECASE | re.DOTALL,
)
# Extract a SQLSTATE-like code (e.g. "sqlstate=42804") when the sink included it.
_SQLSTATE = re.compile(r"sqlstate[=:\s]+(?P<state>[0-9A-Za-z]{5})", re.IGNORECASE)

# The failed row's PRIMARY KEY, which the sink appends as " | pk: id=1". It was left buried
# in the message text, so an operator had to regex the tool's own JSON to get it. Stops at the
# next " | " section (the sink may append " | op: ..." and " | sql: ...") and at the log4j
# suffix below, so it never swallows either.
_PK = re.compile(r"\|\s*pk:\s*(?P<pk>.+?)(?=\s*\||\s*\([\w.$]+:\d+\)\s*$|$)")

# The DML operation the sink now tags (plugin v43): " | op: d", " | op: c/r", " | op: u",
# " | op: d (tombstone)". THE field that decides the recovery, because CDC replicates state: a
# quarantined INSERT or UPDATE converges by re-reading the source's current row, while a
# quarantined DELETE cannot -- the row is gone from the source, so no source query can reveal
# that the target still holds it. Absent on a record produced by an older sink, in which case
# it stays None rather than being guessed.
_OP = re.compile(r"\|\s*op:\s*(?P<op>[a-z](?:/[a-z])?)(?P<tombstone>\s*\(tombstone\))?")

# log4j's own "(logger:line)" tail. The MSK Connect worker's layout is AWS-managed and appends
# %c:%L to every line, so "(dev.dsqlmigrator.connect.DsqlSinkTask:759)" was landing inside the
# operator-facing message. It cannot be turned off at the source; strip it here.
_LOG4J_TAIL = re.compile(r"\s*\([\w.$]+:\d+\)\s*$")

# A STABLE code for a value over Aurora DSQL's 1 MiB per-value limit, so the UI can branch on
# the error CLASS instead of matching prose. It is the most common quarantine in practice and
# the one with a specific remedy, and a record reaches it two ways:
#   * the sink's pre-write size guard refused it (a bytea value since plugin v56; also a text
#     value before): a DataException, so no server error and no SQLSTATE (asserted in
#     tests/test_cdc_dlq as intended behaviour);
#   * Aurora DSQL refused it (a json / jsonb value with every sink version, and since plugin
#     v56 a text value too): SQLSTATE 54000 with "datatype limit greater than 1048576 bytes not
#     supported for <type>" (live-measured for text, json, jsonb and bytea), which names the
#     TYPE, never the column. The record keeps "sqlstate=54000" and Aurora DSQL's message in its
#     text; only its CLASS is this code. Any other 54000 (the transaction, row or key size,
#     varchar's 65535-byte limit) stays 54000.
# Deliberately NOT a 5-character SQLSTATE shape: classify_schema_drift() keys the
# source-schema-drift banner off error_code, and a synthetic code must never be mistaken for
# one of the SQLSTATEs it maps.
OVERSIZED_VALUE_CODE = "OVERSIZED_VALUE"
_OVERSIZED = re.compile(r"exceeds DSQL's\s+\d+-byte limit", re.IGNORECASE)
_VALUE_LIMIT_SQLSTATE = "54000"
_DSQL_VALUE_LIMIT = re.compile(
    r"datatype limit greater than 1048576 bytes not supported for \w+", re.IGNORECASE
)

# The same shape for a source TRUNCATE: the sink refuses it before sending anything to DSQL, so
# there is no server error and therefore no SQLSTATE. Unlike OVERSIZED_VALUE this code IS mapped
# by classify_schema_drift (to SchemaDriftKind.SOURCE_TRUNCATE) -- a truncate leaves the target
# holding rows the source no longer has, which nothing else surfaces at CDC time: one dead
# letter per truncated table is far below the DLQ badge's 50-record warn threshold, so without
# the drift banner the operator would not learn of it until Validation. Anchored on the sink's
# exact leading phrase (DebeziumEvents.truncateNotApplicable) and only consulted when no
# SQLSTATE was reported, so it can never reclassify a real server rejection.
SOURCE_TRUNCATE_CODE = "SOURCE_TRUNCATE"
_SOURCE_TRUNCATE = re.compile(r"Cannot apply a source TRUNCATE", re.IGNORECASE)

# The same shape for the sink's value-fit guard (ValueFit, plugin v51+): it refuses, before
# sending anything to DSQL, a number its Aurora DSQL column would ACCEPT and silently change (a
# number other than 0/1 for a boolean, more decimal places than numeric(p,s) keeps, a fraction
# for an integer column), and bytes for a uuid that are not 16. No server error, so no
# SQLSTATE. Mapped by classify_schema_drift (to SchemaDriftKind.VALUE_DOES_NOT_FIT) because
# those values used to land changed with no signal at all. Anchored on the sink's exact leading phrase (ValueFit.REASON_PREFIX) and only
# consulted when no SQLSTATE was reported, so it can never reclassify a real server rejection.
# Aurora DSQL's own 22001 / 22003 (a value its column REJECTS: too long, out of range) share
# the kind -- the same cause and recreate remedy -- but keep their real SQLSTATE as the code;
# ValueFit leaves numeric overflow to DSQL, so one record never carries both.
VALUE_DOES_NOT_FIT_CODE = "VALUE_DOES_NOT_FIT"
_VALUE_DOES_NOT_FIT = re.compile(r"Value does not fit target column '", re.IGNORECASE)
# The column and its Aurora DSQL type, which the reason names (never the value).
_VALUE_FIT_COLUMN = re.compile(
    r"Value does not fit target column '(?P<column>[^']+)' of type (?P<type>[^:]+):"
)

# The reason may carry the sink's rendered SQL TEMPLATE (column names + `?`
# placeholders, never values), so allow a longer message than a bare error string
# while still bounding it so a pathological line can't bloat the error log.
_MAX_MESSAGE_LEN = 2000


# The offending column, which the sink names verbatim: "Value for column 'content' exceeds
# DSQL's 1048576-byte limit" -- its guard's reason, and since plugin v56 the note it adds to
# Aurora DSQL's own 54000 when exactly one value of the row can be the one refused. This is
# BETTER evidence than the Full Load has for the same recovery -- there, the driver message
# names the TYPE and not the column, so the picker has to infer candidates from a type token
# (see preselect_lob_columns_for_reason). Here the column is stated, so the exclusion picker can
# pre-tick exactly the right one; a 54000 that names none (an older sink, or several
# candidates) pre-ticks nothing.
_OVERSIZED_COLUMN = re.compile(r"Value for column '(?P<column>[^']+)'", re.IGNORECASE)


def oversized_column_from_reason(message: Optional[str]) -> Optional[str]:
    """Return the column a quarantine reason blames for exceeding the per-value limit. Pure.

    ``None`` when the message is not an oversized-value quarantine (or a future sink wording
    stops naming the column), so the caller falls back to making the operator choose rather
    than pre-ticking a guess.
    """
    if not message:
        return None
    match = _OVERSIZED_COLUMN.search(message)
    return match.group("column") if match else None


def value_fit_column_from_reason(message: Optional[str]) -> Optional[str]:
    """``"<column> <type>"`` a value-fit refusal names (e.g. ``"amount numeric(10,2)"``). Pure.

    ``None`` when the message is not a value-fit refusal (or a future sink wording stops
    naming the column), so the banner simply lists no column rather than a guess.
    """
    if not message:
        return None
    match = _VALUE_FIT_COLUMN.search(message)
    if match is None:
        return None
    return f"{match.group('column')} {match.group('type').strip()}"


def value_fit_columns_from_reason(message: Optional[str]) -> "tuple[str, ...]":
    """Every ``"<column> <type>"`` a value-does-not-fit dead letter names, in order. Pure.

    The sink's own refusal names one (:func:`value_fit_column_from_reason`). Aurora DSQL's own
    22001 / 22003 names none, so sink plugin v59 and later append the Full Load's note
    (``[column: "amount" numeric(18,6)]``, core.value_range) right after the server's message,
    before ``" | pk:"``. It is read only there -- at the end of the reason's first ``" | "``
    section, in a record whose SQLSTATE is 22001 or 22003 -- so a note-shaped text anywhere
    else (the primary key, the SQL template, another SQLSTATE's message) is never read. ``()``
    for a record that names none (an older sink, an unreadable catalog), so the banner lists
    no column rather than a guess.
    """
    single = value_fit_column_from_reason(message)
    if single is not None:
        return (single,)
    if not message:
        return ()
    code = _SQLSTATE.search(message)
    if code is None or code.group("state") not in UNFIT_VALUE_SQLSTATES:
        return ()
    head = message.split(" | ", 1)[0]
    return tuple(f"{name} {type_sql}" for name, type_sql in unfit_columns_from_reason(head))


# The constraint a 23514 names: the sink appends the server's constraint field as
# " [constraint: <name>]" (DsqlSinkTask.safeCauseMessage); PostgreSQL's primary message also
# quotes it (``new row for relation "t" violates check constraint "t_status_check"``), the
# fallback for a reason without the suffix. An identifier, never a value.
_CONSTRAINT_SUFFIX = re.compile(r"\[constraint: (?P<name>[^\]]+)\]")
_CHECK_CONSTRAINT = re.compile(r'violates check constraint "(?P<name>[^"]+)"')


def check_constraint_from_reason(message: Optional[str]) -> Optional[str]:
    """The CHECK constraint a 23514 dead-letter reason names, else ``None``. Pure.

    The repair (DROP CONSTRAINT, then ADD CONSTRAINT ... NOT VALID) needs the real name, and
    an auto-generated one is never guessed: with no name in the reason the banner names none.
    """
    if not message:
        return None
    match = _CONSTRAINT_SUFFIX.search(message) or _CHECK_CONSTRAINT.search(message)
    return match.group("name").strip() if match else None


def _table_from_topic(topic: str, prefix: str = CDC_DEFAULT_TOPIC_PREFIX) -> str:
    """Return the ``db.table`` identity from a ``<prefix>.<db>.<table>`` Kafka topic.

    The db-QUALIFIED name (not the bare table) is what the rest of the tool keys a
    table on: the CloudWatch monitor's ``Table`` dimension, the connector's
    ``table.include.list``, and the target's schema-qualified table (a source
    ``db.table`` maps to a DSQL table in schema ``db``). Returning the bare table
    here made the DLQ per-table surface inconsistent with those AND broke the
    ADD COLUMN drift recovery, whose ``information_schema`` reads need ``db.table``
    (a bare name splits to ``schema=<table>, name=""`` and matches zero rows).

    A topic under ``<prefix>.`` (the tool's own, ``dsqlcdc.``) is that prefix plus the
    table's qualified name, so the name is everything after it. That keeps a '.' inside a
    table name: ``dsqlcdc.shop.orders.v2`` is ``shop.orders.v2``, the table it was
    captured as, where the last two segments would name ``orders.v2`` (another table, or
    none). For a 3-segment ``<prefix>.`` topic the two rules give the same name. Any other
    topic keeps the last-two-segments rule, whatever its prefix, and falls back to the
    whole topic when it is not dotted (so the record still surfaces under a stable,
    non-empty key rather than being dropped).
    """
    lead = f"{prefix}." if prefix else ""
    if lead and topic.startswith(lead) and len(topic) > len(lead):
        return topic[len(lead):]
    parts = [segment for segment in topic.split(".") if segment]
    if len(parts) >= 2:
        return f"{parts[-2]}.{parts[-1]}"
    return parts[-1] if parts else topic


def parse_dlq_log_message(
    message: Optional[str], *, occurred_at: Optional[datetime] = None
) -> Optional[CdcConnectorError]:
    """Parse one sink DLQ log line into a :class:`CdcConnectorError`.

    Returns ``None`` for a line that is not a recognizable dead-letter message,
    so non-DLQ log noise is ignored. The ``message`` kept on the record includes
    the Kafka offset for traceability and the sink's reason, truncated to a sane
    length. The reason may carry the sink's rendered SQL TEMPLATE (``... | sql:
    INSERT INTO ... VALUES (?, ?) ON CONFLICT ...``) -- column names with ``?``
    placeholders only -- and/or the failed row's primary key (``... | pk: id=14``,
    column names always, surrogate values only, natural-key values withheld). Both
    ride through this parser inside the reason with no special handling.

    On row values (Property 7): the sink strips the server's ``DETAIL`` field from the
    driver message before logging (``DsqlSinkTask.safeCauseMessage``, plugin v29),
    because pgjdbc appends it to ``getMessage()`` and DETAIL is the FAILING ROW for a
    not-null violation. Before v29 a row could arrive here. What can still appear is a
    single offending literal for the few SQLSTATEs where the server puts it in the
    PRIMARY message (``22P02: invalid input syntax for type integer: "abc"``), so this
    parser bounds the message length rather than assuming it is value-free.
    """
    if not message:
        return None
    match = _DLQ_LINE.search(message)
    if match is None:
        return None
    reason = (match.group("reason") or "").strip() or "quarantined to DLQ"
    reason = _LOG4J_TAIL.sub("", reason).strip() or "quarantined to DLQ"
    code = _SQLSTATE.search(message)
    # A synthetic class only when the sink reported no SQLSTATE: a real one always wins, so
    # this can never mask a server error -- except Aurora DSQL's own per-value rejection, which
    # IS the oversized class; its 54000 and message stay in the record's text.
    error_code = code.group("state") if code else None
    if error_code == _VALUE_LIMIT_SQLSTATE and _DSQL_VALUE_LIMIT.search(
        reason.split(" | ", 1)[0]  # the server's message, never the SQL template after it
    ):
        error_code = OVERSIZED_VALUE_CODE
    if error_code is None and _OVERSIZED.search(reason):
        error_code = OVERSIZED_VALUE_CODE
    if error_code is None and _SOURCE_TRUNCATE.search(reason):
        error_code = SOURCE_TRUNCATE_CODE
    if error_code is None and _VALUE_DOES_NOT_FIT.search(reason):
        error_code = VALUE_DOES_NOT_FIT_CODE
    pk_match = _PK.search(reason)
    op_match = _OP.search(reason)
    op = None
    if op_match is not None:
        op = op_match.group("op")
        if op_match.group("tombstone"):
            op = f"{op} (tombstone)"
    surfaced = f"DLQ offset={match.group('offset')}: {reason}"
    return CdcConnectorError(
        table=_table_from_topic(match.group("topic")),
        message=surfaced[:_MAX_MESSAGE_LEN],
        error_code=error_code,
        # Promoted OUT of the message into structured fields. Both stay in the message too --
        # the message is what the downloadable error log renders, and truncating history to
        # move a field would lose information.
        pk=pk_match.group("pk").strip() if pk_match else None,
        op=op,
        # Kafka coordinates, parsed since the first version of this regex and then discarded.
        # They are how an operator finds the ORIGINAL record (key + value + Connect context
        # headers) on the dead-letter topic, which for a quarantined DELETE is the only place
        # the row still exists at all -- the source no longer has it.
        topic=match.group("topic"),
        partition=int(match.group("partition")),
        offset=int(match.group("offset")),
        occurred_at=occurred_at,
    )


# ---------------------------------------------------------------------------
# The per-table dead-letter ledger (the cut-over gate's persisted memory)
# ---------------------------------------------------------------------------

# The ledger kind for an oversized-value quarantine (the size guard's, or Aurora DSQL's own
# 54000 per-value rejection). Not a SchemaDriftKind (the class is deliberately unmapped by
# classify_schema_drift, see OVERSIZED_VALUE_CODE), but the cut-over
# gate needs it: such a value can NEVER be stored, so the way forward is to exclude the column
# or shrink the value -- a re-check alone cannot clear it.
OVERSIZED_VALUE_KIND = "oversized-value"
# Bound on the kind labels kept per table, so a pathological table cannot bloat the snapshot.
# DERIVED from the enum (every SchemaDriftKind value plus "oversized-value"), so it is
# unreachable from real records and a kind added later can never be silently dropped from the
# ledger that holds Cut over (a fixed 8 had already fallen behind the enum once). 22001/22003
# fold into "value-does-not-fit", so they add no label of their own.
_LEDGER_MAX_KINDS = len(SchemaDriftKind) + 1


def _aware(value: Optional[datetime]) -> Optional[datetime]:
    """A naive datetime is UTC here (every stamp in this path is); keeps comparisons safe."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def fold_dlq_ledger(
    ledger: "Optional[Mapping[str, CdcDlqLedgerEntry]]",
    errors: "Iterable[CdcConnectorError]",
    *,
    now: datetime,
) -> "dict[str, CdcDlqLedgerEntry]":
    """Return a NEW per-table ledger with ``errors`` counted in. Pure.

    Per dead letter: the table's count grows by one, ``last_at`` becomes the later of the
    stored time and the record's own ``occurred_at`` (``now`` when the record carries none,
    the same stamp the error log uses), and the drift kind :func:`classify_schema_drift`
    reveals from the record's code AND message (a 23502 that sent the column as NULL is
    ``"nullability-change"``, the same record-level kind the banner shows) -- or
    ``"oversized-value"`` for a size-guard quarantine -- joins the table's kind set. A record
    with no kind (a 22P02, say) still raises the count, which is what holds Cut over. The
    input mapping is never mutated, so a reader holding the previous reference (a worker
    thread) keeps a consistent view. Memory is O(tables).
    """
    out: dict[str, CdcDlqLedgerEntry] = dict(ledger or {})
    for error in errors or ():
        table = getattr(error, "table", None)
        if not table:
            continue
        previous = out.get(table)
        stamp = _aware(getattr(error, "occurred_at", None) or now)
        last = _aware(previous.last_at) if previous is not None else None
        kinds = set(previous.kinds if previous is not None else ())
        code = getattr(error, "error_code", None)
        drift = classify_schema_drift(code, getattr(error, "message", None))
        if drift is not None:
            kinds.add(drift.value)
        if code == OVERSIZED_VALUE_CODE:
            kinds.add(OVERSIZED_VALUE_KIND)
        out[table] = CdcDlqLedgerEntry(
            count=(previous.count if previous is not None else 0) + 1,
            last_at=stamp if last is None or stamp > last else last,
            kinds=sorted(kinds)[:_LEDGER_MAX_KINDS],
        )
    return out


@dataclass(frozen=True)
class CdcDlqReadRecord:
    """What one dead-letter-queue read proved: when it STARTED (app clock), whether it
    succeeded and reached the end, and how far back its history reaches.

    ``ok`` False means the read failed and returned nothing -- which ``dlq_errors`` makes
    look exactly like an empty queue, so the cut-over gate must be told. ``complete`` False
    means it stopped at its page cap. ``history_start_ms`` is where the controller's
    continuous coverage of the log group begins (its first successful read's start, or the
    seeded cursor of a controller rebuilt from a saved session). ``error_code`` is a
    value-free class (an AWS error code or an exception class name), never a message.
    Transient: never persisted, so a restarted session always needs one fresh read.
    """

    log_group: str
    started_at: datetime
    ok: bool
    complete: bool
    error_code: Optional[str] = None
    history_start_ms: Optional[int] = None
