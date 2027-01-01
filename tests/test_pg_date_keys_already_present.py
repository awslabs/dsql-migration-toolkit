# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The importer's already-present check over a ``date`` / ``timestamp`` / ``timestamptz`` key.

Full Load reads a PostgreSQL source's date and timestamp types as their text (psycopg's
``datetime`` cannot hold ``infinity``, a BC date or a year past 9999), while the check
(:meth:`BatchedImporter._select_filter_insert` -- an append over loaded rows, a Full Load
+ CDC overlap, a retried batch whose commit acknowledgement was lost) read the target's
keys back as Python dates and datetimes. A text key never equalled a Python value, so every
present key looked missing, the re-insert hit 23505 every time, and the batch failed once
its retries ran out; an ``infinity`` key raised DataError on the read itself. A MySQL
source's keys arrive as Python values and must keep meeting the keys read back.

The target double holds each key as the server does -- its own text under the tool's pinned
ISO DateStyle and UTC -- and loads the keys it returns through the cursor's own psycopg
adapters, as a real cursor does. Nothing here connects anywhere.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import psycopg
import pytest
from psycopg.adapt import AdaptersMap
from psycopg.pq import Format

from dsql_migrator.core.batched_import import (
    BatchedImporter,
    BatchedImportOptions,
    OnConflictMode,
    _normalize_key,
)
from dsql_migrator.core.models import ColumnDef, TableDef

_DATE_OID = 1082
_TIMESTAMP_OID = 1114
_TIMESTAMPTZ_OID = 1184
_TEXT_OID = 25

_COLUMN_TYPE = {
    _DATE_OID: "date",
    _TIMESTAMP_OID: "timestamp without time zone",
    _TIMESTAMPTZ_OID: "timestamp with time zone",
}


def _clock_text(value: datetime) -> str:
    """PostgreSQL's ISO text of a wall clock: no fraction when it is zero, trailing zeros
    trimmed."""
    text = (
        f"{value.year:04d}-{value.month:02d}-{value.day:02d} "
        f"{value.hour:02d}:{value.minute:02d}:{value.second:02d}"
    )
    return text + (f".{value.microsecond:06d}".rstrip("0") if value.microsecond else "")


def _server_text(value: object, oid: int) -> str:
    """A bound key as the server holds it, spelled as its output function spells it under
    ISO DateStyle and UTC. A str is an untyped parameter: a PostgreSQL source's own text of
    the value, already in that spelling. A naive datetime bound to a timestamptz is read in
    the session's zone, UTC."""
    if isinstance(value, datetime):
        if oid != _TIMESTAMPTZ_OID:
            return _clock_text(value)
        aware = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return _clock_text(aware.astimezone(timezone.utc).replace(tzinfo=None)) + "+00"
    if isinstance(value, date):
        midnight = {_TIMESTAMP_OID: " 00:00:00", _TIMESTAMPTZ_OID: " 00:00:00+00"}
        return value.isoformat() + midnight.get(oid, "")
    assert isinstance(value, str), value
    return value


class _UniqueViolation(Exception):
    sqlstate = "23505"


class _Table:
    def __init__(self, oid: int) -> None:
        self.oid = oid
        self.rows: dict[str, dict] = {}
        self.selects = 0
        self.inserted: list[dict] = []
        self.lost_replies = 0  # INSERTs whose rows are stored, and whose reply never comes


class _Cursor:
    def __init__(self, table: _Table) -> None:
        self._table = table
        self.adapters = AdaptersMap(psycopg.adapters)
        self.description = None
        self.rowcount = -1
        self._rows: list[tuple] = []

    def execute(self, query: Any, params: Optional[list] = None) -> None:
        text = query if isinstance(query, str) else query.as_string(None)
        values = list(params or [])
        oid = self._table.oid
        if text.lstrip().upper().startswith("SELECT"):
            self._table.selects += 1
            present = [k for k in (_server_text(v, oid) for v in values) if k in self._table.rows]
            self.description = (SimpleNamespace(type_code=oid),)
            loader = self.adapters.get_loader(oid, Format.TEXT)
            self._rows = [(loader(oid).load(k.encode()),) for k in present]
            self.rowcount = len(present)
            return
        rows = [{"k": values[i], "v": values[i + 1]} for i in range(0, len(values), 2)]
        keys = [_server_text(row["k"], oid) for row in rows]
        if "ON CONFLICT" not in text and any(k in self._table.rows for k in keys):
            raise _UniqueViolation("duplicate key value violates unique constraint")
        added = 0
        for key, row in zip(keys, rows):
            if key not in self._table.rows:
                self._table.rows[key] = row
                self._table.inserted.append(row)
                added += 1
        if self._table.lost_replies:
            self._table.lost_replies -= 1
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        self.rowcount = added

    def fetchall(self) -> list[tuple]:
        return self._rows

    def close(self) -> None:
        return None


class _Connection:
    def __init__(self, table: _Table) -> None:
        self._table = table
        self.autocommit = True
        self.closed = False

    def cursor(self) -> _Cursor:
        return _Cursor(self._table)

    def close(self) -> None:
        self.closed = True


def _append(rows: list[dict], table: _Table, mode: OnConflictMode = OnConflictMode.SKIP_EXISTING):
    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=mode),
        connection_factory=lambda: _Connection(table),
        occ_max_attempts=3,
        occ_base_delay=0.0,
        sleep=lambda _s: None,
        jitter=lambda: 0.0,
    )
    definition = TableDef(
        name="app.events",
        columns=[
            ColumnDef(name="k", mysql_type=_COLUMN_TYPE[table.oid], nullable=False),
            ColumnDef(name="v", mysql_type="text"),
        ],
        primary_key=["k"],
    )
    return importer.import_rows(rows, definition)


# A PostgreSQL source's keys, as Full Load reads them: the source's own text. First the
# values a Python date or datetime can hold, then those it cannot.
_PG_SOURCE_KEYS = {
    _DATE_OID: ["2024-01-02", "0001-01-01", "9999-12-31"],
    _TIMESTAMP_OID: ["2024-01-02 03:04:05", "2024-01-02 03:04:05.1",
                     "2024-01-02 03:04:05.123456"],
    _TIMESTAMPTZ_OID: ["2024-01-02 03:04:05+00", "2024-01-02 03:04:05.25+00",
                       "1999-12-31 23:59:59.999999+00"],
}
_PG_SOURCE_UNREPRESENTABLE_KEYS = {
    _DATE_OID: ["infinity", "-infinity", "0044-03-15 BC", "10000-01-01"],
    _TIMESTAMP_OID: ["infinity", "-infinity", "10000-01-01 00:00:00",
                     "0044-03-15 12:00:00 BC"],
    _TIMESTAMPTZ_OID: ["infinity", "-infinity", "10000-01-01 00:00:00+00"],
}


def _rows(keys: list) -> list[dict]:
    return [{"k": key, "v": str(i)} for i, key in enumerate(keys)]


@pytest.mark.parametrize("oid", sorted(_PG_SOURCE_KEYS))
def test_an_append_over_a_postgres_sources_loaded_keys_skips_every_present_row(oid: int) -> None:
    """Every key is there already: the optimistic INSERT hits 23505 and the check must find
    them all present. It compared the text read with the Python value read back, found
    none, re-inserted them all into 23505 and failed the batch once its retries ran out."""
    table = _Table(oid)
    rows = _rows(_PG_SOURCE_KEYS[oid])
    for row in rows:
        table.rows[_server_text(row["k"], oid)] = dict(row)

    result = _append(rows, table)

    assert result.failures == 0, result
    assert result.rows_loaded == 0 and result.conflicts == len(rows), result
    assert table.selects == 1
    assert table.inserted == []


@pytest.mark.parametrize("oid", sorted(_PG_SOURCE_UNREPRESENTABLE_KEYS))
def test_keys_a_python_datetime_cannot_hold_are_read_back_too(oid: int) -> None:
    """infinity, a BC date and a year past 9999 raised DataError when the check loaded them
    as Python values, which failed the batch; read back as text they are found present."""
    table = _Table(oid)
    rows = _rows(_PG_SOURCE_UNREPRESENTABLE_KEYS[oid] + _PG_SOURCE_KEYS[oid])
    for row in rows:
        table.rows[_server_text(row["k"], oid)] = dict(row)

    result = _append(rows, table)

    assert result.failures == 0, result
    assert result.rows_loaded == 0 and result.conflicts == len(rows), result
    assert table.inserted == []


@pytest.mark.parametrize("oid", sorted(_PG_SOURCE_KEYS))
def test_a_partly_loaded_batch_inserts_only_its_missing_rows(oid: int) -> None:
    """Half the batch landed before a stop: the re-run inserts the other half, once."""
    table = _Table(oid)
    rows = _rows(_PG_SOURCE_KEYS[oid] + _PG_SOURCE_UNREPRESENTABLE_KEYS[oid])
    present = rows[::2]
    for row in present:
        table.rows[_server_text(row["k"], oid)] = dict(row)

    result = _append(rows, table)

    assert result.failures == 0, result
    assert result.rows_loaded == len(rows) - len(present), result
    assert result.conflicts == len(present), result
    assert [row["k"] for row in table.inserted] == [row["k"] for row in rows[1::2]]


def test_a_retried_clean_load_batch_finds_its_committed_rows() -> None:
    """NONE mode: a batch re-run after its commit acknowledgement was lost meets its own
    rows, and must recognise them instead of failing on 23505."""
    table = _Table(_TIMESTAMPTZ_OID)
    rows = _rows(_PG_SOURCE_KEYS[_TIMESTAMPTZ_OID])
    table.lost_replies = 1

    result = _append(rows, table, OnConflictMode.NONE)

    assert result.failures == 0 and result.conflicts == len(rows), result
    assert table.inserted == rows


_UTC = timezone.utc

# A MySQL source's keys, as its exporter hands them over: DATE a date, DATETIME a naive
# wall clock, TIMESTAMP an aware UTC instant.
_MYSQL_SOURCE_KEYS = {
    _DATE_OID: [date(2024, 1, 2), date(1, 1, 1), date(9999, 12, 31)],
    _TIMESTAMP_OID: [datetime(2024, 1, 2, 3, 4, 5), datetime(2024, 1, 2, 3, 4, 5, 100000),
                     datetime(9999, 12, 31, 23, 59, 59, 999999)],
    _TIMESTAMPTZ_OID: [datetime(2024, 1, 2, 3, 4, 5, tzinfo=_UTC),
                       datetime(2024, 1, 2, 3, 4, 5, 250000, tzinfo=_UTC),
                       datetime(1970, 1, 1, tzinfo=_UTC)],
}


@pytest.mark.parametrize("oid", sorted(_MYSQL_SOURCE_KEYS))
def test_a_mysql_sources_keys_still_meet_their_text_read_back(oid: int) -> None:
    """Read back as text now, a MySQL source's Python key must still be found present, and
    only the new row inserted."""
    table = _Table(oid)
    rows = _rows(_MYSQL_SOURCE_KEYS[oid])
    for row in rows:
        table.rows[_server_text(row["k"], oid)] = dict(row)
    new = {"k": date(2025, 6, 7) if oid == _DATE_OID else datetime(2025, 6, 7, 8, 9, 10)}
    if oid == _TIMESTAMPTZ_OID:
        new["k"] = new["k"].replace(tzinfo=_UTC)
    new["v"] = "new"

    result = _append(rows + [new], table)

    assert result.failures == 0, result
    assert result.rows_loaded == 1 and result.conflicts == len(rows), result
    assert [row["v"] for row in table.inserted] == ["new"]


@pytest.mark.parametrize("oid", [_TIMESTAMP_OID, _TIMESTAMPTZ_OID])
def test_a_mysql_date_key_changed_to_a_timestamp_is_found_by_an_append(oid: int) -> None:
    """A date is stored as its midnight, so each source key is still one target key."""
    table = _Table(oid)
    rows = _rows(_MYSQL_SOURCE_KEYS[_DATE_OID])
    for row in rows[:-1]:
        table.rows[_server_text(row["k"], oid)] = dict(row)

    result = _append(rows, table)

    assert result.failures == 0, result
    assert result.rows_loaded == 1 and result.conflicts == len(rows) - 1, result
    assert table.inserted == rows[-1:]


def test_date_and_timestamp_keys_are_compared_by_value_not_spelling() -> None:
    date_column = (SimpleNamespace(type_code=_DATE_OID),)
    ts_column = (SimpleNamespace(type_code=_TIMESTAMP_OID),)
    tz_column = (SimpleNamespace(type_code=_TIMESTAMPTZ_OID),)
    for column, left, right in (
        (date_column, "2024-01-02", date(2024, 1, 2)),
        (ts_column, "2024-01-02 03:04:05.1", datetime(2024, 1, 2, 3, 4, 5, 100000)),
        (ts_column, "2024-01-02 03:04:05.1", "2024-01-02 03:04:05.100000"),
        (ts_column, "2024-01-02 03:04:05.12345", datetime(2024, 1, 2, 3, 4, 5, 123450)),
        (tz_column, "2024-01-02 03:04:05.12+05:30",
         datetime(2024, 1, 1, 21, 34, 5, 120000, tzinfo=_UTC)),
        (tz_column, "2024-01-02 03:04:05+00", datetime(2024, 1, 2, 3, 4, 5, tzinfo=_UTC)),
        # The same instant in another zone, and a naive value read in the session's UTC.
        (tz_column, "2024-01-02 03:04:05+00",
         datetime(2024, 1, 2, 12, 4, 5, tzinfo=timezone(timedelta(hours=9)))),
        (tz_column, "2024-01-02 03:04:05+00", datetime(2024, 1, 2, 3, 4, 5)),
        # What datetime cannot hold stays text, the same text on both ends.
        (date_column, "infinity", "infinity"),
        (date_column, "0044-03-15 BC", "0044-03-15 BC"),
        (tz_column, "10000-01-01 00:00:00+00", "10000-01-01 00:00:00+00"),
    ):
        assert _normalize_key((left,), column) == _normalize_key((right,), column), left
    assert _normalize_key(("infinity",), date_column) != _normalize_key(("-infinity",), date_column)
    assert _normalize_key(("2024-01-02",), date_column) != _normalize_key(
        (date(2024, 1, 3),), date_column
    )
    # A timestamp keeps its wall clock: no zone is read into it.
    assert _normalize_key(("2024-01-02 03:04:05",), ts_column) != _normalize_key(
        (datetime(2024, 1, 2, 3, 4, 5, tzinfo=_UTC),), ts_column
    )
    # Another type and NULL pass through untouched.
    assert _normalize_key(("2024-01-02",), (SimpleNamespace(type_code=_TEXT_OID),)) == (
        "2024-01-02",
    )
    assert _normalize_key((None,), date_column) == (None,)
