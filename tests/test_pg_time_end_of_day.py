# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A PostgreSQL ``time`` / ``timetz`` value of ``24:00:00`` -- the end of a day.

PostgreSQL stores it, and so does Aurora DSQL (live-verified 2026-12-23: ``'24:00:00'``
round-trips as text, and a ``time`` column takes a str parameter ``'24:00:00'``). But
psycopg's Python ``time`` loader cannot hold it: fetching one raises ``DataError: can't
parse time '24:00:00': hour must be in 0..23`` on the client, on either end. On the Full
Load read that error came out of the streaming cursor, so ONE such value failed the whole
table, with a driver message naming no column; Evaluation and the prerequisites said
nothing.

These tests drive the real read, write and compare paths against doubles that load a
value the way psycopg does -- through psycopg's own loader for the column's type, picked
from the connection's or cursor's adapters -- and hold it the way the server does (the
server's own text, compared as the column's type). Nothing here connects anywhere.
"""

from __future__ import annotations

import importlib
import re
import sys
from datetime import time, timedelta
from pathlib import Path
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
from dsql_migrator.core.exporter import keyset_stream
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.core.source_dialect import dialect_for

_TIME_OID = 1083
_TIMETZ_OID = 1266
_INT4_OID = 23
_TEXT_OID = 25


def _psycopg_load(adapters: AdaptersMap, oid: int, text: str) -> object:
    """``text`` as psycopg hands a text-format value of type ``oid`` to Python."""
    loader = adapters.get_loader(oid, Format.TEXT)
    return loader(oid).load(text.encode())


_CLOCK = re.compile(r"(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?([+-]\d{2}(?::\d{2})?)?")


def _micros(value: object) -> int:
    """A time of day as the server compares it: microseconds since midnight (24:00:00 is
    86,400,000,000, after every other value). Parses the server's text -- an untyped
    parameter, as the server reads one -- or a Python ``time``."""
    if isinstance(value, time):
        return ((value.hour * 60 + value.minute) * 60 + value.second) * 10**6 + value.microsecond
    match = _CLOCK.fullmatch(str(value))
    assert match, f"not a time: {value!r}"
    hours, minutes, seconds, fraction, _zone = match.groups()
    return ((int(hours) * 60 + int(minutes)) * 60 + int(seconds)) * 10**6 + int(
        (fraction or "").ljust(6, "0")
    )


def _time_text(micros: int) -> str:
    """The server's own text of a time of day (time_out: no fraction when it is zero,
    trailing zeros trimmed)."""
    seconds, fraction = divmod(micros, 10**6)
    hours, rest = divmod(seconds, 3600)
    text = f"{hours:02d}:{rest // 60:02d}:{rest % 60:02d}"
    return text + (f".{fraction:06d}".rstrip("0") if fraction else "")


# ---------------------------------------------------------------------------
# The read: select_column_sql + keyset_stream against a psycopg-like source
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "pg_type",
    [
        "time",
        "time without time zone",
        "time(3) without time zone",
        "time with time zone",
        "time(6) with time zone",
        "timetz",
    ],
)
def test_postgres_reads_time_and_timetz_as_text(pg_type: str) -> None:
    """Read natively, a 24:00:00 in any row stops the table: the text cast hands the
    server's own text over instead, which the target re-parses into the same value."""
    dialect = dialect_for(SourceType.POSTGRES)
    assert dialect.select_column_sql(ColumnDef(name="c", mysql_type=pg_type)) == (
        'CAST("c" AS text) AS "c"'
    ), pg_type


def test_a_domain_over_time_is_read_as_text_too() -> None:
    """A domain's format_type is its own name; PostgreSQL still describes the result with
    the BASE type's OID, so psycopg would load it as a time and fail the same way."""
    dialect = dialect_for(SourceType.POSTGRES)
    column = ColumnDef(name="c", mysql_type="app.clock", base_type="time without time zone")
    assert dialect.select_column_sql(column) == 'CAST("c" AS text) AS "c"'
    # And one remodelled to a textual target keeps reading its text.
    assert dialect.select_column_sql(
        ColumnDef(name="c", mysql_type="time without time zone"), target_type="text"
    ) == 'CAST("c" AS text) AS "c"'


@pytest.mark.parametrize(
    "pg_type", ["time without time zone[]", "time(3) without time zone[]", "time with time zone[]"]
)
def test_an_array_of_times_keeps_its_jsonb_read(pg_type: str) -> None:
    """An array of times is jsonb on Aurora DSQL (no array type), read through to_jsonb on
    the server -- which spells 24:00:00 itself -- and is not turned into its array text."""
    dialect = dialect_for(SourceType.POSTGRES)
    column = ColumnDef(name="c", mysql_type=pg_type)
    assert dialect.select_column_sql(column, target_type="jsonb") == (
        'CAST(to_jsonb("c") AS text) AS "c"'
    )
    assert dialect.select_column_sql(column) == '"c"'


class _PgSourceResult:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def mappings(self):
        return iter(self._rows)


class _PgSource:
    """A PostgreSQL source table as psycopg reads it.

    Each row is held as the server's own text of its values. An output column written
    ``CAST("c" AS text) AS "c"`` is handed over as that text; a bare ``"c"`` goes through
    psycopg's own loader for the column's type (a time's refuses 24:00:00). The keyset
    WHERE -- one key column (``"k" > :last_0``) or the row value (``("a", "b") > (:last_0,
    :last_1)``) -- reads each bound cursor value as the server reads an untyped parameter,
    into the column's type, and the rows are ordered by the native key.
    """

    def __init__(self, oids: dict[str, int], key: list[str], rows: list[dict[str, str]]) -> None:
        self._oids = oids
        self._key = key
        self._rows = rows
        self.statements: list[str] = []
        self.cursors: list[dict] = []

    def _native(self, column: str, value: object) -> object:
        oid = self._oids[column]
        if oid in (_TIME_OID, _TIMETZ_OID):
            return _micros(value)
        return int(value)  # type: ignore[arg-type]

    def execute(self, statement: object, params: Optional[dict] = None) -> _PgSourceResult:
        sql_text = str(statement)
        self.statements.append(sql_text)
        params = dict(params or {})
        select_list = sql_text[len("SELECT ") : sql_text.index(" FROM ")]
        rows = sorted(
            self._rows, key=lambda row: tuple(self._native(c, row[c]) for c in self._key)
        )
        if " WHERE " in sql_text:
            where = sql_text[sql_text.index(" WHERE ") + 7 : sql_text.index(" ORDER BY ")]
            single = re.fullmatch(r'"(\w+)" > :(\w+)', where)
            if single:
                columns, names = [single.group(1)], [single.group(2)]
            else:
                pair = re.fullmatch(r"\((.+)\) > \((.+)\)", where)
                assert pair, where
                columns = [c.strip().strip('"') for c in pair.group(1).split(",")]
                names = [n.strip().lstrip(":") for n in pair.group(2).split(",")]
            cursor = tuple(self._native(c, params[n]) for c, n in zip(columns, names))
            self.cursors.append({n: params[n] for n in names})
            rows = [
                row for row in rows
                if tuple(self._native(c, row[c]) for c in columns) > cursor
            ]
        rows = rows[: params["batch_size"]]
        adapters = AdaptersMap(psycopg.adapters)
        out = []
        for row in rows:
            loaded = {}
            for column, text_value in row.items():
                if f'CAST("{column}" AS text) AS "{column}"' in select_list:
                    loaded[column] = text_value
                else:
                    assert f'"{column}"' in select_list, select_list
                    loaded[column] = _psycopg_load(adapters, self._oids[column], text_value)
            out.append(loaded)
        return _PgSourceResult(out)


def test_psycopgs_own_time_loader_refuses_the_end_of_a_day() -> None:
    """The failure as Full Load met it, by psycopg's own loaders -- the reason the read
    must not go through them."""
    adapters = AdaptersMap(psycopg.adapters)
    with pytest.raises(psycopg.DataError, match="hour must be in 0..23"):
        _psycopg_load(adapters, _TIME_OID, "24:00:00")
    with pytest.raises(psycopg.DataError, match="hour must be in 0..23"):
        _psycopg_load(adapters, _TIMETZ_OID, "24:00:00+00")


def test_a_table_keyed_by_a_time_holding_24_00_streams_every_row_exactly() -> None:
    """A time PRIMARY KEY holding 24:00:00, read two rows a page: every row arrives once,
    in the native key order, its value the source's exact text -- and each page's cursor is
    that text, which the server reads back as a time (the keyset stays gapless)."""
    table = TableDef(
        name="app.shifts",
        columns=[
            ColumnDef(name="t", mysql_type="time without time zone", nullable=False),
            ColumnDef(name="n", mysql_type="integer"),
        ],
        primary_key=["t"],
    )
    texts = ["23:59:59.999999", "24:00:00", "00:00:00", "08:30:00.5", "12:00:00"]
    source = _PgSource(
        {"t": _TIME_OID, "n": _INT4_OID}, ["t"],
        [{"t": text, "n": str(index)} for index, text in enumerate(texts)],
    )

    rows = list(keyset_stream(source, table, batch_size=2, dialect=dialect_for(SourceType.POSTGRES)))

    assert [row["t"] for row in rows] == [
        "00:00:00", "08:30:00.5", "12:00:00", "23:59:59.999999", "24:00:00",
    ]
    assert [row["n"] for row in rows] == [2, 3, 4, 0, 1]
    # The cursors went back as the text read, never as a Python time.
    assert source.cursors == [{"last": "08:30:00.5"}, {"last": "23:59:59.999999"}]
    # ORDER BY names the native column, not the text output column of the same name.
    assert all('ORDER BY "app"."shifts"."t"' in s for s in source.statements), source.statements


def test_a_composite_key_with_a_time_column_pages_past_24_00() -> None:
    """The row-value cursor of a composite key carries the time member as text too."""
    table = TableDef(
        name="app.slots",
        columns=[
            ColumnDef(name="day", mysql_type="integer", nullable=False),
            ColumnDef(name="at", mysql_type="time(0) without time zone", nullable=False),
            ColumnDef(name="tz", mysql_type="time with time zone"),
        ],
        primary_key=["day", "at"],
    )
    data = [
        ("1", "24:00:00", "24:00:00+00"),
        ("1", "00:00:00", "09:00:00+09"),
        ("2", "24:00:00", "23:59:59-05"),
        ("1", "12:00:00", "12:00:00+05:30"),
    ]
    source = _PgSource(
        {"day": _INT4_OID, "at": _TIME_OID, "tz": _TIMETZ_OID}, ["day", "at"],
        [{"day": d, "at": a, "tz": z} for d, a, z in data],
    )

    rows = list(keyset_stream(source, table, batch_size=2, dialect=dialect_for(SourceType.POSTGRES)))

    assert [(row["day"], row["at"], row["tz"]) for row in rows] == [
        (1, "00:00:00", "09:00:00+09"),
        (1, "12:00:00", "12:00:00+05:30"),
        (1, "24:00:00", "24:00:00+00"),
        (2, "24:00:00", "23:59:59-05"),
    ]
    assert source.cursors[0] == {"last_0": 1, "last_1": "12:00:00"}


# ---------------------------------------------------------------------------
# The write: the batched importer's recovery path reads the target's keys back
# ---------------------------------------------------------------------------


class _UniqueViolation(Exception):
    sqlstate = "23505"


class _TargetTable:
    """An Aurora DSQL table keyed by a ``time`` column: each key held as the server
    compares it (microseconds since midnight), whatever form it was bound in."""

    def __init__(self, columns: list[str], key: str) -> None:
        self.columns = columns
        self.key = key
        self.rows: dict[int, dict] = {}
        self.selects = 0
        self.inserted: list[dict] = []


class _TargetCursor:
    """A psycopg-like cursor on that table. Its adapters start from psycopg's defaults,
    as a real cursor's start from its connection's; the key SELECT loads each key it
    returns through them."""

    def __init__(self, table: _TargetTable) -> None:
        self._table = table
        self.adapters = AdaptersMap(psycopg.adapters)
        self.description = None
        self.rowcount = -1
        self._rows: list[tuple] = []

    def execute(self, query: Any, params: Optional[list] = None) -> None:
        text = query if isinstance(query, str) else query.as_string(None)
        values = list(params or [])
        if text.lstrip().upper().startswith("SELECT"):
            self._table.selects += 1
            present = [k for k in (_micros(v) for v in values) if k in self._table.rows]
            self.description = (SimpleNamespace(type_code=_TIME_OID),)
            self._rows = [
                (_psycopg_load(self.adapters, _TIME_OID, _time_text(k)),) for k in present
            ]
            self.rowcount = len(present)
            return
        width = len(self._table.columns)
        rows = [
            dict(zip(self._table.columns, values[i : i + width]))
            for i in range(0, len(values), width)
        ]
        keys = [_micros(row[self._table.key]) for row in rows]
        if "ON CONFLICT" not in text and any(k in self._table.rows for k in keys):
            raise _UniqueViolation("duplicate key value violates unique constraint")
        added = 0
        for key, row in zip(keys, rows):
            if key not in self._table.rows:
                self._table.rows[key] = row
                self._table.inserted.append(row)
                added += 1
        self.rowcount = added

    def fetchall(self) -> list[tuple]:
        return self._rows

    def close(self) -> None:
        return None


class _TargetConnection:
    def __init__(self, table: _TargetTable) -> None:
        self._table = table
        self.autocommit = True
        self.closed = False

    def cursor(self) -> _TargetCursor:
        return _TargetCursor(self._table)

    def close(self) -> None:
        self.closed = True


def _append(rows: list[dict], table: _TargetTable):
    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
        connection_factory=lambda: _TargetConnection(table),
        occ_max_attempts=3,
        occ_base_delay=0.0,
        sleep=lambda _s: None,
        jitter=lambda: 0.0,
    )
    definition = TableDef(
        name="app.shifts",
        columns=[
            ColumnDef(name="t", mysql_type="time without time zone", nullable=False),
            ColumnDef(name="v", mysql_type="text"),
        ],
        primary_key=["t"],
    )
    return importer.import_rows(rows, definition)


def test_a_24_00_time_value_is_bound_as_its_text() -> None:
    """The importer binds the text read as it is (an untyped parameter the server parses
    into the time column -- live-verified), never a Python time it cannot build."""
    table = _TargetTable(["t", "v"], "t")
    result = _append([{"t": "24:00:00", "v": "end"}, {"t": "00:00:00", "v": "start"}], table)
    assert result.failures == 0, result
    assert result.rows_loaded == 2, result
    assert [row["t"] for row in table.inserted] == ["24:00:00", "00:00:00"]


def test_an_append_over_loaded_time_keys_skips_every_present_row() -> None:
    """The append (SKIP_EXISTING) over a table whose rows are all there: the optimistic
    INSERT hits 23505 and the SELECT-filter must find every key present. It read the keys
    back as Python times, so a 24:00:00 key raised DataError on the client and the batch
    failed -- and a key read as text ('12:30:00.25') never equalled the time read back."""
    table = _TargetTable(["t", "v"], "t")
    rows = [
        {"t": "00:00:00", "v": "a"},
        {"t": "12:30:00.25", "v": "b"},
        {"t": "24:00:00", "v": "c"},
    ]
    for row in rows:
        table.rows[_micros(row["t"])] = dict(row)

    result = _append(rows, table)

    assert result.failures == 0, result
    assert result.rows_loaded == 0 and result.conflicts == 3, result
    assert table.selects == 1
    assert table.inserted == []


def test_a_mysql_time_key_still_meets_its_text_read_back() -> None:
    """A MySQL source's TIME key arrives as a Python time (and its 24:00:00 as that text):
    read back as text now, the key must still be recognised as present."""
    table = _TargetTable(["t", "v"], "t")
    rows = [
        {"t": time(12, 30, 0, 250000), "v": "a"},
        {"t": time(23, 59, 59), "v": "b"},
        {"t": "24:00:00", "v": "c"},
    ]
    for row in rows:
        table.rows[_micros(row["t"])] = dict(row)
    table.rows[_micros("01:00:00")] = {"t": "01:00:00", "v": "other"}

    result = _append(rows + [{"t": time(2, 0), "v": "new"}], table)

    assert result.failures == 0, result
    assert result.rows_loaded == 1 and result.conflicts == 3, result
    assert [row["v"] for row in table.inserted] == ["new"]


def test_a_time_key_is_compared_by_its_value_not_its_spelling() -> None:
    column = (SimpleNamespace(type_code=_TIME_OID),)
    for left, right in (
        ("12:30:00.25", time(12, 30, 0, 250000)),
        ("12:30:00.25", "12:30:00.250000"),
        ("00:00:00", time(0, 0)),
        ("24:00:00", "24:00:00"),
    ):
        assert _normalize_key((left,), column) == _normalize_key((right,), column), left
    assert _normalize_key(("24:00:00",), column) != _normalize_key(("00:00:00",), column)
    assert _normalize_key((time(0, 0),), column) != _normalize_key(("24:00:00",), column)
    # Another type, NULL and an unparsable value pass through untouched.
    assert _normalize_key(("12:30:00",), (SimpleNamespace(type_code=_TEXT_OID),)) == ("12:30:00",)
    assert _normalize_key((None,), column) == (None,)
    assert _normalize_key(("allballs",), column) == ("allballs",)


# ---------------------------------------------------------------------------
# scripts/compare_rows.py: MIN/MAX of a time key on both ends
# ---------------------------------------------------------------------------

_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


class _PsycopgLikeCursor:
    """Answers compare_rows' statements for one table keyed by a time ``t`` that runs
    from 00:00:00 to 24:00:00, loading MIN/MAX through this cursor's adapters."""

    def __init__(self, connection: "_PsycopgLikeConnection") -> None:
        self.adapters = AdaptersMap(connection.adapters)
        self._row: Any = None
        self._rows: list = []

    def __enter__(self) -> "_PsycopgLikeCursor":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, statement: str, params: Any = None) -> None:
        if statement.startswith("SELECT COUNT(*) FROM information_schema.tables"):
            self._row = (1,)
        elif "information_schema.table_constraints" in statement:
            self._rows = [("t",)]
        elif statement.startswith("SELECT table_schema FROM information_schema.tables"):
            self._rows = [("app",)]
        elif statement.startswith("SELECT COUNT(*)"):
            self._row = (3,)
        elif statement.startswith("SELECT MIN("):
            self._row = tuple(
                _psycopg_load(self.adapters, _TIME_OID, text) for text in ("00:00:00", "24:00:00")
            )
        else:  # pragma: no cover - a statement this double does not know
            raise AssertionError(statement)

    def fetchone(self) -> Any:
        return self._row

    def fetchall(self) -> list:
        return self._rows

    def close(self) -> None:
        return None


class _PsycopgLikeConnection:
    def __init__(self) -> None:
        self.adapters = AdaptersMap(psycopg.adapters)
        self.autocommit = False

    def cursor(self) -> _PsycopgLikeCursor:
        return _PsycopgLikeCursor(self)

    def close(self) -> None:
        return None


@pytest.fixture
def compare_rows(monkeypatch: pytest.MonkeyPatch):
    """scripts/compare_rows.py for a PostgreSQL source, imported without reading any
    ``.env`` and with both connections replaced by psycopg-like doubles."""
    monkeypatch.syspath_prepend(str(_SCRIPTS))
    import _common

    monkeypatch.setattr(_common, "load_dotenv", lambda _path: {})
    for key, value in {
        "SOURCE_TYPE": "postgres",
        "DB_HOST": "source.invalid",
        "DB_PASSWORD": "not-a-real-password",
        "TARGET_ENDPOINT": "target.invalid",
    }.items():
        monkeypatch.setenv(key, value)
    sys.modules.pop("compare_rows", None)
    module = importlib.import_module("compare_rows")
    monkeypatch.setattr(psycopg, "connect", lambda **_kwargs: _PsycopgLikeConnection())

    from dsql_migrator.core import target_connection

    class _Connector:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            return None

        def connect(self) -> _PsycopgLikeConnection:
            return _PsycopgLikeConnection()

    monkeypatch.setattr(target_connection, "DsqlConnector", _Connector)
    yield module
    sys.modules.pop("compare_rows", None)


def test_compare_rows_reads_a_time_key_range_ending_at_24_00(compare_rows) -> None:
    """MIN/MAX of a time key fetched as Python times raised on both ends at 24:00:00; read
    as their text on both, the range is compared and matches."""
    source = compare_rows.source_connect()
    target = compare_rows.target_connect()
    s = compare_rows.source_stats(source, "app", "shifts")
    t = compare_rows.target_stats(target, "app", "shifts", s["pk"])
    assert (s["min"], s["max"]) == ("00:00:00", "24:00:00")
    assert (t["min"], t["max"]) == ("00:00:00", "24:00:00")
    from _common import count_result

    assert count_result(s["count"], t["count"], (s["min"], s["max"]), (t["min"], t["max"])) == (
        "MATCH", True,
    )


# ---------------------------------------------------------------------------
# Validation's row-diff sample: (key, token) pairs from both ends
# ---------------------------------------------------------------------------

_SHIFTS = TableDef(
    name="app.shifts",
    columns=[
        ColumnDef(name="t", mysql_type="time without time zone", nullable=False),
        ColumnDef(name="v", mysql_type="text"),
    ],
    primary_key=["t"],
)


def _token_rows(rows: dict[str, str], statement: str, adapters: AdaptersMap) -> list[tuple]:
    """The ``(pk, tok)`` rows a key-token statement returns from a table keyed by a time:
    in the time's own order, up to its LIMIT, each key as text when the statement casts it
    and otherwise loaded the way psycopg loads a time through ``adapters``."""
    assert statement.startswith("SELECT ") and " AS tok FROM " in statement, statement
    limit = int(re.search(r"LIMIT (\d+)$", statement).group(1))
    as_text = statement.startswith('SELECT "t"::text AS pk, ')
    ordered = sorted(rows.items(), key=lambda item: _micros(item[0]))[:limit]
    return [
        (key if as_text else _psycopg_load(adapters, _TIME_OID, key), token)
        for key, token in ordered
    ]


class _TokenTargetCursor:
    def __init__(self, rows: dict[str, str], statements: list[str]) -> None:
        self.adapters = AdaptersMap(psycopg.adapters)
        self._rows = rows
        self._statements = statements
        self._result: list[tuple] = []

    def execute(self, statement: Any, params: Any = None) -> None:
        text = statement.as_string(None)
        self._statements.append(text)
        self._result = _token_rows(self._rows, text, self.adapters)

    def fetchall(self) -> list[tuple]:
        return self._result

    def close(self) -> None:
        return None


class _TokenTarget:
    """The Aurora DSQL end: a psycopg connection whose cursors load through their own
    adapters."""

    def __init__(self, rows: dict[str, str]) -> None:
        self.rows = rows
        self.statements: list[str] = []

    def cursor(self) -> _TokenTargetCursor:
        return _TokenTargetCursor(self.rows, self.statements)


class _TokenSourceResult:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple]:
        return self._rows


class _TokenSource:
    """A PostgreSQL source's guarded SQLAlchemy connection, as Validation's shim drives it:
    SQL text through ``exec_driver_sql``, values loaded by psycopg's default adapters -- no
    cursor of its own to register a text loader on."""

    def __init__(self, rows: dict[str, str]) -> None:
        self.rows = rows
        self.statements: list[str] = []
        self.connection = SimpleNamespace(driver_connection=None)

    def exec_driver_sql(self, statement: str, params: Any = None, execution_options: Any = None):
        self.statements.append(statement)
        return _TokenSourceResult(_token_rows(self.rows, statement, AdaptersMap(psycopg.adapters)))


def _validation_target(rows: dict[str, str]) -> tuple[Any, _TokenTarget]:
    """The target as Validation holds it: behind its reconnecting proxy, whose cursors
    are its own (no psycopg ``adapters`` to register a loader on)."""
    from dsql_migrator.core.validator import _ReconnectingTargetConnection

    target = _TokenTarget(rows)
    return _ReconnectingTargetConnection(lambda: target), target


def test_the_row_diff_sample_reads_a_time_key_holding_24_00_on_both_ends() -> None:
    """The dev-only row-diff sample read each end's keys as Python times, so a 24:00:00
    key within the sample raised DataError and the mismatched table came out an error
    instead of naming the key that differs. Both ends now hand the key over as text."""
    from dsql_migrator.core.models import RowDiffKind
    from dsql_migrator.core.validator import _diff_pks

    source = _TokenSource({"00:00:00": "1", "12:30:00.25": "2", "24:00:00": "3"})
    proxy, target = _validation_target({"00:00:00": "1", "12:30:00.25": "9", "24:00:00": "3"})

    sample = _diff_pks(source, proxy, _SHIFTS, 10, dialect_for(SourceType.POSTGRES))

    assert sample is not None
    assert [(f.pk, f.kind) for f in sample.findings] == [
        ("12:30:00.25", RowDiffKind.VALUE_MISMATCH)
    ]
    # The key is cast for the read only: both ends still page it in its own order, on the
    # column qualified by its table (an alias "pk" must not sort the text).
    for statement in source.statements + target.statements:
        assert statement.startswith('SELECT "t"::text AS pk, '), statement
        assert statement.endswith(' ORDER BY "app"."shifts"."t" LIMIT 10'), statement


_MYSQL_SHIFTS = TableDef(
    name="app.shifts",
    columns=[
        ColumnDef(name="t", mysql_type="time", target_type="time", nullable=False),
        ColumnDef(name="v", mysql_type="varchar(10)", target_type="varchar(10)"),
    ],
    primary_key=["t"],
)


class _MySQLTokenSource:
    """A MySQL source's connection: a TIME key comes off the driver as a ``timedelta``."""

    def __init__(self, rows: dict[timedelta, str]) -> None:
        self.rows = rows
        self.statements: list[str] = []

    def execute(self, statement: Any, params: dict) -> list[tuple]:
        self.statements.append(str(statement))
        return sorted(self.rows.items())[: params["sample_size"]]


def test_the_row_diff_sample_meets_a_mysql_sources_time_keys_on_the_target() -> None:
    """A MySQL source's TIME of 24:00:00 is written as 24:00:00, which the target's read
    raised on too. The target hands a time key over as text, and the MySQL driver's
    timedelta is spelled the same way -- str() printed '1:00:00.500000', which no target
    key ever equalled, so every key read as missing on one side and extra on the other."""
    from dsql_migrator.core.models import RowDiffKind
    from dsql_migrator.core.validator import _diff_pks

    source = _MySQLTokenSource({
        timedelta(0): "1",
        timedelta(hours=1, microseconds=500000): "2",
        timedelta(hours=12, minutes=30): "3",
        timedelta(days=1): "4",
    })
    proxy, target = _validation_target(
        {"00:00:00": "1", "01:00:00.5": "2", "12:30:00": "9", "24:00:00": "4"}
    )

    sample = _diff_pks(source, proxy, _MYSQL_SHIFTS, 10, dialect_for(SourceType.MYSQL))

    assert sample is not None
    assert [(f.pk, f.kind) for f in sample.findings] == [
        ("12:30:00", RowDiffKind.VALUE_MISMATCH)
    ]
    assert target.statements[0].startswith('SELECT "t"::text AS pk, ')
    assert target.statements[0].endswith(' ORDER BY "app"."shifts"."t" LIMIT 10')


def test_a_mysql_sources_other_keys_keep_their_native_target_read() -> None:
    """Only a time key is cast for a MySQL source: any other is still compared with the
    MySQL driver's value, by the statement it always ran."""
    from dsql_migrator.core.validation_sql import build_pg_pk_token_sql

    table = TableDef(
        name="app.orders",
        columns=[ColumnDef(name="id", mysql_type="decimal(10,2)", target_type="numeric(10,2)")],
        primary_key=["id"],
    )
    text = build_pg_pk_token_sql(table, "id", 5).as_string(None)
    assert text.startswith('SELECT "id" AS pk, ') and text.endswith(' ORDER BY "id" LIMIT 5')
    # A MySQL TIME kept for durations (remapped to interval) is no time of day either.
    durations = TableDef(
        name="app.d",
        columns=[ColumnDef(name="t", mysql_type="time", target_type="interval")],
        primary_key=["t"],
    )
    assert build_pg_pk_token_sql(durations, "t", 5).as_string(None).startswith(
        'SELECT "t" AS pk, '
    )


def test_a_mysql_time_key_is_spelled_as_the_target_prints_it() -> None:
    from dsql_migrator.core.validator import _norm_pk

    assert _norm_pk(timedelta(0)) == "00:00:00"
    assert _norm_pk(timedelta(hours=1, microseconds=500000)) == "01:00:00.5"
    assert _norm_pk(timedelta(hours=23, minutes=59, seconds=59, microseconds=999999)) == (
        "23:59:59.999999"
    )
    assert _norm_pk(timedelta(days=1)) == "24:00:00"
    # A duration outside a day is no time of day (it never reached a time column).
    assert _norm_pk(timedelta(hours=-1)) == str(timedelta(hours=-1))
    assert _norm_pk(timedelta(hours=25)) == str(timedelta(hours=25))
    # Other keys are unchanged.
    assert _norm_pk(7) == "7" and _norm_pk("24:00:00") == "24:00:00"


def test_a_key_named_pk_is_cast_but_sorted_as_itself() -> None:
    from dsql_migrator.core.validation_sql import build_pg_pk_token_sql

    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="pk", mysql_type="time without time zone", nullable=False)],
        primary_key=["pk"],
    )
    text = build_pg_pk_token_sql(table, "pk", 5, source_is_postgres=True).as_string(None)
    assert text.startswith('SELECT "pk"::text AS pk, ')
    assert text.endswith(' FROM "app"."t" ORDER BY "app"."t"."pk" LIMIT 5')


@pytest.mark.parametrize(
    "pg_type, key_sql",
    [
        ("numeric", 'round(("id")::numeric, 6)::text'),
        ("numeric(10,2)", 'round(("id")::numeric, 2)::text'),
        ("inet", '("id")::inet::text'),
    ],
)
def test_a_postgresql_numeric_or_inet_key_is_read_as_its_token_renders_it(
    pg_type: str, key_sql: str
) -> None:
    """Read as ``pk::text`` on both ends, a bare numeric key printed ``1`` on the source and
    ``1.000000`` on Aurora DSQL (numeric(18,6)), so the row-diff sample called every sampled
    row of a mismatched table both missing and extra. It is rendered as the row's token
    renders the column, at one scale, by the one statement both ends run."""
    from dsql_migrator.core.validation_sql import build_pg_pk_token_sql

    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type=pg_type, nullable=False)],
        primary_key=["id"],
    )
    text = build_pg_pk_token_sql(table, "id", 5, source_is_postgres=True).as_string(None)
    assert text.startswith(f"SELECT {key_sql} AS pk, "), text
    assert text.endswith(' FROM "app"."t" ORDER BY "app"."t"."id" LIMIT 5')
    # An integer key keeps its text read.
    integer = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="integer", nullable=False)],
        primary_key=["id"],
    )
    assert build_pg_pk_token_sql(integer, "id", 5, source_is_postgres=True).as_string(
        None
    ).startswith('SELECT "id"::text AS pk, ')


def test_source_keys_that_read_the_same_are_named_not_collapsed() -> None:
    """Two source rows 1.0000001 and 1.0000002 both read 1.000000 (the numeric(18,6) Aurora
    DSQL merged them into on load): the last one used to replace the first in the sample's
    map, so a table whose target lost a row reported nothing for it."""
    from dsql_migrator.core.validator import _target_pk_tokens

    class _Cursor:
        def __init__(self, rows):
            self.rows = rows

        def execute(self, _statement) -> None:
            pass

        def fetchall(self):
            return self.rows

        def close(self) -> None:
            pass

    class _Connection:
        def __init__(self, rows):
            self.rows = rows

        def cursor(self):
            return _Cursor(self.rows)

    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="numeric", nullable=False)],
        primary_key=["id"],
    )
    source = _target_pk_tokens(
        _Connection([("1.000000", "a"), ("1.000000", "a"), ("2.000000", "c")]), table, "id", 10,
        source_is_postgres=True,
    )
    target = _target_pk_tokens(
        _Connection([("1.000000", "a"), ("2.000000", "c")]), table, "id", 10,
        source_is_postgres=True,
    )
    assert source == {"1.000000": "a+a", "2.000000": "c"}
    assert source["1.000000"] != target["1.000000"] and source["2.000000"] == target["2.000000"]
