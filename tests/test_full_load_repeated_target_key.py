# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Two source rows whose keys are one key in the type the key column was given.

'7' and '007' of a varchar key are one bigint, and two times of a day one date. The second
row's INSERT is a unique violation that no retry resolves: the load tried 20 times per batch,
stored none of its rows and named "concurrent unique violations". It stops at once now, and
says which key column and which types. In a table that was empty when the load began, a row
whose key is there is never passed over as loaded before: it was lost with no message.

The target double stores a key as its column's type does and compares the SELECT's keys as the
server does. No database is reached.
"""

from __future__ import annotations

import dataclasses
import ipaddress
import struct
import threading
import uuid
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from typing import Any, Callable, Optional

import psycopg
import pytest
from psycopg.adapt import AdaptersMap

import dsql_migrator.ui.data_migration._full_load_engine as engine
from dsql_migrator.core.batched_import import (
    BatchedImporter,
    BatchedImportOptions,
    BatchedImportResult,
    OnConflictMode,
)
from dsql_migrator.core.converter import SchemaConverter, parse_target_declared_types
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.exporter_mysql import ValueConverter, float4_text
from dsql_migrator.core.exporter_postgres import PostgresValueConverter
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.core.target_connection import target_error_hint
from dsql_migrator.core.target_introspector import _declared_type
from dsql_migrator.ui.data_migration._full_load_engine import BatchedTableMigrator

from tests.test_full_load_overlay import _InlineExecutor
from tests.test_g137_mysql_reader_shards import _Handle, _inputs as _split_inputs, _wm
from tests.test_ui_data_migration import (
    _FakeExporter,
    _FakeImporter,
    _FakeWatermarkCapturer,
    _inputs,
    _watermark,
)

_SKIP, _NONE = OnConflictMode.SKIP_EXISTING, OnConflictMode.NONE


class _UniqueViolation(Exception):
    sqlstate = "23505"


class _Conflict(Exception):
    sqlstate = "40001"


class _Refused(Exception):
    sqlstate = "22001"


def _f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def _second(value: Any) -> Any:
    """``value`` rounded to the second, as a (0) type does."""
    day = value if isinstance(value, datetime) else datetime.combine(date(2024, 1, 1), value)
    whole = (day + timedelta(microseconds=500_000)).replace(microsecond=0)
    return whole if isinstance(value, datetime) else whole.time()


class _Key:
    """One key column: its source type, its Aurora DSQL type as information_schema gives it,
    the value it stores for a source value, and what its comparison makes of one."""

    def __init__(self, name: str, source: str, catalog: tuple, oid: int, store: Callable,
                 compare: Optional[Callable] = None) -> None:
        self.name, self.source, self.catalog, self.oid = name, source, catalog, oid
        self.store, self.compare = store, compare or store


_BIGINT = _Key("code", "varchar(60)", ("bigint", None, 64, 0, None), 20, int)
_DATE = _Key("at", "datetime", ("date", None, None, None, 0), 1082,
             lambda v: v.date(), lambda v: v if v.time() != datetime.min.time() else v.date())
_INT = _Key("n", "int", ("integer", None, 32, 0, None), 23, int)
_UUID = _Key("u", "char(36)", ("uuid", None, None, None, None), 2950, uuid.UUID)
# As psycopg reads a real back, and only a value that is one equals it.
_REAL = _Key("f", "double", ("real", None, 24, None, None), 700,
             lambda v: float(float4_text(_f32(v))),
             lambda v: float(float4_text(v)) if v == _f32(v) else None)
_NUMERIC = _Key("d", "double", ("numeric", None, 20, 6, None), 1700, Decimal)


class _Target:
    def __init__(self, *keys: _Key) -> None:
        self.keys = keys
        self.rows: dict[tuple, dict] = {}
        self.statements: list[str] = []
        self.before_insert: Optional[Callable[[], None]] = None
        self.lost_replies = 0  # INSERTs that store their rows and then lose the connection
        # The connection drops once, before it does what is named here (nothing is stored).
        self.drop_at = ""
        self.refused_key: Any = None  # a value whose row Aurora DSQL refuses

    def _stored(self, row: tuple) -> tuple:
        return tuple(key.store(value) for key, value in zip(self.keys, row))

    def drop(self, step: str) -> None:
        if self.drop_at == step:
            self.drop_at = ""
            raise psycopg.OperationalError("connection reset by peer")

    def answer(self, text: str, values: list) -> tuple:
        """``(rows, rowcount)`` of one statement."""
        width = len(self.keys)
        if "information_schema" in text:
            self.statements.append("catalog")
            return [(key.name, *key.catalog) for key in self.keys], -1
        if text.startswith("INSERT"):
            self.statements.append("insert")
            if self.before_insert is not None:
                self.before_insert()
            step = width + 1
            rows = [tuple(values[i:i + step]) for i in range(0, len(values), step)]
            if len(rows) == 1:
                self.drop("insert of one row")
            if self.refused_key in values:
                raise _Refused("value too long for type character varying(9)")
            keys = [self._stored(row) for row in rows]
            if len(set(keys)) < len(keys) or self.rows.keys() & set(keys):
                raise _UniqueViolation("duplicate key value violates unique constraint")
            self.rows.update(zip(keys, rows))
            if self.lost_replies:
                self.lost_replies -= 1
                raise psycopg.OperationalError("server closed the connection unexpectedly")
            return [], len(rows)
        asked = [tuple(values[i:i + width]) for i in range(0, len(values), width)]
        if text.startswith("WITH b"):
            self.statements.append("repeated")
            keys = [self._stored(row) for row in asked]
            return [(len(set(keys)), *(len({key[i] for key in keys}) for i in range(width)))], -1
        if text.startswith("SELECT count(*)"):
            assert text.count("CAST(") == len(values)
            self.statements.append("stored")
            return [(len(self.rows.keys() & {self._stored(row) for row in asked}),)], -1
        self.drop("select")
        self.statements.append("select")
        seen = {tuple(k.compare(v) for k, v in zip(self.keys, row)) for row in asked}
        return [key for key in self.rows if key in seen], -1


class _Cursor:
    def __init__(self, target: _Target) -> None:
        self._target = target
        self.adapters = AdaptersMap(psycopg.adapters)
        self.description = tuple(SimpleNamespace(type_code=key.oid) for key in target.keys)
        self.rowcount, self._rows = -1, []

    def execute(self, query: Any, params: Any = None) -> None:
        text = query if isinstance(query, str) else query.as_string(None)
        values = [] if isinstance(params, dict) else list(params or [])
        self._rows, self.rowcount = self._target.answer(text, values)

    def fetchall(self) -> list:
        return self._rows

    def close(self) -> None:
        return None


class _Connection:
    autocommit, closed = True, False

    def __init__(self, target: _Target) -> None:
        target.drop("connect")
        self._target = target

    def cursor(self) -> _Cursor:
        return _Cursor(self._target)

    def close(self) -> None:
        self.closed = True


def _importer(target: _Target, batch: int, parallelism: int = 1) -> BatchedImporter:
    return BatchedImporter(
        BatchedImportOptions(batch_size=batch, parallelism=parallelism),
        connection_factory=lambda: _Connection(target), occ_max_attempts=5, occ_base_delay=0.0,
        sleep=lambda _s: None, jitter=lambda: 0.0,
    )


def _load(target: _Target, keys, mode: OnConflictMode, *, batch: int = 100, parallelism: int = 1):
    names = [key.name for key in target.keys]
    table = TableDef(
        name="app.t",
        columns=[*(ColumnDef(name=k.name, mysql_type=k.source) for k in target.keys),
                 ColumnDef(name="v", mysql_type="int")],
        primary_key=names,
    )
    rows = ({**dict(zip(names, key)), "v": i} for i, key in enumerate(keys))
    return _importer(target, batch, parallelism).import_rows(rows, table, on_conflict=mode)


def _failed(result, target: _Target) -> str:
    assert (result.failures > 0, result.quarantined, result.rows_loaded) == (
        True, 0, len(target.rows))
    message = str(result.first_error)
    assert "concurrent" not in message and "app.t" in message
    return message


def _hint(message: str) -> str:
    """What the table's failure text adds: it is made from the engine's error."""
    return str(target_error_hint(RuntimeError(f"1 batch(es) failed: {message}")))


_CODES = [("7",), ("8",), ("007",)]
_TIMES = [(datetime(2024, 1, 2, 3),), (datetime(2024, 1, 3),), (datetime(2024, 1, 2, 4),)]


@pytest.mark.parametrize("mode", [_SKIP, _NONE])
@pytest.mark.parametrize("key, keys, types", [
    (_BIGINT, _CODES, "'code' (varchar(60) on the source, bigint on Aurora DSQL)"),
    (_DATE, _TIMES, "'at' (datetime on the source, date on Aurora DSQL)"),
])
def test_two_rows_of_a_batch_with_one_target_key_stop_the_load(mode, key, keys, types) -> None:
    target = _Target(key)
    message = _failed(_load(target, keys, mode), target)
    assert "two source rows of 'app.t' have the same primary key in the Aurora DSQL type" in message
    assert types in message and "keeps the source's keys apart" in _hint(message)
    assert "007" not in message and "2024" not in message
    assert target.statements.count("insert") == 2  # the batch, and the rows not found


@pytest.mark.parametrize("mode", [_SKIP, _NONE])
@pytest.mark.parametrize("key, keys, types", [
    (_BIGINT, _CODES, "'code' (varchar(60) on the source, bigint on Aurora DSQL)"),
    (_DATE, _TIMES, "'at' (datetime on the source, date on Aurora DSQL)"),
])
def test_two_rows_of_two_batches_with_one_target_key_stop_the_load(mode, key, keys, types) -> None:
    target = _Target(key)
    message = _failed(_load(target, keys, mode, batch=2), target)
    assert types in message and "007" not in message and "2024" not in message
    # The row that is there can be another program's as well, which only the user can tell.
    assert "Aurora DSQL already has the primary key of a source row of 'app.t'" in message
    assert "keeps the source's keys apart" in _hint(message)
    emptied = "although the table was empty when the load began" in message
    assert emptied is (mode is _NONE) and ("Drop & reload" in message) is not emptied
    assert ("Stop other writes to the table" in _hint(message)) is emptied
    assert len(target.rows) == 2 and target.statements.count("insert") <= 3


_AT = datetime(2024, 1, 2, 3)
_MERGED = {
    "timestamp(0)": (
        _Key("k", "datetime(6)", ("timestamp without time zone", None, None, None, 0), 1114,
             _second, lambda v: v),
        [_AT, _AT + timedelta(milliseconds=600), _AT + timedelta(seconds=1),
         _AT + timedelta(seconds=2)]),
    "time(0)": (
        _Key("k", "time(6)", ("time without time zone", None, None, None, 0), 1083,
             _second, lambda v: v),
        [time(1, 1, 1, 600_000), time(1, 1, 9), time(1, 1, 2), time(1, 2)]),
    "uuid": (_UUID, [head * 8 + "-0000-0000-0000-000000000001" for head in "ABac"]),
    "inet": (
        _Key("k", "varchar(60)", ("inet", None, None, None, None), 869, ipaddress.ip_interface),
        ["1.2.3.4", "1.2.3.5", "1.2.3.4/32", "1.2.3.6"]),
    "date": (
        _Key("k", "varchar(60)", ("date", None, None, None, 0), 1082,
             lambda v: datetime.strptime(v.replace("-", ""), "%Y%m%d").date()),
        ["2024-01-02", "2024-01-03", "20240102", "2024-01-04"]),
    "char": (
        _Key("k", "varchar(60)", ("character", 10, None, None, None), 1042,
             lambda v: v.rstrip(" ").ljust(10)),
        ["a", "b", "a ", "c"]),
    "real": (_REAL, [0.5000000001, 0.7, 0.5, 0.9]),
    "a key the source repeats": (_INT, [5, 6, 5, 7]),
}


@pytest.mark.parametrize("batches", ["first", "last"])
@pytest.mark.parametrize("key, values", _MERGED.values(), ids=_MERGED)
def test_no_row_of_an_emptied_table_is_passed_over_as_loaded_before(key, values, batches) -> None:
    # The one key is in both batches, whichever is stored first.
    if batches == "last":
        values = values[2:] + values[:2]
    target = _Target(key)
    result = _load(target, [(value,) for value in values], _NONE, batch=2)
    assert "although the table was empty when the load began" in _failed(result, target)
    assert result.conflicts == 0 and len(target.rows) == 2


def test_a_conflict_that_stored_nothing_does_not_make_the_row_the_batchs_own() -> None:
    target = _Target(_INT)
    target.rows[1,] = {}
    refusals = [_Conflict("change conflicts with another transaction")]

    def refuse() -> None:
        if refusals:
            raise refusals.pop()

    target.before_insert = refuse
    result = _load(target, [(1,)], _NONE)
    assert result.failures == 1 and result.conflicts == 0
    assert "although the table was empty" in str(result.first_error)


@pytest.mark.parametrize("step", ["connect", "select"])
def test_a_connection_lost_before_an_insert_does_not_make_the_row_the_batchs_own(step) -> None:
    target = _Target(_INT)
    target.rows[1,] = {}
    target.drop_at = step
    result = _load(target, [(1,)], _NONE)
    assert result.failures == 1 and result.conflicts == 0 and not target.drop_at
    assert "although the table was empty" in str(result.first_error)


_FOUND = [
    (_INT, [(1,), (2,)]),
    (_UUID, [(value,) for value in _MERGED["uuid"][1][:2]]),
    (_REAL, [(_f32(0.1),), (_f32(7.038531e-26),)]),
]


@pytest.mark.parametrize("mode, key, keys", [
    *[(mode, *case) for mode in (_SKIP, _NONE) for case in _FOUND],
    # The SELECT does not find these as the source has them. In an emptied table they are
    # counted in the column's type; an append cannot tell them from an earlier load's rows.
    (_NONE, _BIGINT, _CODES[:2]), (_NONE, _DATE, _TIMES[:2]), (_NONE, _REAL, [(0.1,), (0.7,)]),
])
def test_a_batch_whose_reply_was_lost_is_found_stored(mode, key, keys) -> None:
    target = _Target(key)
    target.lost_replies = 1
    result = _load(target, keys, mode)
    assert (result.failures, result.rows_loaded, result.conflicts) == (0, 0, 2)
    assert len(target.rows) == 2


def _numbers(source: str) -> list:
    """The keys the exporter of a ``source`` column sends for a numeric one."""
    table = TableDef(name="app.t", columns=[ColumnDef(name="d", mysql_type=source)],
                     primary_key=["d"])
    made = PostgresValueConverter if source == "real" else ValueConverter
    read = (lambda v: v) if source in ("double", "real") else _f32
    return [(made(table, target_types={"d": "numeric"}).convert_value("d", read(value)),)
            for value in (0.1, 1234.5, 2.0)]


@pytest.mark.parametrize("source", ["double", "float", "float(10,2)", "real"])
def test_a_floating_point_key_held_as_a_numeric_is_found(source) -> None:
    keys = _numbers(source)
    target = _Target(_NUMERIC)
    target.lost_replies = 1
    assert _load(target, keys[:2], _NONE).failures == 0
    result = _load(target, keys, _SKIP)
    assert (result.failures, result.rows_loaded, result.conflicts) == (0, 1, 2)


@pytest.mark.parametrize("mode, key, keys, stored", [
    (_SKIP, _BIGINT, [("7",), ("8",)], 7),
    (_NONE, _BIGINT, [("7",), ("8",)], 7),
    (_NONE, _NUMERIC, [(Decimal("0.1"),), (Decimal("0.7"),)], Decimal("0.1")),
])
def test_another_programs_row_is_not_called_a_second_source_row(mode, key, keys, stored) -> None:
    target = _Target(key)
    target.rows[stored,] = {}
    message = str(_load(target, keys, mode).first_error)
    assert "already has the primary key" in message and "two source rows" not in message
    assert len(target.rows) == 1


def test_two_rows_of_a_batch_with_a_key_of_an_earlier_load_are_named() -> None:
    target = _Target(_UUID)
    keys = [(value,) for value in _MERGED["uuid"][1]]
    assert _load(target, keys[:2], _SKIP).failures == 0
    message = str(_load(target, keys, _SKIP).first_error)
    assert "two source rows of 'app.t' have the same primary key in the Aurora DSQL type" in message
    assert "'u' (char(36) on the source, uuid on Aurora DSQL)" in message


def test_the_load_ends_without_reading_the_rest_of_the_table() -> None:
    read = []

    def keys():
        for i in range(10_000):
            read.append(i)
            yield (("7", "007")[i] if i < 2 else str(100 + i),)

    target = _Target(_BIGINT)
    result = _load(target, keys(), _SKIP, batch=2, parallelism=2)
    assert result.failures > 0 and not result.cancelled
    assert "two source rows" in str(result.first_error)
    assert len(read) < 200


def test_a_composite_key_names_the_column_that_merges() -> None:
    target = _Target(_INT, _BIGINT)
    message = _failed(_load(target, [(1, "7"), (2, "7"), (1, "007")], _SKIP), target)
    assert "'code' (varchar(60)" in message and "'n'" not in message


def test_a_key_that_the_source_repeats_is_not_blamed_on_a_type() -> None:
    target = _Target(_BIGINT)
    message = _failed(_load(target, [("7",), ("7",)], _NONE), target)
    assert "the source repeats the values of key column 'code'" in message
    assert "a primary key that is unique at the source" in _hint(message)


@pytest.mark.parametrize("key, keys", [(_BIGINT, _CODES[:2]), (_DATE, _TIMES[:2])])
def test_an_append_over_an_earlier_load_says_how_to_load_the_table_again(key, keys) -> None:
    target = _Target(key)
    assert _load(target, keys, _SKIP).failures == 0
    message = str(_load(target, keys, _SKIP).first_error)
    assert "Choose Drop & reload for this table" in message
    assert "can be from an earlier load" in _hint(message)
    assert len(target.rows) == 2


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_manual_names_the_key_types_that_an_append_cannot_continue(language: str) -> None:
    manual = Path(__file__).resolve().parents[1] / "docs" / "manual" / language / "03-full-load.md"
    (paragraph,) = [p for p in manual.read_text(encoding="utf-8").split("\n\n") if "`2026-01-31`" in p]
    assert all(name in paragraph for name in ("`date`", "`timestamptz`", "`timestamp`", "**Drop & reload**"))


def test_an_append_stops_at_once_when_only_some_keys_have_another_spelling() -> None:
    # The SELECT finds every key, and only the ones that a date is written as equal the source's.
    key = _Key("k", "varchar(60)", ("date", None, None, None, 0), 1082,
               lambda v: datetime.strptime(v.replace("/", "-"), "%Y-%m-%d").date())
    target, keys = _Target(key), [("2001-01-01",), ("2001/01/02",), ("2001-01-03",), ("2001/01/04",)]
    assert _load(target, keys, _SKIP).failures == 0
    target.statements.clear()
    message = str(_load(target, keys, _SKIP).first_error)
    assert "Choose Drop & reload for this table" in message and "concurrent" not in message
    assert "can be from an earlier load" in _hint(message)
    assert target.statements.count("insert") == 2 and len(target.rows) == 4


def test_a_key_another_writer_inserts_first_is_still_only_skipped() -> None:
    target = _Target(_INT)
    target.rows[1,] = {}

    def race() -> None:  # between the SELECT and the INSERT of the rows it did not find
        if target.statements[-2:] == ["select", "insert"]:
            target.rows[3,] = {}

    target.before_insert = race
    result = _load(target, [(1,), (2,), (3,)], _SKIP)
    assert (result.failures, result.rows_loaded, result.conflicts) == (0, 1, 2)
    assert target.statements.count("repeated") == target.statements.count("stored") == 1


def test_a_catalog_that_cannot_be_read_keeps_the_retries() -> None:
    target = _Target(_BIGINT)
    answer = target.answer

    def refuse(text: str, values: list) -> tuple:
        if "information_schema" in text:
            raise RuntimeError("catalog down")
        return answer(text, values)

    target.answer = refuse
    result = _load(target, _CODES, _SKIP)
    assert "exhausted 5 attempts due to concurrent unique violations" in str(result.first_error)


def test_a_single_precision_key_that_is_there_is_skipped() -> None:
    # The source's key is the exact number; psycopg reads a real back as 0.1, 0.2, ...
    # 7.038531e-26, made a real again from that decimal as a double, is its neighbour.
    target = _Target(_REAL)
    keys = [(_f32(value),) for value in (0.1, 0.2, 7.038531e-26, 0.4, 0.5)]
    assert _load(target, keys[:3], _SKIP).rows_loaded == 3
    result = _load(target, keys, _SKIP)
    assert (result.failures, result.rows_loaded, result.conflicts) == (0, 2, 3)


@pytest.mark.parametrize("catalog, declared", [
    (("character varying", 5, None, None, None), "varchar(5)"),
    (("character", 8, None, None, None), "char(8)"),
    (("character varying", None, None, None, None), "varchar"),
    (("numeric", None, 20, 4, None), "numeric(20,4)"),
    (("numeric", None, 10, 0, None), "numeric(10,0)"),
    (("bigint", None, 64, 0, None), "bigint"),
    (("date", None, None, None, 0), "date"),
    (("timestamp without time zone", None, None, None, 0), "timestamp(0)"),
    (("timestamp with time zone", None, None, None, 3), "timestamp(3) with time zone"),
    (("time without time zone", None, None, None, 6), "time(6)"),
    (("uuid", None, None, None, None), "uuid"),
])
def test_a_catalog_type_is_named_as_a_ddl_writes_it(catalog, declared) -> None:
    assert _declared_type(*catalog) == declared


def test_a_date_kept_apart_loads() -> None:
    target = _Target(_DATE)
    keys = [(datetime(2024, 1, 1) + timedelta(days=i, hours=i),) for i in range(5)]
    assert _load(target, keys, _NONE, batch=2).rows_loaded == 5
    assert set(target.rows) == {(date(2024, 1, 1) + timedelta(days=i),) for i in range(5)}


# --- an append counts the rows of a table whose key an edit changed ----------------------


def _append(edit: tuple = ("", ""), *, primary_key=("u",), found: int = 2, stored: int = 3,
            recreator: Any = None, **inputs: Any) -> list:
    """One table's append: 2 rows loaded, ``found`` passed over, ``stored`` on Aurora DSQL.
    ``edit``: the text of the converted DDL to replace, and with what. Returns the counts
    that were read."""
    table = TableDef(name="app.t", columns=[
        ColumnDef(name="u", mysql_type="char(36)", nullable=False),
        ColumnDef(name="v", mysql_type="varchar(9)", nullable=False)], primary_key=["u"])
    conversion = SchemaConverter().convert_table(table)
    assert edit[0] in conversion.target_ddl
    conversion = conversion.model_copy(
        update={"target_ddl": conversion.target_ddl.replace(*edit, 1)})

    class _Importer(_FakeImporter):
        def import_rows(self, *args: Any, **kwargs: Any) -> BatchedImportResult:
            super().import_rows(*args, **kwargs)
            return BatchedImportResult(rows_loaded=2, conflicts=found)

    counts = []
    BatchedTableMigrator(
        dataclasses.replace(_inputs(), table_conversions={"app.t": conversion}, **inputs),
        exporter=_FakeExporter({"app.t": [{"u": "a", "v": "b"}]}),
        watermark_capturer=_FakeWatermarkCapturer(_watermark()),
        importer_factory=lambda _inputs: _Importer(),
        target_counter=lambda t: counts.append(t.name) or stored, table_recreator=recreator,
        target_pk_reader=lambda _t: list(primary_key), target_generated_reader=lambda _t: set(),
        target_unique_keys_reader=lambda _t: [list(primary_key)],
    ).migrate_table(table)
    return counts


_EDIT = ("CHAR(36)", "UUID")


def test_an_append_that_passed_over_a_second_source_row_fails() -> None:
    with pytest.raises(RuntimeError) as raised:
        _append(_EDIT)
    message = str(raised.value)
    assert ("two source rows of 'app.t' have the same primary key in the Aurora DSQL type of key "
            "column 'u' (char(36) on the source, uuid on Aurora DSQL)") in message
    assert "Aurora DSQL has 3 row(s) for 4 source rows" in message
    assert "keeps the source's keys apart" in _hint(message)


def test_an_append_onto_another_key_fails_when_that_key_repeats() -> None:
    with pytest.raises(RuntimeError, match="the source repeats the values of key column 'v'"):
        _append(('PRIMARY KEY ("u")', 'PRIMARY KEY ("v")'), primary_key=("v",))


def test_a_replaced_table_counts_the_rows_that_were_found_stored_too() -> None:
    replaced = {"replace_tables": frozenset({"app.t"}), "recreator": lambda _t: []}
    with pytest.raises(RuntimeError, match="two source rows of 'app.t'"):
        _append(_EDIT, **replaced)
    with pytest.raises(RuntimeError, match=r"target has 3 row\(s\) but 4 were loaded"):
        _append(**replaced)
    assert _append(_EDIT, stored=4, **replaced) == _append(stored=4, **replaced) == ["app.t"]


def test_an_append_reads_a_count_only_when_a_row_can_be_lost() -> None:
    assert _append(_EDIT, stored=4) == ["app.t"]
    assert _append(_EDIT, found=0) == []
    assert _append() == []  # the converted key keeps the source's keys apart
    assert _append(("VARCHAR(9)", "TEXT")) == []  # not a key column
    assert _append(_EDIT, cdc_coexisting=True) == []  # CDC adds and deletes rows meanwhile


# --- the run: one reader, or a table split between readers --------------------------------


@pytest.fixture
def run_load(monkeypatch):
    """One run of the process path over one PostgreSQL table with the key (id, u), its workers
    inline and real, as its importers are. Batches of two rows; ``shards`` readers. ``edited``:
    u is a uuid on Aurora DSQL. The counts that were read are in ``counted``."""
    table = TableDef(name="app.t", columns=[
        ColumnDef(name="id", mysql_type="integer", nullable=False),
        ColumnDef(name="u", mysql_type="character varying(36)", nullable=False),
        ColumnDef(name="v", mysql_type="integer")], primary_key=["id", "u"])

    def run(target, keys, *, shards, replace=False, edited=True, coexisting=False, counter=None):
        base = _split_inputs([table], cdc=False, source=SourceType.POSTGRES,
                             replace=["app.t"] if replace else ())
        ddl = engine._derived_table_conversion(
            dataclasses.replace(base, table_conversions={}), table)
        assert "VARCHAR(36)" in ddl.target_ddl
        inputs = dataclasses.replace(
            base, cdc_coexisting=coexisting, table_conversions={"app.t": ddl.model_copy(update={
                "target_ddl": ddl.target_ddl.replace("VARCHAR(36)", "UUID")}) if edited else ddl})
        exporter = _FakeExporter(
            {"app.t": [{"id": i, "u": u, "v": n} for n, (i, u) in enumerate(keys)]})
        exporter.shard_ranges_by_table["app.t"] = [(None, 2), (2, None)][:shards]
        counted: list = []

        def _count(_table):
            counted.append(len(target.rows))
            return counter() if counter else counted[-1]

        class _Migrator(BatchedTableMigrator):
            def __init__(self, run_inputs):
                super().__init__(
                    run_inputs, exporter=exporter, watermark_capturer=object(),
                    importer_factory=lambda _i: _importer(target, 2), target_counter=_count,
                    table_recreator=lambda _t: target.rows.clear() or [],
                    target_pk_reader=lambda t: list(t.primary_key),
                    target_generated_reader=lambda _t: set(),
                    target_unique_keys_reader=lambda t: [list(t.primary_key)],
                )

        monkeypatch.setattr(engine, "BatchedTableMigrator", _Migrator)
        handle, log = _Handle(["app.t"]), ErrorLogStore()
        run.handle = handle
        counts = engine._migrate_tables_in_parallel(
            handle, "j", [table], _Migrator(inputs), log,
            watermark=_wm(binlog=False, counts={"app.t": 5000}), fresh_watermark=True)
        [chunk] = handle.job.chunks
        assert exporter.streamed == ["app.t"] * shards
        return SimpleNamespace(
            status=chunk.status, counts=counts, counted=counted, chunk=chunk,
            errors=[record.message for record in log.records("j")])

    for name, value in (("TABLE_PARALLELISM", "2"), ("READER_SHARDS", "2"),
                        ("SHARD_MIN_ROWS", "1000")):
        monkeypatch.setenv(f"DSQL_MIGRATOR_FULL_LOAD_{name}", value)
    monkeypatch.setattr(engine, "ProcessPoolExecutor", _InlineExecutor)
    monkeypatch.setattr(engine, "_PROCESS_LAUNCH_STAGGER_SECONDS", 0)
    monkeypatch.setattr(engine, "_open_shared_snapshot", lambda _m, _d: (None, None, "snap-1"))
    monkeypatch.setattr(engine, "_worker_progress_queue", None)
    monkeypatch.setattr(engine, "_worker_cancel_event", None)
    return run


_ID = _Key("id", "integer", ("integer", None, 32, 0, None), 23, int)
_IDS = [head * 8 + "-0000-0000-0000-000000000001" for head in "ABac"]
_TWINS = [(1, _IDS[0]), (1, _IDS[1]), (1, _IDS[2]), (2, _IDS[3])]  # the third is the first


@pytest.mark.parametrize("shards", [1, 2])
def test_a_table_that_lost_a_second_source_row_fails_however_it_is_read(run_load, shards) -> None:
    loaded = run_load(_Target(_ID, _UUID), _TWINS, shards=shards)
    assert (loaded.status, loaded.counts, loaded.counted) == ("FAILED", (1, 0, 0), [3])
    [message] = loaded.errors
    assert ("two source rows of 'app.t' have the same primary key in the Aurora DSQL type of key "
            "column 'u' (character varying(36) on the source, uuid on Aurora DSQL). Aurora DSQL "
            "has 3 row(s) for 4 source rows") in message
    assert "keeps the source's keys apart" in message and "AAAA" not in message


@pytest.mark.parametrize("shards, keys", [(1, _TWINS[:3]), (2, _TWINS)])
def test_a_replaced_table_whose_one_row_batch_was_passed_over_fails(run_load, shards, keys) -> None:
    # The twin is alone in its batch, and the connection drops as its INSERT is sent. Whether
    # that INSERT stored the row, the importer cannot tell; the count can.
    target = _Target(_ID, _UUID)
    target.drop_at = "insert of one row"
    loaded = run_load(target, keys, shards=shards, replace=True)
    assert not target.drop_at
    assert loaded.status == "FAILED" and loaded.counted == [len(keys) - 1]
    assert "two source rows of 'app.t' have the same primary key" in loaded.errors[-1]


def test_a_split_table_that_fails_still_names_the_rows_that_were_refused(run_load) -> None:
    target = _Target(_ID, _UUID)
    target.refused_key = _TWINS[3][1]
    loaded = run_load(target, _TWINS, shards=2)
    assert (loaded.status, loaded.counts, loaded.counted) == ("FAILED", (1, 0, 0), [2])
    refused, message = loaded.errors  # the table's own reason last: the screen shows that one
    assert "value too long" in refused and "two source rows of 'app.t'" in message


@pytest.mark.parametrize("shards", [1, 2])
def test_a_table_whose_rows_were_all_there_or_all_stored_is_done(run_load, shards) -> None:
    keys = [_TWINS[0], _TWINS[1], (1, _IDS[3]), _TWINS[3]]
    target = _Target(_ID, _UUID)
    first = run_load(target, keys, shards=shards)
    assert (first.status, first.counted) == ("DONE", [])  # nothing was passed over: no count
    again = run_load(target, keys, shards=shards)
    assert (again.status, again.counted, again.errors) == ("DONE", [4], [])
    assert (again.chunk.rows_loaded, again.chunk.rows_skipped) == (0, 4)
    target.lost_replies = 1  # stored, and taken for the batch's own on the retry
    replaced = run_load(target, keys, shards=shards, replace=True)
    assert (replaced.status, replaced.counted) == ("DONE", [4])


def test_a_split_table_is_counted_only_when_a_row_can_be_lost(run_load) -> None:
    target = _Target(_ID, _Key("u", "character varying(36)",
                               ("character varying", 36, None, None, None), 1043, str))
    for _ in range(2):
        assert run_load(target, _TWINS, shards=2, edited=False).counted == []
    assert len(target.rows) == 4
    assert run_load(_Target(_ID, _UUID), _TWINS, shards=2, coexisting=True).counted == []


def test_a_count_that_does_not_answer_does_not_hold_a_stop(run_load, monkeypatch) -> None:
    monkeypatch.setattr(engine, "_CANCEL_GRACE_SECONDS", 0.0)
    answer = threading.Event()

    def _count():
        run_load.handle.cancelled = True
        answer.wait(20)

    started = monotonic()
    try:
        loaded = run_load(_Target(_ID, _UUID), _TWINS, shards=2, counter=_count)
    finally:
        answer.set()
    assert loaded.status == "FAILED" and monotonic() - started < 10


def test_a_declared_type_keeps_its_length_precision_and_scale() -> None:
    assert parse_target_declared_types(
        'CREATE TABLE "app"."t" ("a" timestamp(0), "b" numeric(20,2) NOT NULL, "c" varchar(5), '
        '"d" uuid, PRIMARY KEY ("d"))'
    ) == {"a": "timestamp(0)", "b": "decimal(20, 2)", "c": "varchar(5)", "d": "uuid"}
    assert parse_target_declared_types("") == {}
