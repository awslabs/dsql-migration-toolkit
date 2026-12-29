# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Two source rows whose keys are one key in the type the key column was given.

'7' and '007' of a varchar key are one bigint, and two times of a day one date. The second
row's INSERT is a unique violation that no retry resolves: the load tried 20 times per batch,
stored none of its rows and named "concurrent unique violations". It stops at once now, and
says which key column and which types.

The target double stores a key as its column's type does and compares the SELECT's keys as the
server does. No database is reached.
"""

from __future__ import annotations

import struct
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Callable, Optional

import psycopg
import pytest
from psycopg.adapt import AdaptersMap

from dsql_migrator.core.batched_import import (
    BatchedImporter,
    BatchedImportOptions,
    OnConflictMode,
)
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.target_connection import target_error_hint
from dsql_migrator.core.target_introspector import _declared_type

_SKIP, _NONE = OnConflictMode.SKIP_EXISTING, OnConflictMode.NONE


class _UniqueViolation(Exception):
    sqlstate = "23505"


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


class _Target:
    def __init__(self, *keys: _Key) -> None:
        self.keys = keys
        self.rows: dict[tuple, dict] = {}
        self.statements: list[str] = []
        self.before_insert: Optional[Callable[[], None]] = None

    def _stored(self, row: tuple) -> tuple:
        return tuple(key.store(value) for key, value in zip(self.keys, row))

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
            keys = [self._stored(row) for row in rows]
            if len(set(keys)) < len(keys) or self.rows.keys() & set(keys):
                raise _UniqueViolation("duplicate key value violates unique constraint")
            self.rows.update(zip(keys, rows))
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
        self._target = target

    def cursor(self) -> _Cursor:
        return _Cursor(self._target)

    def close(self) -> None:
        self.closed = True


def _load(target: _Target, keys, mode: OnConflictMode, *, batch: int = 100, parallelism: int = 1):
    names = [key.name for key in target.keys]
    table = TableDef(
        name="app.t",
        columns=[*(ColumnDef(name=k.name, mysql_type=k.source) for k in target.keys),
                 ColumnDef(name="v", mysql_type="int")],
        primary_key=names,
    )
    importer = BatchedImporter(
        BatchedImportOptions(batch_size=batch, parallelism=parallelism),
        connection_factory=lambda: _Connection(target), occ_max_attempts=5, occ_base_delay=0.0,
        sleep=lambda _s: None, jitter=lambda: 0.0,
    )
    rows = ({**dict(zip(names, key)), "v": i} for i, key in enumerate(keys))
    return importer.import_rows(rows, table, on_conflict=mode)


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
    if mode is _NONE:  # an emptied table: the row that is there is the source's
        assert "two source rows of 'app.t' have the same primary key" in message
    else:
        assert "Aurora DSQL already has the primary key of a source row of 'app.t'" in message
        assert "Drop & reload" in message and "keeps the source's keys apart" in _hint(message)
    assert len(target.rows) == 2 and target.statements.count("insert") <= 3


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
    def f32(value: float) -> float:
        return struct.unpack("<f", struct.pack("<f", value))[0]

    real = _Key("f", "float", ("real", None, 24, None, None), 700, lambda v: f"{f32(v):.6g}",
                lambda v: f"{v:.6g}" if v == f32(v) else None)

    class _Real(_Target):
        def answer(self, text: str, values: list) -> tuple:
            rows, count = super().answer(text, values)
            select = self.statements[-1] == "select"
            return ([tuple(map(float, row)) for row in rows] if select else rows), count

    target = _Real(real)
    keys = [(f32(i / 10),) for i in range(1, 6)]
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
