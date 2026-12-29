# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The importer's already-present check over a number or date key held as text.

A key of another type (an ``INT``, a ``DATE``) whose target type was changed to ``text``,
``varchar`` or ``char`` in Schema Conversion loads: Aurora DSQL casts what an INSERT assigns.
A comparison is not cast, so the check that finds the rows already there (an append, a retried
batch whose commit reply was lost) was refused with 42883 (``text = smallint`` has no
operator), and every row already on Aurora DSQL was split out, quarantined and reported as
dropped.

The target double refuses such a comparison as the server does, by the type psycopg gives each
parameter, and stores the text the server's cast gives. Nothing here connects anywhere.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Optional

import psycopg
import pytest
from psycopg.adapt import AdaptersMap, PyFormat, Transformer
from psycopg.pq import Format

from dsql_migrator.core.batched_import import (
    BatchedImporter,
    BatchedImportOptions,
    OnConflictMode,
    _key_text,
)
from dsql_migrator.core.exporter import ValueConverter
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import _checksum_kind

_INT8, _TEXT, _BPCHAR, _VARCHAR = 20, 25, 1042, 1043


class _Refused(Exception):
    def __init__(self, sqlstate: str, message: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _Table:
    """``app.t`` with the key columns ``k0..`` of the types ``oids``. ``cast`` is the text the
    server stores for a value that goes into a character column."""

    def __init__(self, oids: tuple, cast: Callable[[Any], str]) -> None:
        self.oids = oids
        self.cast = cast
        self.keys: set[tuple] = set()
        self.refused_selects = 0
        self.selects = 0
        self.lose_next_commit_reply = False

    def stored(self, position: int, value: Any) -> str:
        if self.oids[position] == _INT8 or isinstance(value, str):
            return str(value)
        return self.cast(value)


class _Cursor:
    def __init__(self, table: _Table) -> None:
        self._table = table
        self.adapters = AdaptersMap(psycopg.adapters)
        self.description = None
        self.rowcount = -1
        self._rows: list[tuple] = []

    def execute(self, query: Any, params: Optional[list] = None) -> None:
        table, width = self._table, len(self._table.oids)
        text = query if isinstance(query, str) else query.as_string(None)
        values = list(params or [])
        if text.lstrip().upper().startswith("SELECT"):
            table.selects += 1
            for i, value in enumerate(values):
                oid = Transformer().get_dumper(value, PyFormat.TEXT).oid
                if table.oids[i % width] != _INT8 and oid:
                    table.refused_selects += 1
                    raise _Refused("42883", "operator does not exist: text = smallint")
            asked = {
                tuple(table.stored(j, values[i + j]) for j in range(width))
                for i in range(0, len(values), width)
            }
            self.description = tuple(SimpleNamespace(type_code=oid) for oid in table.oids)
            self._rows = [
                tuple(
                    self.adapters.get_loader(oid, Format.TEXT)(oid).load(
                        (k + "  " if oid == _BPCHAR else k).encode()
                    )
                    for oid, k in zip(table.oids, key)
                )
                for key in asked & table.keys
            ]
            return
        step = width + 1
        keys = [
            tuple(table.stored(j, values[i + j]) for j in range(width))
            for i in range(0, len(values), step)
        ]
        if table.keys & set(keys):
            raise _Refused("23505", "duplicate key value violates unique constraint")
        table.keys.update(keys)
        self.rowcount = len(keys)
        if table.lose_next_commit_reply:
            table.lose_next_commit_reply = False
            raise psycopg.OperationalError("server closed the connection unexpectedly")

    def fetchall(self) -> list[tuple]:
        return self._rows

    def close(self) -> None:
        return None


class _Connection:
    autocommit = True
    closed = False

    def __init__(self, table: _Table) -> None:
        self._table = table

    def cursor(self) -> _Cursor:
        return _Cursor(self._table)

    def close(self) -> None:
        self.closed = True


def _load(keys: list[tuple], table: _Table, mode: OnConflictMode, batch_size: int = 1000):
    names = [f"k{i}" for i in range(len(table.oids))]
    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=mode, batch_size=batch_size, parallelism=1),
        connection_factory=lambda: _Connection(table),
        occ_max_attempts=4,
        occ_base_delay=0.0,
        sleep=lambda _s: None,
        jitter=lambda: 0.0,
    )
    definition = TableDef(
        name="app.t",
        columns=[ColumnDef(name=n, mysql_type="int", nullable=False) for n in names]
        + [ColumnDef(name="v", mysql_type="varchar(20)")],
        primary_key=names,
    )
    rows = [{**dict(zip(names, key)), "v": "x"} for key in keys]
    return importer.import_rows(rows, definition)


_CASES = {
    "int": (lambda i: i, str),
    "decimal": (lambda i: Decimal("1000.50") + i, str),
    "whole decimal": (lambda i: Decimal(f"{i}.00"), str),
    "date": (lambda i: date(987, 1, 1) + timedelta(days=i), lambda v: v.isoformat()),
    "datetime": (
        lambda i: datetime(2024, 1, 2, 3, 4, 5) + timedelta(seconds=i),
        lambda v: f"{v:%Y-%m-%d %H:%M:%S}",
    ),
    "datetime with a fraction": (
        lambda i: datetime(2024, 1, 2, 3, 4, 5, 120000) + timedelta(seconds=i),
        lambda v: f"{v:%Y-%m-%d %H:%M:%S}.12",
    ),
    "time": (lambda i: time(8, 30, i), lambda v: f"{v:%H:%M:%S}"),
    "time with a fraction": (lambda i: time(8, 30, i, 500000), lambda v: f"{v:%H:%M:%S}.5"),
    "uuid": (lambda i: uuid.UUID(int=i), str),
    "binary": (lambda i: bytes([0, 171, i]), lambda v: "\\x" + v.hex()),
}


@pytest.mark.parametrize("oid", [_TEXT, _VARCHAR, _BPCHAR])
@pytest.mark.parametrize("case", _CASES)
def test_an_append_skips_the_keys_already_held_as_text(case: str, oid: int) -> None:
    key, cast = _CASES[case]
    table = _Table((oid,), cast)
    assert _load([(key(i),) for i in range(30)], table, OnConflictMode.SKIP_EXISTING).rows_loaded == 30

    result = _load([(key(i),) for i in range(50)], table, OnConflictMode.SKIP_EXISTING)

    assert (result.failures, result.quarantined) == (0, 0), result.first_error
    assert (result.rows_loaded, result.conflicts) == (20, 30)
    assert len(table.keys) == 50


@pytest.mark.parametrize("case", ["int", "date"])
def test_a_clean_load_recovers_a_lost_commit_reply_on_a_key_held_as_text(case: str) -> None:
    key, cast = _CASES[case]
    table = _Table((_TEXT,), cast)
    table.lose_next_commit_reply = True

    result = _load([(key(i),) for i in range(10)], table, OnConflictMode.NONE)

    assert (result.failures, result.quarantined, result.conflicts) == (0, 0, 10)
    assert len(table.keys) == 10


def test_only_one_column_of_the_key_is_held_as_text() -> None:
    # (room INT, starts TIME -> text), what the TIME note advises for a key with durations.
    table = _Table((_INT8, _TEXT), lambda v: f"{v:%H:%M:%S}")
    keys = [(room, time(8, minute)) for room in range(5) for minute in range(4)]
    assert _load(keys[:12], table, OnConflictMode.SKIP_EXISTING).rows_loaded == 12

    result = _load(keys, table, OnConflictMode.SKIP_EXISTING)

    assert (result.failures, result.quarantined) == (0, 0), result.first_error
    assert (result.rows_loaded, result.conflicts) == (8, 12)


def test_the_refused_comparison_is_sent_once_for_the_table() -> None:
    table = _Table((_TEXT,), str)
    keys = [(i,) for i in range(40)]
    _load(keys, table, OnConflictMode.SKIP_EXISTING)

    result = _load(keys, table, OnConflictMode.SKIP_EXISTING, batch_size=10)

    assert (result.failures, result.conflicts) == (0, 40)
    assert (table.refused_selects, table.selects) == (1, 5)


def test_a_key_whose_text_is_not_known_fails_the_table_and_drops_no_row() -> None:
    # A double as text is Aurora DSQL's own spelling, which is not guessed at.
    table = _Table((_TEXT,), str)
    keys = [(i + 0.5,) for i in range(5)]
    _load(keys, table, OnConflictMode.SKIP_EXISTING)

    result = _load(keys, table, OnConflictMode.SKIP_EXISTING)

    assert (result.failures, result.quarantined) == (1, 0)
    message = str(result.first_error)
    assert "'k0'" in message and "Drop & reload" in message
    assert "unknown" not in message


# What PyMySQL returns for a value of the contract's driver_type.
_DRIVER = {
    "int": int,
    "str": str,
    "decimal": Decimal,
    "float": float,
    "bytes": bytes.fromhex,
    "date": date.fromisoformat,
    "datetime": datetime.fromisoformat,
    "timedelta": lambda micros: timedelta(microseconds=int(micros)),
}


def test_full_load_and_cdc_hold_a_mysql_key_as_the_same_text() -> None:
    """The contract the CDC sink's DsqlSinkEditedTypeBindTest reads too: a key the two write
    differently is a row an UPDATE adds again and a DELETE does not find, with no error."""
    contract = Path(__file__).parent / "fixtures" / "text_key_contract.tsv"
    java_copy = (
        Path(__file__).parent.parent
        / "connectors/dsql-sink/src/test/resources/text_key_contract.tsv"
    )
    assert contract.read_bytes() == java_copy.read_bytes(), "the two copies differ"
    header, *rows = [
        line.split("\t")
        for line in contract.read_text(encoding="utf-8").splitlines()
        if not line.startswith("#")
    ]
    assert header[-1] == "text" and len(rows) >= 20
    for mysql_type, _sent_as, _sent, driver_type, driver_value, text in rows:
        table = TableDef(
            name="app.t",
            columns=[ColumnDef(name="k", mysql_type=mysql_type, nullable=False)],
            primary_key=["k"],
        )
        for target in ("text", "varchar(64)", "char(64)"):
            converter = ValueConverter(table, target_types={"k": target})
            value = _DRIVER[driver_type](driver_value)
            loaded = converter.row_converter(["k"])((value,))["k"]
            assert _key_text(loaded) == text, (mysql_type, target)
            if driver_type == "datetime":
                # CHECKSUM compares it with MySQL's six digits, trimmed.
                column = table.columns[0].model_copy(update={"target_type": target})
                assert _checksum_kind(column) == "text_timestamp"
                fixed = value.strftime("%Y-%m-%d %H:%M:%S.%f")
                assert fixed.rstrip("0").rstrip(".") == text
