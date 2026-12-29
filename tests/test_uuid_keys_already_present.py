# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The importer's already-present check over a ``uuid`` key loaded from text.

A MySQL ``CHAR(36)`` key whose target type was changed to ``uuid`` in Schema Conversion loads
once. The check that finds the rows already there (an append, a retried batch whose commit
acknowledgement was lost) then compared the source's text with psycopg's ``uuid.UUID``: no
present key ever matched, every row was inserted again into a 23505, and the batch failed with
"concurrent unique violations" although nothing ran concurrently.

The target double finds a key by its uuid value, as the server does, and loads the keys it
returns through psycopg's own loaders. Nothing here connects anywhere.
"""

from __future__ import annotations

import uuid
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

_UUID_OID = 2950
_OID_OID = 26  # psycopg loads it as an int: a type the check does not normalise

# One value in three spellings PostgreSQL accepts for a uuid.
_KEY = uuid.UUID("0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9")
_SPELLINGS = [str(_KEY), str(_KEY).upper(), _KEY.hex]


class _UniqueViolation(Exception):
    sqlstate = "23505"


class _Table:
    def __init__(self, oid: int = _UUID_OID) -> None:
        self.oid = oid
        self.rows: dict[str, dict] = {}
        self.selects = 0
        self.lose_next_commit_reply = False

    def stored(self, value: object) -> str:
        return str(uuid.UUID(str(value))) if self.oid == _UUID_OID else str(value)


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
        if "information_schema" in text:  # the column types, for a message: not read here
            self._rows = []
            return
        if text.lstrip().upper().startswith("SELECT"):
            self._table.selects += 1
            present = [k for k in map(self._table.stored, values) if k in self._table.rows]
            self.description = (SimpleNamespace(type_code=self._table.oid),)
            loader = self.adapters.get_loader(self._table.oid, Format.TEXT)
            self._rows = [(loader(self._table.oid).load(k.encode()),) for k in present]
            return
        rows = [{"id": values[i], "v": values[i + 1]} for i in range(0, len(values), 2)]
        keys = [self._table.stored(row["id"]) for row in rows]
        if any(k in self._table.rows for k in keys):
            raise _UniqueViolation("duplicate key value violates unique constraint")
        self._table.rows.update(zip(keys, rows))
        self.rowcount = len(rows)
        if self._table.lose_next_commit_reply:
            self._table.lose_next_commit_reply = False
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


def _load(rows: list[dict], table: _Table, mode: OnConflictMode):
    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=mode),
        connection_factory=lambda: _Connection(table),
        occ_max_attempts=4,
        occ_base_delay=0.0,
        sleep=lambda _s: None,
        jitter=lambda: 0.0,
    )
    definition = TableDef(
        name="app.users",
        columns=[
            ColumnDef(name="id", mysql_type="char(36)", nullable=False),
            ColumnDef(name="v", mysql_type="varchar(20)"),
        ],
        primary_key=["id"],
    )
    return importer.import_rows(rows, definition)


def _rows(count: int) -> list[dict]:
    return [{"id": str(uuid.UUID(int=i)), "v": f"n{i}"} for i in range(1, count + 1)]


def test_an_append_skips_the_uuid_keys_already_loaded() -> None:
    table = _Table()
    assert _load(_rows(30), table, OnConflictMode.SKIP_EXISTING).rows_loaded == 30

    result = _load(_rows(50), table, OnConflictMode.SKIP_EXISTING)

    assert (result.failures, result.rows_loaded, result.conflicts) == (0, 20, 30)
    assert len(table.rows) == 50


def test_a_clean_load_recovers_a_lost_commit_reply_on_a_uuid_key() -> None:
    table = _Table()
    table.lose_next_commit_reply = True

    result = _load(_rows(10), table, OnConflictMode.NONE)

    assert (result.failures, result.conflicts) == (0, 10)
    assert len(table.rows) == 10


@pytest.mark.parametrize("spelling", _SPELLINGS)
def test_every_spelling_of_a_uuid_is_one_key(spelling: str) -> None:
    description = (SimpleNamespace(type_code=_UUID_OID),)
    assert _normalize_key((spelling,), description) == _normalize_key((_KEY,), description)


def test_text_that_is_not_a_uuid_stays_as_it_is() -> None:
    description = (SimpleNamespace(type_code=_UUID_OID),)
    assert _normalize_key(("not-a-uuid",), description) == ("not-a-uuid",)


def test_present_keys_that_compare_with_none_of_the_batch_name_the_key_type() -> None:
    # The SELECT is filtered by exactly the batch's keys, so a returned row whose key equals
    # none of them is a type the comparison does not know, never a concurrent insert.
    table = _Table(_OID_OID)
    rows = [{"id": str(i), "v": "x"} for i in range(1, 6)]
    assert _load(rows, table, OnConflictMode.SKIP_EXISTING).rows_loaded == 5

    result = _load(rows, table, OnConflictMode.SKIP_EXISTING)

    assert result.failures == 1 and len(table.rows) == 5
    message = str(result.first_error)
    assert "concurrent" not in message
    assert "'id'" in message and "oid" in message and "Drop & reload" in message
    assert table.selects == 1  # said at once, not after every retry
