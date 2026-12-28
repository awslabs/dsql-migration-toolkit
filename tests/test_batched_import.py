# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the built-in batched ``INSERT`` import fallback (task 8.4).

Covers (Requirements 5.2/5.3/5.6, Properties 2, 3, 4, 5, 9.4):

- batching respects the default size and the hard cap (<= 3,000 rows/batch),
- the multi-row ``INSERT ... ON CONFLICT`` is parameterized (values bound, never
  interpolated) with safely double-quoted identifiers (Requirement 9.4),
- a ``SQLSTATE 40001`` conflict on a batch is retried via ``with_occ_retry`` and
  eventually succeeds, idempotently (no duplicate rows) -- Property 5,
- re-applying a batch does not duplicate rows (Property 3),
- a resumed run skips already-``DONE`` batches and converges to the same target
  state as an uninterrupted run (Property 4),
- DDL/DML separation: no ``CREATE INDEX`` appears inside a data-batch transaction
  and the index DDLs run after all data, each as its own statement (Property 2),
- ``CREATE INDEX ASYNC`` statements are issued post-load,
- parallel execution is bounded by the configured parallelism,
- a clear structured :class:`BatchedImportResult` is returned.

All tests use an injected fake connection/cursor with an in-memory store that
simulates ``ON CONFLICT`` semantics; no real DSQL connection is opened.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Optional

import pytest
from pydantic import ValidationError

from dsql_migrator.core.batched_import import (
    DEFAULT_BATCH_ROWS,
    MAX_BATCH_ROWS,
    BatchedImporter,
    BatchedImportError,
    BatchedImportOptions,
    BatchedImportResult,
    OnConflictMode,
    _BatchResumeTracker,
    _prefetch_enabled,
    batch_chunk_id,
    build_insert_statement,
)
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationJob,
    TableDef,
    TargetConnectionConfig,
)
from dsql_migrator.core.occ import OCC_SQLSTATE


# ---------------------------------------------------------------------------
# Fakes / helpers
# ---------------------------------------------------------------------------


class _FakeSerializationFailure(Exception):
    """A fake psycopg-like error exposing ``sqlstate`` (simulates 40001)."""

    def __init__(self, sqlstate: str = OCC_SQLSTATE) -> None:
        super().__init__("serialization failure")
        self.sqlstate = sqlstate


@dataclass
class _ExecutedInsert:
    """A recorded ``INSERT`` execution (rendered SQL + bound parameters)."""

    sql_text: str
    num_rows: int
    params: list[object]


@dataclass
class _FakeStore:
    """Shared in-memory target table simulating ``ON CONFLICT`` semantics.

    ``rows`` is keyed by the conflict-key tuple, so re-inserting an existing key
    is a no-op under DO NOTHING (idempotent). ``executed_inserts`` and
    ``executed_ddls`` record the ordered statement history for assertions, and
    ``connections_created`` proves connection creation is bounded.
    """

    rows: dict[tuple, dict[str, object]] = field(default_factory=dict)
    history: list[str] = field(default_factory=list)
    executed_inserts: list[_ExecutedInsert] = field(default_factory=list)
    executed_ddls: list[str] = field(default_factory=list)
    insert_failures: list[str] = field(default_factory=list)
    # SQLSTATEs an INSERT raises AFTER its rows were stored: the statement committed but
    # the client got an error (Aurora DSQL's uncertain XX000 outcome at commit, G22).
    landed_failures: list[str] = field(default_factory=list)
    # Index names whose CREATE INDEX must fail (simulates DSQL's 24-index limit).
    failing_index_names: set = field(default_factory=set)
    # Number of NEWLY-created connections that should die on their first DDL
    # execute (and stay dead for every later execute on that same instance),
    # simulating DSQL force-closing a connection that crossed its ~60-min max
    # connection duration. A fresh connection minted afterwards works normally.
    ddl_kill_connections_remaining: int = 0
    poison_keys: set = field(default_factory=set)
    connections_created: int = 0
    select_calls: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def seed(self, rows: list[dict[str, object]], key_columns: list[str]) -> None:
        """Pre-populate the store as if a prior run had loaded ``rows``."""
        for row in rows:
            self.rows[tuple(row[name] for name in key_columns)] = dict(row)


class _FakeCursor:
    """A minimal psycopg-like cursor that defers work to its connection."""

    def __init__(self, connection: "_FakeConnection") -> None:
        self._connection = connection
        self.rowcount = -1
        self.closed = False
        self._result: list[tuple] = []

    def execute(self, query: Any, params: Optional[list[object]] = None) -> None:
        self._connection.handle_execute(query, params, self)

    def fetchall(self) -> list[tuple]:
        return self._result

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    """A fake autocommit connection backed by a shared :class:`_FakeStore`."""

    def __init__(
        self, store: _FakeStore, columns: list[str], key_columns: list[str]
    ) -> None:
        self._store = store
        self._columns = columns
        self._key_columns = key_columns
        self.autocommit = True
        self.closed = False
        # Claim a "dies on first DDL" flag if any are still budgeted, so ONLY the
        # first N connections created (not their fresh replacements) force-close.
        with store.lock:
            self._ddl_dies_on_first_use = store.ddl_kill_connections_remaining > 0
            if self._ddl_dies_on_first_use:
                store.ddl_kill_connections_remaining -= 1
        self._dead = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def handle_execute(
        self, query: Any, params: Optional[list[object]], cursor: _FakeCursor
    ) -> None:
        text = query if isinstance(query, str) else query.as_string(None)
        if "CREATE" in text and "INDEX" in text:
            # A connection DSQL force-closed stays dead: every execute on this same
            # instance raises a no-SQLSTATE connection drop (a transient error), so
            # a fix that reuses the dead connection keeps failing while one that
            # re-leases a fresh connection recovers.
            if self._dead or self._ddl_dies_on_first_use:
                self._dead = True
                raise Exception(
                    "server closed the connection unexpectedly"
                )  # no sqlstate -> transient connection drop
            if any(name in text for name in self._store.failing_index_names):
                error = Exception(
                    "more than 24 indexes per table are not allowed"
                )
                error.sqlstate = "54000"  # type: ignore[attr-defined]
                raise error
            with self._store.lock:
                self._store.history.append(f"DDL:{text}")
                self._store.executed_ddls.append(text)
            cursor.rowcount = -1
            return
        if text.lstrip().upper().startswith("SELECT"):
            # SKIP_EXISTING existence probe: params are the batch's key values
            # flattened in row order; regroup into key tuples and return those
            # already present in the store.
            values = list(params or [])
            width = max(1, len(self._key_columns))
            tuples = [
                tuple(values[i : i + width]) for i in range(0, len(values), width)
            ]
            with self._store.lock:
                present = [key for key in tuples if key in self._store.rows]
                self._store.select_calls += 1
            cursor._result = present
            cursor.rowcount = len(present)
            return
        self._apply_insert(text, list(params or []), cursor)

    def _apply_insert(
        self, text: str, params: list[object], cursor: _FakeCursor
    ) -> None:
        with self._store.lock:
            if self._store.insert_failures:
                state = self._store.insert_failures.pop(0)
                raise _FakeSerializationFailure(sqlstate=state)
            rows = _chunk_rows(params, self._columns)
            has_on_conflict = "ON CONFLICT" in text
            do_update = "DO UPDATE" in text
            keys = [
                tuple(row[name] for name in self._key_columns) for row in rows
            ]
            if not has_on_conflict:
                # A persistent poison row: a bare INSERT containing it always
                # fails with a permanent (non-retryable) data error (atomic).
                if any(key in self._store.poison_keys for key in keys):
                    raise _FakeSerializationFailure(sqlstate="42804")
                # Bare INSERT: any existing PK is a unique violation, and the
                # multi-row statement is atomic (nothing inserted) -- like DSQL.
                if any(key in self._store.rows for key in keys):
                    raise _FakeSerializationFailure(sqlstate="23505")
                for key, row in zip(keys, rows):
                    self._store.rows[key] = row
                affected = len(rows)
            else:
                affected = 0
                for key, row in zip(keys, rows):
                    if key in self._store.rows:
                        if do_update:
                            self._store.rows[key] = row
                            affected += 1
                    else:
                        self._store.rows[key] = row
                        affected += 1
            self._store.history.append("INSERT")
            self._store.executed_inserts.append(
                _ExecutedInsert(sql_text=text, num_rows=len(rows), params=list(params))
            )
            if self._store.landed_failures:
                raise _FakeSerializationFailure(sqlstate=self._store.landed_failures.pop(0))
        cursor.rowcount = affected

    def close(self) -> None:
        self.closed = True


def _chunk_rows(params: list[object], columns: list[str]) -> list[dict[str, object]]:
    """Reconstruct row dicts from a row-major flat parameter list."""
    width = len(columns)
    return [
        dict(zip(columns, params[offset : offset + width]))
        for offset in range(0, len(params), width)
    ]


class _SleepRecorder:
    """An injectable sleep function recording the delays it was asked for."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)


def _no_sleep(_seconds: float) -> None:
    return None


def _zero_jitter() -> float:
    return 0.0


def _connection_factory(store: _FakeStore, columns: list[str], key_columns: list[str]):
    def factory() -> _FakeConnection:
        with store.lock:
            store.connections_created += 1
        return _FakeConnection(store, columns, key_columns)

    return factory


def _table(
    name: str = "customers",
    columns: tuple[str, ...] = ("id", "name"),
    primary_key: tuple[str, ...] = ("id",),
) -> TableDef:
    column_defs = [
        ColumnDef(
            name=column,
            mysql_type="int" if column in primary_key else "varchar(50)",
        )
        for column in columns
    ]
    return TableDef(name=name, columns=column_defs, primary_key=list(primary_key))


def _rows(count: int) -> list[dict[str, object]]:
    return [{"id": index, "name": f"name-{index}"} for index in range(count)]


def _importer(
    store: _FakeStore,
    columns: list[str],
    key_columns: list[str],
    *,
    options: Optional[BatchedImportOptions] = None,
    sleep=_no_sleep,
    jitter=_zero_jitter,
    occ_max_attempts: int = 5,
) -> BatchedImporter:
    return BatchedImporter(
        options or BatchedImportOptions(),
        connection_factory=_connection_factory(store, columns, key_columns),
        occ_max_attempts=occ_max_attempts,
        occ_base_delay=0.0,
        sleep=sleep,
        jitter=jitter,
    )


# ---------------------------------------------------------------------------
# Options: defaults and the hard cap (Property 2)
# ---------------------------------------------------------------------------


def test_default_on_conflict_is_idempotent_do_nothing() -> None:
    assert BatchedImportOptions().on_conflict is OnConflictMode.DO_NOTHING


def test_default_batch_size_is_a_few_hundred() -> None:
    assert BatchedImportOptions().batch_size == DEFAULT_BATCH_ROWS
    assert DEFAULT_BATCH_ROWS <= MAX_BATCH_ROWS


def test_batch_size_at_the_hard_cap_is_accepted() -> None:
    assert BatchedImportOptions(batch_size=MAX_BATCH_ROWS).batch_size == MAX_BATCH_ROWS


def test_batch_size_above_the_hard_cap_is_rejected() -> None:
    with pytest.raises(ValidationError):
        BatchedImportOptions(batch_size=MAX_BATCH_ROWS + 1)


def test_batch_size_below_one_is_rejected() -> None:
    with pytest.raises(ValidationError):
        BatchedImportOptions(batch_size=0)


# ---------------------------------------------------------------------------
# Statement building: parameter binding + safe identifiers (Requirement 9.4)
# ---------------------------------------------------------------------------


def test_build_insert_binds_values_and_quotes_identifiers() -> None:
    statement = build_insert_statement(
        "my table", ["id", "full name"], 2, OnConflictMode.DO_NOTHING, ["id"]
    )
    text = statement.as_string(None)
    # Values are placeholders, never interpolated.
    assert text.count("%s") == 4
    # Identifiers are safely double-quoted (table and columns).
    assert '"my table"' in text
    assert '"full name"' in text
    # Idempotent conflict handling with an explicit conflict target.
    assert 'ON CONFLICT ("id") DO NOTHING' in text


def test_build_insert_do_nothing_without_keys_omits_conflict_target() -> None:
    text = build_insert_statement(
        "t", ["id", "name"], 1, OnConflictMode.DO_NOTHING, []
    ).as_string(None)
    assert "ON CONFLICT DO NOTHING" in text
    assert "ON CONFLICT (" not in text


def test_build_insert_none_emits_plain_insert_without_on_conflict() -> None:
    # NONE -> plain INSERT, no ON CONFLICT clause (clean/replace load into an
    # empty target; avoids the DSQL multi-row ON CONFLICT silent row-drop).
    text = build_insert_statement(
        "t", ["id", "name"], 2, OnConflictMode.NONE, ["id"]
    ).as_string(None)
    assert "ON CONFLICT" not in text
    assert text.count("%s") == 4  # values still parameterized


def test_build_insert_do_update_sets_non_key_columns() -> None:
    text = build_insert_statement(
        "t", ["id", "name", "email"], 1, OnConflictMode.DO_UPDATE, ["id"]
    ).as_string(None)
    assert 'ON CONFLICT ("id") DO UPDATE SET' in text
    assert '"name" = EXCLUDED."name"' in text
    assert '"email" = EXCLUDED."email"' in text


def test_build_insert_do_update_all_keys_degrades_to_do_nothing() -> None:
    text = build_insert_statement(
        "t", ["id", "tenant"], 1, OnConflictMode.DO_UPDATE, ["id", "tenant"]
    ).as_string(None)
    assert 'ON CONFLICT ("id", "tenant") DO NOTHING' in text


def test_build_insert_rejects_zero_rows() -> None:
    with pytest.raises(ValueError):
        build_insert_statement("t", ["id"], 0, OnConflictMode.DO_NOTHING, ["id"])


def test_build_insert_qualifies_schema_table_target() -> None:
    # A schema-qualified target must compose to "schema"."table", not a single
    # "schema.table" identifier (which would not exist on the target).
    text = build_insert_statement(
        "customers_sample.categories",
        ["id"],
        1,
        OnConflictMode.DO_NOTHING,
        ["id"],
    ).as_string(None)
    assert 'INSERT INTO "customers_sample"."categories"' in text
    # Unqualified names are unaffected.
    plain = build_insert_statement(
        "categories", ["id"], 1, OnConflictMode.DO_NOTHING, ["id"]
    ).as_string(None)
    assert 'INSERT INTO "categories"' in plain


def test_batch_chunk_id_is_deterministic_and_ordered() -> None:
    assert batch_chunk_id("customers", 0) == "customers#batch-000000"
    assert batch_chunk_id("customers", 1) == "customers#batch-000001"
    assert batch_chunk_id("customers", 0) == batch_chunk_id("customers", 0)


# ---------------------------------------------------------------------------
# Batching + parameter binding through the importer
# ---------------------------------------------------------------------------


def test_import_splits_rows_into_capped_batches() -> None:
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )

    result = importer.import_rows(_rows(5), _table())

    # 5 rows / batch_size 2 -> 3 batches, none exceeding the batch size.
    assert len(store.executed_inserts) == 3
    assert [insert.num_rows for insert in store.executed_inserts].count(2) == 2
    assert max(insert.num_rows for insert in store.executed_inserts) <= 2
    assert result.batches_completed == 3
    assert result.rows_loaded == 5
    assert len(store.rows) == 5


def test_import_key_columns_override_drives_on_conflict_target() -> None:
    # Phase 0: when the TARGET PK differs from the source PK (a composite key),
    # the engine passes key_columns= to import_rows and that must become the
    # ON CONFLICT target -- otherwise the idempotent upsert references a
    # constraint the target does not have (SQLSTATE 42P10).
    store = _FakeStore()
    columns = ["id", "customer_id", "name"]
    override = ["customer_id", "id"]
    importer = _importer(store, columns, override)
    table = _table(columns=("id", "customer_id", "name"), primary_key=("id",))

    rows = [
        {"id": i, "customer_id": i % 3, "name": f"n{i}"} for i in range(4)
    ]
    importer.import_rows(iter(rows), table, key_columns=override)

    sql = store.executed_inserts[0].sql_text
    assert 'ON CONFLICT ("customer_id", "id")' in sql


def test_import_without_key_columns_falls_back_to_source_pk() -> None:
    # No override -> today's behavior: ON CONFLICT targets the source PK. This is
    # the no-op guarantee for every table whose target PK == source PK.
    store = _FakeStore()
    importer = _importer(store, ["id", "name"], ["id"])

    importer.import_rows(_rows(3), _table())

    sql = store.executed_inserts[0].sql_text
    assert 'ON CONFLICT ("id")' in sql


def test_import_reports_each_batch_to_on_batch_loaded() -> None:
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )
    progress: list[tuple[int, int]] = []

    result = importer.import_rows(
        _rows(5), _table(), on_batch_loaded=lambda loaded, skipped: progress.append(
            (loaded, skipped)
        )
    )

    # 5 rows / batch_size 2 -> batches of 2, 2, 1; the callback fires once per
    # successful batch with (rows_inserted, rows_skipped), summing to the total.
    # This is what lets the UI show a live cumulative count instead of only a
    # final one. Nothing pre-existed here, so every reported skip count is 0.
    assert sorted(loaded for loaded, _ in progress) == [1, 2, 2]
    assert sum(loaded for loaded, _ in progress) == result.rows_loaded == 5
    assert all(skipped == 0 for _, skipped in progress)


def test_on_batch_loaded_reports_skipped_rows_for_live_progress() -> None:
    # A re-load over rows that already exist on the target must still report
    # progress: the callback fires with the skipped (conflict) count so the UI
    # advances instead of looking stuck at zero (rows are present, just not new).
    store = _FakeStore()
    store.seed([{"id": i, "name": f"v{i}"} for i in range(5)], ["id"])  # all present
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(
            on_conflict=OnConflictMode.SKIP_EXISTING, batch_size=2
        ),
    )
    progress: list[tuple[int, int]] = []

    result = importer.import_rows(
        _rows(5),
        _table(),
        on_batch_loaded=lambda loaded, skipped: progress.append((loaded, skipped)),
    )

    # Nothing newly inserted, but every batch is reported as skipped progress so
    # the UI shows movement rather than a stuck-at-zero count.
    assert result.rows_loaded == 0
    assert sum(skipped for _, skipped in progress) == 5
    assert all(loaded == 0 for loaded, _ in progress)


def test_load_batch_logs_pk_range_and_counts_at_debug(caplog) -> None:
    import logging

    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )
    with caplog.at_level(logging.DEBUG, logger="dsql_migrator.core.batched_import"):
        importer.import_rows(_rows(5), _table())

    batch_logs = [r for r in caplog.records if "import batch" in r.getMessage()]
    # 5 rows at 2/batch -> 3 batches -> one DEBUG line per batch (never per row).
    assert len(batch_logs) == 3
    blob = " ".join(r.getMessage() for r in batch_logs)
    # PK range derived from the id column, attempted/inserted/conflict counts present.
    assert "pk_range=[0..1]" in blob and "pk_range=[4..4]" in blob
    assert "attempted=" in blob and "inserted=" in blob and "occ_retries=" in blob
    # PII guard: PK + counts only, never row VALUES.
    assert not any(f"name-{i}" in blob for i in range(5))


def test_load_batch_logs_occ_retry_count_at_debug(caplog) -> None:
    import logging

    store = _FakeStore()
    store.insert_failures = [OCC_SQLSTATE]  # one conflict before success
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(batch_size=10), occ_max_attempts=5,
    )
    with caplog.at_level(logging.DEBUG, logger="dsql_migrator.core.batched_import"):
        importer.import_rows(_rows(3), _table())

    batch_logs = [r for r in caplog.records if "import batch" in r.getMessage()]
    assert len(batch_logs) == 1
    assert "occ_retries=1" in batch_logs[0].getMessage()


def test_no_batch_logs_when_debug_disabled(caplog) -> None:
    import logging

    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )
    with caplog.at_level(logging.INFO, logger="dsql_migrator.core.batched_import"):
        importer.import_rows(_rows(5), _table())
    # Off by default (INFO): no per-batch trace, no hot-path cost.
    assert [r for r in caplog.records if "import batch" in r.getMessage()] == []


def test_import_stops_early_when_should_cancel_becomes_true() -> None:
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )
    calls = {"n": 0}

    def should_cancel() -> bool:
        # Allow the first batch to submit, then request a stop.
        calls["n"] += 1
        return calls["n"] > 1

    result = importer.import_rows(
        _rows(10), _table(), should_cancel=should_cancel
    )

    # Stopped before loading all 10 rows; the result flags the incomplete load so
    # the caller can mark the table retryable (the re-load is idempotent).
    assert result.cancelled is True
    assert 0 < result.rows_loaded < 10
    assert len(store.rows) == result.rows_loaded


def test_prefetch_preserves_order_and_drains_all() -> None:
    # The bounded prefetch wrapper must yield every item in the SAME order the
    # underlying reader produced them (batches map to fixed PK ranges -- order is
    # load correctness, not cosmetics).
    src = iter(range(50))
    out = list(BatchedImporter._prefetch(src, depth=4))
    assert out == list(range(50))


def test_prefetch_runs_reader_ahead_of_consumer() -> None:
    # The whole point: the reader keeps producing while the consumer is slow, so
    # by the time the consumer takes item 0 the reader has already produced more
    # than one item (overlap), bounded by `depth`. We record production timing.
    produced: list[int] = []

    def _slow_reader():
        for i in range(10):
            produced.append(i)
            yield i

    gen = BatchedImporter._prefetch(_slow_reader(), depth=4)
    first = next(gen)  # consume just one
    assert first == 0
    # Give the background reader a moment to fill the bounded queue.
    import time as _t
    _t.sleep(0.1)
    # It should have read ahead (more than the 1 we consumed), but not the whole
    # stream unboundedly -- capped near depth + the in-flight item.
    assert len(produced) > 1
    assert len(produced) <= 4 + 2  # depth buffered + one in `put` + margin
    gen.close()  # stop + join the reader thread (no leak)


def test_prefetch_reraises_reader_exception() -> None:
    # A source-read error must surface on the consumer, not vanish on the reader
    # thread, so the batch failure is reported exactly as before.
    def _boom():
        yield 1
        yield 2
        raise RuntimeError("source read failed")

    gen = BatchedImporter._prefetch(_boom(), depth=4)
    got = []
    with pytest.raises(RuntimeError, match="source read failed"):
        for item in gen:
            got.append(item)
    assert got == [1, 2]  # items before the error are still delivered in order


def test_prefetch_close_joins_reader_without_leak() -> None:
    # Closing the generator early (e.g. on cancel) must stop and join the reader
    # thread so no fullload-prefetch thread lingers.
    before = {t.name for t in threading.enumerate()}

    def _endless():
        i = 0
        while True:
            yield i
            i += 1

    gen = BatchedImporter._prefetch(_endless(), depth=2)
    assert next(gen) == 0
    gen.close()
    import time as _t
    _t.sleep(0.2)
    after = [t for t in threading.enumerate() if t.name == "fullload-prefetch"]
    assert after == [], "prefetch reader thread should be joined after close()"


def test_batch_chunk_id_namespaces_by_shard() -> None:
    # Unsharded id is unchanged (byte-for-byte resume compatibility); a sharded id
    # is namespaced so two shards' index-0 batches never collide.
    assert batch_chunk_id("orders", 0) == "orders#batch-000000"
    assert batch_chunk_id("orders", 5) == "orders#batch-000005"
    assert batch_chunk_id("orders", 0, shard_id=0) == "orders#s00-batch-000000"
    assert batch_chunk_id("orders", 0, shard_id=1) == "orders#s01-batch-000000"
    assert (
        batch_chunk_id("orders", 0, shard_id=0)
        != batch_chunk_id("orders", 0, shard_id=1)
    )


def test_prefetch_many_merges_all_shards_and_drains_everything() -> None:
    # K shard readers -> one queue -> the consumer sees every item exactly once.
    # Order across shards is not guaranteed, so compare as a set.
    def _shard(values):  # noqa: ANN001
        return iter(values)

    shards = [_shard(range(0, 10)), _shard(range(10, 20)), _shard(range(20, 30))]
    out = list(BatchedImporter._prefetch_many(shards, depth=4))
    assert sorted(out) == list(range(30))
    assert len(out) == 30  # no drops, no duplicates


def test_prefetch_many_empty_shard_list_returns_empty_not_deadlock() -> None:
    # Guard against the "no producer ever posts _END" hang: an empty work_iters
    # list must yield nothing and return promptly, not block on the queue forever.
    out = list(BatchedImporter._prefetch_many([], depth=4))
    assert out == []


def test_prefetch_many_single_shard_still_drains() -> None:
    # A one-element list is a degenerate merge but must still deliver every item.
    out = list(BatchedImporter._prefetch_many([iter(range(5))], depth=4))
    assert out == [0, 1, 2, 3, 4]


def test_prefetch_many_reraises_a_shard_exception() -> None:
    # A failing shard surfaces its error on the consumer (not swallowed on a
    # worker thread), so the batch failure is reported like the single-reader path.
    def _ok():
        yield 1
        yield 2

    def _boom():
        yield 3
        raise RuntimeError("shard read failed")

    gen = BatchedImporter._prefetch_many([_ok(), _boom()], depth=4)
    with pytest.raises(RuntimeError, match="shard read failed"):
        list(gen)


def test_prefetch_many_joins_all_reader_threads_on_close() -> None:
    # Closing early (cancel) must stop + join every shard producer -- no leak.
    def _endless(start):  # noqa: ANN001
        i = start
        while True:
            yield i
            i += 1

    gen = BatchedImporter._prefetch_many(
        [_endless(0), _endless(1000), _endless(2000)], depth=2
    )
    assert next(gen) is not None
    gen.close()
    import time as _t
    _t.sleep(0.2)
    leaked = [
        t for t in threading.enumerate()
        if t.name.startswith("fullload-prefetch-s")
    ]
    assert leaked == [], "all shard prefetch threads should be joined after close()"


def test_prefetch_enabled_default_on(monkeypatch: pytest.MonkeyPatch) -> None:
    # Prefetch is ON by default (unset env) so production behavior is unchanged.
    monkeypatch.delenv("DSQL_MIGRATOR_FULL_LOAD_PREFETCH", raising=False)
    assert _prefetch_enabled() is True


@pytest.mark.parametrize(
    "value, expected",
    [
        ("1", True), ("true", True), ("TRUE", True), ("yes", True), ("on", True),
        ("0", False), ("false", False), ("False", False), ("no", False),
        ("off", False), ("", False), ("  off  ", False),
    ],
)
def test_prefetch_enabled_env_toggle(
    monkeypatch: pytest.MonkeyPatch, value: str, expected: bool
) -> None:
    # The measurement seam: falsey values disable the read-ahead queue so a single
    # deployed image can be A/B'd (prefetch on vs off) in-VPC via an ECS env var.
    monkeypatch.setenv("DSQL_MIGRATOR_FULL_LOAD_PREFETCH", value)
    assert _prefetch_enabled() is expected


def test_import_binds_values_and_does_not_interpolate() -> None:
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=10)
    )

    importer.import_rows(_rows(3), _table())

    insert = store.executed_inserts[0]
    # Values arrive as bound parameters, not embedded in the SQL text: the statement is
    # sent already rendered, its six values as the server's $1..$6 (R1).
    assert insert.params == [0, "name-0", 1, "name-1", 2, "name-2"]
    assert "name-0" not in insert.sql_text
    assert insert.sql_text == (
        'INSERT INTO "customers" ("id", "name") VALUES ($1, $2), ($3, $4), ($5, $6) '
        'ON CONFLICT ("id") DO NOTHING'
    )


def test_result_is_structured() -> None:
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )

    result = importer.import_rows(_rows(4), _table(), index_ddls=[])

    assert isinstance(result, BatchedImportResult)
    assert result.rows_loaded == 4
    assert result.conflicts == 0
    assert result.batches_completed == 2
    assert result.batches_skipped == 0
    assert result.failures == 0
    assert result.indexes_created == 0


# ---------------------------------------------------------------------------
# Idempotency (Property 3)
# ---------------------------------------------------------------------------


def test_reapplying_batches_does_not_duplicate_rows() -> None:
    store = _FakeStore()
    table = _table()
    options = BatchedImportOptions(batch_size=2)

    first = _importer(store, ["id", "name"], ["id"], options=options).import_rows(
        _rows(4), table
    )
    second = _importer(store, ["id", "name"], ["id"], options=options).import_rows(
        _rows(4), table
    )

    assert first.rows_loaded == 4
    # Re-running loads nothing new; every row is an idempotent conflict.
    assert second.rows_loaded == 0
    assert second.conflicts == 4
    assert len(store.rows) == 4


# ---------------------------------------------------------------------------
# OCC safety (Property 5)
# ---------------------------------------------------------------------------


def test_occ_conflict_on_batch_is_retried_then_succeeds() -> None:
    store = _FakeStore()
    store.insert_failures = [OCC_SQLSTATE]  # first INSERT attempt conflicts once
    sleeper = _SleepRecorder()
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10),
        sleep=sleeper,
        occ_max_attempts=5,
    )

    result = importer.import_rows(_rows(3), _table())

    assert result.rows_loaded == 3
    assert result.failures == 0
    assert len(store.rows) == 3  # retry did not duplicate rows
    assert len(sleeper.delays) == 1  # exactly one backoff before the retry
    # Only the successful attempt mutated the store / was recorded.
    assert len(store.executed_inserts) == 1


def test_exhausted_occ_conflict_is_recorded_as_failure() -> None:
    store = _FakeStore()
    store.insert_failures = [OCC_SQLSTATE]
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10),
        occ_max_attempts=1,  # no retry budget -> the single conflict fails the batch
    )

    result = importer.import_rows(_rows(3), _table())

    assert result.failures == 1
    assert result.batches_completed == 0
    assert store.rows == {}  # no partial state left behind


# ---------------------------------------------------------------------------
# Resumability and convergence (Property 4)
# ---------------------------------------------------------------------------


def test_resume_skips_done_batches_and_converges_to_uninterrupted_state() -> None:
    table = _table()
    all_rows = _rows(6)
    options = BatchedImportOptions(batch_size=2)  # 3 deterministic batches

    # Uninterrupted run loads everything.
    uninterrupted_store = _FakeStore()
    uninterrupted_job = MigrationJob(job_id="job-full")
    _importer(uninterrupted_store, ["id", "name"], ["id"], options=options).import_rows(
        all_rows, table, job=uninterrupted_job
    )
    # Its resume high-water advanced across every batch (single reader, indices 0..2).
    assert uninterrupted_job.resume_batch_watermark == {"": 2}

    # Resumed run: the first two batches (indices 0, 1) were already committed by a
    # prior attempt, recorded as the contiguous high-water 1; the target already holds
    # their rows. Only the third batch (index 2) should load.
    resumed_store = _FakeStore()
    resumed_store.seed(all_rows[:4], ["id"])
    resumed_job = MigrationJob(job_id="job-resume", resume_batch_watermark={"": 1})
    result = _importer(
        resumed_store, ["id", "name"], ["id"], options=options
    ).import_rows(all_rows, table, job=resumed_job)

    # Only the not-yet-done batch executed this run.
    assert result.batches_skipped == 2
    assert result.batches_completed == 1
    assert result.rows_loaded == 2
    assert len(resumed_store.executed_inserts) == 1
    # Final target state equals the uninterrupted run (Property 4 equivalence).
    assert resumed_store.rows == uninterrupted_store.rows
    # The high-water advanced to cover the whole table (indices 0..2 -> 2), and the
    # durable per-table chunk list was never touched (that stays O(tables)).
    assert resumed_job.resume_batch_watermark == {"": 2}
    assert resumed_job.chunks == []


def test_import_with_job_records_compact_resume_high_water() -> None:
    # A resume job accumulates only a per-shard high-water (one int), NOT a per-batch
    # ChunkState list -- so a billion-row table's resume state does not grow with rows.
    store = _FakeStore()
    job = MigrationJob(job_id="job-1")
    importer = _importer(
        store, ["id", "name"], ["id"], options=BatchedImportOptions(batch_size=2)
    )

    result = importer.import_rows(_rows(4), _table(), job=job)

    assert result.batches_completed == 2
    # Two batches (indices 0, 1) completed contiguously -> high-water 1 for the single
    # (unsharded) reader, keyed "". No per-batch ChunkState objects are retained.
    assert job.resume_batch_watermark == {"": 1}
    assert job.chunks == []


def test_source_read_raise_persists_completed_prefix_and_resume_skips_it() -> None:
    # FIX 4: when the SOURCE READ raises mid-load, the completed contiguous prefix must
    # still be persisted onto the (ephemeral) job so a same-process retry does not
    # re-WRITE the already-committed batches. Previously the resume tracker was owned
    # inside _run_data_batches and returned only on a clean return, so a raising source
    # read discarded the prefix -> the retry re-ran from batch 0.
    table = _table()
    options = BatchedImportOptions(batch_size=2, parallelism=1)  # deterministic batches

    def _raising_rows():
        # Batches 0,1,2 = rows 0..5 (each committed as it drains at parallelism=1),
        # then the source read drops before batch 3's rows arrive.
        for i in range(6):
            yield {"id": i, "name": f"name-{i}"}
        raise RuntimeError("simulated source read drop")

    store = _FakeStore()
    job = MigrationJob(job_id="job-drop")
    importer = _importer(store, ["id", "name"], ["id"], options=options)

    # The source-read error propagates (fails SAFE -- the re-read is intentional).
    with pytest.raises(RuntimeError, match="simulated source read drop"):
        importer.import_rows(_raising_rows(), table, job=job)

    # The 3 committed batches (indices 0,1,2) are on the target AND recorded as the
    # contiguous high-water 2 -- NOT lost / reset to 0.
    assert job.resume_batch_watermark == {"": 2}
    assert len(store.rows) == 6
    inserts_after_drop = len(store.executed_inserts)
    assert inserts_after_drop == 3

    # Resume on the SAME target with the persisted watermark and the full 8 rows: the
    # committed prefix (batches 0,1,2) is SKIPPED (no re-write), only batch 3 loads, and
    # no row is duplicated.
    result = importer.import_rows(_rows(8), table, job=job)
    assert result.batches_skipped == 3
    assert result.batches_completed == 1
    assert result.rows_loaded == 2
    # Exactly one new insert (batch 3) -- the already-committed prefix was not re-written.
    assert len(store.executed_inserts) == inserts_after_drop + 1
    assert set(store.rows) == {(i,) for i in range(8)}  # 8 rows, each exactly once
    assert job.resume_batch_watermark == {"": 3}


# ---------------------------------------------------------------------------
# _BatchResumeTracker: compact, memory-bounded per-shard resume high-water
# ---------------------------------------------------------------------------


def test_resume_tracker_advances_over_out_of_order_completions() -> None:
    # Batches complete concurrently, so out-of-order; the frontier is the highest
    # CONTIGUOUS index, absorbing the ahead-set as the gap fills.
    t = _BatchResumeTracker()
    t.record_done(None, 0)
    t.record_done(None, 2)  # ahead of the frontier -> held, frontier stays 0
    assert t.watermark() == {"": 0}
    t.record_done(None, 1)  # fills the gap -> frontier jumps to 2 (0,1,2 contiguous)
    assert t.watermark() == {"": 2}


def test_resume_tracker_seeds_from_prior_watermark() -> None:
    # A resumed run skips 0..prior via the watermark, so its completions START at
    # prior+1; seeding the frontier from the prior watermark lets them extend it.
    t = _BatchResumeTracker({"": 4})
    t.record_done(None, 5)
    t.record_done(None, 6)
    assert t.watermark() == {"": 6}
    # A stale re-run of an already-covered index never regresses the frontier.
    t.record_done(None, 3)
    assert t.watermark() == {"": 6}


def test_resume_tracker_seals_shard_on_failure_and_bounds_memory() -> None:
    # A FAILED batch is a gap: the frontier freezes at the contiguous prefix and the
    # ahead-set is dropped, so a shard that fails midway cannot accumulate O(rows)
    # done-ahead indices (a retry re-runs everything past the frontier idempotently).
    t = _BatchResumeTracker()
    t.record_done(None, 0)
    t.record_failed(None)          # gap at index 1 -> shard sealed at frontier 0
    for i in range(2, 100_000):    # a huge run of later successes past the gap
        t.record_done(None, i)
    assert t.watermark() == {"": 0}          # frontier never advanced past the gap
    assert t._ahead == {}                    # nothing accumulated (memory bounded)
    assert "" in t._sealed


def test_resume_tracker_tracks_shards_independently() -> None:
    # Reader range sharding: each shard has its own high-water; a failure in one
    # shard never freezes another's frontier.
    t = _BatchResumeTracker()
    t.record_done(0, 0)
    t.record_done(0, 1)
    t.record_done(1, 0)
    t.record_failed(1)             # shard 1 sealed at 0
    t.record_done(1, 1)            # ignored (sealed)
    t.record_done(0, 2)            # shard 0 keeps advancing
    assert t.watermark() == {"0": 2, "1": 0}


def test_sharded_resume_skips_per_shard_by_high_water() -> None:
    # Reader range sharding through import_rows: each shard's high-water is tracked
    # and persisted independently, and a resume skips already-committed batches per
    # shard (chunk ids are namespaced by shard, keys "0"/"1").
    table = _table()
    options = BatchedImportOptions(batch_size=1)  # one row per batch -> per-shard indices
    columns = ["id", "name"]
    shards = [
        [{"id": 0, "name": "n0"}, {"id": 1, "name": "n1"}],
        [{"id": 2, "name": "n2"}, {"id": 3, "name": "n3"}],
    ]

    # Fresh run: two shards of two rows each -> all four batches load.
    fresh_store = _FakeStore()
    fresh_job = MigrationJob(job_id="fresh")
    _importer(fresh_store, columns, ["id"], options=options).import_rows(
        iter(()), table, job=fresh_job,
        shard_sources=[iter(s) for s in shards],
        on_conflict=OnConflictMode.SKIP_EXISTING,
    )
    assert fresh_job.resume_batch_watermark == {"0": 1, "1": 1}

    # Resume: shard 0 fully committed (hw 1), shard 1 committed through its first
    # batch (hw 0); the target already holds those three rows.
    resumed_store = _FakeStore()
    resumed_store.seed(shards[0] + shards[1][:1], ["id"])
    resumed_job = MigrationJob(job_id="resume", resume_batch_watermark={"0": 1, "1": 0})
    result = _importer(resumed_store, columns, ["id"], options=options).import_rows(
        iter(()), table, job=resumed_job,
        shard_sources=[iter(s) for s in shards],
        on_conflict=OnConflictMode.SKIP_EXISTING,
    )
    # Shard 0: both batches skipped; shard 1: first skipped, second loaded.
    assert result.batches_skipped == 3
    assert result.batches_completed == 1
    assert resumed_job.resume_batch_watermark == {"0": 1, "1": 1}
    # Every source row is now on the target (Property 4 convergence).
    assert {key[0] for key in resumed_store.rows} == {0, 1, 2, 3}


# ---------------------------------------------------------------------------
# DDL/DML separation + post-load CREATE INDEX ASYNC (Property 2)
# ---------------------------------------------------------------------------


def _index_ddls() -> list[str]:
    return [
        'CREATE INDEX ASYNC "ix_name" ON "customers" ("name")',
        'CREATE UNIQUE INDEX ASYNC "ix_email" ON "customers" ("email")',
    ]


def test_indexes_created_after_all_data_each_its_own_statement() -> None:
    store = _FakeStore()
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=2, parallelism=1),
    )

    result = importer.import_rows(_rows(4), _table(), index_ddls=_index_ddls())

    # Every data INSERT happens before any DDL: no CREATE INDEX inside a data
    # transaction, and DDL strictly follows the data load (Property 2).
    last_insert = max(i for i, kind in enumerate(store.history) if kind == "INSERT")
    first_ddl = min(i for i, kind in enumerate(store.history) if kind.startswith("DDL"))
    assert last_insert < first_ddl
    # No data-batch INSERT statement carries DDL.
    assert all("CREATE INDEX" not in insert.sql_text for insert in store.executed_inserts)
    # Each index DDL ran as its own separate statement.
    assert store.executed_ddls == _index_ddls()
    assert result.indexes_created == 2


def test_indexes_are_skipped_when_a_data_batch_fails() -> None:
    store = _FakeStore()
    store.insert_failures = [OCC_SQLSTATE]
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10, parallelism=1),
        occ_max_attempts=1,
    )

    result = importer.import_rows(_rows(3), _table(), index_ddls=_index_ddls())

    assert result.failures == 1
    assert result.indexes_created == 0
    assert store.executed_ddls == []  # no DDL issued after a failed load


def test_create_indexes_public_entry_runs_the_same_post_load_pass() -> None:
    # FIX 3: the public create_indexes() (used by the multiprocess sharded-REPLACE path,
    # where shard workers load slices with no index_ddls) opens its OWN bounded pool and
    # runs the IDENTICAL CREATE INDEX ASYNC / per-DDL pass as import_rows.
    store = _FakeStore()
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(batch_size=2, parallelism=1),
    )

    created, failures = importer.create_indexes(_index_ddls())

    assert created == 2
    assert failures == []
    assert store.executed_ddls == _index_ddls()  # each its own DDL statement
    assert store.connections_created >= 1  # it opened its own pool


def test_create_indexes_isolates_a_failing_index() -> None:
    # A failing index is ISOLATED and returned (never raised), exactly like the
    # non-sharded pass: one bad index does not stop the others.
    store = _FakeStore()
    store.failing_index_names = {"ix_email"}
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(batch_size=2, parallelism=1),
    )

    created, failures = importer.create_indexes(_index_ddls())

    assert created == 1
    assert len(failures) == 1 and "ix_email" in failures[0]


def test_create_indexes_with_no_ddls_opens_no_connection() -> None:
    # No index DDLs -> a no-op that opens no connection (a base table with only its PK).
    store = _FakeStore()
    importer = _importer(store, ["id", "name"], ["id"])

    assert importer.create_indexes([]) == (0, [])
    assert store.connections_created == 0


# ---------------------------------------------------------------------------
# Bounded parallelism (Property 2)
# ---------------------------------------------------------------------------


def test_parallel_connection_use_is_bounded() -> None:
    store = _FakeStore()
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=1, parallelism=2),
    )

    result = importer.import_rows(_rows(10), _table())

    # 10 single-row batches, but never more than `parallelism` connections.
    assert result.batches_completed == 10
    assert len(store.rows) == 10
    assert store.connections_created <= 2


# ---------------------------------------------------------------------------
# Configuration guards
# ---------------------------------------------------------------------------


def test_requires_connection_factory_or_target() -> None:
    with pytest.raises(BatchedImportError):
        BatchedImporter(BatchedImportOptions())


def test_target_builds_a_default_connection_factory() -> None:
    target = TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"
    )
    # Construction must succeed without opening a connection or reaching AWS.
    importer = BatchedImporter(BatchedImportOptions(), target=target)
    assert isinstance(importer, BatchedImporter)


def test_do_update_without_key_columns_raises() -> None:
    store = _FakeStore()
    table = _table(columns=("id", "name"), primary_key=())  # no primary key
    importer = _importer(
        store,
        ["id", "name"],
        [],
        options=BatchedImportOptions(on_conflict=OnConflictMode.DO_UPDATE),
    )
    with pytest.raises(BatchedImportError, match="DO_UPDATE"):
        importer.import_rows(_rows(2), table)


def test_table_without_columns_raises() -> None:
    store = _FakeStore()
    importer = _importer(store, ["id"], ["id"])
    empty_table = TableDef(name="empty", columns=[], primary_key=["id"])
    with pytest.raises(BatchedImportError, match="no columns"):
        importer.import_rows(_rows(1), empty_table)


def test_do_update_upserts_existing_rows() -> None:
    store = _FakeStore()
    table = _table()
    options = BatchedImportOptions(
        on_conflict=OnConflictMode.DO_UPDATE, batch_size=10
    )
    # Seed an existing row with a stale value, then upsert a new value.
    store.seed([{"id": 0, "name": "stale"}], ["id"])

    _importer(store, ["id", "name"], ["id"], options=options).import_rows(
        [{"id": 0, "name": "fresh"}], table
    )

    assert store.rows[(0,)]["name"] == "fresh"


# ---------------------------------------------------------------------------
# SKIP_EXISTING: DSQL-safe idempotent load (filter-then-plain-insert)
# ---------------------------------------------------------------------------


def test_skip_existing_inserts_only_missing_and_preserves_existing() -> None:
    store = _FakeStore()
    # Pre-existing rows, as if a concurrent CDC sink already wrote newer versions.
    store.seed([{"id": 1, "name": "cdc-1"}, {"id": 2, "name": "cdc-2"}], ["id"])
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    # A Full Load batch over ids 0..3: 1 and 2 already present (skip, keep CDC's
    # value), 0 and 3 missing (plain-INSERT). No ON CONFLICT is ever issued.
    rows = [{"id": index, "name": f"name-{index}"} for index in range(4)]
    result = importer.import_rows(rows, _table())

    assert result.failures == 0
    assert result.rows_loaded == 2          # only the missing rows inserted
    assert result.conflicts == 2            # existing rows reported as skipped
    # CDC's newer values are preserved (never overwritten by the snapshot).
    assert store.rows[(1,)]["name"] == "cdc-1"
    assert store.rows[(2,)]["name"] == "cdc-2"
    # Missing rows are loaded.
    assert store.rows[(0,)]["name"] == "name-0"
    assert store.rows[(3,)]["name"] == "name-3"
    # No statement carried an ON CONFLICT clause (the silent-drop is impossible).
    assert all(
        "ON CONFLICT" not in ins.sql_text for ins in store.executed_inserts
    )


def test_skip_existing_all_present_inserts_nothing() -> None:
    store = _FakeStore()
    store.seed([{"id": i, "name": f"v{i}"} for i in range(3)], ["id"])
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    result = importer.import_rows(_rows(3), _table())
    assert result.rows_loaded == 0          # idempotent: everything already there
    assert result.conflicts == 3
    assert result.failures == 0


def test_skip_existing_supports_composite_key() -> None:
    store = _FakeStore()
    store.seed([{"a": 1, "b": 2, "v": "old"}], ["a", "b"])
    importer = _importer(
        store,
        ["a", "b", "v"],
        ["a", "b"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    table = _table(columns=("a", "b", "v"), primary_key=("a", "b"))
    rows = [{"a": 1, "b": 2, "v": "new"}, {"a": 1, "b": 3, "v": "x"}]
    result = importer.import_rows(rows, table)
    # (1,2) already present -> skipped (kept); (1,3) missing -> inserted.
    assert result.failures == 0
    assert result.rows_loaded == 1
    assert result.conflicts == 1
    assert store.rows[(1, 2)]["v"] == "old"   # existing composite row preserved
    assert store.rows[(1, 3)]["v"] == "x"


def test_skip_existing_requires_a_primary_key() -> None:
    store = _FakeStore()
    importer = _importer(
        store,
        ["id", "name"],
        [],  # no key
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    result = importer.import_rows(_rows(2), _table(primary_key=()))
    # No primary key surfaces as a failure -- never a silent drop.
    assert result.failures == 1


def test_skip_existing_retries_on_concurrent_unique_violation() -> None:
    store = _FakeStore()
    # The first INSERT loses a race to a concurrent CDC sink insert (SQLSTATE
    # 23505). SKIP_EXISTING must re-derive the existing set and retry the
    # remaining rows rather than failing the whole batch.
    store.insert_failures = ["23505"]
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    result = importer.import_rows(_rows(3), _table())
    assert result.failures == 0
    assert result.rows_loaded == 3


def test_skip_existing_no_overlap_is_single_insert_without_select() -> None:
    store = _FakeStore()  # empty target: the dominant initial-load case
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    result = importer.import_rows(_rows(5), _table())
    # Optimistic fast path: one plain INSERT, NO pre-SELECT round-trip.
    assert result.rows_loaded == 5
    assert result.failures == 0
    assert store.select_calls == 0


def test_skip_existing_overlap_falls_back_to_select_filter() -> None:
    store = _FakeStore()
    store.seed([{"id": 1, "name": "cdc-1"}], ["id"])
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
    )
    result = importer.import_rows(_rows(3), _table())  # ids 0,1,2 -- id 1 exists
    # Optimistic INSERT hits 23505 -> falls back to the SELECT-filter path.
    assert result.rows_loaded == 2  # 0 and 2 inserted
    assert result.failures == 0
    assert store.select_calls >= 1
    assert store.rows[(1,)]["name"] == "cdc-1"  # existing row preserved


# ---------------------------------------------------------------------------
# Byte-aware batch cap (DSQL 10 MiB per-write-transaction limit)
# ---------------------------------------------------------------------------


def test_iter_batches_splits_on_byte_budget_before_row_count() -> None:
    from dsql_migrator.core.batched_import import _iter_batches

    rows = [{"v": "x" * 1000} for _ in range(5)]  # ~1000 bytes each
    batches = list(_iter_batches(rows, batch_size=100, max_bytes=2500))
    # ~2 rows fit under 2500 bytes; the row-count cap (100) is never reached.
    assert [len(b) for b in batches] == [2, 2, 1]


def test_iter_batches_single_oversized_row_yields_alone() -> None:
    from dsql_migrator.core.batched_import import _iter_batches

    rows = [{"v": "x" * 5000}, {"v": "y" * 5000}]
    batches = list(_iter_batches(rows, batch_size=100, max_bytes=1000))
    # A single row cannot be split, so each oversized row is its own batch.
    assert [len(b) for b in batches] == [1, 1]


def test_iter_batches_without_byte_cap_uses_row_count_only() -> None:
    from dsql_migrator.core.batched_import import _iter_batches

    rows = [{"v": i} for i in range(5)]
    batches = list(_iter_batches(rows, batch_size=2))
    assert [len(b) for b in batches] == [2, 2, 1]


def test_iter_batches_byte_cap_holds_when_first_row_is_tiny(monkeypatch) -> None:
    # Audit C7/P1: a batch whose FIRST row is tiny but whose later rows are large
    # must still split on the byte budget. The old first-row-extrapolation shortcut
    # skipped per-row checks for the whole batch, letting it blow past max_bytes.
    from dsql_migrator.core import batched_import as bi

    # Row 0 is ~1 byte; rows 1..N are ~1000 bytes each.
    rows = [{"v": ""}] + [{"v": "x" * 1000} for _ in range(5)]
    batches = list(bi._iter_batches(rows, batch_size=100, max_bytes=2500))

    # No batch may exceed the byte budget (a single oversized row is exempt -- it
    # cannot be split -- but here every row is under 2500, so ALL must hold).
    for b in batches:
        total = sum(bi._estimate_row_bytes(r) for r in b)
        assert total <= 2500, f"batch of {len(b)} rows = {total} bytes > 2500"
    # And it actually split (the row-count cap of 100 was never the reason).
    assert len(batches) > 1
    # No row was lost or duplicated.
    assert sum(len(b) for b in batches) == len(rows)


def test_estimate_row_bytes_counts_utf8_bytes_for_multibyte_text() -> None:
    # FIX 2: DSQL's per-transaction cap is on WIRE bytes, so a str must be counted by
    # its ENCODED (UTF-8) size, not its character count. CJK is 3 bytes/char and most
    # emoji 4, so the character count badly UNDER-estimates a multi-byte row.
    from dsql_migrator.core import batched_import as bi

    text = "가나다😀"  # 3 CJK chars (3 bytes each) + 1 emoji (4 bytes) = 13 bytes
    expected = len(text.encode("utf-8"))
    assert expected == 13
    est = bi._estimate_row_bytes({"v": text})
    assert est == expected  # exact wire size, ...
    assert est > len(text)  # ... NOT the character count (which under-counted).


def test_iter_batches_splits_multibyte_rows_by_actual_wire_bytes() -> None:
    # FIX 2: a CJK-heavy page must split on ACTUAL UTF-8 bytes so no batch exceeds the
    # DSQL 10 MiB/txn cap (MAX_BATCH_BYTES leaves headroom). With the old char-count
    # estimate these ~1200-byte rows counted as only ~400 "bytes", so ~6 packed into a
    # single batch of ~7200 real bytes -- over any budget. Demonstrated with a small cap.
    from dsql_migrator.core import batched_import as bi

    max_bytes = 2500
    rows = [{"v": "가" * 400} for _ in range(6)]  # 400 chars -> 1200 UTF-8 bytes each
    batches = list(bi._iter_batches(rows, batch_size=100, max_bytes=max_bytes))

    for b in batches:
        actual = sum(len(r["v"].encode("utf-8")) for r in b)
        assert actual <= max_bytes, f"batch of {len(b)} rows = {actual} wire bytes"
    # It split on bytes (row-count cap of 100 was never hit) and lost/duplicated nothing.
    assert len(batches) > 1
    assert sum(len(b) for b in batches) == len(rows)


# ---------------------------------------------------------------------------
# Failure handling: transient retry / reconnect, permanent error, pool eviction
# ---------------------------------------------------------------------------


def test_transient_connection_error_is_retried_and_recovers() -> None:
    store = _FakeStore()
    store.insert_failures = ["08006"]  # first INSERT: connection drop / token expiry
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.NONE),
    )
    result = importer.import_rows(_rows(3), _table())
    # Class-08 is transient: the loader reconnects (fresh token) and retries.
    assert result.failures == 0
    assert result.rows_loaded == 3


def test_ssl_eof_drop_without_sqlstate_is_transient_and_retryable() -> None:
    # The exact production failure: a mid-query TLS teardown surfaces as a psycopg
    # OperationalError with NO sqlstate. It MUST be classified transient (retryable)
    # so the loader reconnects + replays the idempotent batch, instead of failing
    # the whole table. Regression guard for the class-08-only under-classification.
    from dsql_migrator.core.batched_import import (
        _is_retryable_load_error,
        _is_transient_connection_error,
    )

    class _ConnDrop(Exception):
        sqlstate = None

    exc = _ConnDrop(
        "sending prepared query failed: SSL error: unexpected eof while reading"
    )
    assert _is_transient_connection_error(exc) is True
    assert _is_retryable_load_error(exc) is True


def test_transient_classifier_positives_and_negatives() -> None:
    from dsql_migrator.core.batched_import import _is_transient_connection_error

    class _E(Exception):
        def __init__(self, msg: str, state):
            super().__init__(msg)
            self.sqlstate = state

    # class-08 (server-reported connection exception) stays transient
    assert _is_transient_connection_error(_E("connection failure", "08006")) is True
    # other no-sqlstate connection-lost signatures
    assert _is_transient_connection_error(
        _E("server closed the connection unexpectedly", None)) is True
    assert _is_transient_connection_error(_E("connection reset by peer", None)) is True
    # a real DATA error carries a (non-08) sqlstate -> NOT transient
    assert _is_transient_connection_error(_E("invalid input syntax", "22P02")) is False
    # a structural error with NO sqlstate but NOT a connection drop -> NOT transient
    # (must not be retried forever / must surface as a real failure)
    assert _is_transient_connection_error(_E("table has no primary key", None)) is False


def test_any_psycopg_no_sqlstate_connection_error_is_transient() -> None:
    # The robust rule: a psycopg OperationalError/InterfaceError with NO sqlstate is
    # a connection/network failure whatever the message (dropped socket, TLS eof,
    # unreachable IPv6, "connection timeout expired", ...). Gate on TYPE so the
    # tool's own no-sqlstate structural errors are NOT retried. Simulate psycopg by
    # class name (avoids importing psycopg into the test).
    from dsql_migrator.core.batched_import import _is_transient_connection_error

    class OperationalError(Exception):
        sqlstate = None

    class InterfaceError(Exception):
        sqlstate = None

    # A message the signature list does NOT contain -> still transient by type.
    assert _is_transient_connection_error(
        OperationalError("connection timeout expired")) is True
    assert _is_transient_connection_error(
        OperationalError("something totally novel about the socket")) is True
    assert _is_transient_connection_error(InterfaceError("the connection is bad")) is True

    # A NON-connection exception type with no sqlstate is still NOT transient.
    class BatchedImportError(Exception):
        sqlstate = None

    assert _is_transient_connection_error(
        BatchedImportError("table has no primary key")) is False


def test_poison_row_is_isolated_and_the_rest_loads() -> None:
    store = _FakeStore()
    store.poison_keys = {(1,)}  # id=1 permanently fails to insert (data error)
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.NONE),
    )
    result = importer.import_rows(_rows(3), _table())  # ids 0, 1, 2
    # The poison row is isolated (quarantined); the rest of the batch still loads.
    assert result.rows_loaded == 2
    assert result.quarantined == 1
    assert result.failures == 0
    assert (0,) in store.rows and (2,) in store.rows
    assert (1,) not in store.rows
    record = result.quarantine_records[0]
    assert record.table == "customers"
    assert "id=1" in record.primary_key
    assert record.error_code == "42804"


def test_retryable_error_exhausted_fails_batch_not_quarantined() -> None:
    store = _FakeStore()
    # A transient connection error that never recovers within the retry budget.
    store.insert_failures = ["08006"] * 10
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(on_conflict=OnConflictMode.NONE),
        occ_max_attempts=3,
    )
    result = importer.import_rows(_rows(2), _table())
    # Retryable budget exhausted -> a real batch failure (retried later), NOT a
    # poison quarantine.
    assert result.failures == 1
    assert result.quarantined == 0


def test_none_mode_recovers_from_post_commit_retry_conflict_without_quarantine() -> None:
    # NONE (clean load into an empty target). If a batch commits but the ack is lost and the
    # OCC retry replays the plain INSERT, the replay hits 23505 (all keys now exist). That must
    # be recovered as "already applied" (SELECT-existing -> nothing missing), NOT binary-split
    # and quarantined as phantom data loss.
    store = _FakeStore()
    columns, key_columns = ["id", "name"], ["id"]
    rows = _rows(10)
    store.seed(rows, key_columns)  # the batch already committed on a prior (un-acked) attempt
    importer = _importer(
        store,
        columns,
        key_columns,
        options=BatchedImportOptions(on_conflict=OnConflictMode.NONE, batch_size=10),
    )

    result = importer.import_rows(
        iter(rows), _table(columns=("id", "name")), key_columns=key_columns
    )

    assert result.quarantined == 0  # nothing falsely quarantined
    assert result.failures == 0
    assert result.rows_loaded == 0  # every row already present
    assert len(store.rows) == 10  # no duplicates, no loss


# ---------------------------------------------------------------------------
# G22: Aurora DSQL's XX000 "server unavailable" -- retried, never quarantined
# ---------------------------------------------------------------------------

_ALL_MODES = pytest.mark.parametrize(
    "mode",
    [
        OnConflictMode.NONE,
        OnConflictMode.SKIP_EXISTING,
        OnConflictMode.DO_NOTHING,
        OnConflictMode.DO_UPDATE,
    ],
)


@_ALL_MODES
def test_g22_server_unavailable_is_retried_and_never_quarantines(mode) -> None:
    # A temporary Aurora DSQL condition is not a rejected row. FAILS WITHOUT G22: XX000 was
    # not retryable, so the batch was binary-split and all 4 healthy rows QUARANTINED, with
    # the batch counted as done.
    store = _FakeStore()
    store.insert_failures = ["XX000"] * 7
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(on_conflict=mode), occ_max_attempts=20,
    )
    result = importer.import_rows(_rows(4), _table())
    assert result.failures == 0
    assert result.quarantined == 0
    assert result.rows_loaded == 4
    assert sorted(store.rows) == [(0,), (1,), (2,), (3,)]


@_ALL_MODES
def test_g22_exhausted_server_unavailable_fails_the_batch_unsplit(mode) -> None:
    # Once the budget runs out the BATCH fails (retryable: Retry unfinished tables), exactly
    # like an exhausted 40001 -- never split down to rows, never quarantined.
    store = _FakeStore()
    store.insert_failures = ["XX000"] * 50
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(on_conflict=mode), occ_max_attempts=3,
    )
    result = importer.import_rows(_rows(4), _table())
    assert result.failures == 1
    assert result.quarantined == 0
    assert len(store.insert_failures) == 47  # exactly the budget: no binary split
    assert store.rows == {}


@pytest.mark.parametrize(
    ("mode", "loaded", "skipped"),
    [
        (OnConflictMode.NONE, 0, 4),  # 23505 -> select-filter: every key already there
        (OnConflictMode.SKIP_EXISTING, 0, 4),  # the optimistic INSERT's 23505, same filter
        (OnConflictMode.DO_NOTHING, 0, 4),  # every row a conflict
        (OnConflictMode.DO_UPDATE, 4, 0),  # the same values written again
    ],
)
def test_g22_a_commit_that_landed_but_answered_xx000_is_re_run_exactly(
    mode, loaded, skipped
) -> None:
    # Aurora DSQL's uncertain outcome: the batch committed but its client got XX000, so the
    # retry re-runs a batch that is already on the target. Every mode ends with exactly the
    # rows, no duplicate and none missing; only the counts move from loaded to skipped.
    store = _FakeStore()
    store.landed_failures = ["XX000"]
    importer = _importer(
        store, ["id", "name"], ["id"],
        options=BatchedImportOptions(on_conflict=mode), occ_max_attempts=20,
    )
    result = importer.import_rows(_rows(4), _table())
    assert result.failures == 0
    assert result.quarantined == 0
    assert store.rows == {(i,): {"id": i, "name": f"name-{i}"} for i in range(4)}
    assert (result.rows_loaded, result.conflicts) == (loaded, skipped)
    assert result.rows_loaded + result.conflicts == 4


class _DdlError(Exception):
    """A driver-like DDL error exposing ``sqlstate`` (like psycopg)."""

    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _IndexCatalog:
    """The target's index names, shared by every connection. ``failures`` scripts the next
    DDL executes as ``(sqlstate, lands)``: ``lands`` creates the index before the error, as
    an XX000 whose commit landed does."""

    def __init__(self, failures=(), existing=()) -> None:
        self.names = set(existing)
        self.failures = list(failures)
        self.executes = 0


class _IndexDdlCursor:
    def __init__(self, catalog: _IndexCatalog) -> None:
        self._catalog = catalog

    def execute(self, ddl: Any, params: Any = None) -> None:
        from dsql_migrator.core.batched_import import _index_name_of

        catalog = self._catalog
        catalog.executes += 1
        name = _index_name_of(ddl)
        if catalog.failures:
            state, lands = catalog.failures.pop(0)
            if lands:
                catalog.names.add(name)
            raise _DdlError("server unavailable" if state == "XX000" else "failed", state)
        if name in catalog.names:
            raise _DdlError(f'relation "{name}" already exists', "42P07")
        catalog.names.add(name)

    def close(self) -> None:
        pass


class _IndexDdlConnection:
    """A connection whose only statements are index DDLs against an :class:`_IndexCatalog`."""

    def __init__(self, catalog: _IndexCatalog) -> None:
        self._catalog = catalog

    def cursor(self) -> _IndexDdlCursor:
        return _IndexDdlCursor(self._catalog)

    def close(self) -> None:
        pass


def _index_importer(catalog: _IndexCatalog, occ_max_attempts: int = 5) -> BatchedImporter:
    return BatchedImporter(
        BatchedImportOptions(parallelism=1),
        connection_factory=lambda: _IndexDdlConnection(catalog),
        occ_max_attempts=occ_max_attempts,
        occ_base_delay=0.0,
        sleep=_no_sleep,
        jitter=_zero_jitter,
    )


_UNIQUE_DDL = "CREATE UNIQUE INDEX ASYNC ux_a ON t (a)"


def test_g22_index_ddl_server_unavailable_is_retried_and_created() -> None:
    # FAILS WITHOUT G22: the XX000 was not retried, so the index was reported "not created".
    catalog = _IndexCatalog(failures=[("XX000", False)])
    assert _index_importer(catalog).create_indexes([_UNIQUE_DDL]) == (1, [])
    assert catalog.executes == 2
    assert catalog.names == {"ux_a"}


def test_g22_index_already_there_after_server_unavailable_is_reported_never_counted() -> None:
    # The XX000 attempt's CREATE landed, so the retry finds the name taken. Index names are
    # per schema on Aurora DSQL and come from the source, where they are per table, so the
    # index found could be another table's: reported with a note, never counted as created.
    catalog = _IndexCatalog(failures=[("XX000", True)])
    created, failures = _index_importer(catalog).create_indexes([_UNIQUE_DDL])
    assert created == 0
    assert len(failures) == 1
    assert failures[0].startswith("UNIQUE ux_a: ")
    assert "already exists" in failures[0]
    assert "may have been created anyway" in failures[0]


def test_g22_sustained_server_unavailable_on_index_ddl_is_reported_with_the_note() -> None:
    catalog = _IndexCatalog(failures=[("XX000", False)] * 5)
    created, failures = _index_importer(catalog, occ_max_attempts=3).create_indexes(
        [_UNIQUE_DDL]
    )
    assert (created, catalog.executes) == (0, 3)  # the budget, then reported
    assert len(failures) == 1
    assert "server unavailable" in failures[0]
    assert "may have been created anyway" in failures[0]


def test_g22_a_duplicate_index_without_server_unavailable_is_reported_unchanged() -> None:
    # A first-attempt 42P07 means what it always meant; no XX000 note.
    catalog = _IndexCatalog(existing={"ux_a"})
    created, failures = _index_importer(catalog).create_indexes([_UNIQUE_DDL])
    assert created == 0
    assert failures == ['UNIQUE ux_a: _DdlError: relation "ux_a" already exists']
    assert catalog.executes == 1


def test_g22_an_xx000_while_connecting_does_not_mark_the_index_unconfirmed() -> None:
    # Only a CREATE that answered XX000 may have landed; an XX000 from opening the pooled
    # connection ran no DDL, so the later 42P07 keeps its plain meaning.
    catalog = _IndexCatalog(existing={"ux_a"})
    opened: list = []

    def factory() -> _IndexDdlConnection:
        opened.append(1)
        if len(opened) == 1:
            raise _DdlError("server unavailable", "XX000")
        return _IndexDdlConnection(catalog)

    importer = BatchedImporter(
        BatchedImportOptions(parallelism=1),
        connection_factory=factory,
        occ_max_attempts=5,
        occ_base_delay=0.0,
        sleep=_no_sleep,
        jitter=_zero_jitter,
    )
    created, failures = importer.create_indexes([_UNIQUE_DDL])
    assert created == 0
    assert failures == ['UNIQUE ux_a: _DdlError: relation "ux_a" already exists']
    assert len(opened) == 2  # the connect was retried, then the DDL ran once


def test_g22_retry_predicates() -> None:
    import psycopg

    from dsql_migrator.core.batched_import import _is_retryable_load_error

    assert _is_retryable_load_error(psycopg.errors.lookup("XX000")("server unavailable"))
    # XX001 (data corrupted) and XX002 (index corrupted) are genuine errors.
    assert not _is_retryable_load_error(psycopg.errors.lookup("XX001")("data corrupted"))
    assert not _is_retryable_load_error(psycopg.errors.lookup("XX002")("index corrupted"))


def test_quarantine_is_capped_and_a_systematic_error_fails_fast(monkeypatch) -> None:
    # A systematically-bad batch must not binary-split down to single rows and quarantine every
    # one without bound. Past the cap the load fails loudly and the retained records stay
    # bounded, so a pathological column cannot exhaust memory or silently drop the table.
    import dsql_migrator.core.batched_import as bi

    monkeypatch.setattr(bi, "_MAX_QUARANTINE_RECORDS", 3)

    store = _FakeStore()
    columns, key_columns = ["id", "name"], ["id"]
    rows = _rows(8)
    store.poison_keys = {(row["id"],) for row in rows}  # every row permanently fails
    importer = _importer(
        store,
        columns,
        key_columns,
        options=BatchedImportOptions(on_conflict=OnConflictMode.NONE, batch_size=8),
    )

    result = importer.import_rows(
        iter(rows), _table(columns=("id", "name")), key_columns=key_columns
    )

    assert result.failures >= 1  # aborted loudly, not silently dropped
    assert result.quarantined <= 3  # stopped at the cap, not all 8
    assert len(result.quarantine_records) <= 3  # retained list bounded by the cap


def test_run_aggregate_folds_outcomes_into_running_totals() -> None:
    # The per-batch outcomes are folded into a running aggregate as they resolve (so a
    # billion-row load retains no per-batch list); the fold must produce exactly the totals
    # the result used to compute over the full outcome list.
    from dsql_migrator.core.batched_import import _BatchOutcome, _RunAggregate

    agg = _RunAggregate()
    agg.fold(_BatchOutcome(chunk_id="c0", status="DONE", rows_loaded=100, conflicts=5))
    agg.fold(_BatchOutcome(chunk_id="c1", status="DONE", rows_loaded=50, conflicts=0))
    agg.fold(_BatchOutcome(chunk_id="c2", status="FAILED", error="boom-1"))
    agg.fold(_BatchOutcome(chunk_id="c3", status="FAILED", error="boom-2"))

    assert agg.rows_loaded == 150
    assert agg.conflicts == 5
    assert agg.batches_completed == 2
    assert agg.failures == 2
    assert agg.first_error == "boom-1"  # the FIRST failure's message is kept


def test_pool_discards_connection_after_in_use_error() -> None:
    from dsql_migrator.core.batched_import import _ConnectionPool

    created: list = []

    class _RecordingConn:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    def factory():
        conn = _RecordingConn()
        created.append(conn)
        return conn

    pool = _ConnectionPool(factory, size=1)
    with pytest.raises(RuntimeError):
        with pool.lease():
            raise RuntimeError("boom")  # connection errored while in use
    assert created[0].closed is True  # broken connection discarded
    # The next lease creates a FRESH connection (slot refilled with None).
    with pool.lease() as conn2:
        assert conn2 is not created[0]
    assert len(created) == 2


def test_pool_refills_slot_when_the_factory_raises_on_create() -> None:
    # Regression: the slot token is pulled from the queue BEFORE the factory runs, and the
    # create was outside the try/finally, so a factory exception (a transient connect failure
    # -- which is retried) permanently lost the slot. Enough such blips drained the pool and
    # the next lease's untimed get() blocked forever, deadlocking the whole load. A factory
    # failure must refill the slot so the pool never shrinks.
    from dsql_migrator.core.batched_import import _ConnectionPool

    attempts = {"n": 0}

    class _Conn:
        def close(self) -> None:
            pass

    def flaky_factory():
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("connection timeout expired")  # transient connect blip
        return _Conn()

    pool = _ConnectionPool(flaky_factory, size=1)

    # A create failure must NOT consume the only slot (checked via qsize so a regression
    # surfaces here instead of hanging on the next lease's blocking get()).
    with pytest.raises(RuntimeError):
        with pool.lease():
            pass  # unreachable: the factory raised before yield
    assert pool._slots.qsize() == 1  # slot refilled -- pool did not shrink

    # ...so the pool still leases once the factory recovers (no deadlock).
    with pool.lease() as conn:
        assert conn is not None
    assert attempts["n"] == 2


# ---------------------------------------------------------------------------
# A failing post-load index must NOT fail the (fully loaded) table
# ---------------------------------------------------------------------------


def test_failing_index_does_not_fail_a_fully_loaded_table() -> None:
    # The regression this guards: indexes are built AFTER every row is written, so a
    # propagating index error marked a table FAILED even though its data was complete
    # -- and blocked the Validation gate on a table with nothing missing. A re-run
    # could not fix it either (DSQL's 24-index limit is not transient).
    store = _FakeStore()
    store.failing_index_names = {"ix_email"}
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=2, parallelism=1),
    )

    result = importer.import_rows(_rows(4), _table(), index_ddls=_index_ddls())

    # The DATA load is a success: no batch failures, every row loaded.
    assert result.failures == 0
    assert result.rows_loaded == 4
    # The failure is reported separately, naming the index that did not get created.
    assert len(result.index_failures) == 1
    assert "ix_email" in result.index_failures[0]
    assert "24 indexes" in result.index_failures[0]


def test_one_failing_index_does_not_stop_the_remaining_ones() -> None:
    # Previously the first failure aborted the loop, so indexes AFTER the bad one were
    # never attempted even though they would have succeeded.
    store = _FakeStore()
    store.failing_index_names = {"ix_name"}  # the FIRST of the two DDLs
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10, parallelism=1),
    )

    result = importer.import_rows(_rows(3), _table(), index_ddls=_index_ddls())

    assert result.indexes_created == 1  # the second one still ran
    assert [d for d in store.executed_ddls if "ix_email" in d]
    assert len(result.index_failures) == 1 and "ix_name" in result.index_failures[0]


def test_clean_load_reports_no_index_failures() -> None:
    store = _FakeStore()
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10, parallelism=1),
    )
    result = importer.import_rows(_rows(3), _table(), index_ddls=_index_ddls())
    assert result.indexes_created == 2
    assert result.index_failures == []


def test_index_creation_recovers_from_an_aged_out_connection_drop() -> None:
    # Regression (found by the connection/UI-wiring review): a large-table load can
    # run past DSQL's ~60-min max connection duration, after which DSQL force-closes
    # a pooled connection with no SQLSTATE. The post-load index loop used to hold ONE
    # lease for every DDL and retry only on OCC 40001, so a mid-loop drop propagated
    # (not retried) and every REMAINING index was reused-on-the-dead-connection and
    # reported failed -- even though the data was complete and a reconnect would have
    # built them. The loop now leases a fresh connection per DDL and treats a
    # connection drop as retryable, so it recovers on a new connection.
    store = _FakeStore()
    store.ddl_kill_connections_remaining = 1  # the first connection dies on its DDL
    importer = _importer(
        store,
        ["id", "name"],
        ["id"],
        options=BatchedImportOptions(batch_size=10, parallelism=1),
    )

    result = importer.import_rows(_rows(3), _table(), index_ddls=_index_ddls())

    # Data is complete, and BOTH indexes are built on a fresh connection -- no
    # index is spuriously reported failed because of the aged-out connection.
    assert result.rows_loaded == 3
    assert result.indexes_created == 2
    assert result.index_failures == []
    assert store.executed_ddls == _index_ddls()
    # A fresh connection was minted after the drop (the dead one was not reused).
    assert store.connections_created >= 2


def test_index_name_is_extracted_for_the_failure_message() -> None:
    from dsql_migrator.core.batched_import import _index_name_of

    assert _index_name_of('CREATE INDEX ASYNC "ix_a" ON "t" ("c")') == "ix_a"
    assert _index_name_of('CREATE UNIQUE INDEX ASYNC "ix_b" ON "t" ("c")') == "ix_b"
    assert _index_name_of("CREATE INDEX ix_c ON t (c)") == "ix_c"
    # As the catalog names it: a quoted name whole, an unquoted one folded.
    assert _index_name_of('CREATE UNIQUE INDEX ASYNC "ux ""a"" (b)" ON "t" ("c")') == (
        'ux "a" (b)')
    assert _index_name_of("CREATE INDEX ASYNC Ix_D ON t (c)") == "ix_d"
    # Unexpected shape degrades to a truncated DDL rather than raising.
    assert _index_name_of("SOMETHING ELSE") == "SOMETHING ELSE"


# --- Property 7: driver error text must not leak the failing row's values -------

class _FakePsycopgError(Exception):
    """A psycopg-style error whose str() keeps the server DETAIL line (row values)."""

    def __init__(self, sqlstate: str = "23505") -> None:
        super().__init__(
            'duplicate key value violates unique constraint "users_email_key"\n'
            "DETAIL:  Key (email)=(alice@example.com) already exists, "
            "Failing row contains (1, alice@example.com, secrettoken123)."
        )
        self.sqlstate = sqlstate


def test_safe_error_message_drops_the_detail_row_values() -> None:
    # The whole point of the sanitizer (Property 7): keep the actionable primary
    # line, drop the DETAIL / "Failing row contains (...)" line that carries the
    # offending row's column values (an email, a token here).
    from dsql_migrator.core.batched_import import safe_error_message

    rendered = safe_error_message(_FakePsycopgError())
    assert 'unique constraint "users_email_key"' in rendered  # actionable, value-free
    assert "alice@example.com" not in rendered
    assert "secrettoken123" not in rendered
    assert "Failing row" not in rendered and "DETAIL" not in rendered
    # And it is a single line (no embedded newline that could carry the dump).
    assert "\n" not in rendered


def test_quarantine_record_message_is_value_free() -> None:
    # At the quarantine sink: a poison row's QuarantineRecord.message must carry the
    # sqlstate + primary message, never the DETAIL row values. Mirrors how
    # _quarantine_one builds the record (safe_error(exc), error_code=sqlstate).
    from dsql_migrator.core.batched_import import QuarantineRecord, safe_error_message

    exc = _FakePsycopgError()
    rec = QuarantineRecord(
        table="app.users",
        primary_key="id=1",
        error_code=exc.sqlstate,
        message=safe_error_message(exc),
    )
    assert rec.error_code == "23505"
    assert "alice@example.com" not in rec.message
    assert "secrettoken123" not in rec.message
    assert 'unique constraint "users_email_key"' in rec.message


def test_quarantine_key_withholds_natural_key_values() -> None:
    """A primary key can BE the sensitive datum.

    The loader interpolated every key column with ``!r``, so an email or account-number PK
    was written verbatim into the durable error log, the activity log and its CloudWatch
    mirror -- in the very function whose next line is careful to keep the driver's row-value
    dump out of the same record. The CDC side already applies the right rule
    (``core/cdc_dlq``, and ``DsqlSinkTask`` in the sink): column NAMES always, VALUES only
    for a surrogate key.
    """
    import uuid

    from dsql_migrator.core.batched_import import format_key_values

    # Surrogate keys: shown, because they identify the row without exposing anything.
    assert format_key_values(["id"], {"id": 14}) == "id=14"
    assert format_key_values(["ok"], {"ok": True}) == "ok=True"
    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    assert format_key_values(["uid"], {"uid": uid}) == f"uid={uid}"

    # Natural keys: name kept, value withheld.
    assert format_key_values(["email"], {"email": "alice@example.com"}) == (
        "email=<withheld>"
    )
    from decimal import Decimal

    assert format_key_values(["amt"], {"amt": Decimal("1.5")}) == "amt=<withheld>"

    # Composite, mixed: each column judged on its own.
    assert format_key_values(
        ["tenant", "id"], {"tenant": "acme-corp", "id": 7}
    ) == "tenant=<withheld>, id=7"

    # NULL is not something anyone is identified by, and it is the actionable fact.
    assert format_key_values(["id"], {"id": None}) == "id=None"

    # Bounded: a wide composite key cannot grow the line without limit.
    wide = format_key_values([f"c{i}" for i in range(80)], {f"c{i}": "x" for i in range(80)})
    assert len(wide) <= 200 and wide.endswith("...")


def test_quarantine_record_uses_the_withholding_formatter() -> None:
    # Wiring: without this the formatter is dead code and the raw values still ship.
    import inspect

    from dsql_migrator.core import batched_import as bi

    src = inspect.getsource(bi)
    assert "format_key_values(work.key_columns, row)" in src
    assert "f\"{column}={row.get(column)!r}\"" not in src, "the raw interpolation is back"


def test_a_blank_padded_char_key_is_recognised_as_already_present() -> None:
    """PostgreSQL pads CHAR(n) on OUTPUT; a MySQL CHAR source value arrives TRIMMED.

    The server compares bpchar blank-insensitively, so its own ``WHERE (code) IN (%s)``
    DOES match the stored row -- but the Python-side set compare then saw ``'AB        '``
    against ``'AB'`` and concluded the key was absent. Every already-present row was
    re-inserted: an idempotent resume became a full re-write, and on the plain-INSERT path a
    duplicate-key failure. Live-confirmed on PostgreSQL 16: the verbatim compare matched
    NONE of two present keys.
    """
    from dsql_migrator.core.batched_import import _BPCHAR_OID, _normalize_key

    class _Col:
        def __init__(self, oid: int) -> None:
            self.type_code = oid

    bpchar = (_Col(_BPCHAR_OID),)
    assert _normalize_key(("AB        ",), bpchar) == ("AB",)
    assert _normalize_key(("AB",), bpchar) == ("AB",)
    # ...so the two sides now meet.
    assert _normalize_key(("AB        ",), bpchar) == _normalize_key(("AB",), bpchar)

    # A text/varchar key (any other oid) is NOT trimmed -- trailing spaces are data there.
    text = (_Col(25),)
    assert _normalize_key(("AB  ",), text) == ("AB  ",)
    # A number key held in a char column meets the padded text stored for it.
    assert _normalize_key((7,), bpchar) == _normalize_key(("7         ",), bpchar) == ("7",)
    # A missing/short description passes through untouched.
    assert _normalize_key(("AB  ",), None) == ("AB  ",)
    assert _normalize_key(("A", "B"), bpchar) == ("A", "B")


def test_a_text_read_network_key_meets_its_native_value_read_back() -> None:
    """Full Load reads the network types as TEXT, so an inet key arrives as '1.2.3.4/32',
    while the SELECT-filter reads a native inet column back as psycopg's
    ``IPv4Address('1.2.3.4')`` (an ``IPv4Interface`` off /32, an ``IPv4Network`` for cidr).
    Compared verbatim they never met, so every present row looked missing."""
    import ipaddress

    from dsql_migrator.core.batched_import import _CIDR_OID, _INET_OID, _normalize_key

    class _Col:
        def __init__(self, oid: int) -> None:
            self.type_code = oid

    inet, cidr = (_Col(_INET_OID),), (_Col(_CIDR_OID),)
    for text, native in (
        ("1.2.3.4/32", ipaddress.IPv4Address("1.2.3.4")),
        ("10.1.2.3/24", ipaddress.IPv4Interface("10.1.2.3/24")),
        ("2001:db8::5/128", ipaddress.IPv6Address("2001:db8::5")),
        ("2001:db8::5/64", ipaddress.IPv6Interface("2001:db8::5/64")),
        ("::ffff:1.2.3.4/128", ipaddress.IPv6Address("::ffff:1.2.3.4")),
    ):
        assert _normalize_key((text,), inet) == _normalize_key((native,), inet), text
    for text, native in (
        ("10.0.0.0/8", ipaddress.IPv4Network("10.0.0.0/8")),
        ("2001:db8::/32", ipaddress.IPv6Network("2001:db8::/32")),
    ):
        assert _normalize_key((text,), cidr) == _normalize_key((native,), cidr), text
    # The netmask is part of an inet value: a host is not the same address in a /24.
    assert _normalize_key(("10.1.2.3/24",), inet) != _normalize_key(
        (ipaddress.IPv4Address("10.1.2.3"),), inet
    )
    # A composite key normalizes each column by its own type.
    both = (_Col(20), _Col(_INET_OID))
    assert _normalize_key((7, "1.2.3.4/32"), both) == (7, ipaddress.IPv4Interface("1.2.3.4/32"))
    # A text column (a table an earlier version created) compares its strings as before.
    assert _normalize_key(("1.2.3.4/32",), (_Col(25),)) == ("1.2.3.4/32",)


class _NativeInetConnection(_FakeConnection):
    """A target whose key column is a native inet: the server matches a text key against
    the stored value (the store holds the source's own text), and the SELECT reads the key
    back the way psycopg loads an inet -- an address for a host, an interface otherwise."""

    def handle_execute(
        self, query: Any, params: Optional[list[object]], cursor: _FakeCursor
    ) -> None:
        import ipaddress

        super().handle_execute(query, params, cursor)
        text = query if isinstance(query, str) else query.as_string(None)
        if text.lstrip().upper().startswith("SELECT"):

            def loaded(value: str) -> object:
                interface = ipaddress.ip_interface(value)
                host = interface.network.prefixlen == interface.max_prefixlen
                return interface.ip if host else interface

            column = type("Column", (), {"type_code": 869})
            cursor._result = [tuple(loaded(v) for v in key) for key in cursor._result]
            cursor.description = tuple(column() for _ in self._key_columns)


def test_an_append_over_a_loaded_native_inet_key_skips_every_present_row() -> None:
    """The append (SKIP_EXISTING) over a table whose rows are all there: the optimistic
    INSERT hits 23505, the SELECT-filter must then find every key present and insert
    nothing. Before the network types were read as text this compared '1.2.3.4/32' with
    ``IPv4Address('1.2.3.4')``, re-inserted every row into a 23505 and failed the batch
    once its retries ran out."""
    store = _FakeStore()
    rows = [
        {"ip": key, "note": f"n{index}"}
        for index, key in enumerate(("1.2.3.4/32", "10.1.2.3/24", "2001:db8::5/128"))
    ]
    store.seed(rows, ["ip"])

    def factory() -> _FakeConnection:
        return _NativeInetConnection(store, ["ip", "note"], ["ip"])

    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=OnConflictMode.SKIP_EXISTING),
        connection_factory=factory,
        occ_max_attempts=3,
        occ_base_delay=0.0,
        sleep=_no_sleep,
        jitter=_zero_jitter,
    )
    table = TableDef(
        name="app.hosts",
        columns=[
            ColumnDef(name="ip", mysql_type="inet", nullable=False),
            ColumnDef(name="note", mysql_type="text"),
        ],
        primary_key=["ip"],
    )
    result = importer.import_rows(rows, table)
    assert result.failures == 0, result
    assert result.rows_loaded == 0 and result.conflicts == 3, result
    assert store.select_calls == 1


def test_a_sharded_table_divides_the_one_quarantine_budget() -> None:
    """The cap is per-importer, and a sharded table builds one importer per PROCESS.

    So the module constant alone let K shards drop K x 1000 rows before the safety net
    fired -- K times the intended bound. A shared counter would need IPC, so the single
    budget is divided instead.
    """
    from dsql_migrator.core.batched_import import (
        MAX_QUARANTINE_RECORDS,
        BatchedImporter,
    )

    def importer(cap=None):
        return BatchedImporter(
            connection_factory=lambda: None, max_quarantine_records=cap
        )

    assert importer()._max_quarantine == MAX_QUARANTINE_RECORDS
    assert importer(MAX_QUARANTINE_RECORDS // 4)._max_quarantine == 250
    # Never zero or negative, however the division lands.
    assert importer(0)._max_quarantine == MAX_QUARANTINE_RECORDS
    assert importer(-5)._max_quarantine >= 1


def test_a_client_side_psycopg_error_is_not_retried_as_transient() -> None:
    """A no-SQLSTATE psycopg error is transient only when it is CONNECTION-level.

    "Anything raised from the psycopg module" also caught its CLIENT-side errors, which
    never succeed on retry -- and they are reachable from real SOURCE DATA, not just a tool
    bug: a MySQL TEXT column holding a 0x00 byte raises ``DataError("PostgreSQL text fields
    cannot contain NUL (0x00) bytes")`` with no sqlstate. The batch then retried its whole
    budget with backoff and failed with an opaque message instead of failing at once.
    """
    import psycopg

    from dsql_migrator.core.target_connection import is_transient_connection_error

    # Client-side: never transient.
    assert not is_transient_connection_error(
        psycopg.DataError("PostgreSQL text fields cannot contain NUL (0x00) bytes")
    )
    assert not is_transient_connection_error(
        psycopg.ProgrammingError("cannot adapt type 'dict'")
    )
    # Connection-level: still transient.
    assert is_transient_connection_error(
        psycopg.OperationalError("server closed the connection unexpectedly")
    )
    assert is_transient_connection_error(psycopg.InterfaceError("the connection is closed"))
    # A real SQLSTATE class 08 is unchanged.
    err = psycopg.OperationalError("boom")
    err.sqlstate = "08006"
    assert is_transient_connection_error(err)


# ---------------------------------------------------------------------------
# P0 F6 pins: a connection used BEFORE an overlay ALTER gets ONE OC001 on its next
# statement. The loader absorbs it with no change: this double reports no psycopg session
# state, so the lease discards the connection and the batch's OCC retry leases a fresh one
# (a session that reports itself idle is kept and serves the retry: P4c,
# test_p4c_keep_connection.py). A failing pin is a loader gap to report.
# ---------------------------------------------------------------------------


class _StaleAfterAlterConnection(_FakeConnection):
    """Raises OC001 once when the schema changed since this connection's last statement."""

    def __init__(self, store: _FakeStore, columns: list[str], key_columns: list[str]) -> None:
        super().__init__(store, columns, key_columns)
        self.seen_epoch: Optional[int] = None
        self.raised_oc001 = False

    def handle_execute(self, query, params, cursor) -> None:
        store = self._store
        with store.lock:
            if self.raised_oc001:
                store.reused_stale += 1  # type: ignore[attr-defined]
            stale = self.seen_epoch is not None and self.seen_epoch < store.epoch  # type: ignore[attr-defined]
            self.seen_epoch = store.epoch  # type: ignore[attr-defined]
            if stale:
                store.oc001 += 1  # type: ignore[attr-defined]
                self.raised_oc001 = True
        if stale:
            error = _FakeSerializationFailure()
            error.args = ("schema has been updated by another transaction (OC001)",)
            raise error
        super().handle_execute(query, params, cursor)
        with store.lock:
            store.statements += 1  # type: ignore[attr-defined]
            if store.statements == store.alter_after:  # type: ignore[attr-defined]
                store.epoch += 1  # type: ignore[attr-defined]  # the overlay ALTER commits


@pytest.mark.parametrize(
    "mode", [OnConflictMode.DO_NOTHING, OnConflictMode.NONE, OnConflictMode.SKIP_EXISTING]
)
def test_f6_one_oc001_per_pre_touched_connection_is_absorbed(mode) -> None:
    store = _FakeStore()
    store.epoch, store.oc001, store.statements, store.alter_after = 0, 0, 0, 2  # type: ignore[attr-defined]
    store.reused_stale = 0  # type: ignore[attr-defined]
    created: list[_StaleAfterAlterConnection] = []

    def factory() -> _StaleAfterAlterConnection:
        with store.lock:
            store.connections_created += 1
        created.append(_StaleAfterAlterConnection(store, ["id", "name"], ["id"]))
        return created[-1]

    importer = BatchedImporter(
        BatchedImportOptions(on_conflict=mode, batch_size=5, parallelism=2),
        connection_factory=factory,
        occ_max_attempts=5,
        occ_base_delay=0.0,
        sleep=_no_sleep,
        jitter=_zero_jitter,
    )
    result = importer.import_rows(_rows(40), _table())

    assert result.failures == 0 and result.rows_loaded == 40, mode
    assert sorted(store.rows) == [(i,) for i in range(40)]  # nothing lost, nothing doubled
    assert 1 <= store.oc001 <= 2, mode  # at most one per pre-touched connection (parallelism 2)
    assert len(created) == 2 + store.oc001  # each stale one replaced by exactly one fresh one
    assert store.reused_stale == 0  # a connection that raised OC001 was discarded, never reused
