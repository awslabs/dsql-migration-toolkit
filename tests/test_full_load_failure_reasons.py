# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A Full Load that fails says why, and counts what it loaded.

* A MySQL text value with a NUL character (0x00), which psycopg refuses before it reaches
  Aurora DSQL, sets its row aside like any other refused row -- it used to fail the table on
  every retry and name neither the row nor the column.
* A table that stops at the quarantine cap gives the reason its first row was refused, and
  its error log lists the first refused rows.
* A table read in ranges reports the first error of a failed range, its SQLSTATE and what to
  do, not only a batch count.
* A load worker process that dies leaves no table "In progress" and an activity line that
  says what happened, on a run and on a retry.
* A run that ends early re-creates the views it dropped for the reload when all their tables
  loaded, and its message names the others.
* A range that re-reads the shared PostgreSQL snapshot after a lost source connection counts
  each row it loaded once.

A refused value never appears in a message of these. Doubles only: no database, no AWS.
"""

from __future__ import annotations

import threading
from concurrent.futures.process import BrokenProcessPool
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

import psycopg
import pytest
from psycopg.types.string import StrDumper

import dsql_migrator.ui.data_migration._full_load_engine as engine
import dsql_migrator.ui.data_migration._full_load_ui as flu
from dsql_migrator.core.batched_import import (
    FIRST_REFUSED_ROWS,
    BatchedImporter,
    BatchedImportOptions,
    BatchedImportResult,
    OnConflictMode,
    QuarantineRecord,
)
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.models import (
    ChunkState,
    ColumnDef,
    DataErrorRecord,
    MigrationJob,
    SourceType,
    TableDef,
)
from dsql_migrator.core.schema_applier import SchemaApplyError, dependent_objects_hint
from dsql_migrator.core.target_connection import target_error_hint
from dsql_migrator.core.value_range import columns_from_reason
from dsql_migrator.ui.data_migration._models import is_quarantine_message
from tests.test_full_load_overlay import DOCS, PLAIN, _ProcRig, _Rig, events  # noqa: F401
from tests.test_g137_mysql_reader_shards import _PgConnectionLost, _run_shard
from tests.test_g150_zero_dates import _Handle
from tests.test_p4a_deferred_indexes import _indexes_after_load, prig  # noqa: F401
import tests.test_g137_mysql_reader_shards as g137

_CATALOG = [
    ("id", "bigint", None, 64, 0),
    ("email", "character varying", 50, None, None),
    ("note", "text", None, None, None),
]


def _refused(name: str, code: str, message: str) -> psycopg.Error:
    return type(name, (psycopg.DataError,), {"sqlstate": code})(message)


class _Dsql:
    """An Aurora DSQL double behind a client that adapts strings as psycopg does: a NUL
    character raises psycopg's own error, before anything is sent. ``refuse(row)`` may return
    the error the server answers a batch holding that row with."""

    def __init__(self, columns, refuse=lambda row: None) -> None:
        self.columns = list(columns)
        self.refuse = refuse
        self.stored: dict = {}
        self.connections = 0
        self.lock = threading.Lock()

    def connect(self):
        with self.lock:
            self.connections += 1
        db = self

        class _Cursor:
            rowcount = -1
            found: list = []

            def execute(self, query, params=None):
                text = query if isinstance(query, (str, bytes)) else query.as_string(None)
                text = text.decode() if isinstance(text, bytes) else text
                if "information_schema.columns" in text:
                    self.found = list(_CATALOG)
                    return
                values = list(params or [])
                for value in values:
                    if isinstance(value, str):
                        StrDumper(str).dump(value)
                if text.lstrip().upper().startswith("SELECT"):
                    # A one-column key: the keys of the batch that are on the target.
                    self.found = [(v,) for v in values if v in db.stored]
                    return
                width = len(db.columns)
                rows = [dict(zip(db.columns, values[i:i + width]))
                        for i in range(0, len(values), width)]
                for row in rows:
                    error = db.refuse(row)
                    if error is not None:
                        raise error
                if any(row["id"] in db.stored for row in rows):
                    raise _refused("UniqueViolation", "23505", "duplicate key")
                with db.lock:
                    db.stored.update((row["id"], row) for row in rows)
                self.rowcount = len(rows)

            def fetchall(self):
                return self.found

            def close(self):
                return None

        return SimpleNamespace(cursor=_Cursor, close=lambda: None, autocommit=True, closed=False)

    def importer(self, *, cap=None, batch_size=10, attempts=3) -> BatchedImporter:
        return BatchedImporter(
            BatchedImportOptions(batch_size=batch_size, parallelism=1,
                                 on_conflict=OnConflictMode.NONE),
            connection_factory=self.connect, sleep=lambda _s: None, jitter=lambda: 0.0,
            occ_max_attempts=attempts, max_quarantine_records=cap,
        )


def _table(*columns, key=("id",), name="app.users") -> TableDef:
    return TableDef(
        name=name, primary_key=list(key),
        columns=[ColumnDef(name=c, mysql_type="int" if c == "id" else "text") for c in columns],
    )


# ---------------------------------------------------------------------------
# A NUL character in a text value
# ---------------------------------------------------------------------------


def _nul_rows(bad, count=6):
    return [{"id": i, "email": f"u{i}", "note": "sec\x00ret" if i in bad else "ok"}
            for i in range(1, count + 1)]


@pytest.mark.parametrize("mode", [OnConflictMode.NONE, OnConflictMode.SKIP_EXISTING])
def test_a_row_with_a_nul_character_is_quarantined_and_the_rest_load(mode) -> None:
    db = _Dsql(["id", "email", "note"])
    rows = _nul_rows({2, 5})
    rows[4]["email"] = "u\x005"
    result = db.importer().import_rows(iter(rows), _table("id", "email", "note"), on_conflict=mode)
    assert result.failures == 0 and result.rows_loaded == 4
    assert sorted(db.stored) == [1, 3, 4, 6]
    assert [(r.primary_key, r.error_code) for r in result.quarantine_records] == [
        ("id=2", "22021"), ("id=5", "22021")]
    first, second = (r.message for r in result.quarantine_records)
    assert first == ("DataError: PostgreSQL text fields cannot contain NUL (0x00) bytes "
                     '[column: "note" text]')
    # Named as "Exclude column & reload" reads it, with the target column's type.
    assert columns_from_reason(second) == ("email", "note")
    assert '"email" character varying(50)' in second
    assert "ret" not in first and "sec" not in first
    # The bad rows are told apart in one pass, not by a split that costs a connection a step.
    assert db.connections == 2


def test_a_nul_character_in_a_key_does_not_show_the_key() -> None:
    db = _Dsql(["id", "note"])
    rows = [{"id": "al\x00ice", "note": "n"}, {"id": "bob", "note": "n"}]
    result = db.importer().import_rows(iter(rows), _table("id", "note"))
    assert list(db.stored) == ["bob"]
    (record,) = result.quarantine_records
    assert record.primary_key == "id=<withheld>" and "ice" not in record.message
    assert columns_from_reason(record.message) == ("id",)


def test_any_other_error_without_a_sqlstate_still_fails_the_batch() -> None:
    # psycopg raises the same class for a key it cannot read back from the target; the rows
    # of that batch may be there already, so none of them is a dropped row.
    db = _Dsql(["id", "note"], refuse=lambda row: psycopg.DataError("date too large"))
    rows = [{"id": 1, "note": "a"}, {"id": 2, "note": "b"}]
    result = db.importer().import_rows(iter(rows), _table("id", "note"))
    assert result.failures == 1 and result.quarantined == 0
    assert result.first_error == "DataError: date too large" and result.first_error_code is None


def test_a_table_full_of_nul_characters_stops_at_the_cap_and_says_so() -> None:
    db = _Dsql(["id", "email", "note"])
    result = db.importer(cap=3).import_rows(
        iter(_nul_rows(range(1, 41), 40)), _table("id", "email", "note"))
    assert result.failures >= 1 and result.quarantined == 3
    assert result.first_error_code == "22021"
    assert result.first_error.startswith(
        "BatchedImportError: quarantine cap (3) reached; the first row was refused with 22021: "
        "DataError: PostgreSQL text fields cannot contain NUL (0x00) bytes")
    hint = target_error_hint(RuntimeError(result.first_error))
    assert "NUL character" in hint and "Remove the character at the source" in hint


def test_a_row_dropped_for_a_nul_character_names_the_recovery() -> None:
    advice = engine._quarantine_recovery_advice("22021")
    assert "NUL character" in advice and "The rest of the table loaded" in advice
    assert "at the source" in advice and "Exclude column & reload" in advice


# ---------------------------------------------------------------------------
# The quarantine cap gives the cause
# ---------------------------------------------------------------------------

_MISMATCH = ('column "tags" is of type jsonb but expression is of type text')


def test_the_cap_message_starts_with_the_reason_of_the_first_refused_row() -> None:
    db = _Dsql(["id", "note"], refuse=lambda row: _refused("DatatypeMismatch", "42804", _MISMATCH))
    rows = [{"id": i, "note": "x"} for i in range(40)]
    result = db.importer(cap=3).import_rows(iter(rows), _table("id", "note"))
    assert result.first_error == (
        "BatchedImportError: quarantine cap (3) reached; the first row was refused with 42804: "
        f"DatatypeMismatch: {_MISMATCH}")
    assert result.first_error_code == "42804"
    failure = engine.BatchesFailedError(result, "app.users")
    message = engine._worker_error_message(failure, None)
    assert _MISMATCH in message and "42804" in message
    assert message.endswith("then use Retry unfinished tables")
    # The cause can be anything, so no one kind of cause is blamed.
    assert "per-table limit" not in message and "optimistic" not in message


@pytest.mark.parametrize("words, value", [
    ('invalid input syntax for type integer: "alice@example.com"', "alice"),
    ('invalid input syntax for type json: "{"mail": "alice', "alice"),       # quotes, cut
    ('value "4111111111111111" is out of range for type integer', "4111"),
])
def test_the_cap_message_and_the_listed_rows_never_quote_the_value(words, value) -> None:
    db = _Dsql(["id", "note"], refuse=lambda row: _refused("InvalidText", "22P02", words))
    result = db.importer(cap=30).import_rows(
        iter([{"id": i, "note": "x"} for i in range(100)]), _table("id", "note"))
    failure = engine.BatchesFailedError(result, "app.users")
    assert value not in str(failure) and '"..."' in str(failure)
    assert len(failure.refused_rows) == FIRST_REFUSED_ROWS
    assert not any(value in r.message for r in failure.refused_rows)
    assert [r.primary_key for r in failure.refused_rows[:2]] == ["id=0", "id=1"]


def test_a_listed_row_keeps_the_column_the_reason_names() -> None:
    note = ' [column: "amount" numeric(18,6)]'
    result = BatchedImportResult(failures=1, first_error="x", quarantine_records=[
        QuarantineRecord(table="t", primary_key="id=1", error_code="22003",
                         message=f"NumericValueOutOfRange: numeric field overflow{note}")])
    (row,) = engine.BatchesFailedError(result).refused_rows
    assert row.message == f"NumericValueOutOfRange: numeric field overflow{note}"


def _failed_result(name, rows=3, **kw) -> "engine._TableWorkerResult":
    return engine._TableWorkerResult(
        table_name=name, status="FAILED", error_code="42804",
        error_message=f"BatchesFailedError: 2 batch(es) failed: quarantine cap: {_MISMATCH}",
        refused_rows=tuple(
            QuarantineRecord(table=name, primary_key=f"id={i}", error_code="42804",
                             message=f"DatatypeMismatch: {_MISMATCH}") for i in range(rows)),
        **kw)


def _log_entries(monkeypatch) -> list:
    lines: list = []
    monkeypatch.setattr(engine, "log_activity",
                        lambda _cat, action, **kw: lines.append((action, kw)))
    return lines


def test_a_failed_table_lists_its_first_refused_rows_then_its_failure(prig, monkeypatch) -> None:
    # The whole-table worker. The failure is the LAST record: the screen shows that one.
    lines = _log_entries(monkeypatch)
    monkeypatch.setattr(engine, "_migrate_one_table_in_process",
                        lambda args: _failed_result(args.table.name))
    r = prig([g137._table("app.a")])
    records = r.log.records("j")
    assert [is_quarantine_message(x.message) for x in records] == [True] * 3 + [False]
    assert _MISMATCH in records[-1].message and {x.error_code for x in records} == {"42804"}
    # Nothing says "the rest of the table loaded" of a table that did not load.
    assert [a for a, _kw in lines if a == "row quarantined"] == []


def test_a_failed_range_reports_its_error_and_the_table_its_first_refused_rows(
    prig, monkeypatch
) -> None:
    lines = _log_entries(monkeypatch)

    def _shard(args):
        if args.shard_index == 0:
            return engine._TableWorkerResult(
                table_name=args.table.name, status="DONE", rows_loaded=10, shard_index=0,
                quarantine_records=({"primary_key": "id=7", "message": "m", "error_code": "54000"},))
        return _failed_result(args.table.name, rows=FIRST_REFUSED_ROWS, shard_index=args.shard_index)

    monkeypatch.setattr(engine, "_migrate_shard_in_process", _shard)
    name = "app.big"
    r = prig([g137._table(name)], counts={name: 10**7},
             ranges={name: [(None, 10), (10, 20), (20, 30), (30, None)]})
    records = r.log.records("j")
    listed = [x for x in records if is_quarantine_message(x.message)]
    # The loaded range's dropped row, then the first refused rows of the table, not per range.
    assert len(listed) == 1 + FIRST_REFUSED_ROWS
    failures = records[len(listed):]
    assert len(failures) == 3 and all(_MISMATCH in x.message for x in failures)
    assert {x.error_code for x in failures} == {"42804"}
    # The durable line says why too, and only the loaded range's row has an audit line.
    (table_line,) = [kw for a, kw in lines if a == "load table"]
    assert _MISMATCH in table_line["detail"] and table_line["error_code"] == "42804"
    assert len([a for a, _kw in lines if a == "row quarantined"]) == 1


def test_the_thread_path_lists_the_first_refused_rows_too(monkeypatch) -> None:
    lines = _log_entries(monkeypatch)
    result = BatchedImportResult(
        failures=2, first_error=f"DatatypeMismatch: {_MISMATCH}", first_error_code="42804",
        quarantine_records=[QuarantineRecord(table="app.a", primary_key="id=1",
                                             error_code="42804", message="m")])

    class _Migrator:
        source_type = SourceType.MYSQL

        def migrate_table(self, table, **_k):
            raise engine.BatchesFailedError(result, table.name)

    log = ErrorLogStore()
    outcome = engine._migrate_one_table(_Handle(), "j", _table("id", name="app.a"), _Migrator(), log)
    assert outcome is engine._TableLoadOutcome.FAILED
    listed, failure = log.records("j")
    assert is_quarantine_message(listed.message) and not is_quarantine_message(failure.message)
    assert failure.message.startswith("BatchesFailedError: 2 batch(es) failed loading 'app.a': ")
    assert failure.error_code == "42804"
    assert [a for a, _kw in lines] == ["load table"]


def test_run_incomplete_gives_a_failed_tables_failure_not_a_row_it_refused(monkeypatch) -> None:
    lines = _log_entries(monkeypatch)
    log = ErrorLogStore()
    for table, message in (
        ("app.a", "quarantined row pk[id=1]: DatatypeMismatch"),
        ("app.a", "BatchesFailedError: 2 batch(es) failed: the cause"),
        ("app.b", "quarantined row pk[id=9]: too large"),
        ("app.b", "index not created: UNIQUE ix"),
    ):
        log.record("j", DataErrorRecord(table=table, chunk_id=table, message=message,
                                        occurred_at=datetime.now(timezone.utc)))
    job = MigrationJob(job_id="j", chunks=[ChunkState(chunk_id="app.a", status="FAILED"),
                                           ChunkState(chunk_id="app.b", status="DONE")])
    handle = SimpleNamespace(cancelled=False, snapshot=lambda: job)
    counts = engine._RunCounts(real_failed=1, quarantined=1)
    with pytest.raises(engine.FullLoadIncompleteError) as raised:
        engine._finalize_run(handle, "j", ["app.a", "app.b"], counts, log,
                             accept_quarantined_rows=False)
    (detail,) = [kw["detail"] for a, kw in lines if a == "run incomplete"]
    assert "app.a: BatchesFailedError: 2 batch(es) failed: the cause" in detail
    assert "app.b: quarantined row pk[id=9]: too large" in detail
    # The rows app.a refused are not dropped rows: it did not load.
    assert "2 table(s) did not fully load; 1 row(s) quarantined" in detail
    assert "some tables failed and 1 row(s) were quarantined" in str(raised.value)


@pytest.mark.parametrize("status, badge", [("FAILED", "first 2 refused rows"),
                                           ("DONE", "2 rows dropped")])
def test_the_card_lists_a_failed_tables_first_refused_rows(status, badge) -> None:
    # The same way out as for a dropped row, but not called dropped: the table did not load.
    from tests.test_ui_data_migration import _quar_render_ui

    rows = [("app.a", f"quarantined row pk[id={i}]: datatype limit greater than 1048576 bytes "
                      "not supported for bytea") for i in (1, 2)]
    failure = "BatchesFailedError: 2 batch(es) failed: quarantine cap (1000) reached"
    job = MigrationJob(job_id="j1", chunks=[ChunkState(
        chunk_id="app.a", status=status, attempts=1,
        rows_quarantined=2 if status == "DONE" else 0)])
    job.status, job.progress_pct = status, 100.0
    latest = {"app.a": failure if status == "FAILED" else rows[-1][1]}

    class _Ui(_quar_render_ui()[0]):
        badge = _quar_render_ui()[0].label          # its double records no badge

    ui = _Ui()
    flu._render_full_load_progress(
        ui, job, flu.build_full_load_table_rows(job, None, latest), quarantine_records=rows,
        connections_ready=True, exclusion_route=lambda *_a: None,
        lob_candidates_for=lambda _t, *_named: [("photo", "longblob")],
    )
    shown = " | ".join(ui.texts)
    assert badge in shown and "id=1" in shown
    assert (failure in shown) == (status == "FAILED")
    assert [b[0] for b in ui.buttons if b[0] == "Exclude column & reload"]


@pytest.mark.parametrize("status", ["FAILED", "DONE"])
def test_ai_assist_on_the_card_asks_about_what_happened_to_the_table(status) -> None:
    # A gap cannot be accepted in a table that did not load, and its rows were not dropped.
    from tests.test_ui_data_migration import _quar_render_ui

    rows = [("app.a", "quarantined row pk[id=1]: DatatypeMismatch: a reason")]
    failure = "BatchesFailedError: 2 batch(es) failed: quarantine cap (1000) reached"
    job = MigrationJob(job_id="j1", chunks=[ChunkState(
        chunk_id="app.a", status=status, attempts=1,
        rows_quarantined=1 if status == "DONE" else 0)])
    job.status, job.progress_pct = status, 100.0
    latest = {"app.a": failure if status == "FAILED" else rows[0][1]}
    asked: list = []

    class _Ui(_quar_render_ui()[0]):
        badge = _quar_render_ui()[0].label          # its double records no badge

    ui = _Ui()
    flu._render_full_load_progress(
        ui, job, flu.build_full_load_table_rows(job, None, latest), quarantine_records=rows,
        connections_ready=True,
        ai_error_opener=lambda _n, _e, *, topic, seed: asked.append((topic, seed)),
    )
    ui.handlers["AI Assist"]()                      # the card's: the last one drawn
    ((topic, seed),) = asked
    tooltip = [b[2] for b in ui.buttons if b[0] == "AI Assist"][-1]
    assert topic == "quarantine" and "DatatypeMismatch: a reason" in seed
    if status == "FAILED":
        assert seed.startswith("Aurora DSQL refused rows of app.a, so its load stopped")
        assert "dropped" not in seed + tooltip and "accept the gap" not in seed
        assert "first refused row" in ui.texts
    else:
        assert "permanently dropped" in seed and "accept the gap" in seed
        assert "were dropped" in tooltip and "1 row dropped" in ui.texts


# ---------------------------------------------------------------------------
# A table read in ranges
# ---------------------------------------------------------------------------


class _Rows:
    """A source range of ``count`` rows; a read listed in ``lost_at`` loses its connection
    after that many rows."""

    def __init__(self, count, lost_at=()):
        self.count, self.lost_at, self.reads = count, list(lost_at), 0

    def stream_converted_rows(self, conn, table, **kw):
        stop = self.lost_at[self.reads] if self.reads < len(self.lost_at) else None
        self.reads += 1

        def _stream():
            for i in range(1, self.count + 1):
                if stop is not None and i > stop:
                    raise _PgConnectionLost("server closed the connection")
                yield {"id": i, "email": f"u{i}"}

        return _stream()


def test_a_failed_range_gives_the_database_error_its_code_and_a_hint(monkeypatch) -> None:
    conflict = _refused("SerializationFailure", "40001", "change conflicts with another "
                        "transaction, please retry: (OC000)")
    db = _Dsql(["id", "email"], refuse=lambda row: conflict)
    result, _ = _run_shard(monkeypatch, shared=False, importer=db.importer(attempts=2),
                           exporter=_Rows(5))
    assert result.status == "FAILED" and result.error_code == "40001"
    assert result.error_message.startswith(
        "BatchesFailedError: 1 batch(es) failed: SerializationFailure: change conflicts")
    assert "Lower Tables in parallel or Batches per table" in result.error_message


def test_a_failed_range_hands_on_the_first_rows_it_refused(monkeypatch) -> None:
    db = _Dsql(["id", "email"], refuse=lambda row: _refused(
        "DatatypeMismatch", "42804", _MISMATCH))
    result, _ = _run_shard(monkeypatch, shared=False, importer=db.importer(),
                           exporter=_Rows(200), max_quarantine=50)
    assert result.status == "FAILED" and result.error_code == "42804"
    assert "quarantine cap (50) reached; the first row was refused with 42804" in (
        result.error_message)
    assert [r.primary_key for r in result.refused_rows] == [
        f"id={i}" for i in range(1, FIRST_REFUSED_ROWS + 1)]
    assert result.quarantine_records == ()      # those are a loaded range's, with an audit line


def test_a_failed_batch_is_never_reported_as_a_lost_source_connection() -> None:
    result = BatchedImportResult(
        failures=1, first_error="OperationalError: server closed the connection unexpectedly")
    failure = engine.BatchesFailedError(result, "app.a")
    assert engine._load_error_hint(failure, SourceType.POSTGRES) == target_error_hint(failure)
    assert not hasattr(failure, "sqlstate")     # what the source-drop classifiers read


@pytest.mark.parametrize("lost_at", [[120], [55, 180], [0]])
def test_a_range_that_reconnects_counts_every_row_it_loaded_once(monkeypatch, lost_at) -> None:
    db = _Dsql(["id", "email"])
    result, exporter = _run_shard(monkeypatch, shared=True, importer=db.importer(),
                                  exporter=_Rows(250, lost_at))
    assert exporter.reads == len(lost_at) + 1 and len(db.stored) == 250
    assert result.status == "DONE"
    assert (result.rows_loaded, result.rows_skipped) == (250, 0)


def test_rows_that_were_on_the_target_before_still_count_as_skipped(monkeypatch) -> None:
    db = _Dsql(["id", "email"])
    db.stored.update({i: {"id": i} for i in range(1, 101)})
    result, _ = _run_shard(monkeypatch, shared=True, importer=db.importer(),
                           exporter=_Rows(250, [120]))
    assert result.status == "DONE" and len(db.stored) == 250
    assert (result.rows_loaded, result.rows_skipped) == (150, 100)


def test_a_reconnect_does_not_count_a_dropped_row_as_loaded_or_skipped(monkeypatch) -> None:
    db = _Dsql(["id", "email"], refuse=lambda row: _refused(
        "ProgramLimitExceeded", "54000", "too large") if row["id"] in (3, 200) else None)
    result, _ = _run_shard(monkeypatch, shared=True, importer=db.importer(),
                           exporter=_Rows(250, [120]))
    assert result.status == "DONE" and len(result.quarantine_records) == 2
    assert (result.rows_loaded, result.rows_skipped) == (248, 0)


def test_a_range_that_fails_after_a_reconnect_counts_what_it_wrote(monkeypatch) -> None:
    conflict = _refused("SerializationFailure", "40001", "(OC000)")
    db = _Dsql(["id", "email"], refuse=lambda row: conflict if row["id"] > 200 else None)
    result, _ = _run_shard(monkeypatch, shared=True, importer=db.importer(attempts=2),
                           exporter=_Rows(250, [120]))
    assert result.status == "FAILED" and len(db.stored) == 200
    assert (result.rows_loaded, result.rows_skipped) == (200, 0)


# ---------------------------------------------------------------------------
# A table loop that ends with an exception
# ---------------------------------------------------------------------------

_DEAD = BrokenProcessPool(
    "A process in the process pool was terminated abruptly while the future was running or pending.")


def _terminal(got) -> list:
    return [(e[0], e[3]) for e in got if e[0] in ("run failed", "retry failed")]


@pytest.mark.parametrize("retry", [False, True])
def test_a_killed_worker_leaves_no_table_in_progress_and_says_why(
    monkeypatch, events, retry  # noqa: F811
) -> None:
    rig = _ProcRig(monkeypatch, excluded={}, overlay={})
    applied, apply = threading.Event(), engine._apply_progress_message

    def _applied(*args):
        apply(*args)
        applied.set()

    def _killed(args):
        if args.table.name == "docs":           # the other one never got to say it started
            engine._report_progress(
                engine._worker_progress_queue, (engine._CHUNK_STARTED, args.table.name))
            assert applied.wait(30)             # the queue hands it over from its own thread
        raise _DEAD

    monkeypatch.setattr(engine, "_apply_progress_message", _applied)
    monkeypatch.setattr(engine, "_migrate_one_table_in_process", _killed)
    prior = [ChunkState(chunk_id=t.name, status="FAILED") for t in (DOCS, PLAIN)] if retry else None
    assert rig.run(retry_prior=prior) == {"docs": "FAILED", "plain": "PENDING"}
    (record,) = rig.error_log.records(rig.job.job_id)
    assert record.table == "docs"
    assert "a load worker process ended unexpectedly" in record.message
    ((action, detail),) = _terminal(events)
    assert action == ("retry failed" if retry else "run failed")
    assert "most often because the task ran out of memory" in detail
    assert "no rows were written" not in detail
    assert "0 of 2 table(s) loaded, 1 did not finish and 1 did not start" in detail
    assert "give the task more memory" in detail and "Retry unfinished tables" in detail
    # The step's own error: what happened and what to do, whole (it is kept to 300 characters).
    assert "ran out of memory" in rig.error and rig.error.endswith("Retry unfinished tables.")
    assert "terminated abruptly" not in rig.error


def test_a_killed_worker_never_claims_that_nothing_was_written(monkeypatch, events) -> None:  # noqa: F811
    # The kill can take the "started" signal with it: every table still reads PENDING.
    rig = _ProcRig(monkeypatch, excluded={}, overlay={})
    monkeypatch.setattr(engine, "_migrate_one_table_in_process",
                        lambda args: (_ for _ in ()).throw(_DEAD))
    assert rig.run() == {"docs": "PENDING", "plain": "PENDING"}
    ((_action, detail),) = _terminal(events)
    assert "no rows were written" not in detail and "2 did not start" in detail


@pytest.mark.parametrize("retry", [False, True])
def test_a_loop_that_ends_before_any_table_says_nothing_was_written(
    monkeypatch, events, retry  # noqa: F811
) -> None:
    rig = _Rig(excluded={}, overlay={})
    monkeypatch.setattr(engine, "_migrate_tables_in_parallel",
                        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("cannot drop it")))
    prior = [ChunkState(chunk_id="docs", status="FAILED"),
             ChunkState(chunk_id="plain", status="DONE")] if retry else None
    states = rig.run([DOCS] if retry else None, retry_prior=prior)
    assert states == {"docs": "PENDING", "plain": "DONE" if retry else "PENDING"}
    ((action, detail),) = _terminal(events)
    assert detail == (f"the {'retry' if retry else 'run'} ended BEFORE any table was "
                      f"{'reloaded' if retry else 'loaded'}, so no rows were written: "
                      "cannot drop it")
    assert rig.error == "RuntimeError: cannot drop it"


_VIEWS = {
    "app.v_docs": 'CREATE VIEW "app"."v_docs" AS SELECT d.id FROM "docs" d',
    "app.v_plain": 'CREATE VIEW "app"."v_plain" AS SELECT p.id FROM "plain" p',
    "app.v_top": 'CREATE VIEW "app"."v_top" AS SELECT v.id FROM "app"."v_plain" v',
}


def _aborted_reload(
    monkeypatch, *, exc, retry=False, create=lambda ddl: None, views=_VIEWS, cdc=False
):
    """A Drop & reload of docs and plain whose table loop raises ``exc`` once docs loaded:
    ``(rig, dropped, created)``."""
    rig = _Rig(excluded={}, overlay={}, replace={"docs", "plain"})
    rig.migrator.bind_run_inputs(
        replace(rig.inputs, dependent_view_ddls=views, is_cdc_migration=cdc))
    rig.inputs = rig.migrator._inputs
    dropped, created = [], []
    monkeypatch.setattr("dsql_migrator.core.schema_applier.drop_object",
                        lambda ddl, **_k: dropped.append(ddl))

    def _recreate(_schema, ddl, **_k):
        create(ddl)
        created.append(ddl)

    monkeypatch.setattr("dsql_migrator.core.schema_applier.recreate_table", _recreate)
    monkeypatch.setattr(engine, "_log_full_load_triggers", lambda *_a: None)

    def _loop(handle, *_a, **_k):
        def _docs_done(job):
            next(c for c in job.chunks if c.chunk_id == "docs").status = "DONE"

        handle.update(_docs_done)
        raise exc

    monkeypatch.setattr(engine, "_migrate_tables_in_parallel", _loop)
    prior = [ChunkState(chunk_id=t.name, status="FAILED") for t in (DOCS, PLAIN)] if retry else None
    assert rig.run(retry_prior=prior) == {"docs": "DONE", "plain": "PENDING"}
    return rig, dropped, created


def _missing_views(got) -> list:
    return [e[2] for e in got if e[0] == "view not re-created after reload"]


@pytest.mark.parametrize("retry", [False, True])
def test_a_run_that_ends_early_restores_the_views_of_its_loaded_tables(
    monkeypatch, events, retry  # noqa: F811
) -> None:
    # FAILS WITHOUT THE FIX: all three stayed dropped, and nothing said so.
    rig, dropped, created = _aborted_reload(
        monkeypatch, exc=RuntimeError("cannot go on"), retry=retry)
    assert set(dropped) == set(_VIEWS.values())
    assert created == [_VIEWS["app.v_docs"]]
    assert _missing_views(events) == ["app.v_plain", "app.v_top"]
    assert len(_terminal(events)) == 1
    assert rig.error == (
        "FullLoadIncompleteError: Full Load incomplete: RuntimeError: cannot go on. Use Retry "
        "unfinished tables. Then apply these views again in Schema Conversion: app.v_plain, "
        "app.v_top."
    )


@pytest.mark.parametrize("cdc", [False, True])
@pytest.mark.parametrize("fails", [False, True])
def test_the_line_of_a_missing_view_says_to_apply_it_before_cdc_starts(
    monkeypatch, events, cdc, fails  # noqa: F811
) -> None:
    # While CDC streams, Schema Conversion applies nothing, a missing view neither.
    def _create(ddl):
        if fails:
            raise RuntimeError("no connection")

    rig, _dropped, _created = _aborted_reload(
        monkeypatch, exc=RuntimeError("cannot go on"), create=_create, cdc=cdc)
    # The step's message says it as well.
    assert ("Then, before CDC, apply these views again" in rig.error) is cdc
    lines = [e[3] for e in events if e[0] == "view not re-created after reload"]
    assert len(lines) == (3 if fails else 2)
    for line in lines:
        assert line.endswith("Schema Conversion, before you start CDC." if cdc else "Schema Conversion.")


def test_a_killed_worker_names_the_views_left_out(monkeypatch, events) -> None:  # noqa: F811
    views = {"app.v_plain": _VIEWS["app.v_plain"]}
    rig, _dropped, created = _aborted_reload(monkeypatch, exc=_DEAD, views=views)
    assert created == []
    assert "then use Retry unfinished tables. Then apply this view again in Schema Conversion: " \
        "app.v_plain." in rig.error
    assert not rig.error.endswith("...")


def test_a_view_whose_create_fails_is_named_too(monkeypatch, events) -> None:  # noqa: F811
    def _fail(ddl):
        raise RuntimeError("no connection")

    rig, _dropped, _created = _aborted_reload(
        monkeypatch, exc=RuntimeError("cannot go on"), create=_fail)
    assert set(_missing_views(events)) == set(_VIEWS)
    assert "app.v_docs" in rig.error


def test_a_run_whose_views_are_all_back_keeps_its_own_error(monkeypatch, events) -> None:  # noqa: F811
    rig, _dropped, created = _aborted_reload(
        monkeypatch, exc=RuntimeError("cannot go on"), views={"app.v_docs": _VIEWS["app.v_docs"]})
    assert created == [_VIEWS["app.v_docs"]]
    assert rig.error == "RuntimeError: cannot go on"


@pytest.mark.parametrize("retry,cdc", [(False, False), (True, False), (False, True)])
@pytest.mark.parametrize("detail,kept", [
    ("constraint fk_lines_docs on table app.doc_lines depends on table app.docs",
     "the foreign key app.doc_lines.fk_lines_docs still depends on it and was not dropped. Drop it "
     "and re-run, or use Append. (Not DROP ... CASCADE — it deletes dependents.) Re-apply foreign "
     "keys after the next load. Then"),
    ("view app.v_other depends on table app.docs",
     "the view app.v_other still depends on it. Select that view in the object browser as well and "
     "re-run the apply — it is then dropped before the table is recreated, and recreated afterwards."),
])
def test_a_table_that_cannot_be_dropped_keeps_its_own_remedy(
    monkeypatch, events, detail, kept, retry, cdc  # noqa: F811
) -> None:
    # A retry meets the same DROP: only what the error says helps.
    views = {**_VIEWS, "app.v_both": 'CREATE VIEW "app"."v_both" AS SELECT p.id FROM "plain" p'}
    error = f"cannot drop table docs because other objects depend on it\nDETAIL:  {detail}"
    rig, _dropped, _created = _aborted_reload(
        monkeypatch, exc=SchemaApplyError(dependent_objects_hint(error)), views=views, retry=retry,
        cdc=cdc)
    assert rig.error.startswith(f"FullLoadIncompleteError: Cannot replace this table: {kept}")
    assert rig.error.endswith(
        f" Then{', before CDC,' if cdc else ''} apply 3 views again (see the activity log).")
    assert "Use Retry unfinished tables" not in rig.error
    assert set(_missing_views(events)) == {"app.v_plain", "app.v_top", "app.v_both"}


def test_a_table_whose_reload_would_drop_a_column_keeps_its_own_remedy(monkeypatch, events) -> None:  # noqa: F811
    refusal = "Table 'docs' was NOT reloaded: re-run Step 1 (Evaluation), then reload."
    rig, _dropped, _created = _aborted_reload(monkeypatch, exc=engine.FullLoadIncompleteError(refusal))
    assert rig.error == (
        f"FullLoadIncompleteError: {refusal} Then apply these views again in Schema Conversion: "
        "app.v_plain, app.v_top."
    )


def test_a_reason_that_fits_is_kept_whole_before_the_view_names() -> None:
    reason, views = "RuntimeError: " + "y" * 175 + " end", [f"app.view_{i}" for i in range(9)]
    text = engine.aborted_load_message(reason, "Use Retry unfinished tables", views)
    assert text == (
        f"Full Load incomplete: {reason}. Use Retry unfinished tables. Then apply 9 views again "
        "(see the activity log)."
    )
    # A reason that states its own remedy: nothing about a retry.
    own = "table app.docs was DROPPED but could not be recreated. Underlying error: no such type"
    assert engine.aborted_load_message(own, "", ["app.v"]) == (
        f"{own}. Then apply this view again in Schema Conversion: app.v."
    )


@pytest.mark.parametrize("reason,remedy", [
    ("x" * 400, "Use Retry unfinished tables"), (engine._WORKER_DIED, engine._WORKER_DIED_REMEDY),
    ("RuntimeError", "Use Retry unfinished tables"),
])
@pytest.mark.parametrize("count", [1, 2, 9, 250])
@pytest.mark.parametrize("width", [8, 120])
@pytest.mark.parametrize("cdc", [False, True])
def test_the_message_keeps_the_advice_within_the_saved_length(
    reason, remedy, count, width, cdc
) -> None:
    views = [f"app.{i:0{width}d}" for i in range(count)]
    text = engine.aborted_load_message(reason, remedy, views, cdc=cdc)
    assert len(text) <= engine._PERSISTED_ERROR_CAP
    then = "Then, before CDC, apply" if cdc else "Then apply"
    assert f". {remedy}. {then} " in text and (reason in text or len(reason) == 400)
    named = sum(view in text for view in views)
    assert named == count or f" and {count - named} more." in text or (
        named == 0 and f"apply {count} view{'' if count == 1 else 's'} again (see the activity log)." in text)
