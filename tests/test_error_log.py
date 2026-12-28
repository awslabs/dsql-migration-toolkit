# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the job-scoped error log store (Task 21).

Covers (Property 15 / Property 7 / Requirements 8.3, 8.4, 8.9):
- record/summary/render round-trip; counts match across summary and rendered log.
- Empty job has log_available=False and renders to empty bytes.
- NDJSON renders one record per line; CSV has the English header + one row each.
- Per-table counts are computed correctly; jobs are isolated.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from dsql_migrator.core import error_log
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.models import DataErrorRecord


def _rec(table: str, message: str = "boom", pk: str | None = None) -> DataErrorRecord:
    return DataErrorRecord(
        table=table,
        pk=pk,
        message=message,
        occurred_at=datetime(2026, 5, 1, 3, 12, 44, tzinfo=timezone.utc),
    )


def test_summary_counts_match_records() -> None:
    store = ErrorLogStore()
    store.record("job1", _rec("app.orders"))
    store.record("job1", _rec("app.orders"))
    store.record("job1", _rec("app.users"))

    summary = store.summary("job1")
    assert summary.total_errors == 3
    assert summary.errors_by_table == {"app.orders": 2, "app.users": 1}
    assert summary.log_available is True
    # Completeness (Property 15): summary count == sum of per-table counts.
    assert summary.total_errors == sum(summary.errors_by_table.values())


def test_count_tracks_appends_without_copying() -> None:
    # count() is the cheap append-only length a hot DLQ-poll caller uses to detect
    # whether new records arrived (so it can skip re-copying+re-filtering the whole
    # log). It must match len(records) and stay 0 for an unknown key.
    store = ErrorLogStore()
    assert store.count("job1") == 0
    store.record("job1", _rec("app.orders"))
    store.record("job1", _rec("app.users"))
    assert store.count("job1") == 2
    assert store.count("job1") == len(store.records("job1"))
    assert store.count("other") == 0  # jobs are isolated


def test_latest_messages_returns_most_recent_per_table() -> None:
    store = ErrorLogStore()
    store.record("j", _rec("app.orders", message="first"))
    store.record("j", _rec("app.orders", message="second"))
    store.record("j", _rec("app.users", message="boom"))

    messages = store.latest_messages("j")
    assert messages == {"app.orders": "second", "app.users": "boom"}
    assert store.latest_messages("absent") == {}


def test_empty_job_has_no_log() -> None:
    store = ErrorLogStore()
    summary = store.summary("nope")
    assert summary.total_errors == 0
    assert summary.errors_by_table == {}
    assert summary.log_available is False
    assert store.render_log("nope") == b""
    assert store.render_log("nope", "csv") == b"table,pk,chunk_id,error_code,message,occurred_at\n"


def test_ndjson_renders_one_record_per_line() -> None:
    store = ErrorLogStore()
    store.record("j", _rec("app.orders", pk="12345"))
    store.record("j", _rec("app.users"))

    out = store.render_log("j").decode("utf-8")
    lines = out.splitlines()
    assert len(lines) == 2
    assert '"table":"app.orders"' in lines[0]
    assert '"pk":"12345"' in lines[0]
    # Row count equals the summary total (Property 15).
    assert len(lines) == store.summary("j").total_errors


def test_csv_has_header_and_rows() -> None:
    store = ErrorLogStore()
    store.record("j", _rec("app.orders", message="invalid input syntax", pk="7"))

    out = store.render_log("j", "csv").decode("utf-8")
    rows = out.splitlines()
    assert rows[0] == "table,pk,chunk_id,error_code,message,occurred_at"
    assert rows[1].startswith("app.orders,7,,,invalid input syntax,2026-05-01T03:12:44")


def test_csv_quotes_messages_with_commas() -> None:
    store = ErrorLogStore()
    store.record("j", _rec("app.orders", message="a, b, c"))
    out = store.render_log("j", "csv").decode("utf-8")
    # The comma-containing message must be quoted so columns are not split.
    assert '"a, b, c"' in out


def test_jobs_are_isolated() -> None:
    store = ErrorLogStore()
    store.record("a", _rec("t1"))
    store.record("b", _rec("t2"))
    assert store.summary("a").total_errors == 1
    assert store.summary("b").total_errors == 1
    assert store.summary("a").errors_by_table == {"t1": 1}


def _full_load_rec(table: str) -> DataErrorRecord:
    return _rec(table).model_copy(update={"chunk_id": table})


def test_only_the_newest_cdc_records_are_kept_and_every_one_is_counted(monkeypatch) -> None:
    # One new source column dead-letters every later change of its table, for as long as CDC
    # runs. The log kept them all and used up the task's memory.
    monkeypatch.setattr(error_log, "CDC_RECORDS_KEPT", 3)
    store = ErrorLogStore()
    store.record("j", _full_load_rec("app.media"))
    store.record("j", _rec("app.users", message="first"))
    for n in range(5):
        store.record("j", _rec("app.orders", message=f"m{n}"))
    store.record("j", _full_load_rec("app.media"))

    # The Full Load shares the job id, and its records are never dropped.
    assert [(r.table, r.message) for r in store.records("j")] == [
        ("app.media", "boom"),
        ("app.orders", "m2"),
        ("app.orders", "m3"),
        ("app.orders", "m4"),
        ("app.media", "boom"),
    ]
    records, dropped = store.held("j")
    assert records == store.records("j")
    assert dropped == {"app.users": 1, "app.orders": 2}

    # The totals count the dropped ones, and count() still moves with every new record.
    summary = store.summary("j")
    assert summary.total_errors == 8
    assert summary.errors_by_table == {"app.media": 2, "app.users": 1, "app.orders": 5}
    assert store.count("j") == 8
    store.record("j", _rec("app.orders"))
    assert store.count("j") == 9
    assert len(store.records("j")) == 5


def test_the_export_says_when_it_holds_only_the_newest_records() -> None:
    records = [_rec("app.orders"), _rec("app.orders")]
    whole = json.loads(ErrorLogStore().render_json(records, source="cdc", total=2, note="n"))
    assert "total_count" not in whole and "note" not in whole

    part = json.loads(ErrorLogStore().render_json(records, source="cdc", total=9, note="n"))
    assert (part["record_count"], part["total_count"], part["note"]) == (2, 9, "n")
