# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A flood of CDC dead letters keeps a bounded number of records and true totals.

One column added on the source dead-letters every later change of its table, for as long as
CDC runs. The records piled up in memory (about 2 KB each) until the task ran out of it. The
tool now holds the newest ones; what it counts, and what it says it lists, must stay true.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from dsql_migrator.core import error_log
from dsql_migrator.core.cdc_dlq import parse_dlq_log_message
from dsql_migrator.core.models import DataErrorRecord
from dsql_migrator.ui.data_migration import _cdc_monitoring, _cdc_status
from dsql_migrator.ui.data_migration._cdc_status import (
    apply_cdc_dlq_read,
    cdc_dlq_records,
    cdc_dlq_summary,
    cdc_error_log_key,
    cdc_schema_drift_summary,
)
from dsql_migrator.ui.data_migration._state import DataMigrationState
from tests.test_ui_data_migration import _RecordingUi

_KEPT = 50
_START = datetime(2026, 12, 1, tzinfo=timezone.utc)
_ADD_COLUMN = 'sqlstate=42703 column "notes" of relation "orders" does not exist'


@pytest.fixture(autouse=True)
def _small_cap(monkeypatch):
    monkeypatch.setattr(error_log, "CDC_RECORDS_KEPT", _KEPT)


@pytest.fixture
def audit(monkeypatch) -> list:
    lines: list = []
    monkeypatch.setattr(
        "dsql_migrator.core.activity_log.log_activity",
        lambda _category, action, **kw: lines.append((action, kw)),
    )
    return lines


def _errors(first: int, count: int, *, table: str = "orders", reason: str = _ADD_COLUMN):
    return [
        parse_dlq_log_message(
            f"Quarantined record to DLQ (topic=dsqlcdc.shop.{table}, partition=0, "
            f"offset={offset}): {reason}",
            occurred_at=_START + timedelta(seconds=offset),
        )
        for offset in range(first, first + count)
    ]


def _read(state, errors) -> None:
    """Land one dead-letter read the way the poll and the cut-over check do."""
    apply_cdc_dlq_read(state, (errors, None, None))


def _full_load_record() -> DataErrorRecord:
    return DataErrorRecord(
        table="shop.media", chunk_id="shop.media", error_code="54000",
        message="quarantined row pk[id=1]: too large", occurred_at=_START,
    )


def _drift(state, key) -> list:
    return [(d.table, d.kind, d.count) for d in cdc_schema_drift_summary(state, key)]


def test_the_counts_stay_true_while_only_the_newest_records_are_held(audit) -> None:
    state = DataMigrationState()
    state.job_id = "job-1"
    key = cdc_error_log_key(state)
    state.error_log.record(key, _full_load_record())
    _read(state, _errors(0, 5, table="users"))

    for batch in range(6):
        _read(state, _errors(100 * (batch + 1), 40))
        total = 5 + 40 * (batch + 1)
        records = cdc_dlq_records(state, key)
        # The panel keeps moving after the limit is reached: the newest record is in it.
        assert records[-1].occurred_at == _START + timedelta(seconds=100 * (batch + 1) + 39)
        assert len(records) == min(total, _KEPT)
        summary = cdc_dlq_summary(state, key)
        assert summary.total_errors == total
        assert summary.errors_by_table == {"shop.users": 5, "shop.orders": total - 5}
        # The drift banner's counts never fall back to what is still held, also when nothing
        # looked at them between two reads.
        if batch % 2:
            assert _drift(state, key) == [
                ("shop.orders", "add-column", total - 5),
                ("shop.users", "add-column", 5),
            ]

    assert state.cdc_dlq_ledger["shop.orders"].count == 240
    # The Full Load shares the log, and its record was not pushed out.
    held = state.error_log.records(key)
    assert [r.table for r in held if r.chunk_id] == ["shop.media"]


def test_an_older_view_never_lowers_the_drift_counts(audit) -> None:
    """The AI DBA reads the drift groups off the event loop, so it can hold a view of the log
    from before the last read. Counting again from that view would lose the dropped records."""
    state = DataMigrationState()
    key = cdc_error_log_key(state)
    _read(state, _errors(0, 40))
    _read(state, _errors(100, 40))
    older = cdc_dlq_records(state, key)
    _read(state, _errors(200, 40))
    assert _drift(state, key) == [("shop.orders", "add-column", 120)]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_cdc_status, "cdc_dlq_records", lambda _state, _key: older)
        assert _drift(state, key) == [("shop.orders", "add-column", 120)]
    assert _drift(state, key) == [("shop.orders", "add-column", 120)]


def test_a_flood_writes_a_summary_line_per_read_to_the_activity_log(audit) -> None:
    """The file has a size limit, so a line per record pushed out what was logged before the
    flood. A table's first records still get a line each."""
    state = DataMigrationState()
    _read(state, _errors(0, 98))
    _read(state, _errors(200, 40) + _errors(900, 3, table="users"))
    _read(state, _errors(300, 40))

    single = [kw["target"] for action, kw in audit if action == "quarantine record to DLQ"]
    assert single.count("shop.orders") == 100
    assert single.count("shop.users") == 3
    more = [kw for action, kw in audit if action == "quarantine records to DLQ"]
    assert [kw["target"] for kw in more] == ["shop.orders", "shop.orders"]
    assert [kw["error_code"] for kw in more] == ["42703", "42703"]
    assert more[0]["detail"].startswith("38 more record(s) in this read, 138 for the table so far.")
    assert more[1]["detail"].startswith("40 more record(s) in this read, 178 for the table so far.")
    assert '"notes"' in more[1]["detail"]


def test_the_records_remembered_as_audited_are_bounded(audit) -> None:
    state = DataMigrationState()
    _read(state, _errors(0, 200))
    assert len(state.cdc_dlq_audited_keys) == _KEPT

    # A record read twice is still counted once.
    _read(state, _errors(199, 1))
    assert state.cdc_dlq_ledger["shop.orders"].count == 200


def _panel(state, key) -> _RecordingUi:
    ui = _RecordingUi()
    _cdc_monitoring._render_cdc_dlq_records(ui, state, key)
    _cdc_monitoring._render_cdc_error_download(ui, state, key)
    return ui


def test_the_panel_and_the_download_say_they_have_only_the_newest_records(audit) -> None:
    state = DataMigrationState()
    assert state.set_cdc_stack_name("dsql-cdc-shop")
    key = cdc_error_log_key(state)
    _read(state, _errors(0, 120))

    ui = _panel(state, key)
    downloads: list = []
    ui.download = type("_Dl", (), {"content": staticmethod(lambda *a: downloads.append(a))})
    joined = " ".join(ui.texts)
    assert "Quarantined records (120, showing latest 50)" in joined
    assert "The tool keeps the newest 50 of 120 records" in joined
    assert "/msk-connect/dsql-cdc-shop-cdc" in joined
    assert "Download CDC error log (newest 50 of 120 errors)" in joined

    ui.buttons[-1].on_click()
    document = json.loads(downloads[0][0])
    assert (document["record_count"], document["total_count"]) == (50, 120)
    assert len(document["records"]) == 50
    assert "/msk-connect/dsql-cdc-shop-cdc" in document["note"]


def test_nothing_changes_on_the_panel_while_every_record_is_held(audit) -> None:
    state = DataMigrationState()
    key = cdc_error_log_key(state)
    _read(state, _errors(0, 2))
    joined = " ".join(_panel(state, key).texts)
    assert "Quarantined records (2)" in joined
    assert "keeps the newest" not in joined
    assert "Download CDC error log (2 errors)" in joined


def test_the_ai_facts_give_the_true_depth_and_say_what_the_sample_covers(audit) -> None:
    state = DataMigrationState()
    key = cdc_error_log_key(state)
    _read(state, _errors(0, 120))
    facts = _cdc_monitoring._cdc_dlq_facts(state, key)
    assert "CDC dead-letter queue: 120 poison record(s)." in facts
    assert "shop.orders (120)" in facts
    assert "cover only the newest 50" in facts


def test_the_ai_status_tool_says_what_its_sqlstate_counts_cover(audit) -> None:
    from tests.test_ai_tools import _Obj, _Store, build_ai_tool_executor

    state = DataMigrationState()
    _read(state, _errors(0, 120))
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(state),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    payload = json.loads(execute("get_cdc_status", {}))
    assert payload["dlq_depth"] == 120
    assert payload["top_sqlstates_cover_newest"] == 50
