"""The Full Load section and its dialogs with hundreds of tables: the names stay behind "Show
the N tables", the progress table starts with what needs the operator, the overall progress
follows the rows, and the long reads and the last work of a run say how far they are."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import ChunkState, MigrationJob, StepStatus, Watermark
from dsql_migrator.ui import data_migration as dm
from dsql_migrator.ui.data_migration import DataMigrationState
from dsql_migrator.ui.data_migration import _full_load_ui as fl
from dsql_migrator.ui.data_migration._full_load_engine import (
    _finalize_run,
    _RunCounts,
    full_load_progress_caption,
)
from dsql_migrator.ui.data_migration._models import (
    FullLoadTableRow,
    build_full_load_table_rows,
    overall_rows_pct,
    problems_first,
)
from tests.test_g12_table_set_after_load import _Jobs
from tests.test_v596_full_load_trigger_notice import _Session, _Ui

MANY = [f"app.t{i:03d}" for i in range(30)]


def _row(state, loaded=0, expected=100, **kw) -> FullLoadTableRow:
    return FullLoadTableRow(
        table=kw.pop("table", "app.a"), state=state, rows_loaded=loaded,
        expected_rows=expected, attempts=1, errors=0, **kw,
    )


# ---------------------------------------------------------------------------
# Overall progress by rows
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        # One big table next to a small finished one: by tables this stood at 50%.
        ([_row("DONE", 100), _row("IN_PROGRESS", 300, 900)], 40),
        # Rows that were there already (an append) are on the target too.
        ([_row("IN_PROGRESS", 10, rows_skipped=40)], 50),
        # The estimate was far too low: the table is still loading.
        ([_row("IN_PROGRESS", 900, 333)], 99),
        # It was too high: a loaded table counts in full.
        ([_row("DONE", 60), _row("PENDING")], 50),
        # A failed table counts with the rows it has, also when they pass the estimate.
        ([_row("DONE", 100), _row("FAILED", 20)], 60),
        ([_row("DONE", 100), _row("FAILED", 150)], 99),
        ([_row("DONE", 7), _row("DONE", 0, 0)], 100),
        # An empty table has no share; a run of empty tables only has none to count.
        ([_row("DONE", 0, 0), _row("IN_PROGRESS", 25)], 25),
        ([_row("PENDING", 0, 0)], None),
        # No estimate for one table: the caller counts tables.
        ([_row("DONE", 100), _row("IN_PROGRESS", 10, None)], None),
        ([], None),
    ],
)
def test_overall_progress_follows_the_rows(rows, expected) -> None:
    assert overall_rows_pct(rows) == expected


def _job(*chunks, status="RUNNING", counts=None) -> MigrationJob:
    job = MigrationJob(job_id="j1", status=status, chunks=list(chunks))
    job.watermark = Watermark(
        snapshot_timestamp=datetime.now(timezone.utc),
        table_row_counts={c.chunk_id: 100 for c in chunks} if counts is None else counts,
    )
    return job


class _ProgressUi(_Ui):
    def __init__(self) -> None:
        super().__init__()
        self.bar = None
        self.rows: list = []

    def linear_progress(self, *_a, value=0.0, **_k):
        self.bar = value
        return self._El(self)

    def table(self, *_a, rows=(), **_k):
        self.rows = list(rows)
        return self._El(self)


def test_the_bar_and_its_text_say_the_share_of_the_rows() -> None:
    job = _job(
        ChunkState(chunk_id="app.a", status="DONE", rows_loaded=100),
        ChunkState(chunk_id="app.b", status="IN_PROGRESS", rows_loaded=30),
    )
    job.progress_pct = 50.0
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 0.65
    assert "Overall: about 65% of rows - 1 of 2 tables done" in ui.texts
    assert job.progress_pct == 50.0  # stored and read elsewhere: tables


def test_without_an_estimate_the_bar_counts_tables_as_before() -> None:
    job = _job(
        ChunkState(chunk_id="app.a", status="DONE", rows_loaded=100),
        ChunkState(chunk_id="app.b", status="IN_PROGRESS", rows_loaded=30),
        counts={"app.a": 100},
    )
    job.progress_pct = 50.0
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 0.5
    assert "Overall: 50.0% complete, 1/2 tables settled" in ui.texts


def test_a_finished_load_is_not_about_a_share() -> None:
    job = _job(ChunkState(chunk_id="app.a", status="DONE", rows_loaded=91), status="DONE")
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 1.0 and "Overall: 100% - 1 of 1 tables done" in ui.texts


# ---------------------------------------------------------------------------
# The order of the progress table
# ---------------------------------------------------------------------------


def test_the_progress_table_starts_with_what_needs_the_operator() -> None:
    rows = [
        _row("DONE", table="d1"), _row("PENDING", table="p1"), _row("IN_PROGRESS", table="r1"),
        _row("DONE", table="dropped", rows_quarantined=3), _row("FAILED", table="f1"),
        _row("DONE", table="d2"), _row("IN_PROGRESS", table="r2"), _row("FAILED", table="f2"),
        _row("DONE", table="index", error_message="index not created: ix"),
        _row("PENDING", table="p2"),
    ]
    order = ["f1", "f2", "dropped", "index", "r1", "r2", "p1", "p2", "d1", "d2"]
    assert [row.table for row in problems_first(rows)] == order


def test_the_page_draws_that_order() -> None:
    job = _job(
        ChunkState(chunk_id="app.a", status="DONE"), ChunkState(chunk_id="app.b"),
        ChunkState(chunk_id="app.c", status="IN_PROGRESS"),
    )
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert [row["table"] for row in ui.rows] == ["app.c", "app.b", "app.a"]


# ---------------------------------------------------------------------------
# The identity sequences at the end of a run
# ---------------------------------------------------------------------------


def test_the_caption_counts_the_identity_sequences() -> None:
    manager = JobManager(stall_timeout_seconds=None)
    seen: list[str] = []

    def _sync(names, *, connection_factory, heartbeat, **_kw):
        for _name in names:
            heartbeat()
            seen.append(full_load_progress_caption(manager.get_status(job_id)))
        return {}

    def _seed(job) -> None:
        job.chunks = [ChunkState(chunk_id=name, status="DONE") for name in MANY]
        job.watermark = _job().watermark

    def _work(handle) -> None:
        handle.update(_seed)
        # A retry of one table: the sync covers the whole run.
        _finalize_run(
            handle, "j", MANY[:1], _RunCounts(real_failed=0, quarantined=0), ErrorLogStore(),
            accept_quarantined_rows=False, inputs=SimpleNamespace(), sync_sequences=_sync,
            sync_table_names=MANY,
        )

    started = {}
    job_id = manager.submit(lambda handle: (_wait_for(started), _work(handle)))
    started["now"] = True
    assert manager.wait(job_id, timeout=10)

    assert seen[0] == "The tables are loaded. Updating identity sequences: 1 of 30…"
    assert seen[-1] == "The tables are loaded. Updating identity sequences: 30 of 30…"
    assert len(seen) == 30
    # For the page only: an older version reading the stored job would refuse the field.
    assert "identity_sync" not in manager.get_status(job_id).model_dump_json()


def _wait_for(started: dict) -> None:
    while not started:
        time.sleep(0.01)
