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


def test_without_an_estimate_the_bar_counts_tables() -> None:
    job = _job(
        ChunkState(chunk_id="app.a", status="DONE", rows_loaded=100),
        ChunkState(chunk_id="app.b", status="IN_PROGRESS", rows_loaded=30),
        counts={"app.a": 100},
    )
    job.progress_pct = 50.0
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 0.5
    assert "Overall: 1 of 2 tables done" in ui.texts


def test_the_first_line_of_a_run_is_not_a_share_of_nothing() -> None:
    # Before the watermark there is no estimate: it read "0.0% complete, 0/2 tables settled".
    job = _job(ChunkState(chunk_id="app.a"), ChunkState(chunk_id="app.b"))
    job.watermark = None
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 0.0 and "Overall: 0 of 2 tables done" in ui.texts
    # ...and before the tables are known there is nothing to count.
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, _job(), [])
    assert not [text for text in ui.texts if text.startswith("Overall")]


def test_without_an_estimate_a_failed_table_does_not_fill_the_bar() -> None:
    job = _job(
        ChunkState(chunk_id="app.a", status="DONE", rows_loaded=100),
        ChunkState(chunk_id="app.b", status="FAILED"), counts={},
    )
    job.progress_pct = 100.0  # it counts the tables that ended
    ui = _ProgressUi()
    fl._render_full_load_progress(ui, job, build_full_load_table_rows(job))
    assert ui.bar == 0.5 and "Overall: 1 of 2 tables done" in ui.texts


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


# ---------------------------------------------------------------------------
# The names of the tables
# ---------------------------------------------------------------------------


class _TagsUi(_Ui):
    """Keeps what each ``ui.expansion`` holds apart from what the page shows at once."""

    def __init__(self) -> None:
        super().__init__()
        self.expansions: list = []

    def expansion(self, text="", *_a, value=False, on_value_change=None, **_k):
        ui, held = self, []
        self.expansions.append(
            SimpleNamespace(text=text, open=value, toggle=on_value_change, held=held)
        )

        class _Expansion(self._El):
            def __enter__(self):
                self.before, ui._sink = ui._sink, held
                return self

            def __exit__(self, *_exc):
                ui._sink = self.before
                return False

            def props(self, *_a):
                return self

            classes = props

        return _Expansion(self)


@pytest.mark.parametrize("count", [1, 20])
def test_up_to_twenty_names_are_shown_at_once(count) -> None:
    ui = _TagsUi()
    fl._render_table_tags(ui, MANY[:count])
    assert ui.expansions == [] and ui.texts == MANY[:count]


def test_more_names_are_behind_a_closed_expander_that_stays_as_it_was_left() -> None:
    state = DataMigrationState()
    ui = _TagsUi()
    fl._render_table_tags(ui, MANY[:21], open_state=state)
    (names,) = ui.expansions
    assert (names.text, names.open, names.held) == ("Show the 21 tables", False, MANY[:21])
    assert ui.texts == []

    names.toggle(SimpleNamespace(value=True))
    redrawn = _TagsUi()
    fl._render_table_tags(redrawn, MANY[:21], open_state=state)
    assert redrawn.expansions[0].open is True


def _open_start(monkeypatch, *, rows, ui=None, in_thread=False, reads=None, header=False):
    """Draw the Full Load section for :data:`MANY` and open its Start dialog."""
    import nicegui.context as ctxobj
    import nicegui.run as nrun

    class _Client:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    async def _io_bound(fn, *a, **k):
        return await asyncio.to_thread(fn, *a, **k) if in_thread else fn(*a, **k)

    monkeypatch.setattr(type(ctxobj), "client", property(lambda _self: _Client()), raising=False)
    monkeypatch.setattr(nrun, "io_bound", _io_bound)
    monkeypatch.setattr(fl, "DsqlConnector", lambda *a, **k: SimpleNamespace(connect=None))
    monkeypatch.setattr(fl, "tables_with_rows", reads or (lambda names, **_k: rows))
    monkeypatch.setattr(fl, "target_primary_keys", lambda names, **_k: {n: ["id"] for n in names})
    monkeypatch.setattr(fl, "tables_present", lambda names, **_k: names)
    monkeypatch.setattr(fl, "target_triggers", lambda names, **_k: {})
    ui = ui or _TagsUi()
    state = DataMigrationState()
    timers: list = []
    if header:
        state.pending_full_load_confirm = True
        ui.timer = lambda _s, callback, **_k: timers.append(callback)
    dm._render_full_load_step(
        ui, state, _Jobs(), _Session(), job=None, status=StepStatus.NOT_STARTED,
        selected_names=MANY, guard_reason=None, start_full_load=lambda: None,
        retry_failed_load=lambda *a: None, reload_table=lambda *a: None,
        accept_quarantine_and_continue=lambda *a: None, stop_full_load=lambda *a: None,
        refresh=lambda *a: None, schema_recreate_candidates=lambda: [],
    )
    (start,) = [h for label, h in ui.handlers if label.startswith("Start Full Load")]
    page = list(ui.expansions)
    asyncio.run((timers[0] if header else start)())
    return ui, page


def test_the_dialog_keeps_its_choice_outside_the_expanders(monkeypatch) -> None:
    ui, (section,) = _open_start(monkeypatch, rows=MANY[:25])
    assert (section.text, section.open) == ("Show the 30 tables", False)
    _section, selected, with_rows = ui.expansions
    assert (selected.text, selected.held) == ("Show the 30 tables", MANY)
    assert (with_rows.text, with_rows.held) == ("Show the 25 tables", MANY[:25])
    assert not (selected.open or with_rows.open)
    shown = ui.visible()
    assert "25 selected table(s) already contain data on the target." in shown
    assert "Drop & reload — DROP and recreate" in shown
    assert not any(name in shown for name in MANY)


# ---------------------------------------------------------------------------
# "Checking target…" says how far it is
# ---------------------------------------------------------------------------


def _slow_read(names, *, on_table, **_k):
    for _name in names:
        on_table()
    time.sleep(0.8)  # the text follows every half second
    return []


def test_the_clicked_button_shows_how_much_of_the_target_is_checked(monkeypatch) -> None:
    ui = _TagsUi()
    texts: list[str] = []
    make = ui.button

    def _button(text="", *a, **k):
        button = make(text, *a, **k)
        if text == "Start Full Load":
            button.set_text, button.is_deleted = texts.append, False
        return button

    ui.button = _button
    _open_start(monkeypatch, rows=[], ui=ui, in_thread=True, reads=_slow_read)
    # Rows, key and existence are asked table by table: the first of the three is done.
    assert texts == ["Checking target…", "Checking target… 33%", "Start Full Load"]


def test_the_page_headers_button_gets_a_note_beside_it(monkeypatch) -> None:
    ui = _TagsUi()
    notes: list = []

    def _notification(text, **_k):
        notes.append(SimpleNamespace(message=text, gone=False))
        notes[-1].dismiss = lambda: setattr(notes[-1], "gone", True)
        return notes[-1]

    ui.notification = _notification
    _open_start(monkeypatch, rows=[], ui=ui, in_thread=True, reads=_slow_read, header=True)
    (note,) = notes
    assert (note.message, note.gone) == ("Checking target… 33%", True)
