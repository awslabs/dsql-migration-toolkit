# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the CDC step shows when the sink reports no lag: idle, drained, stopped, or unread.

The sink reports ``ReplicationLagMs`` only while it works on a change, so four different
situations send the same silence. The chart used to draw them all as 0 and the table as
"caught up" / "consistent", and freezing the source during a stall logged "sink recovered".

A model of the pipeline (per-minute CloudWatch datapoints of the source, the sink and the lag)
drives the REAL controller, poll and renderers, on a clock the test moves.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from types import SimpleNamespace

import pytest

import dsql_migrator.core.activity_log as activity_log
from dsql_migrator.core import msk_connect_controller as controller_module
from dsql_migrator.core.models import (
    ChunkState,
    MigrationJob,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.msk_connect_controller import LagPoint
from dsql_migrator.ui import validation
from dsql_migrator.ui.data_migration import _cdc_monitoring, _cdc_status, _state
from dsql_migrator.ui.data_migration._models import (
    build_lag_chart_option,
    build_migration_table_status,
)
from dsql_migrator.ui.data_migration._state import DataMigrationState
from dsql_migrator.ui.validation import ValidationState, clear_proven_sink_stall

UTC = dt.timezone.utc
BASE = 1_800_000_000 // 60 * 60
TABLE = "shop.orders"
SOURCE, SINK = "k-source", "k-sink"


class _Clock:
    now = BASE


class _FakeDatetime(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return dt.datetime.fromtimestamp(_Clock.now, tz=tz)


def _at(minute: float) -> dt.datetime:
    return dt.datetime.fromtimestamp(BASE + minute * 60, tz=UTC)


class _Pipeline:
    """Per-minute datapoints. The source writes until ``freeze``; the sink applies until
    ``stall`` (again from ``resume``); ``fail`` = (call, from, to) makes CloudWatch raise.
    ``residual``: the source's datapoint of the freeze minute still shows its last writes.
    ``source_late_s``: its datapoints are visible that much later than the sink's.
    ``burst`` = (on, off): it writes for ``on`` minutes, then not for ``off``."""

    def __init__(self, *, freeze=None, stall=None, resume=None, lag_s=0.4, fail=None,
                 residual=False, source_late_s=0, burst=None):
        self.freeze, self.stall, self.resume = freeze, stall, resume
        self.lag_s, self.fail = lag_s, fail
        self.residual, self.source_late_s = residual, source_late_s
        self.burst = burst

    def source(self, minute):
        if self.freeze is None or minute < self.freeze:
            on, off = self.burst or (1, 0)
            into = minute % (on + off)
            return 50.0 if into < on else 0.6 if self.residual and into == on else 0.03
        return 0.6 if self.residual and minute == self.freeze else 0.03

    def sink(self, minute):
        stopped = self.stall is not None and minute >= self.stall and (
            self.resume is None or minute < self.resume
        )
        return 0.0 if stopped or self.source(minute) < 1 else 50.0

    def lag(self, minute):
        return self.lag_s * 1000 if self.sink(minute) else None


class _CloudWatch:
    def __init__(self, pipe):
        self.pipe = pipe

    def _maybe_fail(self, call):
        minute = (_Clock.now - BASE) / 60
        fail = self.pipe.fail
        if fail and fail[0] == call and fail[1] <= minute < fail[2]:
            raise RuntimeError("AccessDenied")

    def list_metrics(self, **_kw):
        self._maybe_fail("list_metrics")
        dims = [{"Name": "Stack", "Value": "k"}, {"Name": "Table", "Value": TABLE}]
        return {"Metrics": [{"Dimensions": dims}]}

    def get_metric_data(self, MetricDataQueries, StartTime, EndTime, ScanBy=""):  # noqa: N803
        self._maybe_fail("get_metric_data")
        first = (StartTime.timestamp() - BASE) / 60
        last = (EndTime.timestamp() - BASE) / 60 - 1
        results = []
        for query in MetricDataQueries:
            metric = query["MetricStat"]["Metric"]
            name, dim = metric["MetricName"], metric["Dimensions"][0]["Value"]
            value = {
                "ReplicationLagMs": self.pipe.lag,
                "SinkRecordSendRate": self.pipe.sink if dim == SINK else None,
                "SourceRecordPollRate": self.pipe.source if dim == SOURCE else None,
                "RunningTaskCount": lambda _m: 1,
                "ErroredTaskCount": lambda _m: 0,
            }.get(name)
            late = self.pipe.source_late_s if name == "SourceRecordPollRate" else 0
            points = [
                (_at(m), float(value(m)))
                for m in range(int(last - late / 60), -1, -1)
                if value is not None and m >= first and value(m) is not None
            ]
            if ScanBy == "TimestampAscending":
                points.reverse()
            results.append({
                "Id": query["Id"],
                "Timestamps": [at for at, _v in points],
                "Values": [v for _at_, v in points],
            })
        return {"MetricDataResults": results}


class _Boto:
    def __init__(self, pipe):
        self._cloudwatch = _CloudWatch(pipe)

    def client(self, name, region_name=None):
        if name == "cloudwatch":
            return self._cloudwatch

        class _Other:
            def list_connectors(self, **_kw):
                return {"connectors": [
                    {"connectorName": n, "connectorState": "RUNNING"} for n in (SOURCE, SINK)
                ]}

            def __getattr__(self, _name):
                return lambda **_kw: {"events": [], "logStreams": []}

        return _Other()


class _Element:
    def __init__(self, ui, kind, text):
        self.ui, self.kind, self.text = ui, kind, text
        self.visible, self.parents, self.options = True, list(ui.stack), {}

    def set_visibility(self, value):
        self.visible = bool(value)

    def __enter__(self):
        self.ui.stack.append(self)
        return self

    def __exit__(self, *_exc):
        self.ui.stack.pop()
        return False

    def add_slot(self, name, template="", *_a, **_kw):
        self.ui.slots[name] = template
        return self

    def tooltip(self, text):
        self.ui.tips.append(text)
        return self

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *_a, **_kw: self


class _Ui:
    """Records elements with their visibility, so a hidden row does not count as shown."""

    def __init__(self):
        self.stack, self.elements, self.slots, self.tips, self.rows = [], [], {}, [], None

    def refreshable(self, func):
        func.refresh = lambda *_a, **_kw: None
        return func

    def table(self, *_a, **kw):
        self.rows = kw["rows"]
        return self._element("table", None)

    def _element(self, kind, text):
        element = _Element(self, kind, text)
        self.elements.append(element)
        return element

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *a, **_kw: self._element(
            name, a[0] if a and isinstance(a[0], str) else None
        )

    def text(self) -> str:
        return "\n".join(
            e.text for e in self.elements
            if e.text and e.visible and all(p.visible for p in e.parents)
        )


class _Run:
    """One session watching one pipeline; ``to(minute)`` polls every 5 s up to it."""

    def __init__(self, pipe, monkeypatch):
        for module in (controller_module, _cdc_status, _cdc_monitoring, _state):
            monkeypatch.setattr(module, "datetime", _FakeDatetime)
        self.log: list[tuple] = []
        for module in (activity_log, validation):
            monkeypatch.setattr(
                module, "log_activity",
                lambda _category, action, **kw: self.log.append(
                    (action, kw["status"].name, kw.get("detail") or "")
                ),
            )
        _Clock.now = self._next = BASE
        self.state = state = DataMigrationState()
        state.job_id = "job"
        state.set_cdc_stack_name("k")
        state.set_cdc_stack_phase("running")
        state.set_cdc_controller(controller_module.MskConnectController(
            "us-east-1", session=_Boto(pipe), monotonic=lambda: _Clock.now
        ))
        state.set_cdc_connector_names([SOURCE, SINK])
        state.set_cdc_connector_running_names([SOURCE, SINK])
        self.job = MigrationJob(
            job_id="job", status="DONE",
            chunks=[ChunkState(chunk_id=TABLE, status="DONE", rows_loaded=1000)],
        )

    def get_status(self, _job_id):  # the job manager the screens read
        return self.job

    def to(self, minute):
        while self._next <= BASE + minute * 60:
            _Clock.now = self._next
            fetched = _cdc_status._fetch_cdc_status(self.state, [TABLE])
            _cdc_status._apply_cdc_status(self.state, fetched)
            self._next += 5
        return self

    def away_until(self, minute):
        """The page is closed: no poll until ``minute``."""
        self._next = BASE + minute * 60
        return self

    def refresh_counts(self, *, source_pk=1000, target_pk=1000):
        self.state.set_row_counts(
            source={TABLE: 1000}, target={TABLE: 1000},
            source_max_pk={TABLE: source_pk}, target_max_pk={TABLE: target_pk},
            fetched_at=_FakeDatetime.now(UTC),
        )
        return self

    def screen(self) -> str:
        """The visible text of Live status."""
        self.ui = _Ui()
        _cdc_monitoring._render_cdc_live_monitoring(self.ui, self.state, self)
        return self.ui.text()

    def poll_callback(self):
        """The 5 s poll that Live status arms."""
        armed: list = []
        ui = _Ui()
        ui.timer = lambda _s, callback, **_kw: armed.append(callback)
        _cdc_monitoring._render_cdc_live_monitoring(ui, self.state, self)
        (poll,) = [c for c in armed if c.__name__ == "_poll_cdc"]
        return poll

    def row(self) -> "tuple[str, str]":
        """The table's (Stream lag, Consistency) cells."""
        self.table_ui = _Ui()
        _cdc_monitoring._render_migration_table_status(
            self.table_ui, self.state, self,
            SimpleNamespace(target_config=None, aws_profile=None), inventory=None,
        )
        (row,) = self.table_ui.rows
        return row["stream"], row["consistency"]["text"]

    def last_sample_age(self) -> int:
        return _Clock.now - self.state.cdc_replication_lag_series[-1][0]

    def actions(self) -> "list[tuple]":
        return [(action, status) for action, status, _d in self.log if "sink" in action]


@pytest.fixture
def watch(monkeypatch):
    return lambda **kw: _Run(_Pipeline(**kw), monkeypatch)


NO_READING = "No replication-lag datapoint in the recent window"
READ_FAILED = "The replication lag could not be read"
STALL_ROW = "this is a stall"
STALLED = "The sink is not applying changes"
UNRESOLVED = "The sink had stopped applying changes, and nothing shows that it resumed"


# --- a healthy stream ---------------------------------------------------------------------------


def test_a_healthy_busy_stream_reads_caught_up_and_consistent(watch) -> None:
    run = watch(lag_s=0.4).to(1).refresh_counts().to(6)
    assert run.row() == ("caught up", "consistent")
    screen = run.screen()
    assert not any(t in screen for t in (NO_READING, READ_FAILED, STALL_ROW, UNRESOLVED))
    assert run.last_sample_age() == 0  # the line runs up to now


@pytest.mark.parametrize("lag_s, last", [(0.4, "under 1s"), (2.5, "2.5s"), (600, "10m 0s")])
def test_a_drained_stream_shows_when_it_last_applied_a_change(watch, lag_s, last) -> None:
    """The last lag of a healthy sink that worked off a backlog stays HIGH, so a stale reading
    is never "behind" -- and never "caught up", which a stopped sink would read too."""
    run = watch(freeze=5, lag_s=lag_s).to(1).refresh_counts().to(10)
    assert run.row() == (
        f"no change applied for 5 min (last one was {last} late)", "refresh to check"
    )
    # The line stops instead of falling to 0, and says why.
    assert run.last_sample_age() >= 120
    assert all(ms == lag_s * 1000 for _at_, ms in run.state.cdc_replication_lag_series)
    assert NO_READING in run.screen()
    # What the runbook asks for next: refresh the counts, which are now newer than the last
    # applied change.
    assert run.refresh_counts().row() == ("caught up", "consistent")
    assert run.actions() == []


def test_a_refresh_after_the_drain_settles_a_table_without_an_integer_key(watch) -> None:
    run = watch(freeze=5).to(12).refresh_counts(source_pk=None, target_pk=None)
    assert run.row() == (
        "no change applied for 7 min (last one was under 1s late)", "consistent"
    )


def test_a_refresh_that_finds_newer_source_keys_reads_behind(watch) -> None:
    run = watch(freeze=5).to(12).refresh_counts(source_pk=1500)
    assert run.row() == ("500 behind (PK)", "replicating…")


# --- the lag cannot be read ---------------------------------------------------------------------


@pytest.mark.parametrize("call", ["list_metrics", "get_metric_data"])
def test_a_failed_read_is_unknown_and_never_level(watch, call) -> None:
    run = watch(lag_s=720, fail=(call, 5, 9)).to(1).refresh_counts().to(7)
    assert run.row() == ("unknown", "validate to check")
    assert run.last_sample_age() > 60  # a gap, not a 0
    screen = run.screen()
    assert READ_FAILED in screen and NO_READING not in screen
    assert "cloudwatch:ListMetrics and cloudwatch:GetMetricData" in screen
    # The next good read shows the lag again.
    run.to(10)
    assert run.row() == ("12m 0s behind", "replicating…")
    assert READ_FAILED not in run.screen()


def test_a_poll_that_reads_nothing_at_all_leaves_no_current_lag(watch, monkeypatch) -> None:
    import nicegui.run

    async def _fails(*_args, **_kwargs):
        raise RuntimeError("the read timed out")

    run = watch(lag_s=0.4).to(1).refresh_counts().to(6)
    assert run.row() == ("caught up", "consistent")
    monkeypatch.setattr(nicegui.run, "io_bound", _fails)
    asyncio.run(run.poll_callback()())
    assert run.row() == ("unknown", "validate to check")


# --- the sink stops -----------------------------------------------------------------------------


def test_a_stalled_sink_never_reads_level(watch) -> None:
    run = watch(stall=5, lag_s=0.4).to(1).refresh_counts().to(7.5)
    # Its last, low reading is no longer current...
    assert run.row()[0].startswith("no change applied for")
    assert run.row()[1] == "refresh to check"
    # ...then the stall is certain, with the line that stopped beside it.
    run.to(9)
    assert run.row()[1] == "validate to check"
    run.to(12)
    assert run.row() == (
        "no change applied for 7 min (last one was under 1s late)", "validate to check"
    )
    screen = run.screen()
    assert STALL_ROW in screen and STALLED in screen and NO_READING not in screen
    chart = next(e for e in run.ui.elements if e.kind == "echart")
    assert chart.visible and run.last_sample_age() > 60
    # A refresh still shows how far the keys are apart.
    assert run.refresh_counts(source_pk=22000).row()[0] == "21,000 behind (PK)"


def test_freezing_the_source_during_a_stall_is_not_a_recovery(watch) -> None:
    run = watch(stall=5, freeze=9, lag_s=720).to(1).refresh_counts().to(16)
    screen = run.screen()
    assert UNRESOLVED in screen and STALLED not in screen
    assert "Row count + checksum" in screen
    # The dead-letter card keeps its caveat: a stopped sink quarantines nothing.
    assert "A zero count is expected while the sink is stalled" in screen
    assert run.row()[1] == "validate to check"
    # Level keys do not settle it: they cannot see an update that still waits.
    assert run.refresh_counts().row()[1] == "validate to check"
    assert run.actions() == [("sink stalled", "FAILURE"), ("sink stall unresolved", "WARNING")]
    # The sink applies the backlog later: that IS a recovery.
    run.state.cdc_controller._session._cloudwatch.pipe.sink = lambda m: 50.0 if m >= 17 else 0.0
    run.to(19)
    assert run.actions()[2:] == [("sink recovered", "SUCCESS")]
    assert UNRESOLVED not in run.screen()


def test_an_unreadable_rate_during_a_stall_is_not_a_recovery(watch) -> None:
    run = watch(stall=3, resume=20, lag_s=5, fail=("get_metric_data", 9, 10)).to(9.5)
    assert UNRESOLVED in run.screen()
    run.to(15)  # read again, and still stalled: the same stall, not a new one
    assert STALLED in run.screen()
    assert run.actions() == [("sink stalled", "FAILURE"), ("sink stall unresolved", "WARNING")]
    run.to(23)
    assert run.actions()[2:] == [("sink recovered", "SUCCESS")]


def test_a_change_applied_too_slowly_for_the_send_rate_ends_the_stall(watch) -> None:
    run = watch(stall=5, freeze=9, lag_s=720).to(12)
    pipe = run.state.cdc_controller._session._cloudwatch.pipe
    pipe.lag = lambda m: 400.0 if m == 14 else (720_000.0 if m < 5 else None)
    run.to(16)
    assert run.actions()[2:] == [("sink recovered", "SUCCESS")]
    assert "rec/s" not in run.log[-1][2]  # the rates still show 0.00
    assert UNRESOLVED not in run.screen()


@pytest.mark.parametrize("end", ["start", "stop", "delete", "connectors"])
def test_replacing_the_connectors_ends_the_stall_without_calling_it_a_recovery(
    watch, end
) -> None:
    run = watch(stall=5, freeze=9).to(12)
    assert _cdc_status.sink_not_applying(run.state)
    if end == "connectors":
        run.state.set_cdc_connector_running_names([])
    else:
        run.state.set_cdc_deploy_job_id("deploy", kind=end)
    assert not _cdc_status.sink_not_applying(run.state)
    assert ("sink recovered", "SUCCESS") not in run.actions()


@pytest.mark.parametrize("residual", [False, True])
@pytest.mark.parametrize("late", [0, 20, 45, 60])
def test_a_freeze_never_confirms_a_stall_on_a_healthy_stream(watch, late, residual) -> None:
    """Both rates are 60-second datapoints, and the source's can be published later than the
    sink's, so they diverge for up to two minutes when a healthy source stops writing. An open
    stall waits for a sign of the sink, which a drained one never gives: it must not open."""
    run = watch(freeze=5, source_late_s=late, residual=residual).to(12).refresh_counts()
    assert run.actions() == []
    assert not _cdc_status.sink_not_applying(run.state)
    assert run.row()[1] == "consistent" and UNRESOLVED not in run.screen()


@pytest.mark.parametrize("burst, by", [((2, 3), 12), ((1, 4), 17), ((1, 1), 12)])
def test_a_dead_sink_behind_a_source_that_writes_in_bursts_is_a_stall(watch, burst, by) -> None:
    """FAILS WITHOUT THE FIX: the wait started again at each quiet gap, so no burst shorter
    than it was ever reported and the screen said "changes are flowing"."""
    run = watch(stall=5, freeze=30, burst=burst).to(8)
    assert run.actions() == []
    run.to(by)
    assert run.actions()[0] == ("sink stalled", "FAILURE")
    run.to(38)  # writes stopped: the cut over must still see it
    assert UNRESOLVED in run.screen()
    assert run.actions() == [("sink stalled", "FAILURE"), ("sink stall unresolved", "WARNING")]


@pytest.mark.parametrize("late", [0, 45, 60])
@pytest.mark.parametrize("burst", [(2, 3), (1, 4)])
def test_a_healthy_stream_of_bursts_never_adds_up_to_a_stall(watch, burst, late) -> None:
    """Each burst ends in a short divergence. What the sink applies in the next one ends the
    sum, so the divergences of a whole day never make a stall."""
    run = watch(burst=burst, residual=True, source_late_s=late).to(64.9)
    assert run.actions() == [] and not _cdc_status.sink_not_applying(run.state)


def test_two_short_divergences_around_an_absence_are_not_one_stall(watch) -> None:
    run = watch(freeze=5, source_late_s=45)
    run.to(6.2)
    assert run.state.cdc_activity.sink_stalled  # the freeze, seen once
    pipe = run.state.cdc_controller._session._cloudwatch.pipe
    pipe.source = lambda m: 0.03 if 5 <= m < 14 or m >= 16 else 50.0  # a second burst
    run.away_until(17.2).to(17.4)
    assert run.state.cdc_activity.sink_stalled
    run.to(22)
    assert run.actions() == []


@pytest.mark.parametrize("resume, ends", [(10, True), (None, False)])
def test_a_recovery_while_the_page_was_closed_ends_the_stall(watch, resume, ends) -> None:
    """The changes the sink applied after the stall was last measured are the sign, although
    the poll that finds the source quiet is later than all of them."""
    run = watch(stall=5, resume=resume, freeze=14, lag_s=30).to(9.5)
    assert run.state.cdc_activity.sink_stall_confirmed
    run.away_until(17).to(18)
    assert (UNRESOLVED in run.screen()) is not ends
    assert run.actions()[1:] == [
        ("sink recovered", "SUCCESS") if ends else ("sink stall unresolved", "WARNING")
    ]


# --- a CHECKSUM settles a stall that only went quiet ----------------------------------------------


def _validated(tables, *, started: dt.datetime, checksum=True):
    state = ValidationState()
    state._run_started_wall = started
    state.set_result(ValidationReport(is_match=True, mode=ValidationMode.CHECKSUM, items=[
        TableValidationResult(
            table=t, source_row_count=1, target_row_count=1, row_count_match=True,
            matched=True, checksum_match=True if checksum else None,
        )
        for t in tables
    ]))
    return state


def test_a_checksum_of_every_table_ends_a_stall_that_went_quiet(watch) -> None:
    run = watch(stall=5, freeze=9).to(12)
    state = run.state
    late, early = _at(12), _at(9)  # the stall went quiet at about +10 min
    for compared in (
        _validated([TABLE], started=late, checksum=False),  # a row count cannot see an update
        _validated([TABLE], started=early),  # compared before the source went quiet
        _validated(["shop.other"], started=late),  # not this table
    ):
        assert clear_proven_sink_stall(state, run, compared) is False
        assert state.cdc_activity.sink_stall_unresolved
    assert clear_proven_sink_stall(state, run, _validated([TABLE], started=late)) is True
    assert not _cdc_status.sink_not_applying(state)
    assert run.log[-1][:2] == ("sink stall ended", "SUCCESS")
    run.to(14)  # the next polls do not bring it back
    assert UNRESOLVED not in run.screen()
    # Nor does what was measured before it: another stall is waited for in full.
    pipe = state.cdc_controller._session._cloudwatch.pipe
    pipe.source = lambda m: 50.0 if m == 14 else 0.03
    logged = len(run.log)
    run.to(18)
    assert len(run.log) == logged and not _cdc_status.sink_not_applying(state)


def test_a_validation_run_checks_the_stall_after_it_stored_its_result(monkeypatch) -> None:
    from tests.test_ui_validation import _build_runner_with_session

    seen: list = []
    monkeypatch.setattr(
        validation, "clear_proven_sink_stall",
        lambda _migration, _jobs, state: seen.append(state.result is not None),
    )
    runner, state, manager = _build_runner_with_session(
        source_verified=True, target_verified=True
    )
    runner()
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert seen == [True]


def test_a_recheck_checks_the_stall_after_it_merged_its_result(monkeypatch) -> None:
    from tests.test_ui_validation import _build_screen_for_recheck, _recheck_closure

    content, _runner, state, manager, _fake = _build_screen_for_recheck()
    state.set_result(ValidationReport(is_match=False, mode=ValidationMode.CHECKSUM, items=[
        TableValidationResult(
            table="orders", source_row_count=10, target_row_count=9, row_count_match=False,
            matched=False,
        ),
    ]))
    seen: list = []
    monkeypatch.setattr(
        validation, "clear_proven_sink_stall",
        lambda _migration, _jobs, checked: seen.append(checked.result.is_match),
    )
    _recheck_closure(content)(["orders"])
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert seen == [True]


def test_a_checksum_never_ends_a_stall_that_is_still_measured(watch) -> None:
    run = watch(stall=5).to(12)
    assert clear_proven_sink_stall(run.state, run, _validated([TABLE], started=_at(12))) is False
    assert run.state.cdc_activity.sink_stall_confirmed


# --- the chart and the texts --------------------------------------------------------------------


def test_the_chart_line_breaks_where_no_reading_exists_and_the_axis_runs_to_now() -> None:
    option = build_lag_chart_option([(1000, 500), (1060, 400), (1600, 300)], now_epoch=2000)
    data = option["series"][0]["data"]
    assert [ms for _ts, ms in data] == [500, 400, None, 300]
    assert option["xAxis"]["max"] == 2_000_000


def test_the_rendered_tooltips_never_call_a_low_lag_safe_to_cut_over(watch) -> None:
    run = watch().to(3)
    run.screen(), run.row()
    header = run.table_ui.slots["header-cell-stream"]
    (chart,) = [t for t in run.ui.tips if "replication lag across tables" in t]
    for text in (header, chart):
        assert "safe to cut over" not in text
        assert "not a cut-over signal" in text and "Validation" in text
        assert "the sink has stopped" in text
    assert _cdc_monitoring._STREAM_LAG_HELP in header
    # The legend explains every value the column can show.
    legend = run.table_ui.text()
    for shown in ("“no change applied for 9 min”", "“—”", "“unknown”", "“N behind (PK)”",
                  "“refresh to check”", "“validate to check”"):
        assert shown in legend, shown


# --- the per-table verdict (pure) -----------------------------------------------------------------


def test_counts_older_than_the_last_applied_change_decide_nothing() -> None:
    def verdict(fetched, **kw):
        (row,) = build_migration_table_status(
            ["t"], source_counts={"t": 10}, target_counts={"t": 10},
            source_max_pk={"t": 10}, target_max_pk={"t": 10},
            last_lag={"t": LagPoint(400, _at(5))}, counts_fetched_at=fetched, **kw,
        )
        return row.consistency

    assert verdict(_at(4)) == "unknown"
    assert verdict(_at(5.5)) == "unknown"  # the datapoint covers the whole minute
    assert verdict(_at(6)) == "consistent"
    assert verdict(_at(6), level_unproven=True) == "unknown"
    assert verdict(_at(4), replication_lag_ms={"t": 400}) == "consistent"  # a current reading
    assert verdict(_at(4), dlq_counts={"t": 1}) == "quarantined"
