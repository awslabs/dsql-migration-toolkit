# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A connection that Validation cannot open costs the table that needed it, not the run.

A table's connections are opened with the retries of a reconnect. When they are used up, that
table is "not compared" -- never a match -- and every other table keeps its result. A run that
cannot reach an end at all still ends with one error. Doubles only.
"""

from __future__ import annotations

import threading

import psycopg
import pymysql
import pytest
from sqlalchemy.exc import OperationalError

import dsql_migrator.core.validator as validator_module
from dsql_migrator.core.models import ForeignKeyDef, SourceType
from dsql_migrator.core.validator import (
    EndpointUnreachable,
    ValidationCancelled,
    Validator,
    render_text_report,
)
from dsql_migrator.ui.validation import cutover_release_state, summarize_validation
from tests.test_validator import (
    _SOURCE_CONFIG,
    _TARGET_CONFIG,
    _FakeSourceConnection,
    _FakeSourceEngine,
    _FakeTargetConnection,
    _table,
)

ATTEMPTS = validator_module._TARGET_RECONNECT_MAX_ATTEMPTS
_NAMES = [f"t{n}" for n in range(6)]
_COUNTS = {name: 3 for name in _NAMES}


def _timeout():
    return psycopg.errors.ConnectionTimeout("connection timeout expired")


def _refused():
    return OperationalError(
        "connect", {}, pymysql.err.OperationalError(2003, "Can't connect to MySQL server")
    )


def _words(error) -> str:
    """The driver's own words, without SQLAlchemy's name for its class."""
    if isinstance(error, OperationalError):
        return "MySQL error {}: {}".format(*error.orig.args)
    return str(error).splitlines()[0]


class _Plan:
    """Counts the attempts to connect to one end and fails those ``fails`` names: by number,
    or, for ``"table"``, ``ATTEMPTS`` in a row of the first worker thread that asks."""

    def __init__(self, fails=(), error=_timeout) -> None:
        self.fails, self.error, self.calls = fails, error, 0
        self._lock, self._worker, self._left = threading.Lock(), None, ATTEMPTS

    def __call__(self) -> None:
        with self._lock:
            self.calls += 1
            if self.fails == "table":
                me = threading.get_ident()
                if self.calls == 1:
                    return  # the connection that opens the run
                self._worker = self._worker or me
                fail = me == self._worker and self._left > 0
                self._left -= fail
            else:
                fail = self.calls in self.fails
        if fail:
            raise self.error()


class _Engine(_FakeSourceEngine):
    def __init__(self, plan, connection=None) -> None:
        super().__init__(connection or _FakeSourceConnection(counts=dict(_COUNTS)))
        self._plan = plan

    def connect(self):
        self._plan()
        return super().connect()


def _run(monkeypatch, *, source=None, target=None, workers=3, names=_NAMES, tables=None, **options):
    slept: list = []
    monkeypatch.setattr(validator_module.time, "sleep", slept.append)
    source, target = source or _Plan(), target or _Plan()

    def connect_target(_config):
        target()
        return _FakeTargetConnection(counts=dict(_COUNTS))

    report = Validator(
        source_engine_factory=lambda _config: _Engine(source),
        target_connection_factory=connect_target,
    ).validate(
        _SOURCE_CONFIG, _TARGET_CONFIG, tables or [_table(name) for name in names],
        max_workers=workers, **options,
    )
    return report, slept


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("end", ["source", "target"])
def test_a_connection_that_fails_once_is_opened_again(monkeypatch, end, workers) -> None:
    plan = _Plan(fails={1, 2, 5}, error=_refused if end == "source" else _timeout)
    report, slept = _run(monkeypatch, workers=workers, **{end: plan})
    assert report.is_match and [item.table for item in report.items] == _NAMES
    assert slept[:2] == [0.5, 1.0]  # the backoff of a reconnect


@pytest.mark.parametrize("end, error, name", [
    ("target", _timeout, "Aurora DSQL"), ("source", _refused, "the source MySQL"),
])
def test_a_table_without_a_connection_is_not_compared_and_the_others_are(
    monkeypatch, end, error, name
) -> None:
    report, _slept = _run(monkeypatch, **{end: _Plan("table", error)})
    (lost,) = [item for item in report.items if item.error is not None]
    assert [item.table for item in report.items] == _NAMES
    assert all(item.matched for item in report.items if item is not lost)
    # The cause and what to do.
    assert f"No connection to {name} could be opened for this table" in lost.error
    assert _words(error()) in lost.error and "Choose Re-check" in lost.error
    assert lost.target_unreachable is (end == "target")
    # Never a match: not in the report, not on the screen, not for Cut over.
    assert not lost.matched and not report.is_match
    assert f"- {lost.table}: ERROR" in render_text_report(report)
    summary = summarize_validation(report)
    assert summary.errored_table_names == (lost.table,) and summary.matched_tables == 5
    assert not summary.ready_for_cutover and cutover_release_state(summary) == "blocked"
    assert cutover_release_state(summary, gap_accepted=True) == "blocked"


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("end, error, name", [
    ("target", _timeout, "Aurora DSQL"), ("source", _refused, "the source MySQL"),
])
def test_a_run_that_reaches_nothing_ends_with_one_error(
    monkeypatch, end, error, name, workers
) -> None:
    plan = _Plan(fails=range(1, 10_000), error=error)
    with pytest.raises(EndpointUnreachable) as caught:
        _run(monkeypatch, workers=workers, **{end: plan})
    assert plan.calls == ATTEMPTS  # one connection's retries, however many tables there are
    message = str(caught.value)
    assert message.startswith(
        f"No table was compared, because no connection to {name} could be opened: "
        f"{_words(error())}. "
    )
    assert "Connect screen" in message


_AT = 'connection failed: connection to server at "2600:1f16:0:1111:2222:3333:4444:5555", port 5432'


@pytest.mark.parametrize("end, error, cause", [
    ("source", f'{_AT} failed: FATAL:  password authentication failed for user "migration_reader"',
     'password authentication failed for user "migration_reader"'),
    ("source", f'{_AT} failed: FATAL:  permission denied for database "orders"\n'
     "DETAIL:  User does not have CONNECT privilege.", 'permission denied for database "orders"'),
    ("source", 'connection to server at "db.example.com" (10.0.0.1), port 5432 failed: FATAL:  '
     'database "ordersdb" does not exist', 'database "ordersdb" does not exist'),
    ("source", f"{_AT} failed: Connection refused", "Connection refused"),
    ("target", f"{_AT} failed: FATAL:  unable to accept connection, access denied",
     "unable to accept connection, access denied"),
    ("target", "", "OperationalError"),
])
def test_the_failed_run_shows_why_no_connection_was_opened(monkeypatch, end, error, cause) -> None:
    """A job keeps 300 characters of its error: the reason was cut off behind the advice."""
    from dsql_migrator.core.job_manager import JobManager

    def driver_error():
        raised = psycopg.OperationalError(error)
        return raised if end == "target" else OperationalError(None, None, raised)

    plan = _Plan(fails=range(1, 10_000), error=driver_error)
    manager = JobManager()
    job = manager.submit(lambda _handle: _run(monkeypatch, **{end: plan}))
    assert manager.wait(job, timeout=10)
    name = "Aurora DSQL" if end == "target" else "the source MySQL"
    assert manager.get_error(job) == (
        "EndpointUnreachable: No table was compared, because no connection to "
        f"{name} could be opened: {cause}. "
        "Test the connection on the Connect screen, then run Validation again."
    )


def test_an_error_that_no_retry_can_clear_is_not_tried_again(monkeypatch) -> None:
    plan = _Plan(fails={1}, error=lambda: RuntimeError("Unable to locate credentials"))
    with pytest.raises(EndpointUnreachable, match="Unable to locate credentials"):
        _run(monkeypatch, target=plan)
    assert plan.calls == 1


@pytest.mark.parametrize("workers", [1, 3])
def test_a_target_lost_for_good_does_not_cost_a_wait_per_table(monkeypatch, workers) -> None:
    monkeypatch.setattr(validator_module, "_OUTAGE_SECONDS", 0.0)
    tables = [_table(f"t{n}") for n in range(60)]
    plan = _Plan(fails=range(2, 10_000))

    class _Dropped(_FakeTargetConnection):
        def cursor(self):
            raise _timeout()

    monkeypatch.setattr(validator_module.time, "sleep", lambda _s: None)

    def connect_target(_config):
        plan()
        return _Dropped()

    report = Validator(
        source_engine_factory=lambda _config: _Engine(_Plan()),
        target_connection_factory=connect_target,
    ).validate(_SOURCE_CONFIG, _TARGET_CONFIG, tables, max_workers=workers)
    assert len(report.items) == 60 and not any(item.matched for item in report.items)
    assert all("connection timeout expired" in item.error for item in report.items)
    assert all("Choose Re-check" in item.error for item in report.items)
    # Lost while the table was compared, or not given at all.
    assert all(item.target_unreachable for item in report.items)
    # Three tables' attempts, and those that the other workers had begun.
    assert plan.calls <= 1 + validator_module._OUTAGE_ATTEMPTS + workers * ATTEMPTS


def test_an_end_that_answers_again_is_used_again(monkeypatch) -> None:
    plan = _Plan(fails=range(2, 2 + 2 * ATTEMPTS))  # two tables' attempts
    monkeypatch.setattr(validator_module, "_OUTAGE_SECONDS", 0.0)
    end = validator_module._Endpoint("Aurora DSQL")
    monkeypatch.setattr(validator_module.time, "sleep", lambda _s: None)

    def compare(_table):
        try:
            validator_module._open_retrying(
                lambda: end.attempt(plan), validator_module._target_unanswered
            )
            return "compared"
        except psycopg.errors.ConnectionTimeout:
            return "not compared"

    assert [compare(n) for n in range(5)] == [
        "compared", "not compared", "not compared", "compared", "compared",
    ]


class _Outage:
    """Aurora DSQL on a simulated clock: while it is ``down``, a try fails after 10 s."""

    def __init__(self, monkeypatch) -> None:
        self.now, self.down, self.tries, self.sessions = 0.0, False, 0, []
        monkeypatch.setattr(validator_module.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(validator_module.time, "sleep", self.wait)
        self._end = validator_module._Endpoint("Aurora DSQL")
        self._validator = Validator(
            source_engine_factory=lambda _config: None,
            target_connection_factory=lambda _config: self._connect(),
        )

    def wait(self, seconds: float) -> None:
        self.now += seconds

    def _connect(self):
        self.tries += 1
        if self.down:
            self.now += 10
            raise _timeout()

        class _Session(_FakeTargetConnection):
            ended = False

            def cursor(self):
                if self.ended:
                    raise psycopg.OperationalError("server closed the connection unexpectedly")
                return super().cursor()

        self.sessions.append(_Session())
        return self.sessions[-1]

    def table(self):
        return self._validator._open_target(_TARGET_CONFIG, self._end)

    def tries_of(self, action, error=EndpointUnreachable) -> int:
        """The attempts to connect that ``action`` made before it failed."""
        before = self.tries
        with pytest.raises(error):
            action()
        return self.tries - before

    def begin(self) -> None:
        """Down for so long that a table no longer waits for its own attempts."""
        self.down = True
        assert [self.tries_of(self.table) for _ in range(3)] == [ATTEMPTS] * 3
        assert self.tries_of(self.table) == 0


def test_an_outage_ends_when_the_end_answers_again(monkeypatch) -> None:
    target = _Outage(monkeypatch)
    target.begin()
    # After a while one table tries, once. The others still do not wait.
    target.wait(validator_module._OUTAGE_RETRY_SECONDS)
    assert [target.tries_of(target.table) for _ in range(500)] == [1] + [0] * 499
    target.wait(validator_module._OUTAGE_RETRY_SECONDS)
    target.down = False
    for _ in range(5):
        target.table().cursor().execute("SELECT 1")
    # The outage is over: a table that gets no connection has all its attempts again.
    target.down = True
    assert target.tries_of(target.table) == ATTEMPTS


def test_an_outage_never_stops_the_reconnect_of_a_table_that_is_compared(monkeypatch) -> None:
    """A long table keeps its connection through an outage. When the connection ends later,
    a new one is tried, however short ago another table was refused one."""
    target = _Outage(monkeypatch)
    long_table, longer_table = target.table(), target.table()
    target.begin()

    def read(table) -> None:
        table.cursor().execute("SELECT 1")

    target.sessions[0].ended = target.sessions[1].ended = True
    lost = psycopg.errors.ConnectionTimeout
    assert target.tries_of(lambda: read(long_table), lost) == ATTEMPTS - 1  # and the read
    # With one worker the next table is read through the same object: it is not in progress.
    assert target.tries_of(lambda: read(long_table)) == 0
    target.down = False
    read(longer_table)
    assert len(target.sessions) == 3


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("end", ["source", "target"])
def test_a_stop_ends_the_first_connection_after_one_attempt(monkeypatch, end, workers) -> None:
    """The run ended "could not be reached" after all its attempts, so the screen said that
    Validation failed and not that it was stopped."""
    stopped = []

    def fail():
        stopped.append(True)  # Stop is pressed while the first attempt waits
        return _refused() if end == "source" else _timeout()

    plans = {name: _Plan() for name in ("source", "target")}
    plans[end] = _Plan(fails=range(1, 10_000), error=fail)
    with pytest.raises(ValidationCancelled):
        _run(monkeypatch, workers=workers, should_cancel=lambda: bool(stopped), **plans)
    assert plans[end].calls == 1


@pytest.mark.parametrize("workers", [1, 3])
def test_a_stop_after_the_source_answered_does_not_try_the_target(monkeypatch, workers) -> None:
    source, target = _Plan(), _Plan()
    with pytest.raises(ValidationCancelled):
        _run(
            monkeypatch, source=source, target=target, workers=workers,
            should_cancel=lambda: source.calls > 0,
        )
    assert (source.calls, target.calls) == (1, 0)


@pytest.mark.parametrize("workers", [1, 3])
def test_a_stop_ends_the_reconnect_of_a_table_that_is_compared(monkeypatch, workers) -> None:
    monkeypatch.setattr(validator_module.time, "sleep", lambda _s: None)
    stopped, refused = threading.Event(), []

    class _Dropped(_FakeTargetConnection):
        def cursor(self):
            stopped.wait(0 if workers == 1 else 0.01)  # every worker is in its table
            raise psycopg.OperationalError("server closed the connection unexpectedly")

    plan = _Plan()

    def connect_target(_config):
        plan()
        if plan.calls <= workers + (workers > 1):  # the run's first connection, the workers'
            return _Dropped()
        refused.append(True)
        stopped.set()
        raise _timeout()

    with pytest.raises(ValidationCancelled):
        Validator(
            source_engine_factory=lambda _config: _Engine(_Plan()),
            target_connection_factory=connect_target,
        ).validate(
            _SOURCE_CONFIG, _TARGET_CONFIG, [_table(name) for name in _NAMES],
            max_workers=workers, should_cancel=stopped.is_set,
        )
    assert 1 <= len(refused) <= workers  # the attempts in progress, and no other


def test_a_foreign_key_of_a_table_without_a_connection_is_not_called_checked(monkeypatch) -> None:
    foreign_key = ForeignKeyDef(
        name="fk", columns=["a"], referenced_table="t9", referenced_columns=["id"]
    )
    tables = [
        _table(name).model_copy(update={"foreign_keys": [foreign_key]}) for name in _NAMES
    ]
    report, _slept = _run(
        monkeypatch, target=_Plan("table"), tables=tables, check_orphans=True
    )
    (lost,) = [item for item in report.items if item.error is not None]
    assert lost.orphan_check_error == "no connection could be opened"
    assert summarize_validation(report).orphan_check_failed_tables == (lost.table,)


def test_one_worker_opens_a_new_source_snapshot_after_a_lost_connection(monkeypatch) -> None:
    monkeypatch.setattr(validator_module.time, "sleep", lambda _s: None)
    opened: list = []

    class _Dying(_FakeSourceConnection):
        invalidated = False

        def execute(self, statement, parameters=None):
            assert not self.invalidated, "a lost connection was used again"
            if "`t1`" in str(statement) and len(opened) == 1:
                self.invalidated = True
                raise OperationalError(
                    "SELECT", {}, pymysql.err.OperationalError(2013, "Lost connection")
                )
            return super().execute(statement, parameters)

    def engine(_config):
        opened.append(_Dying(counts=dict(_COUNTS)))
        return _Engine(_Plan(), opened[-1])

    report = Validator(
        source_engine_factory=engine,
        target_connection_factory=lambda _config: _FakeTargetConnection(counts=dict(_COUNTS)),
    ).validate(_SOURCE_CONFIG, _TARGET_CONFIG, [_table(name) for name in _NAMES], max_workers=1)
    assert [item.table for item in report.items if not item.matched] == ["t1"]
    assert "The connection to the source MySQL was lost" in report.items[1].error
    assert "Choose Re-check" in report.items[1].error
    assert len(opened) == 2 and opened[1].executed[0].startswith("START TRANSACTION")


class _LostAtTheEnd(_FakeSourceConnection):
    """Its connection is lost after the last read: at the COMMIT, or after it, at the ROLLBACK
    that closing the connection sends."""

    def __init__(self, at) -> None:
        super().__init__(counts=dict(_COUNTS))
        self._at = at

    def _step(self, name) -> None:
        if name == self._at:
            raise OperationalError(
                name, {}, pymysql.err.OperationalError(2013, "Lost connection to MySQL server")
            )

    def execute(self, statement, parameters=None):
        self._step(str(statement))
        return super().execute(statement, parameters)

    def __enter__(self):
        return self

    def __exit__(self, *_exc) -> None:
        self._step("ROLLBACK")


class _ClosingEngine(_FakeSourceEngine):
    def connect(self):
        return self._connection  # its own context: leaving it closes the connection


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("at", ["COMMIT", "ROLLBACK"])
def test_a_snapshot_that_cannot_be_closed_keeps_the_results(monkeypatch, at, workers) -> None:
    engines = []

    def engine(_config):
        engines.append(_ClosingEngine(_LostAtTheEnd(at)))
        return engines[-1]

    report = Validator(
        source_engine_factory=engine,
        target_connection_factory=lambda _config: _FakeTargetConnection(counts=dict(_COUNTS)),
    ).validate(
        _SOURCE_CONFIG, _TARGET_CONFIG, [_table(name) for name in _NAMES], max_workers=workers
    )
    assert report.is_match and len(report.items) == 6
    assert all(opened.disposed for opened in engines)


@pytest.mark.parametrize("raised", [ValidationCancelled("stopped"), RuntimeError("its own")])
def test_an_error_of_closing_never_replaces_the_one_that_is_raised(raised) -> None:
    """A Stop and the error of a refused START TRANSACTION are what the caller must see."""
    from dsql_migrator.core.source_dialect import dialect_for

    validator = Validator(source_engine_factory=lambda _c: _ClosingEngine(_LostAtTheEnd("ROLLBACK")))
    with pytest.raises(type(raised), match=str(raised)):
        with validator._source_snapshot(_SOURCE_CONFIG, dialect_for(SourceType.MYSQL)):
            raise raised


def test_the_error_names_the_engine_of_the_source() -> None:
    from dsql_migrator.core.source_dialect import dialect_for

    source, target = Validator._ends(dialect_for(SourceType.POSTGRES), lambda: False)
    assert (source.name, target.name) == ("the source PostgreSQL", "Aurora DSQL")
    lost_end, dialect = validator_module._lost_end, dialect_for(SourceType.POSTGRES)
    dropped = psycopg.OperationalError("server closed the connection unexpectedly")
    assert lost_end(OperationalError("SELECT", {}, dropped), dialect) == "the source PostgreSQL"
    assert lost_end(dropped, dialect) == "Aurora DSQL"
    assert lost_end(psycopg.errors.UndefinedTable("no such table"), dialect) is None
    ended = psycopg.errors.AdminShutdown("terminating connection due to administrator command")
    assert lost_end(OperationalError("SELECT", {}, ended), dialect) == "the source PostgreSQL"
    # The server stopped the statement, not the session: a test of the connection finds nothing.
    for stopped in (
        psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
        psycopg.errors.ConfigurationLimitExceeded("temporary file size exceeds temp_file_limit"),
    ):
        assert dialect.is_transient_error(OperationalError("SELECT", {}, stopped))
        assert lost_end(OperationalError("SELECT", {}, stopped), dialect) is None
    denied = pymysql.err.OperationalError(1142, "SELECT command denied")
    assert lost_end(OperationalError("SELECT", {}, denied), dialect_for(SourceType.MYSQL)) is None


def test_the_checksum_pass_of_dead_lettered_tables_cannot_cost_the_run(monkeypatch) -> None:
    from dsql_migrator.core.models import ValidationMode
    from tests.test_ui_validation import _g1_screen, _ModeAwareValidator

    def second_run_reaches_nothing(calls: int) -> None:
        if calls == 2:
            raise EndpointUnreachable("Aurora DSQL", "ConnectionTimeout: timed out")

    screen = _g1_screen(monkeypatch, _ModeAwareValidator(second_run_reaches_nothing))
    screen.vstate.mode = ValidationMode.ROW_COUNT
    screen.run()
    items = {item.table: item for item in screen.vstate.result.items}
    assert items["customers"].matched and items["customers"].error is None
    # A change CDC did not write is not in a row count, so this match does not stand.
    assert not items["orders"].matched and not screen.vstate.result.is_match
    assert "No connection to Aurora DSQL could be opened" in items["orders"].error
    (entry,) = [e for e in screen.logged if e["action"] == "validation completed"]
    assert "CHECKSUM pass" not in entry["detail"] and "1 errored" in entry["detail"]


def test_a_source_with_no_connection_left_is_asked_again(monkeypatch) -> None:
    def full():
        return OperationalError(
            "connect", {}, pymysql.err.OperationalError(1040, "Too many connections")
        )

    report, _slept = _run(monkeypatch, source=_Plan(fails={2, 3}, error=full))
    assert report.is_match
