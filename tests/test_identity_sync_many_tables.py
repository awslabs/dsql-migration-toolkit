# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The identity-sequence update with hundreds of tables: several at a time, each over its own
connection, a conflict with another table's DDL run again, and a failure after the Full Load
shown on its step until a later update settles it."""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from dsql_migrator.core import occ, target_introspector as module
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import ChunkState, MigrationJob
from dsql_migrator.ui.data_migration import _full_load_engine as engine
from dsql_migrator.ui.data_migration import _full_load_ui as fl
from tests.test_v596_full_load_trigger_notice import _Ui

WORKERS = module._SYNC_WORKERS


class _Conflict(Exception):
    sqlstate = "40001"


class _Target:
    """An Aurora DSQL whose tables each have an identity ``id``. ``before(text, connection)``
    runs before every statement and may raise."""

    def __init__(self, *, position=(1, False), before=None) -> None:
        self.position = position
        self.before = before or (lambda _text, _connection: None)
        self.restarts: list[str] = []
        self.opened = self.closed = 0
        self.lock = threading.Lock()

    def connect(self):
        with self.lock:
            self.opened += 1
        return _Connection(self)


class _Connection:
    def __init__(self, target: _Target) -> None:
        self.target = target

    def cursor(self):
        return _Cursor(self)

    def close(self) -> None:
        with self.target.lock:
            self.target.closed += 1


class _Cursor:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.rows: list = []

    def execute(self, statement, parameters=None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        target = self.connection.target
        target.before(text, self.connection)
        self.rows = []
        if "is_identity" in text or "indisprimary" in text:
            self.rows = [("id",)]
        elif "MAX(" in text:
            self.rows = [(20,)]
        elif "pg_get_serial_sequence" in text:
            self.rows = [("app.seq",)]
        elif "last_value" in text:
            self.rows = [target.position]
        elif "RESTART WITH" in text:
            with target.lock:
                target.restarts.append(text)

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        pass


@pytest.fixture(autouse=True)
def _no_waits(monkeypatch):
    monkeypatch.setattr(module._time, "sleep", lambda _s: None)
    monkeypatch.setattr(occ, "_backoff_delay", lambda *_a: 0.0)


def _names(count: int) -> "list[str]":
    return [f"app.t{i:03d}" for i in range(count)]


def test_several_tables_are_updated_at_the_same_time() -> None:
    # Every worker must be inside a table for the barrier to open.
    together = threading.Barrier(WORKERS, timeout=10)
    first: set = set()

    def before(_text, connection) -> None:
        with target.lock:
            new = connection not in first
            first.add(connection)
        if new:
            together.wait()

    target = _Target(before=before)
    beats: list[int] = []
    inside = threading.Lock()

    def heartbeat() -> None:
        assert inside.acquire(blocking=False)  # never twice at once
        beats.append(1)
        inside.release()

    names = _names(300)
    out = module.sync_identity_sequences(
        names, connection_factory=target.connect, heartbeat=heartbeat
    )
    assert list(out) == names and set(out.values()) == {21}
    assert len(target.restarts) == len(beats) == 300
    assert target.opened == target.closed == WORKERS


def test_a_few_tables_open_no_more_connections_than_they_need() -> None:
    target = _Target()
    assert module.sync_identity_sequences(["app.a"], connection_factory=target.connect) == {
        "app.a": 21
    }
    assert target.opened == target.closed == 1
    assert module.sync_identity_sequences([], connection_factory=target.connect) == {}
    assert target.opened == 1


@pytest.mark.parametrize("statement", ["is_identity", "indisprimary", "MAX(", "RESTART WITH"])
def test_a_conflict_with_another_tables_ddl_is_run_again(statement) -> None:
    """Aurora DSQL refuses a statement, a read too, that meets another table's DDL (OC001)."""
    refused: list = []

    def before(text, connection) -> None:
        with target.lock:
            conflict = statement in text and len(refused) < 3
            if conflict:
                refused.append(connection)
        if conflict:
            raise _Conflict("schema has been updated by another transaction (OC001)")

    target = _Target(before=before)
    names = _names(20)
    out = module.sync_identity_sequences(names, connection_factory=target.connect)
    assert set(out.values()) == {21} and len(refused) == 3
    assert target.opened <= WORKERS  # the connection is good: it was only the statement


def test_a_conflict_on_the_sequences_position_never_moves_it_backwards() -> None:
    """As "position unknown" it restarted a sequence the application had used at MAX + 1."""
    refused: list = []

    def before(text, _connection) -> None:
        if "last_value" in text and not refused:
            refused.append(1)
            raise _Conflict("schema has been updated by another transaction (OC001)")

    target = _Target(position=(5000, True), before=before)
    out = module.sync_identity_sequences(["app.a"], connection_factory=target.connect)
    assert out == {"app.a": None} and refused and target.restarts == []


def test_a_conflict_that_does_not_end_is_a_failure() -> None:
    def before(text, _connection) -> None:
        if "RESTART WITH" in text and "t001" in text:
            raise _Conflict("schema has been updated by another transaction (OC001)")

    target = _Target(before=before)
    out = module.sync_identity_sequences(_names(3), connection_factory=target.connect)
    assert out == {
        "app.t000": 21,
        "app.t001": "_Conflict: schema has been updated by another transaction (OC001)",
        "app.t002": 21,
    }


def test_a_worker_without_a_connection_leaves_the_tables_to_the_others() -> None:
    target = _Target()
    attempts: list = []
    lock = threading.Lock()

    def connect():
        with lock:
            attempts.append(1)
            if len(attempts) > 1:
                raise ConnectionError("too many connections")
        return target.connect()

    out = module.sync_identity_sequences(_names(40), connection_factory=connect)
    assert set(out.values()) == {21}


def test_a_target_that_gives_no_connection_is_not_asked_for_each_table() -> None:
    attempts: list = []

    def connect():
        attempts.append(1)
        raise ConnectionError("unreachable")

    names = _names(500)
    out = module.sync_identity_sequences(names, connection_factory=connect)
    assert out == dict.fromkeys(names, "ConnectionError: unreachable")
    assert len(attempts) == WORKERS * 3


def test_a_stop_leaves_the_tables_that_have_not_started() -> None:
    target = _Target()
    out = module.sync_identity_sequences(
        _names(100), connection_factory=target.connect,
        should_stop=lambda: len(target.restarts) >= 10,
    )
    moved = [name for name, value in out.items() if value == 21]
    assert 10 <= len(moved) <= 10 + WORKERS and len(target.restarts) == len(moved)
    left = {value for value in out.values() if value != 21}
    assert left == {module.IDENTITY_SYNC_STOPPED_REASON}


# ---------------------------------------------------------------------------
# A failed update after the Full Load
# ---------------------------------------------------------------------------


def _loaded(manager: JobManager, names) -> str:
    def work(handle) -> None:
        handle.update(lambda job: job.chunks.extend(
            ChunkState(chunk_id=n, status="DONE", rows_loaded=1) for n in names
        ))
        engine._finalize_run(
            handle, handle.job_id, names, engine._RunCounts(real_failed=0, quarantined=0),
            ErrorLogStore(), accept_quarantined_rows=False,
            inputs=SimpleNamespace(target_config=object(), aws_profile=None),
            sync_sequences=lambda tables, **_kw: {
                tables[0]: 21, tables[1]: "ConnectionError: unreachable",
                tables[2]: module.NOT_AN_IDENTITY_REASON, tables[3]: None,
            },
        )

    job_id = manager.submit(work)
    assert manager.wait(job_id, 10)
    return job_id


def _notices(job, tables) -> "list[str]":
    ui = _Ui()
    fl._render_identity_sync_failures(ui, job, tables)
    return list(ui.texts)


def test_a_failed_update_after_the_load_shows_on_its_step_until_validation_settles_it() -> None:
    """It was in the activity log only."""
    from dsql_migrator.ui.validation import settle_moved_identities

    names = ["app.a", "app.b", "app.c", "app.d"]
    manager = JobManager()
    job_id = _loaded(manager, names)
    job = manager.get_status(job_id)
    assert job.status == "DONE"  # the load itself is complete
    # A key that is no identity has no sequence to move: Validation reports it.
    assert job.identity_sync_failed == {"app.b": "ConnectionError: unreachable"}
    shown = " ".join(_notices(job, names))
    assert "The identity sequence of 1 table is not updated yet" in shown
    assert "run Validation or choose Sync identity sequences" in shown and "app.b (ConnectionError: unreachable)" in shown
    assert _notices(job, ["app.a"]) == []  # of a table the step does not show
    # Kept with the job, and left out of the stored record without one.
    assert MigrationJob.model_validate(job.model_dump()).identity_sync_failed
    assert "identity_sync_failed" not in MigrationJob(job_id="j").model_dump()

    state = SimpleNamespace(job_id=job_id)
    settle_moved_identities(manager, state, names, {"<connection>": "it did not run"})
    settle_moved_identities(manager, state, names, {"app.b": "again"})
    assert manager.get_status(job_id).identity_sync_failed
    settle_moved_identities(manager, state, names, {})
    assert _notices(manager.get_status(job_id), names) == []
    settle_moved_identities(manager, SimpleNamespace(job_id="gone"), names, {})
    settle_moved_identities(manager, None, names, {})


def test_a_key_that_is_no_identity_is_not_waited_for() -> None:
    from dsql_migrator.ui.validation import settle_moved_identities

    manager = JobManager()
    job_id = _loaded(manager, ["app.a", "app.b", "app.c", "app.d"])
    settle_moved_identities(
        manager, SimpleNamespace(job_id=job_id), ["app.b"],
        {"app.b": module.NOT_AN_IDENTITY_REASON},
    )
    assert manager.get_status(job_id).identity_sync_failed == {}


def test_without_a_connection_only_tables_with_an_identity_are_named() -> None:
    """A UUID key has no sequence, and every table was said to have one that is not updated."""
    def connect():
        raise ConnectionError("unreachable")

    names = ["app.identity", "app.uuid"]
    synced = module.sync_identity_sequences(names, connection_factory=connect)
    reason = "ConnectionError: unreachable"
    assert engine.unmoved_identity_sequences(synced) == dict.fromkeys(names, reason)
    assert engine.unmoved_identity_sequences(synced, {"app.identity"}) == {"app.identity": reason}
    assert engine.follow_up_identity_failures(synced, {}) == dict.fromkeys(names, reason)
    assert engine.follow_up_identity_failures(
        synced, {"expected_identity": {"app.identity"}}
    ) == {"app.identity": reason}
    # A restart that failed proves that there is a sequence.
    assert engine.unmoved_identity_sequences({"app.uuid": "column n: Error: x"}, set()) == {
        "app.uuid": "column n: Error: x"
    }


def test_the_follow_up_update_of_a_narrowed_set_leaves_its_failure_on_the_load(
    monkeypatch,
) -> None:
    manager = JobManager()
    job_id = _loaded(manager, ["app.a", "app.b", "app.c", "app.d"])
    monkeypatch.setattr(fl, "sync_identity_sequences_for_tables",
                        lambda *_a, **_k: {"app.a": "Error: x", "app.b": 5})
    state = SimpleNamespace(identity_follow_up_job_id=None)
    assert fl.submit_scope_identity_sync(
        manager, SimpleNamespace(target_config=object(), aws_profile=None),
        manager.get_status(job_id), migration_state=state,
    )
    assert manager.wait(state.identity_follow_up_job_id, 10)  # the open page follows this job
    assert manager.get_status(job_id).identity_sync_failed == {"app.a": "Error: x"}


def test_many_failed_tables_are_counted_and_not_all_named() -> None:
    names = _names(300)
    job = MigrationJob(job_id="j", identity_sync_failed=dict.fromkeys(names, "Error: x"))
    shown = " ".join(_notices(job, names))
    assert "The identity sequences of 300 tables are not updated yet" in shown
    assert "app.t004 (Error: x) (and 295 more" in shown and "app.t005" not in shown


# ---------------------------------------------------------------------------
# One source connection for the size questions
# ---------------------------------------------------------------------------


def test_the_sizes_of_all_tables_are_measured_over_one_source_engine() -> None:
    from dsql_migrator.core.models import MigrationMode, PrerequisiteCheckRequest
    from dsql_migrator.core.prerequisites import PrerequisiteChecker
    from tests.test_prerequisites import _FakeSource, _FakeTarget, _table_with_columns

    made: list = []
    used: list = []

    class _Source(_FakeSource):
        def value_size_engine(self):
            made.append(SimpleNamespace(disposed=False))
            made[-1].dispose = lambda: setattr(made[-1], "disposed", True)
            return made[-1]

        def oversized_values(
            self, table_name, columns, *, limit_bytes, timeout_seconds, engine=None
        ):
            assert not engine.disposed
            used.append(engine)
            return {}

    names = _names(30)
    checker = PrerequisiteChecker(
        source_probe=_Source(), target_probe=_FakeTarget(existing=set(names))
    )
    request = PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=names)
    tables = [_table_with_columns(name, ["id", "body"]) for name in names]
    checker.check(request, tables=tables, lob_columns=dict.fromkeys(names, ["body"]))
    assert len(made) == 1 and used == made * 30 and made[0].disposed
    checker.check(request, tables=tables)
    assert len(made) == 1  # no size is asked: no engine
