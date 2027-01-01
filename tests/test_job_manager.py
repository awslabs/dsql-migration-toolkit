# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the background :class:`JobManager` (Requirement 9.3).

Covers:
- ``submit`` returns a ``job_id`` immediately without waiting for the work
  (non-blocking background execution);
- background work records progress and the job reaches ``DONE``;
- an unhandled exception transitions the job to ``FAILED`` and is captured
  (``error_count`` and a human-readable message);
- status lookup by ``job_id`` returns an independent, consistent snapshot;
- unknown / duplicate ``job_id`` handling and ``list_jobs`` / ``wait``;
- thread-safety: concurrent progress updates while polling never corrupt or
  crash the status read;
- credential safety: the manager exposes only the worker's (redacted) error and
  never introduces a plaintext secret into job state (Property 7).
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.job_manager import (
    JobManager,
    JobNotFoundError,
    TargetInUseError,
    TargetWrites,
)
from dsql_migrator.core.models import ChunkState, MigrationJob


def _new_manager() -> JobManager:
    return JobManager()


def test_submit_returns_job_id_immediately_without_blocking() -> None:
    """``submit`` must return before the work completes (non-blocking)."""
    release = threading.Event()

    def work(_handle) -> None:  # noqa: ANN001 - JobHandle, not needed here
        release.wait(timeout=5.0)

    manager = _new_manager()
    job_id = manager.submit(work)

    # If submit blocked on the work, we would deadlock before this line because
    # the work waits on an event we only set below.
    assert isinstance(job_id, str) and job_id
    status = manager.get_status(job_id)
    assert status.status in {"PENDING", "RUNNING"}

    release.set()
    assert manager.wait(job_id, timeout=5.0) is True
    assert manager.get_status(job_id).status == "DONE"


def test_background_work_records_progress_and_reaches_done() -> None:
    """Progress recorded via the handle is visible and the job ends ``DONE``."""

    def work(handle) -> None:  # noqa: ANN001
        def advance(job: MigrationJob) -> None:
            job.chunks = [
                ChunkState(chunk_id="orders#0", status="DONE", rows_loaded=10),
                ChunkState(chunk_id="orders#1", status="DONE", rows_loaded=5),
            ]
            job.progress_pct = 100.0

        handle.update(advance)

    manager = _new_manager()
    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    status = manager.get_status(job_id)
    assert status.status == "DONE"
    assert status.progress_pct == 100.0
    assert [chunk.chunk_id for chunk in status.chunks] == ["orders#0", "orders#1"]
    assert manager.get_error(job_id) is None


def test_cooperative_cancel_marks_job_cancelled() -> None:
    """A worker that returns after a stop request ends as ``CANCELLED``."""
    started = threading.Event()
    release = threading.Event()
    saw_cancel: list[bool] = []

    def work(handle) -> None:  # noqa: ANN001
        started.set()
        release.wait(timeout=5.0)
        saw_cancel.append(handle.cancelled)  # the worker observes the request

    manager = _new_manager()
    job_id = manager.submit(work)
    assert started.wait(timeout=5.0)

    assert manager.request_cancel(job_id) is True
    release.set()
    assert manager.wait(job_id, timeout=5.0) is True

    assert saw_cancel == [True]
    status = manager.get_status(job_id)
    assert status.status == "CANCELLED"
    # A user-facing stop message is captured for the UI.
    assert "Stopped by user" in (manager.get_error(job_id) or "")


def test_request_cancel_is_false_for_unknown_or_terminal_job() -> None:
    manager = _new_manager()
    assert manager.request_cancel("does-not-exist") is False

    job_id = manager.submit(lambda _handle: None)
    assert manager.wait(job_id, timeout=5.0) is True
    # Already DONE -> cannot be cancelled.
    assert manager.request_cancel(job_id) is False
    assert manager.get_status(job_id).status == "DONE"


def test_failure_sets_failed_status_and_captures_error() -> None:
    """An unhandled exception marks the job ``FAILED`` and is captured."""

    def work(_handle) -> None:  # noqa: ANN001
        raise RuntimeError("introspection failed")

    manager = _new_manager()
    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    status = manager.get_status(job_id)
    assert status.status == "FAILED"
    assert status.error_count >= 1
    error = manager.get_error(job_id)
    assert error is not None
    assert "introspection failed" in error


def test_failure_preserves_worker_recorded_error_count() -> None:
    """A worker-recorded ``error_count`` is not clobbered on failure."""

    def work(handle) -> None:  # noqa: ANN001
        handle.update(lambda job: setattr(job, "error_count", 3))
        raise RuntimeError("partial failure")

    manager = _new_manager()
    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    status = manager.get_status(job_id)
    assert status.status == "FAILED"
    assert status.error_count == 3


def test_get_status_returns_independent_snapshot() -> None:
    """A returned snapshot is a copy: mutating it never affects the store."""

    def work(handle) -> None:  # noqa: ANN001
        handle.update(lambda job: setattr(job, "progress_pct", 42.0))

    manager = _new_manager()
    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    snapshot = manager.get_status(job_id)
    snapshot.progress_pct = 0.0
    snapshot.chunks.append(ChunkState(chunk_id="injected"))

    fresh = manager.get_status(job_id)
    assert fresh.progress_pct == 42.0
    assert fresh.chunks == []


def test_get_status_unknown_job_raises() -> None:
    manager = _new_manager()
    with pytest.raises(JobNotFoundError):
        manager.get_status("does-not-exist")


def test_get_error_unknown_job_raises() -> None:
    manager = _new_manager()
    with pytest.raises(JobNotFoundError):
        manager.get_error("does-not-exist")


def test_wait_unknown_job_raises() -> None:
    manager = _new_manager()
    with pytest.raises(JobNotFoundError):
        manager.wait("does-not-exist")


def test_submit_with_explicit_job_id_is_used() -> None:
    manager = _new_manager()
    job_id = manager.submit(lambda _handle: None, job_id="job-123")
    assert job_id == "job-123"
    assert manager.wait("job-123", timeout=5.0) is True
    assert manager.get_status("job-123").job_id == "job-123"


def test_submit_duplicate_job_id_raises() -> None:
    release = threading.Event()
    manager = _new_manager()
    manager.submit(lambda _handle: release.wait(timeout=5.0), job_id="dup")
    try:
        with pytest.raises(ValueError):
            manager.submit(lambda _handle: None, job_id="dup")
    finally:
        release.set()
        manager.wait("dup", timeout=5.0)


def test_list_jobs_returns_all_jobs() -> None:
    manager = _new_manager()
    first = manager.submit(lambda _handle: None)
    second = manager.submit(lambda _handle: None)
    assert manager.wait(first, timeout=5.0) is True
    assert manager.wait(second, timeout=5.0) is True

    job_ids = {job.job_id for job in manager.list_jobs()}
    assert job_ids == {first, second}


def test_wait_times_out_while_job_running() -> None:
    """``wait`` returns ``False`` when the worker is still running."""
    release = threading.Event()
    manager = _new_manager()
    job_id = manager.submit(lambda _handle: release.wait(timeout=5.0))
    try:
        assert manager.wait(job_id, timeout=0.05) is False
    finally:
        release.set()
        assert manager.wait(job_id, timeout=5.0) is True


def test_concurrent_updates_are_thread_safe_under_polling() -> None:
    """Concurrent progress updates and status polling never corrupt state."""
    total = 200

    def work(handle) -> None:  # noqa: ANN001
        for index in range(total):
            handle.update(
                lambda job, i=index: job.chunks.append(
                    ChunkState(chunk_id=f"chunk-{i}", status="DONE")
                )
            )

    manager = _new_manager()
    job_id = manager.submit(work)

    # Poll aggressively from the main thread while the worker mutates the job.
    # A non-thread-safe read would raise (e.g. list mutated during iteration).
    poll_errors: list[Exception] = []
    for _ in range(500):
        try:
            snapshot = manager.get_status(job_id)
            assert len(snapshot.chunks) <= total
        except Exception as exc:  # noqa: BLE001 - record any read error
            poll_errors.append(exc)

    assert manager.wait(job_id, timeout=5.0) is True
    assert poll_errors == []

    final = manager.get_status(job_id)
    assert final.status == "DONE"
    assert len(final.chunks) == total


def test_manager_does_not_leak_credentials_in_job_state() -> None:
    """The manager exposes only the worker's redacted error (Property 7)."""
    secret_value = "super-secret-token"

    def work(_handle) -> None:  # noqa: ANN001
        secret = SecretValue(secret_value)
        # A well-behaved component redacts its own secret before raising.
        message = f"connect failed using token {secret.reveal()}".replace(
            secret.reveal(), "***"
        )
        raise RuntimeError(message)

    manager = _new_manager()
    job_id = manager.submit(work)
    assert manager.wait(job_id, timeout=5.0) is True

    error = manager.get_error(job_id)
    assert error is not None
    assert secret_value not in error
    assert "***" in error

    dumped = manager.get_status(job_id).model_dump_json()
    assert secret_value not in dumped


# ---------------------------------------------------------------------------
# Durable job state: persistence + restore on restart (resumability, Property 4)
# ---------------------------------------------------------------------------


def test_sqlite_job_store_round_trips_a_job(tmp_path) -> None:  # noqa: ANN001
    from dsql_migrator.core.job_store import SqliteJobStore

    store = SqliteJobStore(str(tmp_path / "jobs.sqlite"))
    job = MigrationJob(
        job_id="J1",
        status="DONE",
        chunks=[ChunkState(chunk_id="t1", status="DONE", rows_loaded=42, attempts=1)],
    )
    store.save(job, error=None)

    # A fresh store over the same file sees the persisted snapshot.
    reopened = SqliteJobStore(str(tmp_path / "jobs.sqlite"))
    persisted = reopened.load_all()
    assert len(persisted) == 1
    assert persisted[0].job.job_id == "J1"
    assert persisted[0].job.chunks[0].rows_loaded == 42

    reopened.delete("J1")
    assert reopened.load_all() == []


def test_job_manager_persists_job_lifecycle_to_store() -> None:
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    manager = JobManager(store=store)
    job_id = manager.submit(lambda handle: None)
    assert manager.wait(job_id, timeout=5.0)

    persisted = {p.job.job_id: p.job for p in store.load_all()}
    assert job_id in persisted
    assert persisted[job_id].status == "DONE"


def test_job_manager_restore_reconciles_interrupted_run() -> None:
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    # A snapshot left RUNNING by a killed worker: one table done, one in flight.
    store.save(
        MigrationJob(
            job_id="J9",
            status="RUNNING",
            chunks=[
                ChunkState(chunk_id="done", status="DONE", rows_loaded=10, attempts=1),
                ChunkState(chunk_id="busy", status="IN_PROGRESS", attempts=1),
            ],
        ),
        error=None,
    )

    manager = JobManager(store=store)  # restores on construction
    job = manager.get_status("J9")

    # Interrupted job + its in-flight chunk are marked FAILED; the finished
    # chunk is preserved so a retry resumes only the unfinished work.
    assert job.status == "FAILED"
    states = {c.chunk_id: c.status for c in job.chunks}
    assert states == {"done": "DONE", "busy": "FAILED"}
    assert "Interrupted" in (manager.get_error("J9") or "")


def test_job_manager_restore_leaves_the_stored_jobs_as_they_are() -> None:
    # Two apps can share one store. The start of one marked the other's running job as
    # interrupted in the store, and rewrote every finished one.
    from dsql_migrator.core.job_store import InMemoryJobStore

    class CountingStore(InMemoryJobStore):
        saves = 0

        def save(self, job: MigrationJob, error: "str | None") -> None:
            self.saves += 1
            super().save(job, error)

    store = CountingStore()
    busy = ChunkState(chunk_id="busy", status="IN_PROGRESS", attempts=1)
    store.save(MigrationJob(job_id="RUN", status="RUNNING", chunks=[busy]), error=None)
    store.save(MigrationJob(job_id="OLD", status="DONE"), error=None)
    store.saves = 0

    for _restart in range(2):
        manager = JobManager(store=store)
        assert manager.get_status("RUN").status == "FAILED"
        assert manager.get_status("RUN").chunks[0].status == "FAILED"
        assert "Interrupted" in (manager.get_error("RUN") or "")
        assert manager.get_status("OLD").status == "DONE"

    assert store.saves == 0
    stored = {p.job.job_id: p for p in store.load_all()}
    assert stored["RUN"].job.status == "RUNNING"
    assert stored["RUN"].job.chunks[0].status == "IN_PROGRESS"
    assert stored["RUN"].error is None


def test_is_interrupted_by_restart_marker() -> None:
    # The restart-interruption marker is detectable so the UI can tell it apart
    # from a real in-job failure (and re-check live AWS state instead of showing
    # a misleading "failed").
    from dsql_migrator.core.job_manager import (
        INTERRUPTED_BY_RESTART_MESSAGE,
        is_interrupted_by_restart,
    )

    assert is_interrupted_by_restart(INTERRUPTED_BY_RESTART_MESSAGE) is True
    # A reconciled interrupted job carries exactly this marker.
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    store.save(MigrationJob(job_id="J1", status="RUNNING"), error=None)
    manager = JobManager(store=store)
    assert is_interrupted_by_restart(manager.get_error("J1")) is True

    # A genuine in-job error is NOT flagged as a restart interruption.
    assert is_interrupted_by_restart("OC000: target rejected the DDL") is False
    assert is_interrupted_by_restart(None) is False
    assert is_interrupted_by_restart("") is False


def test_job_manager_restore_keeps_terminal_jobs_unchanged() -> None:
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    store.save(
        MigrationJob(
            job_id="done-job",
            status="DONE",
            chunks=[ChunkState(chunk_id="t", status="DONE", rows_loaded=5, attempts=1)],
        ),
        error=None,
    )

    manager = JobManager(store=store)
    job = manager.get_status("done-job")
    assert job.status == "DONE"  # terminal jobs are not reconciled
    assert job.chunks[0].rows_loaded == 5


def test_attach_store_restores_into_existing_manager() -> None:
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    store.save(MigrationJob(job_id="X", status="DONE"), error=None)

    manager = JobManager()  # starts empty / in-memory
    manager.attach_store(store)

    assert manager.get_status("X").status == "DONE"


def test_sqlite_job_store_prune_keeps_newest_done_and_spares_active(tmp_path) -> None:  # noqa: ANN001
    from dsql_migrator.core.job_store import SqliteJobStore

    store = SqliteJobStore(str(tmp_path / "jobs.sqlite"))
    store.save(MigrationJob(job_id="d1", status="DONE"), None)
    store.save(MigrationJob(job_id="d2", status="DONE"), None)
    store.save(MigrationJob(job_id="f1", status="FAILED"), "boom")
    store.save(MigrationJob(job_id="r1", status="RUNNING"), None)

    deleted = store.prune_terminal(keep_most_recent=1)

    assert deleted == ["d1"]  # oldest DONE pruned; newest DONE (d2) kept
    remaining = {p.job.job_id for p in store.load_all()}
    assert remaining == {"d2", "f1", "r1"}  # FAILED/RUNNING never pruned


def test_job_manager_prune_terminal_drops_from_memory_and_store() -> None:
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    manager = JobManager(store=store)
    first = manager.submit(lambda handle: None)
    assert manager.wait(first, timeout=5.0)
    second = manager.submit(lambda handle: None)
    assert manager.wait(second, timeout=5.0)

    pruned = manager.prune_terminal(keep_most_recent=1)
    assert pruned == 1
    remaining = {job.job_id for job in manager.list_jobs()}
    assert remaining == {second}  # newest DONE kept
    assert {p.job.job_id for p in store.load_all()} == {second}


# ---------------------------------------------------------------------------
# Stall watchdog: a RUNNING job that stops making progress is reaped to FAILED
# ---------------------------------------------------------------------------


class _FakeClock:
    """A manually advanced monotonic clock for deterministic watchdog tests."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_reap_stalled_jobs_fails_a_running_job_with_no_progress() -> None:
    clock = _FakeClock()
    # Watchdog thread disabled (timeout passed but we drive reap manually via a
    # short window); use a real timeout and advance the fake clock past it.
    manager = JobManager(stall_timeout_seconds=300.0, clock=clock)

    release = threading.Event()

    def work(handle) -> None:  # noqa: ANN001
        handle.update(lambda job: setattr(job, "progress_pct", 10.0))
        release.wait(timeout=5.0)  # simulate a wedged worker

    job_id = manager.submit(work)
    # Let the worker reach RUNNING and record its one progress update.
    deadline = clock.now
    for _ in range(100):
        if manager.get_status(job_id).status == "RUNNING":
            break
        threading.Event().wait(0.01)
    assert manager.get_status(job_id).status == "RUNNING"

    # Not yet stalled: within the window, reap is a no-op.
    clock.advance(299.0)
    assert manager.reap_stalled_jobs() == []
    assert manager.get_status(job_id).status == "RUNNING"

    # Past the window with no further progress -> reaped to FAILED.
    clock.advance(2.0)
    reaped = manager.reap_stalled_jobs()
    assert reaped == [job_id]
    status = manager.get_status(job_id)
    assert status.status == "FAILED"
    assert status.error_count >= 1
    assert "stalled" in (manager.get_error(job_id) or "").lower()

    release.set()
    manager.shutdown()


def test_reap_stalled_jobs_ignores_progressing_job() -> None:
    clock = _FakeClock()
    manager = JobManager(stall_timeout_seconds=300.0, clock=clock)

    release = threading.Event()

    def work(handle) -> None:  # noqa: ANN001
        release.wait(timeout=5.0)

    job_id = manager.submit(work)
    for _ in range(100):
        if manager.get_status(job_id).status == "RUNNING":
            break
        threading.Event().wait(0.01)

    # Advance most of the window, then record progress (resets the liveness clock).
    clock.advance(290.0)
    manager.apply_update(job_id, lambda job: setattr(job, "progress_pct", 50.0))
    clock.advance(290.0)  # 290s since the LAST progress, still < 300
    assert manager.reap_stalled_jobs() == []
    assert manager.get_status(job_id).status == "RUNNING"

    release.set()
    manager.shutdown()


def test_reap_stalled_jobs_skips_terminal_jobs() -> None:
    clock = _FakeClock()
    manager = JobManager(stall_timeout_seconds=300.0, clock=clock)
    done = manager.submit(lambda handle: None)
    assert manager.wait(done, timeout=5.0)
    clock.advance(10_000.0)
    # A DONE job is never reaped, regardless of how old its last update is.
    assert manager.reap_stalled_jobs() == []
    assert manager.get_status(done).status == "DONE"
    manager.shutdown()


def test_watchdog_disabled_when_timeout_none() -> None:
    manager = JobManager(stall_timeout_seconds=None)
    assert manager.reap_stalled_jobs() == []
    manager.shutdown()


def test_heartbeat_refreshes_liveness_without_changing_the_job() -> None:
    """The primitive the whole liveness fix rests on.

    The stall watchdog fails a job that has not refreshed ``last_progress_at`` for its
    window, and only ``update`` did that -- so every job whose work reports progress
    through UI state (Validation, Schema apply, Evaluation) or whose phase runs outside
    its progress drain (Full Load's pre-load DDL pass and post-load FK pass) was silent
    for its whole duration and reaped while healthy.
    """
    import threading

    from dsql_migrator.core.job_manager import JobHandle, JobManager

    clock = {"t": 1000.0}
    manager = JobManager(clock=lambda: clock["t"])
    started, release = threading.Event(), threading.Event()

    def work(handle):
        started.set()
        release.wait(5.0)

    job_id = manager.submit(work)
    assert started.wait(5.0)
    handle = JobHandle(manager, job_id)

    before_stamp = manager._records[job_id].last_progress_at
    before_job = manager.get_status(job_id).model_dump()

    clock["t"] += 10_000.0          # far past any stall window
    handle.heartbeat()

    assert manager._records[job_id].last_progress_at > before_stamp
    assert manager.get_status(job_id).model_dump() == before_job, (
        "a heartbeat must not change any job state"
    )
    release.set()


def test_heartbeat_never_raises_for_an_unknown_job() -> None:
    # It is called from hot loops and from passes that may outlive their job record;
    # raising there would turn liveness reporting into a load failure.
    from dsql_migrator.core.job_manager import JobHandle, JobManager

    JobHandle(JobManager(), "no-such-job").heartbeat()   # must not raise


def test_a_failed_jobs_persisted_error_keeps_only_the_first_line() -> None:
    """The docstring promised a redacted message; it was raw, and it is PERSISTED.

    ``str(exc)`` on a psycopg error keeps the server's ``DETAIL:`` / "Failing row contains"
    lines, which carry the offending row's COLUMN VALUES -- and this record is saved to the
    job store, so the raw text outlived the process (Property 7).
    """
    from dsql_migrator.core.job_manager import JobManager

    mgr = JobManager()

    def _boom(handle=None):
        raise RuntimeError(
            "duplicate key value violates unique constraint \"users_email_key\"\n"
            "DETAIL:  Key (email)=(alice@example.com) already exists.\n"
            "Failing row contains (14, alice@example.com, secret-token)."
        )

    job_id = mgr.submit(_boom)
    for _ in range(200):
        if mgr.get_status(job_id).status in ("DONE", "FAILED", "CANCELLED"):
            break
        time.sleep(0.01)

    error = mgr.get_error(job_id) or ""
    assert "users_email_key" in error, error
    assert "alice@example.com" not in error
    assert "secret-token" not in error
    assert "\n" not in error


def test_a_stall_reaped_job_notifies_the_listener() -> None:
    """The watchdog flipped a job to FAILED with no audit event at all.

    So a run reaped for an unresponsive source/target left a "run started" line and nothing
    else -- the same dangling-start shape as an aborted run, except no operator was present
    to know why. ``core`` must not import the activity log, so the reap is announced through
    an injected listener the UI wires to a log line.
    """
    clock = {"t": 1000.0}
    mgr = JobManager(stall_timeout_seconds=10.0, clock=lambda: clock["t"])
    seen: list = []
    mgr.set_stall_listener(lambda *args: seen.append(args))
    try:
        started = threading.Event()
        release = threading.Event()

        def _work(handle=None):
            started.set()
            release.wait(10)

        job_id = mgr.submit(_work)
        assert started.wait(5)
        clock["t"] += 60.0  # past the stall timeout

        assert mgr.reap_stalled_jobs() == [job_id]
        assert len(seen) == 1, seen
        reaped_id, unfinished, total, timeout = seen[0]
        assert reaped_id == job_id
        assert timeout == 10.0
        assert isinstance(unfinished, int) and isinstance(total, int)
        assert mgr.get_status(job_id).status == "FAILED"
    finally:
        release.set()
        mgr.shutdown()


def test_a_raising_stall_listener_never_breaks_the_reap() -> None:
    # The watchdog must never die: reporting is best-effort, the state change is not.
    clock = {"t": 0.0}
    mgr = JobManager(stall_timeout_seconds=5.0, clock=lambda: clock["t"])
    mgr.set_stall_listener(lambda *_a: (_ for _ in ()).throw(RuntimeError("boom")))
    try:
        started = threading.Event()
        release = threading.Event()

        def _work(handle=None):
            started.set()
            release.wait(10)

        job_id = mgr.submit(_work)
        assert started.wait(5)
        clock["t"] += 60.0
        assert mgr.reap_stalled_jobs() == [job_id]      # did not propagate
        assert mgr.get_status(job_id).status == "FAILED"  # and still reaped
    finally:
        release.set()
        mgr.shutdown()


def test_a_non_durable_job_never_reaches_the_store() -> None:
    """Every Evaluation and Validation run was stored, so they counted toward the startup
    prune's 100 DONE jobs -- enough of them evicted a Full Load job and the watermark it
    carries for Start CDC."""
    import time as _t

    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    manager = JobManager(store=store)
    kept = manager.submit(lambda handle: None)
    transient = manager.submit(lambda handle: None, durable=False)
    deadline = _t.monotonic() + 5
    while _t.monotonic() < deadline and manager.get_status(transient).status != "DONE":
        _t.sleep(0.01)
    stored = {p.job.job_id for p in store.load_all()}
    assert kept in stored and transient not in stored
    assert manager.get_status(transient).status == "DONE"  # still served from memory


# ---------------------------------------------------------------------------
# The target tables a job writes to: one job at a time over any of them
# ---------------------------------------------------------------------------


def _writes(*tables: str, target: str = "c1", replaces: bool = False) -> TargetWrites:
    return TargetWrites(target, frozenset(tables), replaces)


def test_of_two_starts_at_the_same_moment_over_one_table_only_one_wins() -> None:
    manager, release, go = _new_manager(), threading.Event(), threading.Barrier(8)
    won: list = []
    refused: list = []

    def start(n: int) -> None:
        go.wait(5)
        try:
            won.append(manager.submit(
                lambda _h: release.wait(10), writes=_writes("app.a", f"app.own{n}")
            ))
        except TargetInUseError as exc:
            refused.append([job.job_id for job in exc.running])

    starts = [threading.Thread(target=start, args=(n,)) for n in range(8)]
    for thread in starts:
        thread.start()
    for thread in starts:
        thread.join(10)
    assert len(won) == 1 and refused == [won] * 7
    assert [job.job_id for job in manager.list_jobs()] == won  # a loser leaves no record
    release.set()


def test_other_tables_another_cluster_and_jobs_that_write_none_start_beside_it() -> None:
    manager, release = _new_manager(), threading.Event()

    def work(_handle) -> None:  # noqa: ANN001
        release.wait(10)

    first = manager.submit(work, writes=_writes("app.a"))
    manager.submit(work, writes=_writes("app.b"))
    manager.submit(work, writes=_writes("app.a", target="c2"))
    manager.submit(work)
    with pytest.raises(TargetInUseError):
        manager.submit(work, writes=_writes("app.a", "app.z", replaces=True))
    assert [job.job_id for job in manager.running_writes("c1", ["app.a", "app.q"])] == [first]
    assert len(manager.running_writes("c1")) == 2
    release.set()


def _ends_done(_handle) -> None:  # noqa: ANN001
    return None


def _ends_failed(_handle) -> None:  # noqa: ANN001
    raise RuntimeError("boom")


def _ends_without_a_word(_handle) -> None:  # noqa: ANN001
    raise SystemExit  # the worker dies, and nothing records how its job ended


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
@pytest.mark.parametrize("work", [_ends_done, _ends_failed, _ends_without_a_word])
def test_the_tables_are_free_once_the_job_ended_in_any_way(work) -> None:  # noqa: ANN001
    manager = JobManager(stall_timeout_seconds=None)
    assert manager.wait(manager.submit(work, writes=_writes("app.a")), timeout=5)
    assert manager.running_writes("c1") == []
    manager.wait(manager.submit(_ends_done, writes=_writes("app.a")), timeout=5)


def test_a_stopped_job_keeps_its_tables_until_its_worker_returns() -> None:
    manager, started, release = _new_manager(), threading.Event(), threading.Event()

    def work(handle) -> None:  # noqa: ANN001
        handle.update(lambda job: setattr(job, "progress_pct", 40.0))
        started.set()
        release.wait(10)

    job_id = manager.submit(work, writes=_writes("app.a"))
    started.wait(5)
    (running,) = manager.running_writes("c1")
    assert (running.stopping, running.progress_pct) == (False, 40.0)
    assert running.since.tzinfo is not None
    manager.request_cancel(job_id)
    assert [job.stopping for job in manager.running_writes("c1")] == [True]
    with pytest.raises(TargetInUseError):
        manager.submit(_ends_done, writes=_writes("app.a"))
    release.set()
    manager.wait(job_id, timeout=5)
    assert manager.running_writes("c1") == []


def test_a_job_whose_worker_could_not_start_frees_its_tables(monkeypatch) -> None:  # noqa: ANN001
    manager = JobManager(stall_timeout_seconds=None)

    def _no_thread(_self) -> None:  # noqa: ANN001
        raise RuntimeError("can't start new thread")

    with monkeypatch.context() as patched:
        patched.setattr(threading.Thread, "start", _no_thread)
        with pytest.raises(RuntimeError, match="new thread"):
            manager.submit(_ends_done, writes=_writes("app.a"))
    assert manager.running_writes("c1") == []
    assert [job.status for job in manager.list_jobs()] == ["FAILED"]
    manager.wait(manager.submit(_ends_done, writes=_writes("app.a")), timeout=5)


def test_the_last_rewrite_of_a_table_is_known_to_every_session() -> None:
    manager = JobManager(stall_timeout_seconds=None)

    def run(writes, *, drops=(), keeps=(), done=(), at=None):
        def work(handle) -> None:
            handle.mark_dropped(drops)
            handle.mark_dropped(keeps, dropped=False)
            handle.update(lambda job: job.chunks.extend(
                ChunkState(chunk_id=name, status="DONE",
                           finished_at=at or datetime.now(timezone.utc)) for name in done))

        assert manager.wait(manager.submit(work, writes=writes), timeout=5)

    def last(*tables, target="c1"):
        found = manager.last_rewrites(target, tables or ["app.a", "app.b"])
        return {name: rewrite.loaded for name, rewrite in found.items()}

    run(_writes("app.a", "app.b"))  # a load that only added rows, or never got to them
    assert last() == {}
    run(_writes("app.a", "app.b", replaces=True), keeps=["app.b"])
    assert last() == {"app.a": False} and last("app.q") == {} and last(target="c2") == {}
    run(_writes("app.a", "app.b"), drops=["app.a", "app.b"], done=["app.a"])
    assert last() == {"app.a": True, "app.b": False}
    # A retry carries the tables that it leaves alone, with the time of their own load.
    run(_writes("app.a", "app.b"), drops=["app.a"], done=["app.a"],
        at=datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert last() == {"app.a": False, "app.b": False}


def test_what_its_caller_waited_for_stays_known_when_it_emptied_a_table() -> None:
    manager = JobManager(stall_timeout_seconds=None)
    with manager.holding(_writes("app.a", "app.b", replaces=True)) as handle:
        handle.mark_dropped(["app.b"], dropped=False)
    with manager.holding(_writes("app.c")):
        pass
    assert set(manager.last_rewrites("c1", ["app.a", "app.b", "app.c"])) == {"app.a"}
    assert manager.list_jobs() == [] and manager.running_writes("c1") == []


def test_a_job_read_back_after_a_restart_holds_no_table() -> None:
    """Its worker died with the process, so it cannot be writing any more."""
    from dsql_migrator.core.job_store import InMemoryJobStore

    store = InMemoryJobStore()
    store.save(MigrationJob(job_id="old", status="RUNNING"), None)
    manager = JobManager(store=store)
    assert manager.get_status("old").status == "FAILED"
    assert manager.running_writes("c1") == []


def test_work_its_caller_waits_for_holds_its_tables_while_it_writes() -> None:
    manager = JobManager(stall_timeout_seconds=0)
    with pytest.raises(RuntimeError, match="boom"):
        with manager.holding(_writes("app.a", replaces=True)):
            assert manager.reap_stalled_jobs() == []  # no worker of it can hang unseen
            with pytest.raises(TargetInUseError) as refused:
                manager.submit(_ends_done, writes=_writes("app.a"))
            assert refused.value.running[0].writes.replaces
            manager.submit(_ends_done, writes=_writes("app.b"))
            raise RuntimeError("boom")
    assert manager.running_writes("c1") == []  # free again, however it ended
    release = threading.Event()
    manager.submit(lambda _h: release.wait(10), writes=_writes("app.a"))
    with pytest.raises(TargetInUseError):
        with manager.holding(_writes("app.a")):
            pytest.fail("it wrote to a table that a job is filling")
    with manager.holding(None):
        assert len(manager.running_writes("c1")) == 1
    assert len(manager.list_jobs()) == 2  # the two jobs, and nothing of the callers
    release.set()
