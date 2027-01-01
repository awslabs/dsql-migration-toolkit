# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Background job manager for long-running migration operations.

Long-running steps (schema introspection, data migration) must not block the
web UI's event loop (Requirement 9.3 / design.md "8. App Orchestrator & Job
Manager"). This module provides a small, thread-safe :class:`JobManager` that:

1. starts a caller-supplied unit of work on a background daemon thread and
   returns a ``job_id`` immediately (non-blocking), creating the job record in
   the ``PENDING`` state and transitioning it to ``RUNNING`` once the worker
   begins;
2. records progress (``progress_pct``, ``error_count``, per-chunk
   :class:`~dsql_migrator.core.models.ChunkState`, status) into a thread-safe
   state store keyed by ``job_id``, so the UI can poll it periodically (e.g.
   NiceGUI ``ui.timer``) without ever sharing mutable state across threads;
3. transitions the job to ``DONE`` on success and ``FAILED`` on an unhandled
   exception, capturing a human-readable error message for actionable UI
   feedback; and
4. exposes a status-query interface (:meth:`JobManager.get_status`,
   :meth:`JobManager.list_jobs`) that returns deep copies so a polling caller
   can never observe a torn write or mutate the live job state.

Reused data contracts: the job state is the existing
:class:`~dsql_migrator.core.models.MigrationJob` (with ``status`` /
``progress_pct`` / ``error_count`` / ``chunks``); no parallel model is
introduced.

Thread-safety model: every read and every mutation goes through a single
re-entrant lock. The worker never touches the live :class:`MigrationJob`
directly; instead it records progress through :meth:`JobHandle.update`, whose
mutator runs under the same lock that :meth:`JobManager.get_status` uses to take
its snapshot. Reads and writes are therefore fully serialized.

Credential safety (Property 7 / Requirement 9.2): the manager neither receives
nor resolves credentials, and performs no logging, so it cannot introduce
plaintext secrets into job state or logs. A captured failure message is stored
verbatim from the worker's exception; components that handle secrets (e.g. the
importers) are responsible for redacting their own messages before raising.

Threads (not asyncio tasks) are used because the core engine is synchronous and
I/O-bound (``psycopg`` / ``subprocess`` / ``ThreadPoolExecutor``); a background
thread keeps the NiceGUI event loop responsive without rewriting the engine as
coroutines.
"""

from __future__ import annotations

import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable, Iterable, Iterator, Optional

from dsql_migrator.core.models import MigrationJob
from dsql_migrator.core.pg_names import pg_stored_table

if TYPE_CHECKING:
    from dsql_migrator.core.job_store import JobStore

# Default no-progress window (seconds) after which the stall watchdog declares a
# RUNNING job hung and marks it FAILED. A healthy Full Load flushes progress
# every PROGRESS_FLUSH_ROWS (each <=10k rows) and the source stream has its own
# per-socket read timeout (SOURCE_READ_TIMEOUT_SECONDS, 300s); this is set well
# above both so it only ever fires on a genuine wedge the read timeout did not
# catch (e.g. a target/connection hang with no socket deadline), never on a slow
# but progressing load.
DEFAULT_STALL_TIMEOUT_SECONDS = 900.0

# How often the watchdog scans for stalled jobs (seconds).
DEFAULT_STALL_POLL_SECONDS = 30.0

# Error message stamped on a PENDING/RUNNING job that was killed by an app
# restart (reconciled to FAILED on the next :meth:`JobManager.restore`). It is a
# stable marker (matched by :func:`is_interrupted_by_restart`) so the UI can tell
# "the worker was interrupted by a restart" apart from a real in-job failure --
# the underlying AWS/CloudFormation work (e.g. a CDC connector still CREATING)
# often kept running, so the UI should re-check live state instead of declaring a
# hard failure.
INTERRUPTED_BY_RESTART_MESSAGE = (
    "Interrupted: the app restarted while this job was running. "
    "Retry the failed tables to resume."
)


def is_interrupted_by_restart(error: Optional[str]) -> bool:
    """Return whether ``error`` is the restart-interruption marker (not a real failure).

    Lets the UI distinguish a job the JobManager reconciled to FAILED purely
    because the process restarted mid-run -- where the real AWS work may have
    continued -- from a genuine in-job error, so it can re-check live state rather
    than show a misleading "failed".
    """
    return bool(error) and INTERRUPTED_BY_RESTART_MESSAGE in error


def job_is_live(job_manager: object, job_id: Optional[str]) -> bool:
    """Whether ``job_id`` is ``PENDING`` or ``RUNNING`` on ``job_manager``.

    No id, no manager, or an id the manager cannot report (unknown to it): not live. The
    Cut over screen's job gates and the foreign-key validation watch read a job this way.
    """
    if not job_id or job_manager is None:
        return False
    try:
        status = getattr(job_manager.get_status(job_id), "status", None)  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001 - an unknown id is not a live job
        return False
    return status in ("PENDING", "RUNNING")

# A monotonic clock (injectable for deterministic tests; never wall-clock so it
# is immune to system time jumps).
Clock = Callable[[], float]

# Reports a stall-reaped job to the UI: (job_id, unfinished, total, timeout_s).
# core must not import the activity log, so the reap is announced through this
# injected callback instead (see JobManager.set_stall_listener).
StallListener = Callable[[str, int, int, float], None]

# A unit of background work. It receives a :class:`JobHandle` to record progress
# and may run for a long time; returning normally marks the job ``DONE`` and
# raising marks it ``FAILED``.
WorkFn = Callable[["JobHandle"], None]

# A mutation applied to the live :class:`MigrationJob` under the manager lock.
Mutator = Callable[[MigrationJob], None]


class JobNotFoundError(KeyError):
    """Raised when a ``job_id`` is not known to the :class:`JobManager`."""


@dataclass(frozen=True)
class TargetWrites:
    """The target tables a job writes to for as long as it runs (see JobManager.submit).

    ``target`` is the Aurora DSQL cluster and ``tables`` are ``schema.table`` names as that
    cluster stores them. ``replaces``: the job drops and re-creates them and loads no row.
    """

    target: str
    tables: frozenset[str]
    replaces: bool = False


@dataclass(frozen=True)
class RunningWrites:
    """A job that is writing to the target now: which tables, since when (UTC), how far it is,
    and whether a stop was requested that it has not reached yet."""

    job_id: str
    writes: TargetWrites
    since: datetime
    progress_pct: float = 0.0
    stopping: bool = False


@dataclass(frozen=True)
class TableRewrite:
    """The last time that a job of this app dropped and re-created a target table, or loaded
    it completely (``loaded``). ``at`` (UTC): when the load of the table ended, or when the job
    that dropped it began."""

    at: datetime
    loaded: bool


class TargetInUseError(RuntimeError):
    """Another job already writes to one of the tables; nothing was started."""

    def __init__(self, running: "Iterable[RunningWrites]") -> None:
        """Keep the jobs that hold the tables, so the caller can name them."""
        super().__init__("another job is writing to these target tables")
        self.running = tuple(running)


@dataclass
class _JobRecord:
    """Internal per-job state: the job, its worker thread, and any error.

    ``error`` holds a human-readable failure message (the worker's redacted
    exception text) for UI feedback; it is kept off the :class:`MigrationJob`
    so the shared model contract is unchanged. ``last_progress_at`` is the
    monotonic timestamp of the last status change or progress update, used by the
    stall watchdog to detect a hung worker that has stopped making progress.
    """

    job: MigrationJob
    thread: Optional[threading.Thread] = None
    error: Optional[str] = None
    cancel_event: threading.Event = field(default_factory=threading.Event)
    last_progress_at: Optional[float] = None
    # What the stall watchdog reports for THIS job ("{seconds}" is filled in); None keeps
    # the Full Load wording, which a read-only Evaluation must not get.
    stall_message: Optional[str] = None
    # False: never written to the store (see JobManager.submit).
    durable: bool = True
    # The worker thread has nothing left to do, and what to call then (JobManager.when_done).
    finished: bool = False
    on_done: list[Callable[[], None]] = field(default_factory=list)
    # What the job writes on the target, and since when. In memory only: a job read back from
    # the store has no worker any more, so it holds nothing.
    writes: Optional[TargetWrites] = None
    started_at: Optional[datetime] = None
    # The tables of ``writes`` that it dropped and re-created, or may have
    # (JobHandle.mark_dropped). A schema REPLACE drops all of them unless it says otherwise.
    dropped: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if self.writes is not None and self.writes.replaces:
            self.dropped = self.writes.tables

    def is_writing(self) -> bool:
        """Whether the job holds its tables now. Read from the job and its worker, so every
        way a job can end frees them -- also a worker that died without reporting it."""
        return (
            self.writes is not None
            and self.job.status in ("PENDING", "RUNNING")
            and self.thread is not None
            and (self.thread.ident is None or self.thread.is_alive())
        )


class JobHandle:
    """A worker's thread-safe handle to record progress for its job.

    The worker mutates job state only through :meth:`update`, whose mutator runs
    under the manager lock. This keeps all writes serialized with the snapshot
    reads performed by :meth:`JobManager.get_status`.
    """

    def __init__(self, manager: "JobManager", job_id: str) -> None:
        """Bind the handle to ``manager`` and the job it manages."""
        self._manager = manager
        self._job_id = job_id

    @property
    def job_id(self) -> str:
        """The ``job_id`` this handle reports progress for."""
        return self._job_id

    @property
    def cancelled(self) -> bool:
        """Whether a cooperative stop has been requested for this job.

        Long-running work (e.g. Full Load) should poll this between units (tables
        / batches) and stop promptly when it becomes ``True``; the manager then
        marks the job ``CANCELLED`` once the worker returns.
        """
        return self._manager.is_cancel_requested(self._job_id)

    def heartbeat(self) -> None:
        """Report "still working" WITHOUT changing any job state.

        The stall watchdog (:meth:`JobManager.reap_stalled_jobs`) fails a job that has not
        refreshed ``last_progress_at`` for its whole window, and only :meth:`update` does
        that -- so a job whose work reports progress through UI state instead of the job
        (Validation, Schema apply, Evaluation) or whose phase runs outside its progress
        drain (Full Load's pre-load DDL pass and its post-load FK pass) was silent for its
        entire duration and reaped while perfectly healthy.

        Call this at a REAL unit boundary -- a completed page, object, table, foreign key,
        or one slice of a deliberate wait. Deliberately NOT a background timer: a thread
        ticking on its own would stamp liveness even for a genuinely wedged job, which is
        exactly what the watchdog exists to catch. Reaching a unit boundary is the evidence
        that the job is alive; a diagnostic read is not (see :meth:`snapshot`).

        Best-effort: never raises, so liveness reporting can be dropped into a hot loop.
        """
        try:
            self._manager.apply_update(self._job_id, lambda job: None)
        except Exception:  # noqa: BLE001 - liveness only; never break the work
            pass

    def snapshot(self) -> "MigrationJob":
        """Return a deep-copied read of the live job WITHOUT touching liveness.

        Use this for a DIAGNOSTIC read. :meth:`update` refreshes the stall watchdog's
        clock (``last_progress_at``) because every caller of it is reporting progress --
        so reading the job through ``update`` made a purely diagnostic sample (the Full
        Load memory sampler naming the in-progress tables) indistinguishable from work
        getting done, and a wedged job whose memory kept creeping was never reaped.
        """
        return self._manager.get_status(self._job_id)

    def update(self, mutator: Mutator) -> None:
        """Apply ``mutator`` to the live :class:`MigrationJob` under the lock.

        Use this to record progress, e.g.
        ``handle.update(lambda job: setattr(job, "progress_pct", 50.0))`` or to
        append/refresh :class:`~dsql_migrator.core.models.ChunkState` entries.
        The mutation is atomic with respect to status reads.
        """
        self._manager.apply_update(self._job_id, mutator)

    def mark_dropped(self, tables: "Iterable[str]", dropped: bool = True) -> None:
        """Tell every session that this job drops and re-creates these of its target tables,
        or with ``dropped=False`` that they were not dropped after all. Until a load fills
        such a table, it is empty (:meth:`JobManager.last_rewrites`)."""
        self._manager.mark_dropped(self._job_id, tables, dropped)


class JobManager:
    """Runs background jobs and exposes their status by ``job_id`` (Req 9.3).

    All state access is guarded by a single re-entrant lock, so the UI may poll
    :meth:`get_status` from one thread while a worker updates the same job from
    another without races. Worker threads are daemons so they never block
    process exit.
    """

    def __init__(
        self,
        *,
        store: "Optional[JobStore]" = None,
        stall_timeout_seconds: Optional[float] = DEFAULT_STALL_TIMEOUT_SECONDS,
        clock: Optional[Clock] = None,
    ) -> None:
        """Create a job manager, optionally backed by a durable ``store``.

        When a ``store`` is supplied, job snapshots are persisted on every state
        change and any previously persisted jobs are reloaded immediately, so an
        interrupted run survives an app restart (resumability, Property 4).

        ``stall_timeout_seconds`` arms the stall watchdog: a ``RUNNING`` job that
        records no status change or progress update for this many seconds is
        marked ``FAILED`` (a backstop for a worker wedged in a blocking call that
        cannot mark itself failed). Pass ``None`` to disable the watchdog (tests
        drive :meth:`reap_stalled_jobs` directly). ``clock`` is an injectable
        monotonic clock so tests advance time deterministically; it defaults to
        :func:`time.monotonic`.
        """
        self._records: dict[str, _JobRecord] = {}
        # What ended in :meth:`holding` and dropped a table: no job, so not in the records.
        self._past_holds: list[_JobRecord] = []
        self._lock = threading.RLock()
        self._store: "Optional[JobStore]" = store
        self._clock: Clock = clock or time.monotonic
        self._stall_timeout = stall_timeout_seconds
        # Set by the UI (set_stall_listener) so a reap can be audited without core
        # importing the activity log.
        self._stall_listener: "Optional[StallListener]" = None
        self._watchdog: Optional[threading.Thread] = None
        self._watchdog_stop = threading.Event()
        if store is not None:
            self.restore()
        if stall_timeout_seconds is not None:
            self._start_watchdog()

    def attach_store(self, store: "JobStore") -> None:
        """Attach a durable ``store`` and reload any persisted jobs.

        Used by the app to wire the configured SQLite store onto the module-level
        manager after configuration is loaded. Restores persisted jobs into this
        (typically empty) manager so a reconnecting UI can find them.
        """
        with self._lock:
            self._store = store
        self.restore()

    @property
    def store(self) -> "Optional[JobStore]":
        """The durable store attached to this manager (``None`` until one is)."""
        return self._store

    def restore(self) -> None:
        """Reload persisted jobs, reconciling ones interrupted by a restart.

        A job whose snapshot is still ``PENDING``/``RUNNING`` had its worker
        killed with the previous process, so it is marked ``FAILED`` and any
        ``IN_PROGRESS`` chunk is marked ``FAILED`` too. Already-``DONE`` chunks
        and the captured watermark are preserved, so the existing "retry failed
        tables" path resumes exactly the unfinished work (idempotent re-load).

        Nothing is written back: every load reaches the same result, and the stored job
        may be running in another app (two stacks in one account and Region share the
        bucket, and a deployment starts the new task beside the old one).
        """
        store = self._store
        if store is None:
            return
        with self._lock:
            for persisted in store.load_all():
                job = persisted.job
                error = persisted.error
                if job.status in ("PENDING", "RUNNING"):
                    job.status = "FAILED"  # type: ignore[assignment]
                    for chunk in job.chunks:
                        if chunk.status == "IN_PROGRESS":
                            chunk.status = "FAILED"  # type: ignore[assignment]
                    failed = sum(1 for c in job.chunks if c.status == "FAILED")
                    job.error_count = max(job.error_count, failed, 1)
                    if not error:
                        error = INTERRUPTED_BY_RESTART_MESSAGE
                self._records[job.job_id] = _JobRecord(
                    job=job, thread=None, error=error
                )

    def _persist_locked(self, record: _JobRecord) -> None:
        """Persist ``record`` to the store, if any (a non-durable job never is). Must hold
        the lock."""
        if self._store is not None and record.durable:
            self._store.save(record.job, record.error)

    def _wait_saved(self, job_id: str) -> None:
        """Wait (bounded) until a store that writes in the background has written the job: a
        restart needs its start point and how it ended. Must NOT hold the lock, and only a
        worker or the watchdog calls it, never the event loop."""
        wait_saved = getattr(self._store, "wait_saved", None)
        if wait_saved is not None:
            wait_saved(job_id)

    def prune_terminal(self, keep_most_recent: int) -> int:
        """Bound growth by keeping only the newest ``keep_most_recent`` DONE jobs.

        Non-terminal (resumable/active) jobs are never pruned. Returns how many
        DONE jobs were dropped from both the durable store and memory. Typically
        called once at startup so completed migrations do not accumulate.
        """
        if self._store is not None:
            deleted = self._store.prune_terminal(keep_most_recent)
            with self._lock:
                for job_id in deleted:
                    self._records.pop(job_id, None)
            return len(deleted)
        with self._lock:
            done = [
                job_id
                for job_id, record in self._records.items()
                if record.job.status == "DONE"
            ]
            to_delete = done if keep_most_recent <= 0 else done[:-keep_most_recent]
            for job_id in to_delete:
                self._records.pop(job_id, None)
            return len(to_delete)

    def submit(
        self,
        work: WorkFn,
        *,
        job_id: Optional[str] = None,
        stall_message: Optional[str] = None,
        durable: bool = True,
        writes: Optional[TargetWrites] = None,
    ) -> str:
        """Start ``work`` on a background thread and return its ``job_id`` now.

        ``durable=False`` keeps the job out of the store: a run nothing resumes after a
        restart (an Evaluation, a Validation run) must not count toward the store's
        retention cap, where enough of them evicted a Full Load job -- and the watermark it
        carries for Start CDC -- at the next startup prune.

        Creates the job in ``PENDING`` state and launches a daemon thread that
        transitions it to ``RUNNING``, runs ``work(handle)``, then marks it
        ``DONE`` (normal return) or ``FAILED`` (unhandled exception). Returns
        immediately without waiting for the work to finish (non-blocking).

        ``job_id`` may be supplied to correlate the job with an external id;
        otherwise a random hex id is generated. Raises :class:`ValueError` if the
        id is already in use. ``stall_message`` is what the stall watchdog records if it
        reaps this job (``{seconds}`` is replaced by the timeout).

        ``writes`` names the target tables the job writes to. While another job of any
        session writes to one of them, nothing starts and :class:`TargetInUseError` is
        raised: the check and the registration are one step, so of two starts at the same
        moment only one wins.
        """
        new_id = job_id or uuid.uuid4().hex
        thread = threading.Thread(
            target=self._run,
            args=(new_id, work),
            name=f"job-{new_id}",
            daemon=True,
        )
        with self._lock:
            if new_id in self._records:
                raise ValueError(f"job_id already exists: {new_id}")
            self._refuse_held(writes)
            record = _JobRecord(
                job=MigrationJob(job_id=new_id),
                thread=thread,
                last_progress_at=self._clock(),
                stall_message=stall_message,
                durable=durable,
                writes=writes,
                started_at=datetime.now(timezone.utc),
            )
            self._records[new_id] = record
            self._persist_locked(record)
        try:
            thread.start()
        except BaseException as exc:
            # No worker will ever end this job, so it would hold its tables for good.
            self._mark_failed(new_id, exc)
            raise
        return new_id

    def _refuse_held(self, writes: Optional[TargetWrites]) -> None:
        """Raise :class:`TargetInUseError` while a job writes to one of the tables. Must hold
        the lock, until the caller's own ``writes`` are registered."""
        held = self.running_writes(writes.target, writes.tables) if writes is not None else []
        if held:
            raise TargetInUseError(held)

    @contextmanager
    def holding(self, writes: Optional[TargetWrites]) -> "Iterator[JobHandle]":
        """Hold the tables of ``writes`` while the calling thread itself writes to them.

        For work whose caller waits for it, so that it is no job to follow or to stop. The
        check and the registration are one step, as in :meth:`submit`:
        :class:`TargetInUseError` while a job writes to one of them. ``None`` holds nothing.
        """
        hold_id = uuid.uuid4().hex
        with self._lock:
            self._refuse_held(writes)
            self._records[hold_id] = _JobRecord(
                job=MigrationJob(job_id=hold_id, status="RUNNING"),
                thread=threading.current_thread(),
                durable=False,
                writes=writes,
                started_at=datetime.now(timezone.utc),
            )
        try:
            yield JobHandle(self, hold_id)
        finally:
            with self._lock:
                record = self._records.pop(hold_id, None)
                if record is not None and record.dropped:
                    self._past_holds.append(record)

    def mark_dropped(self, job_id: str, tables: "Iterable[str]", dropped: bool) -> None:
        """See :meth:`JobHandle.mark_dropped`."""
        names = frozenset(pg_stored_table(table) for table in tables)
        with self._lock:
            record = self._require(job_id)
            record.dropped = record.dropped | names if dropped else record.dropped - names

    def last_rewrites(self, target: str, tables: "Iterable[str]") -> "dict[str, TableRewrite]":
        """For each of ``tables`` on ``target`` that a job of any session re-created or loaded
        completely: the last time, and which of the two it was.

        A load that did not finish a table it had dropped leaves it dropped; one that only adds
        rows leaves it as it was. Of this process only, and memory only: a page may ask while it
        is drawn."""
        asked = frozenset(tables)
        found: dict[str, TableRewrite] = {}
        with self._lock:
            records = [
                record
                for record in (*self._records.values(), *self._past_holds)
                if record.writes is not None
                and record.writes.target == target
                and record.writes.tables & asked
            ]
            for record in sorted(records, key=lambda record: record.started_at):
                # A retry carries the tables that it leaves alone with their earlier times.
                loaded = {
                    pg_stored_table(chunk.chunk_id): chunk.finished_at
                    for chunk in record.job.chunks
                    if chunk.status == "DONE"
                    and chunk.finished_at is not None
                    and chunk.finished_at >= record.started_at
                }
                for table in record.writes.tables & asked:
                    if table in loaded:
                        found[table] = TableRewrite(loaded[table], loaded=True)
                    elif table in record.dropped:
                        found[table] = TableRewrite(record.started_at, loaded=False)
        return found

    def running_writes(
        self, target: str, tables: "Optional[Iterable[str]]" = None
    ) -> list[RunningWrites]:
        """The jobs that write to ``target`` now -- to any of ``tables`` when given -- in
        start order. Memory only, so a page may ask while it is drawn."""
        asked = None if tables is None else frozenset(tables)
        with self._lock:
            return [
                RunningWrites(
                    record.job.job_id,
                    record.writes,
                    record.started_at,
                    progress_pct=record.job.progress_pct,
                    stopping=record.cancel_event.is_set(),
                )
                for record in self._records.values()
                if record.is_writing()
                and record.writes.target == target
                and (asked is None or record.writes.tables & asked)
            ]

    def get_status(self, job_id: str) -> MigrationJob:
        """Return a deep-copied snapshot of the job's state (for UI polling).

        The copy is taken under the lock, so it is internally consistent and the
        caller can read or mutate it freely without affecting the live job.
        Raises :class:`JobNotFoundError` for an unknown ``job_id``.
        """
        with self._lock:
            return self._require(job_id).job.model_copy(deep=True)

    def get_error(self, job_id: str) -> Optional[str]:
        """Return the captured failure message, or ``None`` if not failed.

        The message is the worker's (already redacted) exception text; the
        manager never adds credentials to it. Raises :class:`JobNotFoundError`
        for an unknown ``job_id``.
        """
        with self._lock:
            return self._require(job_id).error

    def list_jobs(self) -> list[MigrationJob]:
        """Return deep-copied snapshots of every known job."""
        with self._lock:
            return [record.job.model_copy(deep=True) for record in self._records.values()]

    def wait(self, job_id: str, timeout: Optional[float] = None) -> bool:
        """Block until the job's worker finishes (or ``timeout`` elapses).

        Returns ``True`` if the worker has finished, ``False`` if it is still
        running after ``timeout``. Mainly useful for orchestrated shutdown and
        deterministic tests; the UI itself polls :meth:`get_status` instead.
        Raises :class:`JobNotFoundError` for an unknown ``job_id``.
        """
        with self._lock:
            thread = self._require(job_id).thread
        if thread is None:
            return True
        thread.join(timeout)
        return not thread.is_alive()

    def apply_update(self, job_id: str, mutator: Mutator) -> None:
        """Apply ``mutator`` to the live job under the lock (used by handles).

        Prefer :meth:`JobHandle.update` from within a worker. Raises
        :class:`JobNotFoundError` for an unknown ``job_id``. An update that records the
        watermark (CDC's start point) returns once the store has it, or its wait ends: no
        row is loaded before.
        """
        with self._lock:
            record = self._require(job_id)
            start_point = record.job.watermark
            mutator(record.job)
            # Any progress update (chunk completion, row-count flush) refreshes
            # the watchdog's liveness clock, so a slow-but-progressing job is
            # never reaped -- only one that has gone silent for the whole window.
            record.last_progress_at = self._clock()
            self._persist_locked(record)
            new_start_point = record.job.watermark is not start_point
        if new_start_point:
            self._wait_saved(job_id)

    def request_cancel(self, job_id: str) -> bool:
        """Request a cooperative stop of the job's running work.

        Sets the job's cancel flag (which the worker polls via
        :attr:`JobHandle.cancelled`) so the worker can finish the current unit,
        leave already-done work intact, and return; the manager then records the
        job as ``CANCELLED``. This never force-kills the thread, so no partial or
        torn write can occur. Returns ``True`` if a running job's cancel was
        requested, ``False`` for an unknown or already-terminal job.
        """
        with self._lock:
            record = self._records.get(job_id)
            if record is None or record.job.status in (
                "DONE",
                "FAILED",
                "CANCELLED",
            ):
                return False
            record.cancel_event.set()
            return True

    def is_cancel_requested(self, job_id: str) -> bool:
        """Return whether a cooperative stop has been requested for ``job_id``."""
        with self._lock:
            record = self._records.get(job_id)
            return record is not None and record.cancel_event.is_set()

    # -- stall watchdog -----------------------------------------------------

    def _start_watchdog(self) -> None:
        """Launch the background thread that reaps stalled jobs (daemon)."""
        thread = threading.Thread(
            target=self._watchdog_loop, name="job-stall-watchdog", daemon=True
        )
        self._watchdog = thread
        thread.start()

    def _watchdog_loop(self) -> None:
        """Periodically reap stalled jobs until the manager is shut down."""
        while not self._watchdog_stop.wait(DEFAULT_STALL_POLL_SECONDS):
            try:
                self.reap_stalled_jobs()
            except Exception:  # noqa: BLE001 - the watchdog must never die
                pass

    def reap_stalled_jobs(self) -> list[str]:
        """Mark every ``RUNNING`` job with no recent progress ``FAILED``.

        A job is "stalled" when its monotonic ``last_progress_at`` is older than
        the configured stall timeout: its worker is wedged in a blocking call and
        can neither complete nor report its own failure, so it would otherwise
        sit in ``RUNNING`` forever (the UI shows "in progress" with no terminal
        affordances). Marking it ``FAILED`` -- with any ``IN_PROGRESS`` chunk also
        failed -- releases the UI to its terminal path (failure reason + "Retry
        failed tables"); the already-``DONE`` chunks are preserved so the retry
        resumes only the unfinished work (idempotent). The wedged thread is never
        force-killed (no torn write); it is abandoned as a daemon. Returns the
        ids of the jobs reaped. Idempotent and safe to call from a test.
        """
        if self._stall_timeout is None:
            return []
        now = self._clock()
        reaped: list[str] = []
        stalled: list[tuple[str, int, int]] = []
        with self._lock:
            for record in self._records.values():
                if record.job.status != "RUNNING":
                    continue
                last = record.last_progress_at
                if last is None or (now - last) < self._stall_timeout:
                    continue
                record.job.status = "FAILED"  # type: ignore[assignment]
                failed_chunks = 0
                for chunk in record.job.chunks:
                    if chunk.status == "IN_PROGRESS":
                        chunk.status = "FAILED"  # type: ignore[assignment]
                    if chunk.status == "FAILED":
                        failed_chunks += 1
                record.job.error_count = max(
                    record.job.error_count, failed_chunks, 1
                )
                if not record.error:
                    record.error = (
                        record.stall_message.replace(
                            "{seconds}", str(int(self._stall_timeout))
                        )
                        if record.stall_message
                        else (
                            "No progress for "
                            f"{int(self._stall_timeout)}s — the load appears to have "
                            "stalled (an unresponsive source/target connection) and "
                            "was stopped. Retry the failed tables to resume; the "
                            "already-loaded tables are kept."
                        )
                    )
                record.last_progress_at = now
                self._persist_locked(record)
                reaped.append(record.job.job_id)
                stalled.append(
                    (record.job.job_id, failed_chunks, len(record.job.chunks))
                )
        # OUTSIDE the lock, and after the mutation: the watchdog flipped a job to FAILED
        # with no audit event at all, so a run reaped for silence left a "run started" line
        # and nothing else -- the same dangling-start shape as an aborted run, except no
        # operator was there to see it happen. core keeps its no-activity_log dependency, so
        # the UI injects a listener; a listener that raises must never kill the watchdog.
        for job_id, unfinished, total in stalled:
            listener = self._stall_listener
            if listener is None:
                continue
            try:
                listener(job_id, unfinished, total, self._stall_timeout)
            except Exception:  # noqa: BLE001 - reporting must not break the reap
                pass
        for job_id in reaped:
            self._wait_saved(job_id)
        return reaped

    def set_stall_listener(self, listener: "Optional[StallListener]") -> None:
        """Register a callback invoked for each job the stall watchdog reaps.

        Called with ``(job_id, unfinished_chunks, total_chunks, timeout_seconds)`` AFTER the
        job has been marked FAILED, outside the manager lock. Exists so the UI can write an
        audit line for a reap without ``core`` importing the activity log.
        """
        self._stall_listener = listener

    def shutdown(self) -> None:
        """Stop the stall watchdog thread (best effort). Safe to call repeatedly.

        Worker threads are daemons and are not joined here; this only quiesces the
        watchdog so a test or a clean process exit does not leave it spinning.
        """
        self._watchdog_stop.set()
        thread = self._watchdog
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.0)

    def _run(self, job_id: str, work: WorkFn) -> None:
        """Worker thread body: RUNNING -> work -> DONE/CANCELLED/FAILED."""
        self._set_status(job_id, "RUNNING")
        handle = JobHandle(self, job_id)
        try:
            work(handle)
        except Exception as exc:  # noqa: BLE001 - failure is recorded as job state
            self._mark_failed(job_id, exc)
        else:
            if self.is_cancel_requested(job_id):
                self._mark_cancelled(job_id)
            else:
                self._mark_done(job_id)
        self._wait_saved(job_id)
        with self._lock:
            record = self._records.get(job_id)
            callbacks = list(record.on_done) if record is not None else []
            if record is not None:
                record.finished = True
                record.on_done.clear()
        for callback in callbacks:
            self._call_back(callback)

    def when_done(self, job_id: str, callback: Callable[[], None]) -> None:
        """Call ``callback`` once the job has ended, however it ended (now, if it has).

        On the job's worker thread, after its last status is recorded; the callback reads
        the status itself, and reports its own errors: what it raises is dropped, because
        this module logs nothing. Nothing is called for an unknown id.
        """
        with self._lock:
            record = self._records.get(job_id)
            if record is None:
                return
            if record.thread is not None and not record.finished:
                record.on_done.append(callback)
                return
        self._call_back(callback)

    @staticmethod
    def _call_back(callback: Callable[[], None]) -> None:
        try:
            callback()
        except Exception:  # noqa: BLE001 - a listener must not touch the job it follows
            pass

    def _set_status(
        self, job_id: str, status: str
    ) -> None:
        """Set the job's status under the lock (no-op for an unknown id)."""
        with self._lock:
            record = self._records.get(job_id)
            if record is not None:
                record.job.status = status  # type: ignore[assignment]
                record.last_progress_at = self._clock()
                self._persist_locked(record)

    def _mark_done(self, job_id: str) -> None:
        """Mark the job ``DONE`` unless a failure was already recorded."""
        with self._lock:
            record = self._records.get(job_id)
            if record is not None and record.job.status != "FAILED":
                record.job.status = "DONE"
                self._persist_locked(record)

    def _mark_cancelled(self, job_id: str) -> None:
        """Mark the job ``CANCELLED`` (cooperative stop), preserving any error.

        Records a user-facing stop message only when none was already captured,
        so a failure that happened to coincide with a stop keeps its own reason.
        """
        with self._lock:
            record = self._records.get(job_id)
            if record is None or record.job.status == "FAILED":
                return
            record.job.status = "CANCELLED"  # type: ignore[assignment]
            if not record.error:
                record.error = (
                    "Stopped by user. Already-loaded tables are kept; retry the "
                    "remaining (failed) tables to resume."
                )
            self._persist_locked(record)

    def _mark_failed(self, job_id: str, exc: BaseException) -> None:
        """Mark the job ``FAILED`` and capture a redacted error message.

        ``error_count`` is bumped to at least one so the failure is visible via
        the status snapshot even when the worker did not count it itself.
        """
        with self._lock:
            record = self._records.get(job_id)
            if record is None:
                return
            record.job.status = "FAILED"
            if record.job.error_count == 0:
                record.job.error_count = 1
            # First line only. ``str(exc)`` on a psycopg error keeps the server's
            # DETAIL: / "Failing row contains (...)" lines, which carry the offending
            # row's COLUMN VALUES -- and this record is PERSISTED to the job store
            # (S3/file), so the raw text outlived the process. The docstring above has
            # always promised a redacted message; now it is one. A plain string op, so
            # core keeps its no-activity_log dependency.
            _first = str(exc).strip().splitlines()
            _head = _first[0].strip() if _first else ""
            if len(_head) > 300:
                _head = _head[:297] + "..."
            record.error = (
                f"{type(exc).__name__}: {_head}" if _head else type(exc).__name__
            )
            self._persist_locked(record)

    def _require(self, job_id: str) -> _JobRecord:
        """Return the record for ``job_id`` or raise :class:`JobNotFoundError`.

        Must be called while holding the lock.
        """
        record = self._records.get(job_id)
        if record is None:
            raise JobNotFoundError(job_id)
        return record


__all__ = [
    "WorkFn",
    "Mutator",
    "JobNotFoundError",
    "JobHandle",
    "JobManager",
    "RunningWrites",
    "TableRewrite",
    "TargetInUseError",
    "TargetWrites",
    "INTERRUPTED_BY_RESTART_MESSAGE",
    "is_interrupted_by_restart",
    "job_is_live",
]
