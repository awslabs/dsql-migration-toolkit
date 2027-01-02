# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Durable persistence for migration job state (resumability, Property 4).

The :class:`~dsql_migrator.core.job_manager.JobManager` keeps live job state in
process memory, which is lost when the single-task web app restarts (crash, ECS
task replacement, deploy). To let an interrupted Full Load resume after a
reconnect, the manager can be given a :class:`JobStore`: it persists a snapshot
of each :class:`~dsql_migrator.core.models.MigrationJob` (status, per-chunk
``ChunkState`` with rows/attempts, and the export watermark) on every state
change and reloads them on startup.

Only the **non-secret** job snapshot is stored (Property 7): credentials never
reach this layer. The stored watermark + per-chunk completion is exactly the
checkpoint a resume needs -- already-``DONE`` chunks are skipped and only the
unfinished ones are re-run (idempotent ``INSERT ... ON CONFLICT``, Property 3).

The default :class:`SqliteJobStore` uses the local SQLite file at the configured
``job_state_path`` (single-task default). An :class:`InMemoryJobStore` is
provided for tests so they never touch disk. The store interface is intentionally
small (save / load_all / delete) so a durable backend (DynamoDB/RDS) can replace
SQLite for multi-task deployments without touching the JobManager.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import NamedTuple, Optional, Protocol

from pydantic import ValidationError

from dsql_migrator.core.activity_log import ActivityCategory, ActivityStatus, log_activity
from dsql_migrator.core.models import MigrationJob
from dsql_migrator.core.s3_ownership import (
    CallerAccountError,
    OwnedBucket,
    error_code,
    refusal_text,
    session_caller_account,
)
from dsql_migrator.core.s3_provision import state_bucket
from dsql_migrator.core.state_writer import StateWriter

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class PersistedJob:
    """A reloaded job snapshot plus its (already-redacted) failure message."""

    job: MigrationJob
    error: Optional[str] = None


class JobStore(Protocol):
    """Durable store for :class:`MigrationJob` snapshots (resumability).

    A store that writes in the background also has ``wait_saved(job_id)`` and
    ``flush(timeout)`` (:class:`S3JobStore`).
    """

    def save(self, job: MigrationJob, error: Optional[str]) -> None:
        """Persist (upsert) ``job`` and its optional failure message. Called under the
        JobManager's lock, so it must not wait for the network."""

    def load_all(self) -> list[PersistedJob]:
        """Return every persisted job snapshot (oldest update first)."""

    def delete(self, job_id: str) -> None:
        """Remove a job's persisted snapshot, if present."""

    def prune_terminal(self, keep_most_recent: int) -> list[str]:
        """Delete all but the ``keep_most_recent`` newest ``DONE`` jobs.

        Never deletes a non-terminal (resumable/active) job. Returns the ids of
        the snapshots that were deleted so the caller can drop them from memory.
        """


def _persisted_job(payload: str, error: Optional[str], source: str) -> Optional[PersistedJob]:
    """The saved job in ``payload``, or ``None`` (logged) when it cannot be read; one such
    job must neither stop the app from starting nor hide the others.

    A job a later version saved (an image rolled back) is restored without the fields this
    version does not know, as the session snapshot is: without its job, a restored session
    has no Full Load record. Their names are logged, never their values.
    """
    try:
        try:
            job = MigrationJob.model_validate_json(payload)
        except ValidationError as exc:
            errors = exc.errors(include_input=False, include_url=False)
            if any(item["type"] != "extra_forbidden" for item in errors):
                raise
            job = MigrationJob.model_validate_json(payload, extra="ignore")
            unknown = {
                ".".join(str(part) for part in item["loc"] if not isinstance(part, int))
                for item in errors
            }
            _LOGGER.warning(
                "Job snapshot %s was saved by another version of the tool; restored it "
                "without the fields this version does not know: %s",
                source,
                ", ".join(sorted(unknown)),
            )
    except Exception:  # noqa: BLE001 - corrupt / incompatible snapshot
        _LOGGER.warning("Ignoring unreadable job snapshot %s", source)
        return None
    return PersistedJob(job=job, error=error)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class InMemoryJobStore:
    """A non-durable :class:`JobStore` for tests (no disk, no SQLite)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, PersistedJob] = {}

    def save(self, job: MigrationJob, error: Optional[str]) -> None:
        with self._lock:
            # Pop+set so the most recently saved job is last (recency order),
            # which prune relies on to keep the newest terminal jobs.
            self._jobs.pop(job.job_id, None)
            # Deep-copy so later mutations of the live job do not leak in.
            self._jobs[job.job_id] = PersistedJob(
                job=job.model_copy(deep=True), error=error
            )

    def load_all(self) -> list[PersistedJob]:
        with self._lock:
            return [
                PersistedJob(job=item.job.model_copy(deep=True), error=item.error)
                for item in self._jobs.values()
            ]

    def delete(self, job_id: str) -> None:
        with self._lock:
            self._jobs.pop(job_id, None)

    def prune_terminal(self, keep_most_recent: int) -> list[str]:
        with self._lock:
            done = [
                jid
                for jid, item in self._jobs.items()
                if item.job.status == "DONE"
            ]
            to_delete = done if keep_most_recent <= 0 else done[:-keep_most_recent]
            for jid in to_delete:
                self._jobs.pop(jid, None)
        return list(to_delete)


class SqliteJobStore:
    """A SQLite-backed :class:`JobStore` at a local file (single-task default).

    Each job is one row keyed by ``job_id``; the snapshot is the job's JSON
    (``MigrationJob.model_dump_json``) so the schema is forward-compatible with
    model changes. All access is serialized through one connection guarded by a
    lock, so concurrent worker/UI threads never corrupt the file or race.
    """

    def __init__(self, path: str) -> None:
        """Open (creating if needed) the job-state database at ``path``."""
        self._lock = threading.Lock()
        # check_same_thread=False: the connection is shared across the worker and
        # UI threads, but every use is serialized by ``self._lock``.
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS jobs ("
            "job_id TEXT PRIMARY KEY, "
            "payload TEXT NOT NULL, "
            "error TEXT, "
            "status TEXT, "
            "updated_at TEXT NOT NULL)"
        )
        # Add the status column to a database created before retention existed.
        try:
            self._conn.execute("ALTER TABLE jobs ADD COLUMN status TEXT")
        except sqlite3.OperationalError:
            pass  # column already exists
        self._conn.commit()

    def save(self, job: MigrationJob, error: Optional[str]) -> None:
        payload = job.model_dump_json()
        with self._lock:
            self._conn.execute(
                "INSERT INTO jobs (job_id, payload, error, status, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(job_id) DO UPDATE SET "
                "payload = excluded.payload, error = excluded.error, "
                "status = excluded.status, updated_at = excluded.updated_at",
                (job.job_id, payload, error, str(job.status), _now_iso()),
            )
            self._conn.commit()

    def load_all(self) -> list[PersistedJob]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id, payload, error FROM jobs ORDER BY updated_at"
            ).fetchall()
        loaded = (_persisted_job(payload, error, job_id) for job_id, payload, error in rows)
        return [job for job in loaded if job is not None]

    def delete(self, job_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM jobs WHERE job_id = ?", (job_id,))
            self._conn.commit()

    def prune_terminal(self, keep_most_recent: int) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id FROM jobs WHERE status = 'DONE' "
                "ORDER BY updated_at DESC"
            ).fetchall()
            keep = max(keep_most_recent, 0)
            to_delete = [row[0] for row in rows[keep:]]
            for job_id in to_delete:
                self._conn.execute("DELETE FROM jobs WHERE job_id = ?", (job_id,))
            self._conn.commit()
        return to_delete

    def close(self) -> None:
        """Close the underlying connection (mainly for tests/teardown)."""
        with self._lock:
            self._conn.close()


class _Snapshot(NamedTuple):
    """One save of a job: its JSON, its (already-redacted) failure message and its status."""

    job: str
    error: Optional[str]
    status: str


class S3JobStore:
    """An S3-backed :class:`JobStore`: one JSON object per job under ``jobs/``.

    Durable across a Fargate **task replacement** (unlike :class:`SqliteJobStore`,
    whose file lives on the task's EPHEMERAL ``/tmp`` and is lost on redeploy), so an
    interrupted Full Load resumes after a deploy and the per-table migration monitor
    survives a redeploy. Reuses the tool's managed plugin bucket (deterministic
    per-account/region name, auto-provisioned) exactly like ``S3SessionStateStore``
    -- no extra customer setup, and the task role's existing S3 grant on the bucket
    ``/*`` already covers the ``jobs/`` prefix.

    **Write coalescing (scale).** The Full Load drain persists on every progress
    tick (``rows_loaded``), which is cheap for local SQLite but would be a PUT storm
    on S3 for a large / billion-row table. Only chunk/job STATUS TRANSITIONS matter
    for resume: a non-``DONE`` chunk is re-run whole (idempotent), sub-chunk progress
    is display-only, and an interrupted in-flight chunk is reconciled to ``FAILED``
    on reload anyway. So a PUT is issued immediately whenever the job's status
    *signature* (``job.status`` + each chunk's status) changes, and pure-progress
    updates between transitions are throttled to at most one PUT per
    ``min_write_interval_seconds``. This bounds PUTs to ~the number of status
    transitions regardless of row count. A changed watermark (CDC's start point) is part
    of the signature too.

    ``background``: :meth:`save` only takes the snapshot and hands it to one writer thread
    (:class:`~dsql_migrator.core.state_writer.StateWriter`, as the session store does). The
    JobManager saves under the lock that every status read takes, on the UI's event loop
    too, so a slow PUT froze every page. Only a job's newest snapshot is written, and one
    that S3 did not take is tried again. :meth:`wait_saved` waits for a state that a restart
    needs; :meth:`load_all`, :meth:`delete` and :meth:`prune_terminal` wait for the writer.

    Best-effort by design: any S3 / permission error is logged and never raised, so
    a persistence failure degrades resume without breaking the live migration UI.
    Concurrency: boto3 clients are thread-safe; the one-time bucket ensure is guarded by
    ``_lock``, which is held during its S3 calls, and the coalescing bookkeeping by
    ``_save_lock``, which is not, so a save never waits for the bucket check.

    **Bucket ownership (fail closed).** The bucket's name is derived (the app template sets
    it to the managed plugin bucket's), so another account can own a bucket by that name.
    Every request asserts the caller's own account (``sts:GetCallerIdentity``, read once)
    as the bucket's owner (:class:`~dsql_migrator.core.s3_ownership.OwnedBucket`): a bucket
    another account owns gets no job state and gives none back, and the refusal is logged
    at ERROR, kept in :attr:`bucket_refusal` (the app shows it above every screen) and
    recorded in the activity log (at startup, by the restore), once for each kind of refusal.
    The store then behaves as with any unusable bucket: nothing is saved, nothing is restored,
    and the next save, restore or prune checks the bucket again first. That holds for a bucket
    another account creates while the app runs, after this account's was deleted: the first
    403 is checked with an owner-checked HeadBucket (``refusal_text``).
    """

    #: The setting that names this store's bucket (what a refusal of a bucket the
    #: operator named says to change).
    SETTING = "DSQL_MIGRATOR_JOB_STATE_BUCKET"

    #: How long :meth:`wait_saved` waits for S3, and for a bucket known to be refused.
    SAVE_WAIT_SECONDS = 20.0
    REFUSED_WAIT_SECONDS = 2.0

    def __init__(
        self,
        bucket: str,
        *,
        region: Optional[str] = None,
        aws_profile: Optional[str] = None,
        prefix: str = "jobs/",
        s3_client: object = None,
        sts_client: object = None,
        min_write_interval_seconds: float = 5.0,
        clock=None,
        background: bool = False,
        app_stack: str = "",
    ) -> None:
        self._bucket = bucket
        # Every app of the account and Region saves to this bucket: whose job it is, for the
        # commands that end an app's task (core.app_jobs).
        self._metadata = {"app": app_stack} if app_stack else {}
        self._region = region
        self._aws_profile = aws_profile
        self._prefix = prefix if prefix.endswith("/") else prefix + "/"
        self._lock = threading.Lock()
        self._client = s3_client  # injected in tests; else built lazily
        # The account that must own the bucket: sts:GetCallerIdentity of the same
        # credential context (``sts_client`` is the test seam), read once.
        self._owner = session_caller_account(aws_profile, region, sts_client=sts_client)
        self._owned: Optional[OwnedBucket] = None
        #: Why the bucket was last refused (another account owns it, this identity cannot
        #: reach it, or its account could not be read); ``None`` once it is usable.
        self.bucket_refusal: Optional[str] = None
        # The activity-log entries recorded since the bucket was last usable (one per kind of
        # refusal, see _log_refusal).
        self._recorded: set[str] = set()
        self._ensured = False
        self._min_interval = float(min_write_interval_seconds)
        self._clock = clock or time.monotonic
        # Coalescing bookkeeping (guarded by _save_lock): the last-persisted (or handed to
        # the writer) status signature and the monotonic time of that, per job id.
        self._save_lock = threading.Lock()
        self._last_sig: dict[str, tuple] = {}
        self._last_put: dict[str, float] = {}
        self._writer: Optional[StateWriter[_Snapshot]] = (
            StateWriter(self._upload, name="job-snapshot-writer") if background else None
        )
        # Why the last upload failed, and the jobs whose wait_saved timed out and that are
        # not saved since (both guarded by _save_lock).
        self._last_error: Optional[str] = None
        self._overdue: set[str] = set()

    # -- internals --------------------------------------------------------- #
    def _s3(self):
        """Return the boto3 S3 client, building it lazily (benign build race)."""
        client = self._client
        if client is None:
            # Built on the shared session factory, so this S3 client shares the one
            # credential context (profile-or-default chain) of every AWS client in the tool.
            from dsql_migrator.core.aws_session import build_state_s3_client

            client = build_state_s3_client(self._aws_profile, self._region)
            self._client = client
        return client

    def _key(self, job_id: str) -> str:
        return f"{self._prefix}{job_id}.json"

    def _job_id_from_key(self, key: str) -> Optional[str]:
        if key.startswith(self._prefix) and key.endswith(".json"):
            return key[len(self._prefix) : -len(".json")]
        return None

    def _ops(self) -> OwnedBucket:
        """The bucket bound to the account that must own it: every request through it
        asserts that account (raises ``BucketOwnershipError`` while it cannot be read). The
        managed bucket when the configured name is its earlier name for this account and
        Region (:func:`~dsql_migrator.core.s3_provision.state_bucket`)."""
        owned = self._owned
        if owned is None:
            owned = state_bucket(self._s3(), self._bucket, self._owner.get(), self._region,
                                 setting=self.SETTING)
            self._owned = owned
        return owned

    def _bucket_name(self) -> str:
        """The bucket in use (the managed bucket's chosen name, once bound), for messages."""
        owned = self._owned
        return owned.name if owned is not None else self._bucket

    def _ensure_bucket(self) -> None:
        """Create the bucket if absent and confirm this account owns it (idempotent): a
        bucket another account owns raises ``BucketOwnershipError`` and is never used.
        Caller must hold ``_lock``."""
        if self._ensured:
            return
        self._ops().ensure(self._region)
        self._ensured = True
        self.bucket_refusal = None
        self._recorded.clear()

    def _log_refusal(self, message: str, exc: BaseException) -> bool:
        """Log ``exc`` at ERROR, with what to do about it, when it is the bucket being refused
        (``message`` says which call failed); ``False`` for any other error.

        Each kind of refusal is recorded in the activity log too, the first time it is met
        since the bucket was last usable: this identity's account could not be read (no
        request was sent), or S3 refused the bucket (at startup, the restore's; while the app
        runs, that of a bucket another account took over). So a bucket another account owns is
        recorded after an STS failure at startup as well. The next save, restore or prune
        checks the bucket again (``_ensure_bucket``) instead of trusting the earlier check, so
        the bucket is used again once this account owns it.

        A bucket deleted while the app runs (NoSuchBucket) is checked again too: the managed
        bucket is then chosen again (an earlier-named one is never created again), and a
        bucket set by name is created again, as at startup."""
        if error_code(exc) == "NoSuchBucket":
            with self._lock:
                self._ensured = False
        refusal = refusal_text(exc, self._owned)
        if refusal is None:
            return False
        action = (
            "Job state is not saved: AWS account ID unreadable"
            if isinstance(exc, CallerAccountError)
            else "Job state is not saved: S3 bucket refused"
        )
        with self._lock:
            self._ensured = False
            first = action not in self._recorded
            self._recorded.add(action)
            self.bucket_refusal = refusal
        _LOGGER.error(
            "%s: job state is not saved to or restored from this bucket, so an interrupted "
            "Full Load cannot resume after a restart. %s",
            message, refusal,
        )
        if first:
            log_activity(
                ActivityCategory.SYSTEM,
                action,
                status=ActivityStatus.FAILURE,
                detail=refusal,
            )
        return True

    @staticmethod
    def _status_signature(job: MigrationJob) -> tuple:
        """The state that matters for resume: job status, each chunk's status and the
        watermark (replaced, never changed in place, so an unchanged one compares at once).

        Excludes ``rows_loaded`` and timestamps so a pure-progress update does not
        change the signature (and so is subject to throttling), while any status
        transition does (and forces an immediate durable PUT).
        """
        return (
            str(job.status),
            tuple((c.chunk_id, str(c.status)) for c in job.chunks),
            job.watermark,
        )

    # -- JobStore protocol ------------------------------------------------- #
    def save(self, job: MigrationJob, error: Optional[str]) -> None:
        try:
            sig = self._status_signature(job)
            with self._save_lock:
                changed = self._last_sig.get(job.job_id) != sig
                last = self._last_put.get(job.job_id)
                now = self._clock()
                due = last is None or (now - last) >= self._min_interval
                if not changed and not due:
                    return  # only progress changed and still inside the throttle window
            snapshot = _Snapshot(job.model_dump_json(), error, str(job.status))
            if self._writer is not None:
                self._writer.put(job.job_id, snapshot)
            elif not self._upload(job.job_id, snapshot):
                return  # the next save tries again (the signature stays "changed")
            with self._save_lock:
                self._last_sig[job.job_id] = sig
                self._last_put[job.job_id] = self._clock()
        except Exception as exc:  # noqa: BLE001 - best-effort; must never break the UI
            self._log_unsaved(job.job_id, exc)

    def _upload(self, job_id: str, snapshot: _Snapshot) -> bool:
        """PUT ``snapshot``; ``False`` when S3 did not take it (logged, never raised)."""
        try:
            # Store the job JSON plus its (already-redacted) error in one object;
            # status is duplicated into object metadata so prune reads it via a
            # cheap head_object without downloading + parsing every snapshot.
            body = json.dumps({"job": snapshot.job, "error": snapshot.error})
            with self._lock:
                self._ensure_bucket()
            self._ops().put(
                self._key(job_id),
                body.encode("utf-8"),
                ContentType="application/json",
                Metadata={"status": snapshot.status, **self._metadata},
            )
        except Exception as exc:  # noqa: BLE001 - best-effort; must never break the UI
            with self._save_lock:
                self._last_error = f"{type(exc).__name__}: {exc}".splitlines()[0]
            self._log_unsaved(job_id, exc)
            return False
        with self._save_lock:
            self._last_error = None
            recovered = self._overdue == {job_id}
            self._overdue.discard(job_id)
        if recovered:
            log_activity(
                ActivityCategory.SYSTEM,
                "Job state is saved",
                status=ActivityStatus.SUCCESS,
                detail="Amazon S3 took the state it had not taken before, so a restart of the "
                "app keeps it.",
            )
        return True

    def _log_unsaved(self, job_id: str, exc: BaseException) -> None:
        if not self._log_refusal(
            f"Could not persist job {job_id} to s3://{self._bucket_name()}", exc
        ):
            _LOGGER.warning(
                "Could not persist job %s to s3://%s (resume may not work after a "
                "restart)",
                job_id,
                self._bucket_name(),
                exc_info=exc,
            )

    def flush(self, timeout: Optional[float] = None) -> bool:
        """Wait until every snapshot saved before this call is uploaded; ``False`` on timeout,
        logged with the jobs still unwritten (at exit they are lost)."""
        unwritten = self._writer.wait(timeout) if self._writer is not None else []
        if unwritten:
            _LOGGER.warning(
                "Job snapshots not uploaded to s3://%s, lost if the app stops now: %s",
                self._bucket_name(), ", ".join(unwritten),
            )
        return not unwritten

    def wait_saved(self, job_id: str) -> None:
        """Wait, for at most :attr:`SAVE_WAIT_SECONDS`, until what was saved of ``job_id`` is
        in S3: for a state that a restart needs (the start point, how the job ended). Not for
        the event loop, or under a lock.

        When S3 does not take it in that time, the activity log says so, once until it does.
        The writer goes on trying. A refused bucket is in the activity log already, and only
        a repaired one takes the save: the wait is just long enough to try it once more."""
        refused = self.bucket_refusal is not None
        seconds = self.REFUSED_WAIT_SECONDS if refused else self.SAVE_WAIT_SECONDS
        if self._writer is None or not self._writer.wait(seconds, job_id):
            return
        if self.bucket_refusal is not None:
            return
        with self._save_lock:
            first = not self._overdue
            self._overdue.add(job_id)
            cause = (
                f"The save to Amazon S3 failed ({self._last_error})"
                if self._last_error
                else "Amazon S3 does not answer"
            )
        if first:
            log_activity(
                ActivityCategory.SYSTEM,
                "Job state is not saved yet",
                status=ActivityStatus.WARNING,
                detail=f"{cause}. The migration goes on, and the tool keeps trying to save the "
                "state. Do not restart or update the app until this log shows \"Job state is "
                "saved\": the app could lose the CDC start point or the result of the job. "
                "Check the app's network path to Amazon S3 and its permissions on bucket "
                f"{self._bucket_name()}.",
            )

    def load_all(self) -> list[PersistedJob]:
        self.flush(timeout=30)
        out: list[PersistedJob] = []
        epoch = datetime.min.replace(tzinfo=timezone.utc)
        try:
            with self._lock:
                self._ensure_bucket()
            entries: list[tuple[str, datetime]] = []
            for page in self._ops().pages(self._prefix):
                for obj in page.get("Contents", []):
                    if self._job_id_from_key(obj["Key"]) is not None:
                        entries.append((obj["Key"], obj.get("LastModified") or epoch))
            entries.sort(key=lambda kv: kv[1])  # oldest update first (protocol)
        except Exception as exc:  # noqa: BLE001 - no store yet / transient; nothing to load
            if not self._log_refusal(f"Could not list jobs in s3://{self._bucket_name()}", exc):
                _LOGGER.warning(
                    "Could not list jobs in s3://%s", self._bucket_name(), exc_info=True
                )
            return out
        for key, _ in entries:
            try:
                obj = self._ops().get(key)
                data = json.loads(obj["Body"].read().decode("utf-8"))
                payload, error = data["job"], data.get("error")
            except Exception:  # noqa: BLE001 - skip one that cannot be fetched
                _LOGGER.warning("Ignoring unreadable job snapshot %s", key)
                continue
            job = _persisted_job(payload, error, key)
            if job is not None:
                out.append(job)
        return out

    def delete(self, job_id: str) -> None:
        if self._writer is not None:
            self._writer.discard(job_id, timeout=30)
        try:
            self._ops().delete(self._key(job_id))
        except Exception as exc:  # noqa: BLE001 - best-effort
            if not self._log_refusal(
                f"Could not delete job {job_id} from s3://{self._bucket_name()}", exc
            ):
                _LOGGER.warning(
                    "Could not delete job %s from s3://%s",
                    job_id,
                    self._bucket_name(),
                    exc_info=True,
                )
        with self._save_lock:
            self._last_sig.pop(job_id, None)
            self._last_put.pop(job_id, None)

    def prune_terminal(self, keep_most_recent: int) -> list[str]:
        if not self.flush(timeout=30):
            return []  # the listing would not see what was saved: the next start prunes
        epoch = datetime.min.replace(tzinfo=timezone.utc)
        try:
            with self._lock:
                self._ensure_bucket()
            ops = self._ops()
            done: list[tuple[str, str, datetime]] = []  # (job_id, key, LastModified)
            for page in ops.pages(self._prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    job_id = self._job_id_from_key(key)
                    if job_id is None:
                        continue
                    # Read status from object metadata (cheap head) -- never delete a
                    # non-terminal (resumable) job, and skip a full download/parse.
                    try:
                        head = ops.head_key(key)
                    except Exception:  # noqa: BLE001 - skip on transient head failure
                        continue
                    if (head.get("Metadata") or {}).get("status") == "DONE":
                        done.append((job_id, key, obj.get("LastModified") or epoch))
            done.sort(key=lambda t: t[2], reverse=True)  # newest first
            keep = max(keep_most_recent, 0)
            deleted: list[str] = []
            for job_id, key, _ in done[keep:]:
                ops.delete(key)
                with self._save_lock:
                    self._last_sig.pop(job_id, None)
                    self._last_put.pop(job_id, None)
                deleted.append(job_id)
            return deleted
        except Exception as exc:  # noqa: BLE001 - best-effort; skip pruning on error
            if not self._log_refusal(f"Could not prune jobs in s3://{self._bucket_name()}", exc):
                _LOGGER.warning(
                    "Could not prune jobs in s3://%s", self._bucket_name(), exc_info=True
                )
            return []


__all__ = [
    "PersistedJob",
    "JobStore",
    "InMemoryJobStore",
    "SqliteJobStore",
    "S3JobStore",
]
