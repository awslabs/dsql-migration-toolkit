# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Job-scoped data-error capture and downloadable error logs.

During a load (Full Load or CDC), per-table/per-row data errors are captured so
the user can download a structured log from the web UI instead of reading raw
stack traces (Usability-first, Requirements 8.3/8.4). :class:`ErrorLogStore`
collects :class:`~dsql_migrator.core.models.DataErrorRecord` entries per job,
reports a :class:`~dsql_migrator.core.models.ErrorLogSummary` for the UI, and
serializes a downloadable NDJSON/CSV artifact.

Storage reuses the job-state backend (in-memory by default; a SQLite/DSQL-schema
backend can be injected for resumability) so **no new service** is required
(no-bloat). The default backend is in-memory and append-only, except that it keeps only
the newest :data:`CDC_RECORDS_KEPT` CDC dead letters of a job.

Confidentiality (Property 7): the store only serializes the fields of
:class:`DataErrorRecord`, whose ``message`` is English and credential-free by
contract; row values and secret columns are never stored or rendered in
plaintext.

Completeness (Property 15): every captured error is counted, so the UI summary count
equals the number of rows in the rendered log plus the older CDC dead letters the log no
longer holds (:meth:`ErrorLogStore.held` says how many, per table).
"""

from __future__ import annotations

import csv
import io
import json
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Literal, Optional, Protocol

from dsql_migrator.core.models import DataErrorRecord, ErrorLogSummary

# CSV column order for the downloadable artifact (English headers).
_CSV_FIELDS = ("table", "pk", "chunk_id", "error_code", "message", "occurred_at")

# The CDC dead letters kept per job (about 2 KB each). A source column that is added during
# CDC dead-letters every later change of its table, for as long as CDC runs, so without a
# limit the log used up the task's memory. The connector's CloudWatch log keeps them all.
CDC_RECORDS_KEPT = 10_000


class ErrorLogBackend(Protocol):
    """Append-only storage for captured error records, keyed by job id.

    Implementations must be safe to call from multiple threads. The default is
    in-memory; a SQLite or target-DSQL-schema backend can implement the same
    surface for resumability without changing :class:`ErrorLogStore`.
    """

    def append(self, job_id: str, record: DataErrorRecord) -> None:
        """Append one error record for ``job_id``."""

    def list(self, job_id: str) -> list[DataErrorRecord]:
        """Return all records for ``job_id`` in insertion order."""


@dataclass
class _JobErrors:
    """One job's records by arrival number, the numbers of the CDC ones (oldest first), how
    many records arrived, and per table how many older CDC ones were dropped."""

    records: dict[int, DataErrorRecord] = field(default_factory=dict)
    cdc: deque[int] = field(default_factory=deque)
    arrived: int = 0
    dropped: dict[str, int] = field(default_factory=dict)


class InMemoryErrorLogBackend:
    """Thread-safe in-memory :class:`ErrorLogBackend` (default).

    Keeps every Full Load record (the engine caps those itself) and the newest
    :data:`CDC_RECORDS_KEPT` CDC ones. Both share a job id; only a CDC record has no
    ``chunk_id``.
    """

    def __init__(self) -> None:
        self._by_job: dict[str, _JobErrors] = defaultdict(_JobErrors)
        self._lock = threading.Lock()

    def append(self, job_id: str, record: DataErrorRecord) -> None:
        """Append ``record`` under ``job_id`` (thread-safe)."""
        with self._lock:
            job = self._by_job[job_id]
            job.records[job.arrived] = record
            if record.chunk_id is None:
                job.cdc.append(job.arrived)
                if len(job.cdc) > CDC_RECORDS_KEPT:
                    oldest = job.records.pop(job.cdc.popleft())
                    job.dropped[oldest.table] = job.dropped.get(oldest.table, 0) + 1
            job.arrived += 1

    def list(self, job_id: str) -> list[DataErrorRecord]:
        """Return a copy of the records held for ``job_id`` in insertion order."""
        return self.held(job_id)[0]

    def held(self, job_id: str) -> tuple[list[DataErrorRecord], dict[str, int]]:
        """The records held for ``job_id`` in insertion order and, per table, how many older
        CDC ones were dropped (copies, taken together)."""
        with self._lock:
            job = self._by_job.get(job_id)
            return ([], {}) if job is None else ([*job.records.values()], dict(job.dropped))

    def count(self, job_id: str) -> int:
        """Return how many records arrived for ``job_id`` WITHOUT copying them (O(1)).

        Dropped ones count, so it only grows: a hot caller (the CDC poll's DLQ surface)
        cheaply detects whether new records arrived -- an unchanged count means an
        unchanged view -- instead of copying + re-filtering the whole list on every ~5 s
        poll. See :func:`dsql_migrator.ui.data_migration._cdc_status.cdc_dlq_records`.
        """
        with self._lock:
            job = self._by_job.get(job_id)
            return 0 if job is None else job.arrived


class ErrorLogStore:
    """Captures data errors per job and renders downloadable error logs."""

    def __init__(self, backend: ErrorLogBackend | None = None) -> None:
        """Create a store over ``backend`` (default: in-memory, append-only)."""
        self._backend: ErrorLogBackend = backend or InMemoryErrorLogBackend()

    def record(self, job_id: str, error: DataErrorRecord) -> None:
        """Append one error record for ``job_id`` (append-only, thread-safe)."""
        self._backend.append(job_id, error)

    def records(self, job_id: str) -> list[DataErrorRecord]:
        """Return all error records for ``job_id`` in insertion order (a copy).

        Lets the UI list the individual quarantined/failed rows (table, reason,
        code, time) inline -- the same rows :meth:`render_log` serializes -- so a
        reader sees WHAT was set aside, not only a count. Records are English and
        credential-free (no row values/secrets -- Property 7).
        """
        return self._backend.list(job_id)

    def held(self, job_id: str) -> tuple[list[DataErrorRecord], dict[str, int]]:
        """The records still held for ``job_id`` and, per table, how many older CDC dead
        letters the log no longer holds (empty for a backend that keeps them all)."""
        backend_held = getattr(self._backend, "held", None)
        if callable(backend_held):
            return backend_held(job_id)
        return self._backend.list(job_id), {}

    def count(self, job_id: str) -> int:
        """Return how many records arrived for ``job_id`` cheaply (no copy) when the
        backend supports it, else fall back to the length of a listed copy.

        The in-memory backend answers in O(1); an injected backend without a
        ``count`` method still returns a correct value (just not copy-free)."""
        backend_count = getattr(self._backend, "count", None)
        if callable(backend_count):
            return int(backend_count(job_id))
        return len(self._backend.list(job_id))

    def summary(self, job_id: str) -> ErrorLogSummary:
        """Return total + per-table counts and whether a log artifact exists.

        ``total_errors`` equals the sum of ``errors_by_table``: the rows a rendered log
        would contain plus the older CDC dead letters it no longer holds (Property 15).
        ``log_available`` is ``True`` only when there is at least one error.
        """
        records, errors_by_table = self.held(job_id)
        for record in records:
            errors_by_table[record.table] = errors_by_table.get(record.table, 0) + 1
        return ErrorLogSummary(
            total_errors=sum(errors_by_table.values()),
            errors_by_table=errors_by_table,
            log_available=bool(records),
        )

    def latest_messages(self, job_id: str) -> dict[str, str]:
        """Return the most recent error message per table for ``job_id``.

        Lets the UI surface *why* each table failed inline (the cause), rather
        than only a count. Messages are English and credential-free (Property 7).
        """
        messages: dict[str, str] = {}
        for record in self._backend.list(job_id):
            messages[record.table] = record.message
        return messages

    def render_log(
        self, job_id: str, fmt: Literal["ndjson", "csv"] = "ndjson"
    ) -> bytes:
        """Serialize the records held for ``job_id`` as downloadable bytes (UTF-8).

        - ``ndjson`` (default): one :class:`DataErrorRecord` JSON object per line.
        - ``csv``: header ``table,pk,chunk_id,error_code,message,occurred_at``
          followed by one row per record (RFC-4180 quoting).

        Fields are English and credential-free; no row values/secrets are emitted
        (Property 7). The row count equals ``summary().total_errors`` less the dropped
        CDC dead letters (Property 15).
        """
        records = self._backend.list(job_id)
        if fmt == "csv":
            return self._render_csv(records)
        return self._render_ndjson(records)

    def render_records(
        self,
        records: list[DataErrorRecord],
        fmt: Literal["ndjson", "csv"] = "ndjson",
    ) -> bytes:
        """Serialize an ALREADY-SELECTED set of records, bypassing the key lookup.

        :meth:`render_log` serializes everything under a job id, which is wrong when a
        caller must download a subset. The CDC dead-letter panel is that case: its
        error-log key is the Full Load job id whenever one ran, so both sources share
        one key and a whole-key download filled a file labelled "CDC error log" with
        Full Load quarantines. Callers filter first, then render through this.

        Same formats and the same credential-free guarantees as
        :meth:`render_log` (Property 7).
        """
        if fmt == "csv":
            return self._render_csv(records)
        return self._render_ndjson(records)

    def render_json(
        self,
        records: list[DataErrorRecord],
        *,
        source: str = "",
        stack: str = "",
        exported_at: "Optional[datetime]" = None,
        total: Optional[int] = None,
        note: str = "",
    ) -> bytes:
        """Serialize records as ONE indented JSON document (an envelope + a record array).

        Distinct from :meth:`render_records`'s ``ndjson``, which is a stream of one object
        per LINE: that is the right shape for appending or for a log pipeline, and the wrong
        shape for the thing operators actually do with this file -- open it, or hand it to
        `json.load` / `jq`. NDJSON is not valid JSON, so both of those fail on it.

        The envelope carries only what a reader needs to interpret the array: which side
        produced the records, which cdc-stack, when it was exported, and how many there are
        (so a truncated download is detectable). When ``records`` are only the newest of
        ``total``, it also carries that total and the ``note`` that says where the older
        ones are. Each record is the SAME model the NDJSON
        form emits -- no field is added, removed, or reshaped, so nothing new reaches disk
        and the credential-free guarantee is unchanged (Property 7: table / SQLSTATE /
        reason / PK / the SQL TEMPLATE with ``?`` placeholders, never a row value).
        """
        payload = {
            "schema": "dsql-migrator/error-log/v1",
            "source": source or "unknown",
            "stack": stack,
            "exported_at": (
                exported_at or datetime.now(timezone.utc)
            ).isoformat().replace("+00:00", "Z"),
            "record_count": len(records),
            **(
                {"total_count": total, "note": note}
                if total is not None and total > len(records)
                else {}
            ),
            "records": [json.loads(record.model_dump_json()) for record in records],
        }
        return (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")

    @staticmethod
    def _render_ndjson(records: list[DataErrorRecord]) -> bytes:
        lines = [record.model_dump_json() for record in records]
        text = "\n".join(lines)
        if text:
            text += "\n"
        return text.encode("utf-8")

    @staticmethod
    def _render_csv(records: list[DataErrorRecord]) -> bytes:
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(_CSV_FIELDS)
        for record in records:
            writer.writerow(
                [
                    record.table,
                    record.pk or "",
                    record.chunk_id or "",
                    record.error_code or "",
                    record.message,
                    record.occurred_at.isoformat(),
                ]
            )
        return buffer.getvalue().encode("utf-8")


__all__ = [
    "CDC_RECORDS_KEPT",
    "ErrorLogBackend",
    "InMemoryErrorLogBackend",
    "ErrorLogStore",
]
