# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Shared helpers for the command-line scripts (``.env`` parsing + logging +
SQL-identifier validation + waiting for a job + compare_rows' verdicts).

These are the small, byte-identical utilities that ``run_full_load.py``,
``compare_rows.py`` and ``run_pg_cdc_e2e.py`` need. They are intentionally
dependency-free so the scripts still parse and run from a bare checkout. Each
script keeps its own ``cfg`` getter (their env-vs-.env precedence differs on
purpose), so only the truly shared pieces live here.
"""

from __future__ import annotations

import datetime as _dt
import re as _re
import time as _time

# A schema/table/column name can NOT be passed as a bind parameter, so any script
# that builds `... FROM `{schema}`.`{table}`` has to interpolate it. Every such
# name (whether it came from `--table` on the command line, from `.env`, or back
# out of `information_schema`) is therefore checked against this allowlist first,
# so nothing but a plain unqualified identifier can ever reach the SQL text.
_IDENTIFIER_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str, kind: str = "identifier") -> str:
    """Return *name* if it is a safe SQL identifier, else raise ``ValueError``.

    Deliberately stricter than MySQL/PostgreSQL themselves (which allow quoted
    names with spaces, dots, hyphens, non-ASCII, ...): these scripts only ever
    address the plain ``[A-Za-z_][A-Za-z0-9_]*`` names the migration test schemas
    use, and rejecting everything else keeps interpolated identifiers injection-free.
    """
    if not _IDENTIFIER_RE.match(name or ""):
        raise ValueError(
            f"Invalid {kind}: {name!r} -- must match [A-Za-z_][A-Za-z0-9_]*")
    return name


def load_dotenv(path: str) -> dict:
    """Minimal ``KEY=VALUE`` parser for a ``.env`` file (no external dependency).

    Ignores blank lines and ``#`` comments, splits on the first ``=``, and strips
    matching single/double quotes around the value. A missing file yields ``{}``.
    """
    values: dict = {}
    try:
        with open(path, encoding="utf-8") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                values[key.strip()] = val.strip().strip('"').strip("'")
    except FileNotFoundError:
        pass
    return values


def pymysql_tls_kwargs(require_tls: str) -> dict:
    """``pymysql.connect`` arguments for ``DB_REQUIRE_TLS``: refuse a plaintext connection
    when it is on (no certificate check, as in the tool), nothing when it is off."""
    on = (require_tls or "").strip().lower() in ("1", "true", "yes", "on")
    return {"ssl": {"check_hostname": False}} if on else {}


def log(msg: str) -> None:
    """Print ``msg`` prefixed with a local ``[HH:MM:SS]`` timestamp, flushed."""
    print(f"[{_dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


_JOB_ENDED = ("DONE", "FAILED", "CANCELLED")


def wait_for_job(jm, job_id: str, *, timeout: float, poll: float, label: str, log_fn,
                 option: str = "--timeout", clock=_time.time, sleep=_time.sleep):
    """Poll ``jm.get_status(job_id)`` until the job ends (DONE / FAILED / CANCELLED).

    *timeout* (seconds) is when to say the job is taking long, not when to stop. The
    job runs in this process, so leaving at the deadline read a job still RUNNING,
    reported it as a failure (no watermark, "ended RUNNING") and killed it on exit.
    At the deadline this logs once, naming *option*, and keeps waiting; Ctrl-C stops
    the harness. A job that hangs still ends: the ``JobManager`` stall watchdog marks
    one that makes no progress FAILED. Returns the ended job.
    """
    deadline = clock() + timeout
    said = False
    while True:
        job = jm.get_status(job_id)
        if job.status in _JOB_ENDED:
            return job
        if not said and clock() >= deadline:
            log_fn(f"{label} still {job.status} after {timeout:.0f}s ({option}); "
                   "waiting for it to end -- Ctrl-C stops the harness.")
            said = True
        sleep(poll)


RANGE_DIFFERS = "COUNT MATCH, PK RANGE DIFFERS"


def count_result(s_cnt: int, t_cnt: int, s_range, t_range) -> tuple[str, bool]:
    """compare_rows' result for one table: ``(text, matched)``.

    Counts differ -> ``DIFFER (Δ=+N)``. Counts equal but the single-column PK
    min..max differs -> ``COUNT MATCH, PK RANGE DIFFERS``. The text names no cause,
    because there are two: writes still running, or a key the two sides sort
    differently for good (a text key sorts by the source's collation there and by C
    collation on Aurora DSQL; a naive vs an aware datetime never compares equal).
    It is not a match either way: a moved range can also hide a lost row plus an
    extra one. Otherwise ``MATCH``. A table without a single-column PK has
    ``(None, None)`` on both sides, so its counts decide.
    """
    if s_cnt != t_cnt:
        return f"DIFFER (Δ={s_cnt - t_cnt:+d})", False
    if tuple(s_range) != tuple(t_range):
        return RANGE_DIFFERS, False
    return "MATCH", True


def compare_verdict(results) -> str:
    """compare_rows' VERDICT text for the per-table result texts *results*."""
    pending = [r for r in results if r != "MATCH"]
    if not pending:
        return "ALL TABLES MATCH ✓"
    if all(r == RANGE_DIFFERS for r in pending):
        return ("COUNTS MATCH, PK RANGE DIFFERS ✗ (writes may still be running, or the "
                "source and target sort the key differently; once writes stop, run "
                "cdc_consistency_check.py)")
    return "MISMATCH ✗"
