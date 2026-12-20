# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""H1: the harness helpers in scripts/_common.py.

``wait_for_job``: ``run_pg_cdc_e2e.py`` stopped polling its in-process Full Load at
``--timeout``, then read a job still RUNNING, failed on "no watermark captured" and
killed the load by exiting. Past the deadline it now logs once and keeps waiting.

``count_result`` / ``compare_verdict``: ``compare_rows.py`` called a table whose counts
agree but whose PK range moved (usual while writes run) ``DIFFER (Δ=+0)``. It is now
``COUNT MATCH (range moving)``: still not a match (the exit code and ``--watch`` are
unchanged), but no longer read as lost rows.

Nothing here connects anywhere: the helpers take a job manager double, a fake clock
and plain values, and the scripts are only parsed.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path
from types import SimpleNamespace

_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(_SCRIPTS))

import _common as c  # noqa: E402


class _Jobs:
    """A JobManager double: ``get_status`` walks *statuses*, then repeats the last."""

    def __init__(self, *statuses: str) -> None:
        self._statuses = list(statuses)
        self.polls = 0

    def get_status(self, job_id: str):
        assert job_id == "j1"
        self.polls += 1
        status = self._statuses.pop(0) if len(self._statuses) > 1 else self._statuses[0]
        return SimpleNamespace(status=status)


class _Clock:
    """A clock that moves only when the helper sleeps."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _wait(jobs, clock, logs, **kw):
    kw.setdefault("timeout", 0)
    kw.setdefault("poll", 5)
    kw.setdefault("label", "Full Load")
    return c.wait_for_job(jobs, "j1", log_fn=logs.append, clock=clock, sleep=clock.sleep, **kw)


# --------------------------------------------------------------------------- #
# wait_for_job
# --------------------------------------------------------------------------- #


def test_a_job_still_running_at_the_deadline_is_waited_for_and_said_once():
    # FAILS WITHOUT THE FIX: the old loop returned the RUNNING job at the deadline.
    jobs, clock, logs = _Jobs("RUNNING", "RUNNING", "DONE"), _Clock(), []
    job = _wait(jobs, clock, logs, timeout=0)
    assert job.status == "DONE"
    assert jobs.polls == 3
    assert logs == [
        "Full Load still RUNNING after 0s (--timeout); waiting for it to end -- "
        "Ctrl-C stops the harness."
    ]


def test_long_past_the_deadline_it_still_says_it_only_once():
    jobs = _Jobs(*(["RUNNING"] * 8), "DONE")
    clock, logs = _Clock(), []
    job = _wait(jobs, clock, logs, timeout=10, poll=5)
    assert job.status == "DONE"
    assert clock.sleeps == [5] * 8
    assert len(logs) == 1 and "after 10s (--timeout)" in logs[0]


def test_nothing_is_said_before_the_deadline():
    jobs, clock, logs = _Jobs("PENDING", "RUNNING", "RUNNING", "DONE"), _Clock(), []
    assert _wait(jobs, clock, logs, timeout=3600).status == "DONE"
    assert logs == []


def test_an_ended_job_is_returned_without_a_wait():
    for status in ("FAILED", "CANCELLED", "DONE"):
        jobs, clock, logs = _Jobs(status), _Clock(), []
        assert _wait(jobs, clock, logs, timeout=0).status == status
        assert (jobs.polls, clock.sleeps, logs) == (1, [], [])


def test_the_log_names_the_option_that_set_the_threshold():
    jobs, clock, logs = _Jobs("RUNNING", "FAILED"), _Clock(), []
    job = _wait(jobs, clock, logs, timeout=0, poll=10, label="deploy-infra",
                option="--infra-timeout")
    assert job.status == "FAILED"
    assert clock.sleeps == [10]
    assert logs == [
        "deploy-infra still RUNNING after 0s (--infra-timeout); waiting for it to end -- "
        "Ctrl-C stops the harness."
    ]


# --------------------------------------------------------------------------- #
# count_result / compare_verdict
# --------------------------------------------------------------------------- #


def test_count_result_counts_that_differ():
    assert c.count_result(12, 10, (1, 12), (1, 10)) == ("DIFFER (Δ=+2)", False)
    assert c.count_result(10, 12, (1, 10), (1, 10)) == ("DIFFER (Δ=-2)", False)


def test_count_result_equal_counts_with_a_moved_range():
    # FAILS WITHOUT THE FIX: compare_rows printed "DIFFER (Δ=+0)" here.
    assert c.count_result(10, 10, (3, 12), (1, 10)) == ("COUNT MATCH (range moving)", False)
    assert c.count_result(10, 10, (1, 11), (1, 10)) == ("COUNT MATCH (range moving)", False)


def test_count_result_match():
    assert c.count_result(10, 10, (1, 10), (1, 10)) == ("MATCH", True)
    # No single-column PK (composite or none): no range on either side, counts decide.
    assert c.count_result(7, 7, (None, None), (None, None)) == ("MATCH", True)
    assert c.count_result(0, 0, (None, None), (None, None)) == ("MATCH", True)


def test_compare_verdict():
    moving = "COUNT MATCH (range moving)"
    assert c.compare_verdict(["MATCH", "MATCH"]) == "ALL TABLES MATCH ✓"
    assert c.compare_verdict(["MATCH", moving, moving]) == (
        "COUNTS MATCH, PK RANGE STILL MOVING ✗ "
        "(writes still running? check again once they stop)")
    for other in ("DIFFER (Δ=+1)", "TARGET MISSING", "SOURCE MISSING"):
        assert c.compare_verdict([moving, other]) == "MISMATCH ✗"


# --------------------------------------------------------------------------- #
# The scripts use them (parsed, never run)
# --------------------------------------------------------------------------- #


def _functions(path: Path) -> dict[str, ast.FunctionDef]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return {n.name: n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}


def _calls(node: ast.AST, name: str) -> list[ast.Call]:
    return [n for n in ast.walk(node) if isinstance(n, ast.Call)
            and getattr(n.func, "id", getattr(n.func, "attr", None)) == name]


def test_the_pg_cdc_harness_waits_for_its_jobs_to_end():
    path = _SCRIPTS / "run_pg_cdc_e2e.py"
    text = path.read_text(encoding="utf-8")
    funcs = _functions(path)
    for name in ("stage_full_load", "_run_cdc_job"):
        src = ast.get_source_segment(text, funcs[name])
        assert len(_calls(funcs[name], "wait_for_job")) == 1, name
        assert "while time.time() < deadline" not in src, name
    # Every CDC job names the option behind its threshold, and that option exists.
    options = {a.value for call in _calls(ast.parse(text), "add_argument")
               for a in call.args if isinstance(a, ast.Constant)}
    runs = _calls(ast.parse(text), "_run_cdc_job")
    assert len(runs) == 3
    for call in runs:
        option = {k.arg: k.value for k in call.keywords}["option"]
        assert isinstance(option, ast.Constant) and option.value in options


def test_compare_rows_uses_the_shared_result_and_verdict():
    funcs = _functions(_SCRIPTS / "compare_rows.py")
    assert len(_calls(funcs["compare_once"], "count_result")) == 1
    assert len(_calls(funcs["compare_once"], "compare_verdict")) == 1


def test_the_helpers_stay_dependency_free():
    # scripts/_common.py must import from a bare checkout (module docstring).
    tree = ast.parse((_SCRIPTS / "_common.py").read_text(encoding="utf-8"))
    imported = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import)
                for a in n.names}
    imported |= {(n.module or "").split(".")[0] for n in ast.walk(tree)
                 if isinstance(n, ast.ImportFrom)}
    assert imported <= {"__future__", "datetime", "re", "time"}
