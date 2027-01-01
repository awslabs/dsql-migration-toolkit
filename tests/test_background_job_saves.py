# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A slow or silent Amazon S3 does not hold the page, and loses nothing a restart needs.

The JobManager saves a job under the lock that every status read takes, and the page polls
the status on the UI's event loop. The S3 job store wrote the job there, so each slow PUT
froze the whole app. Now one writer thread writes the newest snapshot of each job, and only
the worker waits for it: when it records CDC's start point, and when the job ends.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dsql_migrator.core import job_store, state_writer
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.job_store import S3JobStore
from dsql_migrator.core.models import Watermark
from dsql_migrator.core.state_writer import StateWriter
from tests.test_job_store import _OWNER_STS, _FakeS3, _job, _S3Error, _store


class _HeldS3(_FakeS3):
    """Every PUT waits until :attr:`gate` is set (S3 that does not answer), then may fail."""

    def __init__(self) -> None:
        super().__init__(buckets=("b",))
        self.gate = threading.Event()
        self.gate.set()
        self.putting = threading.Event()

    def put_object(self, **kwargs):  # noqa: ANN003, ANN201
        self.putting.set()
        self.gate.wait(10)
        return super().put_object(**kwargs)

    def saved(self, job_id: str) -> dict:
        body = self._objects[f"jobs/{job_id}.json"][0]
        return json.loads(json.loads(body)["job"])


def _background(fake: _FakeS3, wait: float = 5.0) -> S3JobStore:
    store = S3JobStore("b", sts_client=_OWNER_STS, s3_client=fake, background=True)
    store.SAVE_WAIT_SECONDS = wait
    return store


def _manager(store: S3JobStore) -> JobManager:
    return JobManager(store=store, stall_timeout_seconds=None)


def _until(condition, seconds: float = 5.0) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.002)


def _watermark() -> Watermark:
    return Watermark(
        snapshot_timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc),
        binlog_file="binlog.000001",
        binlog_position=4,
        table_row_counts={"orders": 7},
    )


@pytest.fixture
def activity(monkeypatch) -> list[dict]:
    seen: list[dict] = []
    monkeypatch.setattr(
        job_store,
        "log_activity",
        lambda _category, action, **kw: seen.append({"action": action, **kw}),
    )
    return seen


def test_a_status_read_does_not_wait_for_a_slow_save() -> None:
    # FAILS WITHOUT THE FIX: the PUT ran under the lock that get_status takes, so the page's
    # poll waited for it.
    fake = _HeldS3()
    manager = _manager(_background(fake))
    fake.gate.clear()
    finish = threading.Event()

    def _work(handle) -> None:  # noqa: ANN001
        for number in range(5):
            handle.update(lambda job, n=number: setattr(job, "chunks", _job(
                "x", "RUNNING", [(f"t{n}", "DONE", 1)]).chunks))
        finish.wait(5)

    started = time.monotonic()
    job_id = manager.submit(_work)  # the page submits a job on the event loop too
    _until(lambda: fake.putting.is_set())
    _until(lambda: [c.chunk_id for c in manager.get_status(job_id).chunks] == ["t4"])
    manager.get_error(job_id)
    assert time.monotonic() - started < 2.0
    assert fake.put_count == 0  # S3 has not answered yet
    finish.set()
    fake.gate.set()
    assert manager.wait(job_id, 5)
    assert fake.saved(job_id)["status"] == "DONE"
    # The one under way, then only the newest: the states between never reach S3.
    assert fake.put_count <= 4


def test_a_save_does_not_wait_while_the_writer_checks_the_bucket() -> None:
    gate, checking = threading.Event(), threading.Event()

    class _SlowCheck(_FakeS3):
        def head_bucket(self, **kwargs):  # noqa: ANN003, ANN201
            checking.set()
            gate.wait(10)
            return super().head_bucket(**kwargs)

    store = _background(_SlowCheck(buckets=("b",)))
    store.save(_job("a", "RUNNING", []), None)
    assert checking.wait(5)
    started = time.monotonic()
    store.save(_job("a", "DONE", []), None)
    assert time.monotonic() - started < 1.0
    gate.set()
    assert store.flush(5)
    assert [p.job.status for p in store.load_all()] == ["DONE"]


def test_the_start_point_is_saved_before_the_load_goes_on() -> None:
    fake = _HeldS3()
    manager = _manager(_background(fake))
    after: list[object] = []
    finish = threading.Event()

    def _work(handle) -> None:  # noqa: ANN001
        assert manager.store.flush(5)
        fake.putting.clear()
        fake.gate.clear()
        handle.update(lambda job: setattr(job, "watermark", _watermark()))
        after.append(fake.saved(handle.job_id)["watermark"])
        finish.wait(5)

    job_id = manager.submit(_work)
    # FAILS WITHOUT THE FIX: only a changed status forced a save, so a start point recorded
    # within 5 s of the last save was not written until a table changed its status.
    assert fake.putting.wait(5)
    time.sleep(0.05)
    assert after == []  # the worker waits...
    assert manager.get_status(job_id).watermark is not None  # ...and no status read does
    fake.gate.set()
    _until(lambda: bool(after))
    assert after[0]["binlog_file"] == "binlog.000001"
    finish.set()
    assert manager.wait(job_id, 5)


def test_a_changed_start_point_is_saved_at_once_and_an_unchanged_one_is_not() -> None:
    fake = _FakeS3(buckets=("b",))
    store = _store(fake, clock=lambda: 0.0)
    job = _job("a", "RUNNING", [("orders", "IN_PROGRESS", 0)])
    store.save(job, None)
    job.watermark = _watermark()
    store.save(job, None)
    assert fake.put_count == 2
    job.chunks[0].rows_loaded = 9
    store.save(job, None)
    assert fake.put_count == 2
    job.watermark = job.watermark.model_copy(update={"cdc_added_tables": {"late": 1}})
    store.save(job, None)
    assert fake.put_count == 3


@pytest.mark.parametrize("end", ["DONE", "FAILED", "CANCELLED"])
def test_the_worker_ends_once_the_jobs_last_state_is_saved(end: str) -> None:
    fake = _HeldS3()
    manager = _manager(_background(fake))
    stop = threading.Event()

    def _work(handle) -> None:  # noqa: ANN001
        assert manager.store.flush(5)
        fake.gate.clear()
        if end == "FAILED":
            raise RuntimeError("source went away")
        if end == "CANCELLED":
            stop.wait(5)

    job_id = manager.submit(_work)
    if end == "CANCELLED":
        assert manager.request_cancel(job_id)
        stop.set()
    _until(lambda: manager.get_status(job_id).status == end)
    assert not manager.wait(job_id, 0.05)
    fake.gate.set()
    assert manager.wait(job_id, 5)
    assert fake.saved(job_id)["status"] == end


def test_a_silent_s3_is_said_once_and_the_state_is_saved_when_it_answers(
    monkeypatch, activity
) -> None:
    monkeypatch.setattr(state_writer, "_FIRST_RETRY_SECONDS", 0.05)
    fake = _HeldS3()
    manager = _manager(_background(fake, wait=0.1))

    def _work(handle) -> None:  # noqa: ANN001
        assert manager.store.flush(5)
        fake.gate.clear()
        handle.update(lambda job: setattr(job, "watermark", _watermark()))

    job_id = manager.submit(_work)
    assert manager.wait(job_id, 5)  # two waits ended without S3: the load was not held
    assert manager.get_status(job_id).status == "DONE"
    (event,) = activity
    assert event["action"] == "Job state is not saved yet"
    assert event["status"].value == "warning"
    assert "Amazon S3 does not answer" in event["detail"]
    assert "Do not restart or update the app" in event["detail"]
    fake.gate.set()
    _until(lambda: len(activity) == 2)
    assert activity[1]["action"] == "Job state is saved"
    # Restarted now, the app knows the start point and how the run ended.
    (kept,) = _store(fake).load_all()
    assert kept.job.status == "DONE" and kept.job.watermark == _watermark()


def test_a_save_that_s3_failed_is_tried_again_without_another_save(
    monkeypatch, activity
) -> None:
    monkeypatch.setattr(state_writer, "_FIRST_RETRY_SECONDS", 0.05)
    fake = _FakeS3(buckets=("b",), put_error=RuntimeError("SlowDown: reduce your request rate"))
    store = _background(fake, wait=0.1)
    store.save(_job("a", "DONE", []), None)
    store.wait_saved("a")
    assert "The save to Amazon S3 failed (RuntimeError: SlowDown" in activity[0]["detail"]
    fake._put_error = None
    assert store.flush(5)
    assert [p.job.status for p in _store(fake).load_all()] == ["DONE"]


def test_a_bucket_already_refused_does_not_hold_the_worker(monkeypatch, activity) -> None:
    # The refusal is above every screen and in the activity log; the load only looked stuck.
    monkeypatch.setattr(S3JobStore, "REFUSED_WAIT_SECONDS", 0.1)
    refused = [True]

    class _Refused(_FakeS3):
        def head_bucket(self, **kwargs):  # noqa: ANN003, ANN201
            if refused[0]:
                raise _S3Error("403", "Forbidden")
            return super().head_bucket(**kwargs)

    fake = _Refused(buckets=("b",))
    store = _background(fake, wait=4.0)
    assert store.load_all() == []  # the restore at startup meets the refusal
    assert store.bucket_refusal
    manager = _manager(store)
    after: list[float] = []

    def _work(handle) -> None:  # noqa: ANN001
        handle.update(lambda job: setattr(job, "watermark", _watermark()))
        after.append(time.monotonic() - started)

    started = time.monotonic()
    job_id = manager.submit(_work)
    assert manager.wait(job_id, 10)
    assert after[0] < 2.0 and time.monotonic() - started < 3.0
    assert [event["action"] for event in activity] == ["Job state is not saved: S3 bucket refused"]
    # Each wait still tries the bucket once more, so one repaired meanwhile is used at once.
    refused[0] = False
    store.wait_saved(job_id)
    _until(lambda: list(fake._objects) == [f"jobs/{job_id}.json"])
    assert store.bucket_refusal is None


def test_a_session_save_that_s3_failed_is_tried_again_too(monkeypatch) -> None:
    from dsql_migrator.core.session_state_store import S3SessionStateStore, SessionSnapshot

    monkeypatch.setattr(state_writer, "_FIRST_RETRY_SECONDS", 0.05)
    fake = _FakeS3(buckets=("b",), put_error=RuntimeError("SlowDown"))
    store = S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake, background=True)
    store.save(SessionSnapshot(session_id="s1"))
    assert store.flush(0.05) is False
    fake._put_error = None
    assert store.flush(5) and list(fake._objects) == ["sessions/s1.json"]


def _sessions(fake: _FakeS3):  # noqa: ANN202
    from dsql_migrator.core.session_state_store import S3SessionStateStore

    return S3SessionStateStore("b", sts_client=_OWNER_STS, s3_client=fake, background=True)


def test_start_over_does_not_wait_for_a_silent_s3() -> None:
    # It waited up to 30 s for the save under way, and as long again for the DELETE, on the
    # UI's event loop: every page of the app stood still.
    from dsql_migrator.core.session_state_store import SessionSnapshot

    fake = _HeldS3()
    store = _sessions(fake)
    fake.gate.clear()
    store.save(SessionSnapshot(session_id="s1", generated_node_ids=["table:a"]))
    assert fake.putting.wait(5)
    threading.Timer(3.0, fake.gate.set).start()
    started = time.monotonic()
    store.delete("s1")
    assert time.monotonic() - started < 1.0
    assert store.load("s1") is None  # a page that reloads now does not get it back
    fake.gate.set()
    assert store.flush(5) and fake._objects == {}  # the DELETE came after the save
    assert store.load("s1") is None


def test_a_delete_that_s3_failed_is_tried_again(monkeypatch) -> None:
    from dsql_migrator.core.session_state_store import SessionSnapshot

    monkeypatch.setattr(state_writer, "_FIRST_RETRY_SECONDS", 0.05)
    fails = [True]

    class _FailingDelete(_FakeS3):
        def delete_object(self, **kwargs):  # noqa: ANN003, ANN201
            if fails[0]:
                raise RuntimeError("SlowDown")
            return super().delete_object(**kwargs)

    fake = _FailingDelete(buckets=("b",))
    store = _sessions(fake)
    store.save(SessionSnapshot(session_id="s1"))
    assert store.flush(5)
    store.delete("s1")
    assert store.flush(0.05) is False and store.load("s1") is None
    fails[0] = False
    assert store.flush(5) and fake._objects == {}
    # What the session saves after the Start over replaces the delete.
    store.delete("s1")
    store.save(SessionSnapshot(session_id="s1", generated_node_ids=["table:b"]))
    assert store.flush(5) and store.load("s1").generated_node_ids == ["table:b"]


def test_a_delete_in_a_bucket_that_is_gone_is_done() -> None:
    fake = _FakeS3(buckets=("b",))
    store = _sessions(fake)
    fake.delete_object = lambda **_k: (_ for _ in ()).throw(_S3Error("NoSuchBucket", "gone"))
    store.delete("s1")
    assert store.flush(5)


@pytest.mark.parametrize("kind", ["job", "session"])
def test_the_exit_log_names_what_is_lost_without_the_time_left_to_its_store(
    kind: str, caplog
) -> None:
    # The stores share one limit, so the second one logged "not uploaded within 0.0s", and
    # the first one an unrounded float.
    from dsql_migrator.core.session_state_store import SessionSnapshot

    fake = _HeldS3()
    fake.gate.clear()
    if kind == "job":
        store = _background(fake)
        store.save(_job("lost", "DONE", []), None)
    else:
        store = _sessions(fake)
        store.save(SessionSnapshot(session_id="lost"))
    assert store.flush(0.0123) is False
    (record,) = [r for r in caplog.records if "not uploaded" in r.getMessage()]
    assert "lost" in record.getMessage() and "0.0" not in record.getMessage()
    fake.gate.set()
    assert store.flush(5)


def test_a_reaped_job_is_saved_before_the_watchdog_goes_on() -> None:
    fake = _HeldS3()
    now = [0.0]
    manager = JobManager(
        store=_background(fake), stall_timeout_seconds=10.0, clock=lambda: now[0]
    )
    wedged = threading.Event()
    job_id = manager.submit(lambda _handle: wedged.wait(5))
    _until(lambda: manager.get_status(job_id).status == "RUNNING")
    now[0] = 11.0
    assert manager.reap_stalled_jobs() == [job_id]
    assert fake.saved(job_id)["status"] == "FAILED"
    wedged.set()
    manager.shutdown()


def test_the_listing_the_prune_and_the_delete_wait_for_the_writer() -> None:
    fake = _HeldS3()
    store = _background(fake)

    def _later() -> None:
        assert fake.putting.wait(5)
        time.sleep(0.05)
        fake.gate.set()

    def _hold() -> None:
        fake.putting.clear()
        fake.gate.clear()
        threading.Thread(target=_later, daemon=True).start()

    _hold()
    store.save(_job("a", "DONE", []), None)
    assert [p.job.job_id for p in store.load_all()] == ["a"]
    _hold()
    store.save(_job("b", "DONE", []), None)
    assert store.prune_terminal(1) == ["a"]
    _hold()
    store.save(_job("b", "FAILED", []), None)
    assert fake.putting.wait(5)
    store.save(_job("b", "DONE", []), None)
    store.delete("b")
    assert store.flush(5) and fake._objects == {}  # no late upload brings it back


# ---------------------------------------------------------------------------
# the writer
# ---------------------------------------------------------------------------


def test_a_wait_covers_what_came_before_it_not_what_comes_meanwhile() -> None:
    writing, gate = threading.Event(), threading.Semaphore(0)
    written: list[int] = []

    def _write(_key: str, value: int) -> None:
        writing.set()
        gate.acquire(timeout=5)
        written.append(value)

    writer: StateWriter[int] = StateWriter(_write, name="test-writer")
    writer.put("a", 1)
    assert writing.wait(5)
    left: list[list[str]] = []
    waiter = threading.Thread(target=lambda: left.append(writer.wait(5)))
    waiter.start()
    time.sleep(0.05)
    writer.put("a", 2)  # a load that still runs goes on saving
    gate.release()
    waiter.join(5)
    assert left == [[]] and written == [1]
    assert writer.wait(0.02) == ["a"]
    gate.release()
    assert writer.wait(5) == [] and written == [1, 2]


def test_a_failed_value_gives_way_to_a_newer_one_and_a_wait_tries_it_at_once() -> None:
    written: list[tuple[str, int]] = []
    fails = [True]

    def _write(key: str, value: int) -> bool:
        if fails[0]:
            return False
        written.append((key, value))
        return True

    writer: StateWriter[int] = StateWriter(_write, name="test-writer")
    writer.put("a", 1)
    _until(lambda: writer._pause > 0)  # noqa: SLF001 - waits for its next try, 5 s away
    writer.put("a", 2)
    writer.put("b", 3)
    fails[0] = False
    started = time.monotonic()
    assert writer.wait(4) == []
    assert time.monotonic() - started < 2.0
    assert sorted(written) == [("a", 2), ("b", 3)]


def test_a_discarded_value_is_not_tried_again_when_its_write_fails_later() -> None:
    # Start over deletes the state: the write under way when it did must not bring it back.
    writing, gate = threading.Event(), threading.Event()
    calls: list[tuple[str, int]] = []

    def _write(key: str, value: int) -> bool:
        calls.append((key, value))
        writing.set()
        return gate.wait(5) and value != 1  # the write of 1 fails, once S3 answers

    writer: StateWriter[int] = StateWriter(_write, name="test-writer")
    writer.put("a", 1)
    assert writing.wait(5)
    writer.discard("a", timeout=0.05)
    assert writer.unwritten("a") is None  # a page that reloads now does not get it back either
    gate.set()
    assert writer.wait(5) == [] and calls == [("a", 1)]


def test_a_value_put_after_a_discard_is_written_whatever_the_dropped_write_does() -> None:
    writing, gate = threading.Event(), threading.Event()
    calls: list[tuple[str, int]] = []

    def _write(key: str, value: int) -> bool:
        calls.append((key, value))
        writing.set()
        return gate.wait(5) and value != 1

    writer: StateWriter[int] = StateWriter(_write, name="test-writer")
    writer.put("a", 1)
    assert writing.wait(5)
    writer.discard("a", timeout=0.05)
    writer.put("a", 2)
    assert writer.unwritten("a") == 2
    gate.set()
    _until(lambda: writer._pause > 0)  # noqa: SLF001 - the write of 1 failed
    assert writer.wait(5) == [] and calls == [("a", 1), ("a", 2)]
    # Only that write was dropped: a later one that fails is tried again.
    writer.put("a", 1)
    _until(lambda: len(calls) == 3 and writer._pause > 0)  # noqa: SLF001
    assert writer.unwritten("a") == 1


# ---------------------------------------------------------------------------
# the client, and the app's exit
# ---------------------------------------------------------------------------


def test_the_state_stores_s3_client_gives_up_soon(monkeypatch) -> None:
    from dsql_migrator.core import aws_session
    from dsql_migrator.core.session_state_store import S3SessionStateStore

    built: list[dict] = []

    class _Session:
        def client(self, name: str, **kwargs):  # noqa: ANN003, ANN201
            built.append({"name": name, **kwargs})
            return object()

    monkeypatch.setattr(aws_session, "build_session", lambda _profile: _Session())
    for store in (
        S3JobStore("b", region="eu-west-1", sts_client=_OWNER_STS),
        S3SessionStateStore("b", region="eu-west-1", sts_client=_OWNER_STS),
    ):
        store._s3()  # noqa: SLF001
        made = built.pop()
        assert (made["name"], made["region_name"]) == ("s3", "eu-west-1")
        # botocore's defaults: 60 s to connect to each address, 60 s for an answer.
        assert made["config"].connect_timeout <= 5 and made["config"].read_timeout <= 10
        assert made["config"].retries["total_max_attempts"] <= 3


_EXIT = """
import asyncio, json, time
from nicegui import core
from dsql_migrator.core.job_store import S3JobStore
from dsql_migrator.core.session_state_store import S3SessionStateStore, SessionSnapshot
import dsql_migrator.ui.app as app_module

written = []

def upload(self, *snapshot):
    time.sleep(0.4)  # a slow S3
    written.append(type(self).__name__ + ":" + str(getattr(snapshot[-1], "status", "")))
    return True

S3JobStore._upload = S3SessionStateStore._upload = upload
S3JobStore.load_all = lambda self: []
S3JobStore.prune_terminal = S3SessionStateStore.prune = lambda self, keep: []
app_module.main()  # ui.run returns at once in user simulation

async def run():
    async with core.app.router.lifespan_context(core.app):
        job_id = app_module.JOB_MANAGER.submit(lambda handle: None)
        while app_module.JOB_MANAGER.get_status(job_id).status != "DONE":
            await asyncio.sleep(0.01)
        app_module.SESSION_STATE_STORE.save(SessionSnapshot(session_id="s1"))
        before = list(written)
    return before, list(written)

print(json.dumps(asyncio.run(run())))
"""


def test_the_apps_shutdown_writes_the_last_job_and_session_state(tmp_path: Path) -> None:
    env = {k: v for k, v in os.environ.items() if k != "PYTEST_CURRENT_TEST"}
    env = {k: v for k, v in env.items() if not k.startswith(("AWS_", "DSQL_MIGRATOR_"))}
    env.update(
        NICEGUI_USER_SIMULATION="true",
        DSQL_MIGRATOR_JOB_STATE_BUCKET="b",
        DSQL_MIGRATOR_SESSION_STATE_BUCKET="b",
        DSQL_MIGRATOR_UPDATE_CHECK="false",
        DSQL_MIGRATOR_ACTIVITY_LOG_PATH=str(tmp_path / "activity.log"),
        DSQL_MIGRATOR_STORAGE_SECRET="exit-test-secret",
        DB_PASSWORD="",
    )
    out = subprocess.run(
        [sys.executable, "-c", _EXIT],
        env=env, cwd=tmp_path, capture_output=True, text=True, timeout=240, check=False,
    )
    assert out.returncode == 0, out.stderr[-4000:]
    before, after = json.loads(out.stdout.strip().splitlines()[-1])
    assert "S3JobStore:DONE" not in before  # saved behind the page...
    # ...and in S3 when the shutdown handlers return.
    assert {"S3JobStore:DONE", "S3SessionStateStore:"} <= set(after)


def test_the_exit_flush_shares_one_time_limit(monkeypatch) -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui import app as app_module

    limits: list[float] = []

    def _flush(timeout: float) -> bool:
        limits.append(timeout)
        time.sleep(0.05)
        return False

    monkeypatch.setattr(
        app_module, "JOB_MANAGER", SimpleNamespace(store=SimpleNamespace(flush=_flush))
    )
    monkeypatch.setattr(app_module, "SESSION_STATE_STORE", SimpleNamespace(flush=_flush))
    app_module._flush_state_stores(10.0)
    assert len(limits) == 2 and limits[1] <= 9.96
    # Stores in SQLite have nothing to flush.
    monkeypatch.setattr(app_module, "JOB_MANAGER", SimpleNamespace(store=object()))
    monkeypatch.setattr(app_module, "SESSION_STATE_STORE", None)
    app_module._flush_state_stores(10.0)
    assert len(limits) == 2
