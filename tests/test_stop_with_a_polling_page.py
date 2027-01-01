# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The app stops in time while a page polls.

Where a proxy blocks WebSocket the page falls back to HTTP polling, and one request is then
always open. ECS kills a task 30 s after the stop signal, and the last saves of the session
and job state run after the server has let go of its requests.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from dsql_migrator.config import ENV_PREFIX

_MAIN = """
from nicegui import app
import dsql_migrator.ui.app as app_module

app.on_shutdown(lambda: print("shutdown hook ran", flush=True))
app_module.main()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_the_app_stops_in_time_while_a_page_polls(tmp_path: Path) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith((ENV_PREFIX, "AWS_", "NICEGUI_", "PYTEST_"))
    }
    env.update(
        {
            "AWS_EC2_METADATA_DISABLED": "true",
            "DB_PASSWORD": "",
            f"{ENV_PREFIX}APP_HOST": "127.0.0.1",
            f"{ENV_PREFIX}APP_PORT": str(port),
            f"{ENV_PREFIX}JOB_STATE_BUCKET": "",
            f"{ENV_PREFIX}SESSION_STATE_BUCKET": "",
            f"{ENV_PREFIX}JOB_STATE_PATH": str(tmp_path / "job.sqlite"),
            f"{ENV_PREFIX}SESSION_STATE_PATH": str(tmp_path / "session.sqlite"),
            f"{ENV_PREFIX}UPDATE_CHECK": "false",
            f"{ENV_PREFIX}ACTIVITY_LOG_PATH": str(tmp_path / "activity.log"),
        }
    )
    poll_url = f"http://127.0.0.1:{port}/_nicegui_ws/socket.io/?EIO=4&transport=polling"
    server = subprocess.Popen(
        [sys.executable, "-c", _MAIN], env=env, cwd=tmp_path, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                with urllib.request.urlopen(poll_url, timeout=5) as answer:
                    sid = json.loads(answer.read().decode()[1:])["sid"]
                break
            except (urllib.error.URLError, ConnectionError):
                assert server.poll() is None and time.monotonic() < deadline, "did not start"
                time.sleep(0.2)

        answered = threading.Event()

        def poll() -> None:
            try:
                urllib.request.urlopen(f"{poll_url}&sid={sid}", timeout=60).read()
            except OSError:
                pass
            answered.set()

        threading.Thread(target=poll, daemon=True).start()
        assert not answered.wait(1.0), "the poll must be open when the signal comes"
        server.send_signal(signal.SIGTERM)
        out, _ = server.communicate(timeout=15)
    finally:
        if server.poll() is None:
            server.kill()
            server.communicate()
    assert "shutdown hook ran" in out
