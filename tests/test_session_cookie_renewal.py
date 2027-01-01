# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The browser keeps its session for as long as it comes back within 90 days.

The saved workbench (Evaluation result, schema choices, CDC start point) is found by the id
in the browser's session cookie. The cookie ran out 14 days after the FIRST visit and no
visit renewed it, so a CDC migration waiting for its cut over came back as a blank Connect
screen.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from dsql_migrator.config import ENV_PREFIX

_MAIN = """
import asyncio, json, time, httpx, itsdangerous
from base64 import b64decode
from http.cookies import SimpleCookie
from nicegui import core
import dsql_migrator.ui.app as app_module

app_module.main()  # ui.run returns at once in user simulation

DAY = 24 * 3600
now = [0.0]
itsdangerous.TimestampSigner.get_timestamp = lambda self: int(1_700_000_000 + now[0])

async def visits():
    out, cookie = [], None
    transport = httpx.ASGITransport(core.app)
    async with core.app.router.lifespan_context(core.app):
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as http:
            for day in (0, 13, 27, 116, 207):
                now[0] = day * DAY
                headers = {"cookie": f"session={cookie}"} if cookie else {}
                sent = (await http.get("/", headers=headers)).headers.get("set-cookie")
                http.cookies.clear()
                if sent:
                    morsel = SimpleCookie(sent)["session"]
                    cookie = morsel.value
                    attributes = {k: v for k, v in morsel.items() if v}
                out.append({
                    "day": day,
                    "sent": bool(sent),
                    "id": json.loads(b64decode(cookie.split(".")[0]))["id"],
                    "attributes": attributes,
                })
    return out

print(json.dumps(asyncio.run(visits())))
"""


def test_every_page_load_renews_the_session_cookie(tmp_path: Path) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith((ENV_PREFIX, "AWS_"))}
    env.update(
        {
            "NICEGUI_USER_SIMULATION": "true",
            "AWS_EC2_METADATA_DISABLED": "true",
            "DB_PASSWORD": "",
            f"{ENV_PREFIX}JOB_STATE_PATH": str(tmp_path / "job.sqlite"),
            f"{ENV_PREFIX}SESSION_STATE_PATH": str(tmp_path / "session.sqlite"),
            f"{ENV_PREFIX}UPDATE_CHECK": "false",
            f"{ENV_PREFIX}ACTIVITY_LOG_PATH": str(tmp_path / "activity.log"),
        }
    )
    env.pop("PYTEST_CURRENT_TEST", None)
    done = subprocess.run(
        [sys.executable, "-c", _MAIN], env=env, cwd=tmp_path, capture_output=True, text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    visits = json.loads(done.stdout.strip().splitlines()[-1])

    assert all(visit["sent"] for visit in visits), visits
    # Each visit is within 90 days of the one before it, except the last.
    *kept, late = visits
    assert len({visit["id"] for visit in kept}) == 1, visits
    assert late["id"] != kept[0]["id"], visits
    # Only the lifetime differs from the framework's own cookie.
    assert visits[0]["attributes"] == {
        "path": "/", "max-age": str(90 * 24 * 3600), "httponly": True, "samesite": "lax",
    }
