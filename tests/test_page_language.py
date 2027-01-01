# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The page says that it is in English: ``<html lang="en-US">``.

A screen reader picks its voice by it, and a browser its translation offer and its default
fonts. NiceGUI writes it only for an app that sets a language (since 3.14.0).
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

from dsql_migrator.config import ENV_PREFIX

_MAIN = """
import asyncio, httpx
from nicegui import core
import dsql_migrator.ui.app as app_module

app_module.main()  # ui.run returns at once in user simulation

async def page():
    async with core.app.router.lifespan_context(core.app):
        transport = httpx.ASGITransport(core.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as http:
            return (await http.get("/")).text

print(asyncio.run(page()))
"""


def test_the_page_declares_english(tmp_path: Path) -> None:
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
    (tag,) = re.findall(r"<html[^>]*>", done.stdout)
    assert 'lang="en-US"' in tag
