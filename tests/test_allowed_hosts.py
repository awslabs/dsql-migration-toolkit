# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A tool on this machine only answers to this machine's names (DNS rebinding).

A web page whose DNS name is re-pointed to 127.0.0.1 is, to the browser, the same site as the
tool on that port, so it could read the prefilled Connect form and drive the tool. The Host
header still carries that page's name, which is what the check refuses. A deployment that listens
on every interface is reached under names the tool cannot know -- a load balancer's health check
sends the task's IP address -- and has the load balancer in front, so it gets no check.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route, WebSocketRoute

from dsql_migrator.config import ENV_PREFIX, load_config
from dsql_migrator.ui.app import restrict_allowed_hosts

ROOT = Path(__file__).resolve().parents[1]


def _answers(env: dict[str, str], host: str) -> bool:
    """Whether an app with the check for ``env``'s configuration answers a request for
    ``host``, over HTTP and over the websocket alike."""

    async def page(_request):  # noqa: ANN001, ANN202
        return PlainTextResponse("the tool")

    async def socket(websocket) -> None:  # noqa: ANN001
        await websocket.accept()

    app = Starlette(routes=[Route("/", page), WebSocketRoute("/", socket)])
    config = load_config(env={f"{ENV_PREFIX}{key}": value for key, value in env.items()})
    restrict_allowed_hosts(app, config)

    def first_reply(kind: str, message: str) -> dict:
        sent: list[dict] = []

        async def receive() -> dict:
            return {"type": message}

        async def send(event: dict) -> None:
            sent.append(event)

        scope = {
            "type": kind, "method": "GET", "path": "/", "query_string": b"",
            "headers": [(b"host", host.encode())],
        }
        asyncio.run(app(scope, receive, send))
        return sent[0]

    http = first_reply("http", "http.request")["status"] == 200
    websocket = first_reply("websocket", "websocket.connect")["type"] == "websocket.accept"
    assert http is websocket, (host, http, websocket)
    return http


@pytest.mark.parametrize("app_host", ["", "127.0.0.1", "localhost", "127.0.0.2", "::1"])
def test_a_page_of_another_name_cannot_reach_a_loopback_tool(app_host: str) -> None:
    env = {"APP_HOST": app_host}
    for foreign in ("rebound.example:8080", "192.0.2.7:8080", "localhost.rebound.example"):
        assert not _answers(env, foreign), foreign
    # Any port: an SSM port-forward can open the tool on another local port than its own.
    for own in ("localhost:8080", "localhost:9090", "127.0.0.1:8080", "localhost"):
        assert _answers(env, own), own


@pytest.mark.parametrize(
    ("app_host", "host"), [("127.0.0.2", "127.0.0.2:8080"), ("::1", "[::1]:8080")]
)
def test_the_address_the_tool_was_told_to_listen_on_is_allowed(app_host: str, host: str) -> None:
    assert _answers({"APP_HOST": app_host}, host)


@pytest.mark.parametrize("app_host", ["0.0.0.0", "10.0.1.5", "tool.internal"])
def test_a_deployment_on_the_network_has_no_host_check(app_host: str) -> None:
    # The load balancer's health check sends the task's own IP address as Host.
    for host in ("10.0.1.5:8080", "internal-app-123.us-east-1.elb.amazonaws.com"):
        assert _answers({"APP_HOST": app_host}, host), host


@pytest.mark.parametrize(
    "setting",
    [
        "tool.example.com",
        " other.example.com , Tool.Example.com ",
        "tool.example.com:8443",
        "https://tool.example.com/",
    ],
)
def test_the_setting_adds_the_names_of_a_reverse_proxy(setting: str) -> None:
    env = {"ALLOWED_HOSTS": setting}
    assert _answers(env, "tool.example.com")
    assert _answers(env, "localhost:8080")
    assert not _answers(env, "rebound.example")


@pytest.mark.parametrize("setting", ["*", "*.example.com", "tool.example.com,*"])
def test_the_setting_takes_names_not_a_wildcard(setting: str) -> None:
    # A bare "*" would switch the check off.
    with pytest.raises(ValueError, match=f"{ENV_PREFIX}ALLOWED_HOSTS.*wildcard"):
        load_config(env={f"{ENV_PREFIX}ALLOWED_HOSTS": setting})


def test_the_ec2_hosts_port_forward_url_is_allowed() -> None:
    text = (ROOT / "deploy" / "cloudformation-ec2.yaml").read_text(encoding="utf-8")
    (app_host,) = {
        line.split("=", 1)[1].strip()
        for line in text.splitlines()
        if line.strip().startswith(f"{ENV_PREFIX}APP_HOST=")
    }
    urls = {word.strip('"').rstrip(".,") for word in text.split() if "http://localhost" in word}
    assert urls
    for url in urls:
        assert _answers({"APP_HOST": app_host}, urlsplit(url).netloc), url


_MAIN = """
import asyncio, json, httpx
from nicegui import core
import dsql_migrator.ui.app as app_module

app_module.main()  # ui.run returns at once in user simulation

async def statuses():
    out = {}
    async with core.app.router.lifespan_context(core.app):
        for host in ("rebound.example:8080", "localhost:8080", "127.0.0.1:8080"):
            transport = httpx.ASGITransport(core.app)
            async with httpx.AsyncClient(transport=transport, base_url=f"http://{host}") as http:
                out[host] = (await http.get("/")).status_code
    return out

print(json.dumps(asyncio.run(statuses())))
"""


def test_the_app_starts_with_the_check(tmp_path: Path) -> None:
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
    assert json.loads(done.stdout.strip().splitlines()[-1]) == {
        "rebound.example:8080": 400, "localhost:8080": 200, "127.0.0.1:8080": 200,
    }
