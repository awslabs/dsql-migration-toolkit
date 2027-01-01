# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A page of the tool loads nothing from another site and submits nothing to one.

The second layer behind the code box and the escaped AI replies: markup that a database object,
a log line or a reply still got onto the page cannot send anything out. The policy leaves out
what NiceGUI needs -- its inline scripts, the code it evaluates, the websocket -- and
tests/e2e/test_e2e_smoke.py checks in a browser that no page of the tool breaks it.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route, WebSocketRoute

from dsql_migrator.config import ENV_PREFIX
from dsql_migrator.ui.app import CONTENT_SECURITY_POLICY, ContentSecurityPolicyMiddleware


def _directives() -> dict[str, list[str]]:
    parts = (part.split() for part in CONTENT_SECURITY_POLICY.split(";"))
    return {name: sources for name, *sources in parts}


def test_only_the_tool_itself_is_a_source() -> None:
    directives = _directives()
    assert set(directives) == {"img-src", "media-src", "font-src", "style-src", "form-action"}
    for name, sources in directives.items():
        assert sources[0] == "'self'", name
        assert set(sources[1:]) <= {"data:", "blob:", "'unsafe-inline'"}, name


def test_scripts_and_the_websocket_are_not_restricted() -> None:
    # default-src would restrict both.
    assert not {"default-src", "script-src", "connect-src"} & set(_directives())


def _first_event(kind: str, message: str) -> dict:
    async def page(_request):  # noqa: ANN001, ANN202
        return PlainTextResponse("the tool", headers={"X-Own": "kept"})

    async def socket(websocket) -> None:  # noqa: ANN001
        await websocket.accept()

    app = Starlette(routes=[Route("/", page), WebSocketRoute("/", socket)])
    app.add_middleware(ContentSecurityPolicyMiddleware)
    sent: list[dict] = []

    async def receive() -> dict:
        return {"type": message}

    async def send(event: dict) -> None:
        sent.append(event)

    scope = {"type": kind, "method": "GET", "path": "/", "query_string": b"", "headers": []}
    asyncio.run(app(scope, receive, send))
    return sent[0]


def test_every_http_response_has_the_policy_and_keeps_its_headers() -> None:
    headers = dict(_first_event("http", "http.request")["headers"])
    assert headers[b"content-security-policy"].decode() == CONTENT_SECURITY_POLICY
    assert headers[b"x-own"] == b"kept"


def test_the_websocket_is_passed_through() -> None:
    event = _first_event("websocket", "websocket.connect")
    assert event["type"] == "websocket.accept" and not event.get("headers")


_MAIN = """
import asyncio, json, httpx
from nicegui import core, ui
import dsql_migrator.ui.app as app_module

@ui.page("/broken")
def _broken():
    raise RuntimeError("boom")

app_module.main()  # ui.run returns at once in user simulation

async def policies():
    async with core.app.router.lifespan_context(core.app):
        transport = httpx.ASGITransport(core.app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as http:
            pages = [await http.get(path) for path in ("/", "/nowhere", "/broken")]
            return [[p.status_code, p.headers.get_list("content-security-policy")] for p in pages]

print(json.dumps(asyncio.run(policies())))
"""


def test_the_app_sends_it_with_every_page(tmp_path: Path) -> None:
    # The 500 page is sent outside every middleware that is added to the app, so it had none.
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
    assert json.loads(done.stdout.strip().splitlines()[-1]) == [
        [status, [CONTENT_SECURITY_POLICY]] for status in (200, 404, 500)
    ]
