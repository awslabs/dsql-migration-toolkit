# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Drives the real ``/`` page through NiceGUI for tests/test_g145_health_check_sessions.py.

Run as a script in its own interpreter (``main()`` changes process-wide state): it registers
the app's real page in NiceGUI's in-process user simulation (no server, no socket), then

1. sends N cookie-less GETs of ``/`` -- each from a fresh HTTP client, like the load
   balancer's health check -- and reads the per-session store sizes;
2. prunes every client that never connected, as NiceGUI's prune timer does after 60 s;
3. opens ``/`` in one simulated browser (``nicegui.testing.User``: the GET and the
   websocket handshake) and reads whether the app is shown and the store sizes;
4. saves a session for that browser, empties every store as a restart does, and opens ``/``
   in the browser again: the page should bring the saved session back;
5. opens ``/`` again with a source password in the session, and reads every element that the
   page sends to the browser: no password may be in one;
6. with ``--broken``, replaces ``build_page`` with one that raises -- with ``--broken-late``,
   after it drew the whole page -- and opens ``/`` in a simulated browser, which should see
   the error notice.

Every AWS request is refused, and all state goes to the directory given as the first
argument. Prints one JSON object.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

WORK, N, BROKEN_LATE = sys.argv[1], int(sys.argv[2]), "--broken-late" in sys.argv[3:]
BROKEN = BROKEN_LATE or "--broken" in sys.argv[3:]
os.environ.update(
    {
        "NICEGUI_USER_SIMULATION": "true",
        # As the container sets it: the load balancer's health check names the task's address.
        "DSQL_MIGRATOR_APP_HOST": "0.0.0.0",
        "DSQL_MIGRATOR_JOB_STATE_PATH": f"{WORK}/job_state.sqlite",
        "DSQL_MIGRATOR_SESSION_STATE_PATH": f"{WORK}/session_state.sqlite",
        "DSQL_MIGRATOR_ACTIVITY_LOG_PATH": f"{WORK}/activity.log",
        "DSQL_MIGRATOR_STORAGE_SECRET": "g145-test-secret",
        "DSQL_MIGRATOR_UPDATE_CHECK": "false",
        "DB_PASSWORD": "Dummy-Env-Password",
        "AWS_EC2_METADATA_DISABLED": "true",
    }
)
for key in ("DSQL_MIGRATOR_JOB_STATE_BUCKET", "DSQL_MIGRATOR_SESSION_STATE_BUCKET"):
    os.environ.pop(key, None)

import botocore.httpsession  # noqa: E402

REFUSED: list[str] = []


def _refuse(self, request, *_a, **_k):  # noqa: ANN001
    REFUSED.append(str(getattr(request, "url", "?")))
    raise RuntimeError("AWS request refused by the test harness")


botocore.httpsession.URLLib3Session.send = _refuse

import httpx  # noqa: E402
from nicegui import Client, core  # noqa: E402
from nicegui.testing.user import User  # noqa: E402

import dsql_migrator.ui.app as app_module  # noqa: E402

STORES = (
    "SESSION_STORE",
    "EVALUATION_STORE",
    "SCHEMA_CONVERSION_STORE",
    "DATA_MIGRATION_STORE",
    "VALIDATION_STORE",
    "PLAYGROUND_STORE",
)


def _sessions() -> dict[str, int]:
    return {
        name: sum(len(v) for v in vars(getattr(app_module, name)).values() if isinstance(v, dict))
        for name in STORES
    }


def _client() -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(core.app), base_url="http://test")


async def _sees(user: User, text: str) -> bool:
    try:
        await user.should_see(text)
        return True
    except AssertionError:
        return False


async def _source_after_restart(user: User) -> "str | None":
    """The source host of the browser's session after a save, a restart and a page load."""
    from dsql_migrator.core.session_state_store import SessionSnapshot

    (session_id,) = app_module.SESSION_STORE._states
    app_module.SESSION_STATE_STORE.save(
        SessionSnapshot(
            session_id=session_id, source_type="mysql", source_host="saved.example",
            source_port=3306, source_database="shop", source_username="app",
        )
    )
    for name in STORES[:-1]:  # the last one holds nothing that is saved
        getattr(app_module, name).clear(session_id)
    await user.open("/")
    await asyncio.sleep(0.5)
    config = app_module.SESSION_STORE.get_or_create(session_id).source_config
    return config and config.host


async def _passwords_sent(user: User) -> dict:
    """Whether a password is in what the page sends, for each way the session got one."""
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core.models import SourceConnectionConfig

    (session_id,) = app_module.SESSION_STORE._states
    state = app_module.SESSION_STORE.get_or_create(session_id)
    sent = {}
    for case, typed, passed in (
        ("typed, test passed", True, True),
        ("typed, test failed", True, False),
        ("secret, test passed", False, True),
        ("secret, test failed", False, False),
    ):
        config = SourceConnectionConfig(host="db.example", port=3306, username="app")
        state.set_source(
            config,
            SecretValue("Dummy-Session-Password"),
            secret_id=None if typed or not passed else "my-secret",
            password_typed=typed,
        )
        state.set_source_verified(passed)
        state.set_active_view("connect")
        before = set(Client.instances)
        await user.open("/")
        await asyncio.sleep(0.5)
        elements = [
            json.dumps(element._to_dict(), default=str)
            for client_id, client in Client.instances.items() if client_id not in before
            for element in client.elements.values()
        ]
        sent[case] = {
            "form": any('"label": "Password"' in element for element in elements),
            "hint": any("A password is already set" in element for element in elements),
            "password": any("Dummy-" in element for element in elements),
        }
    return sent


async def run() -> dict:
    result: dict = {}
    if BROKEN:
        real_build = app_module.build_page

        def _raise(*args, **kwargs) -> None:
            if BROKEN_LATE:
                real_build(*args, **kwargs)
            raise RuntimeError("simulated build failure")

        app_module.build_page = _raise
    app_module.main()  # registers "/"; ui.run returns at once in user simulation
    async with core.app.router.lifespan_context(core.app):
        statuses = []
        for _ in range(N):
            async with _client() as http:
                statuses.append((await http.get("/")).status_code)
        await asyncio.sleep(0.3)
        result["statuses"] = sorted(set(statuses))
        result["after_gets"] = _sessions()
        Client.prune_instances(client_age_threshold=0)
        await asyncio.sleep(0.3)
        result["after_prune"] = _sessions()
        result["clients_after_prune"] = len(Client.instances)
        async with _client() as http:
            user = User(http)
            await user.open("/")
            await asyncio.sleep(0.5)
            result["browser_sees_app"] = await _sees(user, "Aurora DSQL Migration Toolkit")
            result["browser_sees_failure"] = await _sees(user, "The page could not be built")
            result["after_browser"] = _sessions()
            if not BROKEN:
                result["source_after_restart"] = await _source_after_restart(user)
                result["passwords_sent"] = await _passwords_sent(user)
    result["aws_refused"] = REFUSED
    return result


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run())))
