# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Two apps that a browser opens on localhost do not lose each other's session.

A browser sends its cookies to every port of a host name, and each app signs its session
cookie with its own secret. With one name for all of them, opening a second app, or the tool
that runs on this machine, replaced the cookie of the first: its page came back empty.
"""

from __future__ import annotations

import asyncio
import uuid

import httpx
import pytest
from starlette.applications import Starlette
from starlette.middleware.sessions import SessionMiddleware
from starlette.responses import PlainTextResponse
from starlette.routing import Route

from dsql_migrator.config import ENV_PREFIX, load_config
from dsql_migrator.ui.app import EarlierSessionCookieMiddleware, session_cookie_name


def _name(host: str, secret: str) -> str:
    return session_cookie_name(load_config(env={f"{ENV_PREFIX}APP_HOST": host}), secret)


def _app(secret: str, name: str) -> object:
    """An app that answers with the browser's session ID. It sets it on every visit, as the
    page of the tool does, which sends the cookie again."""

    async def page(request):  # noqa: ANN001, ANN202
        request.session["id"] = request.session.get("id") or uuid.uuid4().hex
        return PlainTextResponse(request.session["id"])

    app = Starlette(routes=[Route("/", page)])
    app.add_middleware(SessionMiddleware, secret_key=secret, session_cookie=name)
    return EarlierSessionCookieMiddleware(app, name)


class _Browser:
    """One cookie jar for every port of localhost."""

    def __init__(self) -> None:
        self.cookies: dict[str, str] = {}

    def open(self, app: object) -> str:
        async def visit() -> httpx.Response:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app),  # type: ignore[arg-type]
                base_url="http://localhost", cookies=self.cookies,
            ) as client:
                return await client.get("/")

        answer = asyncio.run(visit())
        self.cookies.update(answer.cookies)
        return answer.text


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "::1"])
def test_each_app_on_localhost_keeps_its_session(host: str) -> None:
    browser = _Browser()
    first, second = (_app(secret, _name(host, secret)) for secret in ("one" * 9, "two" * 9))
    here = _app("of this run", _name(host, ""))  # the tool on this machine, without a secret
    ids = [browser.open(app) for app in (first, second, here)]
    assert len(set(ids)) == 3
    assert [browser.open(app) for app in (first, second, here)] == ids


def test_the_name_is_the_same_after_a_restart_and_does_not_hold_the_secret() -> None:
    name = _name("127.0.0.1", "a-secret")
    assert name == _name("127.0.0.1", "a-secret")
    assert name.startswith("session_") and "secret" not in name and len(name) == 16


@pytest.mark.parametrize(("host", "secret"), [("0.0.0.0", "a-secret"), ("127.0.0.1", "")])
def test_the_plain_name_stays_behind_a_load_balancer_and_without_a_secret(
    host: str, secret: str
) -> None:
    # Every session of a deployed app is found by that cookie, and its host name is its own.
    assert _name(host, secret) == "session"


def test_a_browser_with_the_cookie_of_an_earlier_version_keeps_its_session() -> None:
    browser = _Browser()
    secret = "a-secret"
    before = browser.open(_app(secret, "session"))
    now = _app(secret, _name("127.0.0.1", secret))
    assert browser.open(now) == before
    # Under its own name from then on: another app on localhost can replace the plain one.
    browser.open(_app("another app", "session"))
    assert browser.open(now) == before


def test_the_cookie_of_another_app_is_not_taken_for_an_earlier_one() -> None:
    browser = _Browser()
    other = browser.open(_app("another app", "session"))
    assert browser.open(_app("a-secret", _name("127.0.0.1", "a-secret"))) != other
