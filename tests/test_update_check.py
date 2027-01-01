# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The daily read of the latest release, and the line in the sidebar. No test opens a socket."""

from __future__ import annotations

import io
import json
import logging
import urllib.request
from pathlib import Path

import pytest

from dsql_migrator.config import load_config
from dsql_migrator.core import update_check


@pytest.fixture(autouse=True)
def nothing_read(monkeypatch):
    monkeypatch.setattr(update_check, "_latest", None)
    monkeypatch.setattr(update_check, "_started", False)


def _answer(monkeypatch, body) -> list:
    asked: list = []

    def _open(request):
        asked.append(request)
        if isinstance(body, Exception):
            raise body
        return io.BytesIO(body if isinstance(body, bytes) else json.dumps(body).encode())

    monkeypatch.setattr(update_check, "_open", _open)
    return asked


def test_a_newer_release_is_found_by_number(monkeypatch) -> None:
    asked = _answer(monkeypatch, {"tag_name": "v0.1.1000", "body": "notes"})
    assert update_check.newer_version("0.1.999") is None  # nothing read yet
    assert update_check.read_latest_release()
    assert update_check.newer_version("0.1.999") == "0.1.1000"
    assert update_check.newer_version("0.1.1000") is None
    assert update_check.newer_version("0.2.0") is None
    assert update_check.newer_version("0.0.0+dev") is None
    (request,) = asked
    assert request.full_url == (
        "https://api.github.com/repos/awslabs/dsql-migration-toolkit/releases/latest"
    )
    # Anonymous, and nothing about this deployment is sent.
    assert dict(request.header_items()) == {
        "User-agent": "dsql-migration-toolkit", "Accept": "application/vnd.github+json",
    }
    assert request.data is None


@pytest.mark.parametrize(
    "body",
    [
        {"tag_name": "v9.9"}, {"tag_name": "9.9.9"}, {"tag_name": "v9.9.9-rc1"},
        {"tag_name": "v9.9.9 <b>"}, {"tag_name": "v9.9.9\n"}, {"tag_name": "v\u0669.9.9"},
        {"tag_name": None}, {"message": "rate limit"}, [], b"<html>", b"",
        b'{"tag_name": "v9.9.9", "body": "' + b"x" * 1_000_000 + b'"}',
        OSError("refused"), TimeoutError("slow"),
    ],
)
def test_any_other_answer_shows_nothing_and_is_no_error(monkeypatch, caplog, body) -> None:
    _answer(monkeypatch, body)
    with caplog.at_level(logging.INFO):
        assert not update_check.read_latest_release()
    assert update_check.newer_version("0.1.0") is None and caplog.records == []


def test_a_failure_keeps_what_was_read_before(monkeypatch) -> None:
    _answer(monkeypatch, {"tag_name": "v9.0.0"})
    update_check.read_latest_release()
    _answer(monkeypatch, OSError())
    assert not update_check.read_latest_release()
    assert update_check.newer_version("0.1.0") == "9.0.0"


@pytest.mark.parametrize(
    ("target", "followed"),
    [
        ("https://api.github.com/repositories/1/releases/latest", True),
        ("http://api.github.com/repositories/1/releases/latest", False),
        ("https://api.github.com.example.org/x", False),
        ("https://api.github.com@example.org/x", False),
        ("https://api.github.com:8443/x", False),
        ("file:///etc/hosts", False),
    ],
)
def test_a_redirect_stays_on_the_host(target, followed) -> None:
    request = urllib.request.Request("https://api.github.com/a")
    new = update_check._SameHostRedirects().redirect_request(
        request, None, 301, "Moved", {}, target
    )
    assert (new is not None) == followed


def test_it_reads_once_a_day_and_after_a_failure_once_an_hour(monkeypatch) -> None:
    class _Stop(Exception):
        pass

    results, waits = [True, False, True], []

    def _sleep(seconds: float) -> None:
        waits.append(seconds)
        if not results:
            raise _Stop

    monkeypatch.setattr(update_check, "read_latest_release", lambda: results.pop(0))
    monkeypatch.setattr(update_check.time, "sleep", _sleep)
    with pytest.raises(_Stop):
        update_check._read_every_day()
    assert waits == [86_400, 3_600, 86_400]


def test_the_process_has_one_reader(monkeypatch) -> None:
    started: list = []

    class _Thread:
        def __init__(self, **kwargs) -> None:
            assert kwargs["daemon"]  # a read never holds up the end of the process

        def start(self) -> None:
            started.append(self)

    monkeypatch.setattr(update_check.threading, "Thread", _Thread)
    update_check.start_update_check()
    update_check.start_update_check()
    assert len(started) == 1


def test_the_setting_turns_it_off() -> None:
    assert load_config({}).update_check
    for off in ("false", "0", "no"):
        assert not load_config({"DSQL_MIGRATOR_UPDATE_CHECK": off}).update_check
    assert load_config({"DSQL_MIGRATOR_UPDATE_CHECK": "true"}).update_check


def test_no_test_starts_it() -> None:
    assert not load_config().update_check  # tests/conftest.py
    for path in Path(__file__).parent.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        if "app_module.main()" in text and path != Path(__file__):
            assert "UPDATE_CHECK" in text, path.name
