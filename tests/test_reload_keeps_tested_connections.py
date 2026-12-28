# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A page reload before the first Evaluation keeps the connections just tested.

Every page build restored the saved session until a step had started, over the live one: the
source password was dropped, and a source or target tested since the last save went back to
the saved one -- both still shown as Connected.
"""

from __future__ import annotations

import asyncio
import sys
import types
from types import SimpleNamespace

import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import SourceConnectionConfig, TargetConnectionConfig
from dsql_migrator.core.session_state_store import SqliteSessionStateStore

_STORES = (
    "SESSION_STORE", "EVALUATION_STORE", "SCHEMA_CONVERSION_STORE", "DATA_MIGRATION_STORE",
    "VALIDATION_STORE",
)


@pytest.fixture
def page(monkeypatch, tmp_path):
    """Build the real page for one session, over a real saved-session store."""
    from tests.test_ai_panel import _Ui

    fake = types.ModuleType("nicegui")
    fake.ui = _Ui()  # type: ignore[attr-defined]
    fake.run = SimpleNamespace(io_bound=asyncio.to_thread)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    from dsql_migrator.ui import app as app_module

    session_id = "reload-connections"
    hooks: dict = {}
    monkeypatch.setattr(
        app_module, "build_workflow_sidebar", lambda *_a, **kw: hooks.update(kw)
    )
    monkeypatch.setattr(
        app_module, "SESSION_STATE_STORE",
        SqliteSessionStateStore(str(tmp_path / "sessions.sqlite")),
    )
    monkeypatch.setattr(app_module, "_LAST_SESSION_SIGNATURE", {})

    def _forget() -> None:
        for store in _STORES:
            getattr(app_module, store).clear(session_id)

    def _load():
        saved = asyncio.run(app_module.read_saved_session(session_id))
        app_module.build_page(app_module.AppConfig(), session_id, saved_session=saved)
        return app_module.SESSION_STORE.get_or_create(session_id)

    _forget()
    yield SimpleNamespace(load=_load, save=lambda: hooks["on_state_change"](), restart=_forget)
    _forget()


def _connect(session, source: "str | None", target: "str | None") -> None:
    if source is not None:
        session.set_source(
            SourceConnectionConfig(
                host=source, port=3306, database="shop", username="app",
            ),
            SecretValue("typed"),
        )
        session.set_source_verified(True)
    if target is not None:
        session.set_target(
            TargetConnectionConfig(cluster_endpoint=target, region="us-east-1")
        )
        session.set_target_verified(True)


def _ends(session) -> tuple:
    source, target = session.source_config, session.target_config
    return source and source.host, target and target.cluster_endpoint


@pytest.mark.parametrize("ends", [(True, False), (False, True), (True, True)],
                         ids=["source only", "target only", "both"])
def test_a_reload_keeps_the_password_and_the_endpoints_just_tested(page, ends) -> None:
    def _tested(source, target) -> tuple:
        return (source if ends[0] else None), (target if ends[1] else None)

    def _assert_kept(session, tested) -> None:
        assert _ends(session) == tested
        assert (session.source_verified, session.target_verified) == ends
        assert (session.source_password is not None) == ends[0]

    session = page.load()
    first = _tested("src-1", "aaaa.dsql.us-east-1.on.aws")
    _connect(session, *first)
    page.save()
    session = page.load()
    _assert_kept(session, first)

    # Another source or target, tested and not saved yet.
    second = _tested("src-2", "bbbb.dsql.us-east-1.on.aws")
    _connect(session, *second)
    _assert_kept(page.load(), second)


def test_a_new_process_still_restores_the_saved_connections_untested(page) -> None:
    _connect(page.load(), "src-1", "aaaa.dsql.us-east-1.on.aws")
    page.save()
    page.restart()

    session = page.load()
    assert _ends(session) == ("src-1", "aaaa.dsql.us-east-1.on.aws")
    assert session.source_password is None
    assert not session.source_verified and not session.target_verified
