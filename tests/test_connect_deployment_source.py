# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Connect page starts with what the deployment knows: the source database that ``deploy
--source`` found, the source secret its role was granted, and the Aurora DSQL cluster.

Each is the last fallback: what the session has, and a developer's DB_* values, win.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.config import ConnectDefaults, SecretValue
from dsql_migrator.core.models import SourceConnectionConfig, SourceType
from dsql_migrator.ui import connect
from dsql_migrator.ui.session import SessionStore
from tests.test_ui_connect_ai_status import _render, _walk

HOST = "shop.cluster-abc123.us-east-1.rds.amazonaws.com"
ARN = "arn:aws:secretsmanager:us-east-1:111122223333:secret:shop-AbCdEf"
CLUSTER = "arn:aws:dsql:us-east-1:111122223333:cluster/abcdefghijklmnopqrstuvwxyz"
NOTE = (
    "Prefilled from this deployment: its app stack's SourceDbEngine, SourceDbHost and "
    "SourceDbPort parameters."
)
NO_CLUSTER = "The DSQL cluster must already exist"


@pytest.fixture
def deployed(monkeypatch):  # noqa: ANN001, ANN201
    """Set what the app stack gives the app; a name that is left out is not set at all."""

    def give(**values: str) -> None:
        for name, value in values.items():
            monkeypatch.setenv(f"DSQL_MIGRATOR_{name}", value)

    for name in ("SOURCE_DB_ENGINE", "SOURCE_DB_HOST", "SOURCE_DB_PORT", "SOURCE_SECRET_ARN",
                 "DSQL_CLUSTER_ARN"):
        monkeypatch.delenv(f"DSQL_MIGRATOR_{name}", raising=False)
    return give


@pytest.fixture
def page(monkeypatch):  # noqa: ANN001, ANN201
    """Build the page; ``pick`` clicks an engine tile."""
    tiles: list = []
    monkeypatch.setattr(
        connect, "radio_tiles",
        lambda ui, options, *, label, selected, on_select: tiles.append((selected, on_select)),
    )

    def build(setup=lambda state: None, **kwargs):  # noqa: ANN001, ANN202, ANN003
        ui, state = _render(setup, **kwargs)

        def field(text: str, kind: str = "input"):  # noqa: ANN202
            return next(el for el in ui.els if el.kind == kind and el.text == text)

        def shown(text: str) -> bool:
            """Whether a label with this text is on the page and not in a hidden element."""
            hidden = {id(x) for el in ui.els if not el.visible for x in _walk(el)}
            return any(
                el.text == text and id(el) not in hidden for el in ui.els if el.kind == "label"
            )

        return SimpleNamespace(
            state=state, ui=ui, field=field, shown=shown,
            pick=lambda engine: tiles[-1][1](engine),
            source=lambda: (
                tiles[-1][0], field("Host").value, field("Port", "number").value, shown(NOTE)
            ),
            method=lambda: next(el for el in ui.els if el.kind == "radio").value,
        )

    return build


def _tested(state) -> None:  # noqa: ANN001
    state.set_source(SourceConnectionConfig(host="own.example", port=3310, username="u"), None)


POSTGRES = {"SOURCE_DB_ENGINE": "postgres", "SOURCE_DB_HOST": HOST, "SOURCE_DB_PORT": "5433"}


# --- The source ----------------------------------------------------------------------------------


@pytest.mark.parametrize("given, source", [
    (POSTGRES, ("postgres", HOST, 5433, True)),
    ({**POSTGRES, "SOURCE_DB_ENGINE": "mysql", "SOURCE_DB_PORT": "3306"},
     ("mysql", HOST, 3306, True)),
    ({**POSTGRES, "SOURCE_DB_PORT": ""}, ("postgres", HOST, 5432, True)),
    # A stack that names no source: as before.
    ({"SOURCE_DB_ENGINE": "", "SOURCE_DB_HOST": "", "SOURCE_DB_PORT": "5432"},
     ("mysql", "", 3306, False)),
    ({}, ("mysql", "", 3306, False)),
])
def test_the_page_starts_with_the_deployments_source(deployed, page, given, source) -> None:
    deployed(**given)
    built = page()
    assert built.source() == source
    # A prefill only: nothing is stored or taken as tested, and there is no login.
    assert built.state.source_config is None and not built.state.source_verified
    assert built.field("Username").value == "" and not built.field("Password").value


def test_the_note_is_small_grey_text(deployed, page) -> None:
    deployed(**POSTGRES)
    (note,) = [el for el in page().ui.els if el.text == NOTE]
    assert note.kind == "label" and note.classes_str == "text-xs text-gray-700"


def _restored_engine(state) -> None:  # noqa: ANN001
    state.set_restored_source_type(SourceType.MYSQL)


@pytest.mark.parametrize("setup, kwargs, source", [
    (_tested, {}, ("mysql", "own.example", 3310, False)),
    # A session saved by an old version: its source's engine is known, its host is not.
    (_restored_engine, {}, ("mysql", "", 3306, False)),
    (lambda state: None, {"defaults": ConnectDefaults(source_host="env.example")},
     ("mysql", "env.example", 3306, False)),
])
def test_the_sessions_source_and_db_values_win(deployed, page, setup, kwargs, source) -> None:
    deployed(**POSTGRES)
    assert page(setup, **kwargs).source() == source


def test_the_deployments_host_is_never_the_other_engines(deployed, page) -> None:
    deployed(**POSTGRES)
    built = page()
    built.pick("mysql")
    assert built.source() == ("mysql", "", 3306, False)
    built.pick("postgres")
    assert built.source() == ("postgres", HOST, 5433, True)
    # A page that is built again keeps the pick, and the rule with it.
    for engine, source in (("mysql", ("mysql", "", 3306, False)),
                           ("postgres", ("postgres", HOST, 5433, True))):
        again = page(lambda state, e=engine: state.set_source_engine_choice(SourceType(e)))
        assert again.source() == source


def test_what_the_operator_typed_stays_when_the_engine_changes(deployed, page) -> None:
    deployed(**POSTGRES)
    built = page()
    built.field("Host").set_value("typed.example")
    assert not built.shown(NOTE)
    built.field("Port", "number").set_value(7000)
    for engine in ("mysql", "postgres"):
        built.pick(engine)
        assert built.source() == (engine, "typed.example", 7000, False)
    built.field("Host").set_value(HOST)
    assert built.shown(NOTE)


def test_without_a_deployment_an_engine_change_moves_the_default_port_only(deployed, page) -> None:
    built = page(defaults=ConnectDefaults(source_host="env.example"))
    built.pick("postgres")
    assert built.source() == ("postgres", "env.example", 5432, False)


# --- The sign-in method --------------------------------------------------------------------------


@pytest.mark.parametrize("setup, kwargs, granted, method", [
    (lambda state: None, {}, ARN, connect.AUTH_METHOD_SECRET),
    (lambda state: None, {}, "", connect.AUTH_METHOD_PASSWORD),
    (lambda state: None, {}, None, connect.AUTH_METHOD_PASSWORD),
    # A source tested with a password, and one of an old saved session.
    (_tested, {}, ARN, connect.AUTH_METHOD_PASSWORD),
    (_restored_engine, {}, ARN, connect.AUTH_METHOD_PASSWORD),
    *[(lambda state: None, {"defaults": ConnectDefaults(**login)}, ARN,
       connect.AUTH_METHOD_PASSWORD)
      for login in ({"source_host": "env.example"}, {"source_username": "env"},
                    {"source_password": SecretValue("p")})],
])
def test_the_granted_secret_is_the_first_sign_in(
    deployed, page, setup, kwargs, granted, method
) -> None:
    if granted is not None:
        deployed(SOURCE_SECRET_ARN=granted)
    built = page(setup, **kwargs)
    assert built.method() == method
    secret = built.field("Secrets Manager secret ARN or name")
    assert secret.value == (granted or "")
    note = connect.prefill_provenance("secret", ARN, ARN)
    assert built.shown(note) is (method == connect.AUTH_METHOD_SECRET)


def test_a_session_keeps_its_own_secret(deployed, page) -> None:
    deployed(SOURCE_SECRET_ARN=ARN)
    built = page(lambda state: state.set_source(
        SourceConnectionConfig(host=HOST, port=3306, username="u"), None, secret_id="my-secret"))
    assert built.method() == connect.AUTH_METHOD_SECRET
    assert built.field("Secrets Manager secret ARN or name").value == "my-secret"


# --- The target ----------------------------------------------------------------------------------


def test_the_cluster_reminder_is_there_only_without_an_endpoint(deployed, page) -> None:
    built = page()
    assert built.shown(NO_CLUSTER)
    endpoint = built.field("Cluster endpoint")
    endpoint.set_value("abc.dsql.us-east-1.on.aws")
    assert not built.shown(NO_CLUSTER)
    endpoint.set_value("")
    assert built.shown(NO_CLUSTER)

    deployed(DSQL_CLUSTER_ARN=CLUSTER)
    assert not page().shown(NO_CLUSTER)


# --- On the real NiceGUI -------------------------------------------------------------------------


def test_what_the_stack_gives_is_only_the_value_of_a_field(deployed) -> None:
    from nicegui import Client, ui

    evil = "<img src=x onerror=alert(1)>"
    deployed(**{**POSTGRES, "SOURCE_DB_HOST": evil}, SOURCE_SECRET_ARN=ARN, DSQL_CLUSTER_ARN=CLUSTER)
    store = SessionStore()
    client = Client(ui.page("/test-connect-deployment"), request=None)
    try:
        with client:
            connect.build_connect_page(store, "s", profile_lister=lambda: [])
        elements = list(client.elements.values())
    finally:
        client.delete()

    def shown(el) -> bool:  # noqa: ANN001
        while el is not None and el.visible:
            el = el.parent_slot and el.parent_slot.parent
        return el is None

    def find(kind: type, text: str):  # noqa: ANN202
        return next(
            el for el in elements
            if type(el) is kind and text in (el.props.get("label"), getattr(el, "text", None))
        )

    assert find(ui.input, "Host").value == evil
    assert find(ui.number, "Port").value == 5433
    texts = [el.text for el in elements if isinstance(getattr(el, "text", None), str)]
    assert not [text for text in texts if "<img" in text]
    assert not [el for el in elements if "<img" in str(el.props.get("innerHTML", ""))]
    assert shown(find(ui.label, NOTE)) and not shown(find(ui.label, NO_CLUSTER))
    assert shown(find(ui.input, "Secrets Manager secret ARN or name"))
    assert not shown(find(ui.input, "Username"))
