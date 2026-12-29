# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Where the source password may go: never back to the browser, and one from Secrets Manager
only to an RDS / Aurora endpoint. tests/test_g145_health_check_sessions.py reads what the real
page sends."""

from __future__ import annotations

import ast
import asyncio
import inspect
from types import SimpleNamespace

import pytest

from test_ui_connect_ai_status import _render, _walk

from dsql_migrator.config import ConnectDefaults, SecretValue
from dsql_migrator.core import cdc_deployer, cdc_pg_slot
from dsql_migrator.core import secrets as secrets_module
from dsql_migrator.core.models import ConnectionResult, SourceConnectionConfig, SourceType
from dsql_migrator.core.secrets import SECRET_HOST_REFUSED, host_may_get_secret
from dsql_migrator.ui import connect
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.session import SessionConnectionState

_RDS = "shop.cluster-abc123.us-east-1.rds.amazonaws.com"
_ARN = "arn:aws:secretsmanager:us-east-1:111122223333:secret:shop-AbCdEf"
_TYPED = SecretValue("Typed-Password")
_READ = SecretValue("Secret-Password")
_ENV = SecretValue("Env-Password")
_DEFAULTS = ConnectDefaults(
    source_host="env.example", source_port=3307, source_username="env", source_password=_ENV
)


def _config(host: str = "db.example", **fields) -> SourceConnectionConfig:
    return SourceConnectionConfig(**{"host": host, "port": 3306, "username": "app", **fields})


class _Page:
    """The Connect page on doubles; ``tested`` has what each connection test was given."""

    def __init__(self, setup=lambda state: None, *, success: bool = True, **kwargs) -> None:
        self.tested: list = []
        self.resolved: list = []
        self.during: list = []

        def tester(config, password):  # noqa: ANN001, ANN202
            self.tested.append((config, password and password.reveal()))
            self.during.append(self.state.source_secret_id)
            return ConnectionResult(success=success, detail="done")

        def resolver(secret_id, _profile, *, region=None):  # noqa: ANN001, ANN202
            self.resolved.append((secret_id, region))
            self.on_resolve()
            return "app", _READ

        self.on_resolve = lambda: None
        self.ui, self.state = _render(
            setup, source_tester=tester, secret_resolver=resolver,
            instance_info_fetcher=lambda *_a: None, **kwargs,
        )

    def field(self, label: str, kind: str = "input"):  # noqa: ANN201
        return next(el for el in self.ui.els if el.kind == kind and el.text == label)

    def use_secret(self, secret_id: str = _ARN) -> None:
        next(el for el in self.ui.els if el.kind == "radio").set_value(
            connect.AUTH_METHOD_SECRET
        )
        self.field("Secrets Manager secret ARN or name").set_value(secret_id)

    def test(self) -> None:
        asyncio.run(self.ui.find_button("Test source connection").click())

    def said(self) -> str:
        return self.ui.toasts[-1][0]


def _typed(state: SessionConnectionState) -> None:
    state.set_source(_config(), _TYPED, password_typed=True)


def _read(state: SessionConnectionState) -> None:
    state.set_source(_config(_RDS), _READ, secret_id=_ARN)


# --- To the browser: never ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "setup, defaults, hint",
    [
        (_typed, None, True),
        (_typed, _DEFAULTS, True),
        (_read, None, False),
        (lambda state: None, _DEFAULTS, True),
        (lambda state: None, None, False),
        # Another host than the one the default password is for.
        (lambda state: state.set_source(_config(), None), _DEFAULTS, False),
    ],
)
def test_the_page_holds_no_password_and_says_when_one_is_set(setup, defaults, hint) -> None:
    page = _Page(setup, defaults=defaults)
    field = page.field("Password")
    assert not field.value
    assert ("Leave this empty to use it" in field.props_str) is hint
    for el in page.ui.els:
        for inner in _walk(el):
            shown = f"{inner.text} {inner.value} {inner.label} {inner.props_str}"
            assert "-Password" not in shown


def test_no_code_gives_the_password_field_a_value() -> None:
    tree = ast.parse(inspect.getsource(connect))
    fields = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call) and node.args
        and isinstance(node.args[0], ast.Constant) and node.args[0].value == "Password"
    ]
    assert len(fields) == 1
    assert "value" not in {keyword.arg for keyword in fields[0].keywords}
    called = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert "reveal" not in called


# --- An empty Password field ---------------------------------------------------------------------


@pytest.mark.parametrize("field, value", [
    (None, None), ("Database", "shop"), ("Require TLS", True),
])
def test_an_empty_field_uses_the_typed_password_for_the_same_login(field, value) -> None:
    page = _Page(_typed)
    if field:
        page.field(field, "switch" if field == "Require TLS" else "input").set_value(value)
    page.test()
    assert [password for _config, password in page.tested] == ["Typed-Password"]
    page.test()  # and again: what was used stays the typed one
    assert len(page.tested) == 2 and page.tested[1][1] == "Typed-Password"


@pytest.mark.parametrize("kind, label, value", [
    ("input", "Host", "other.example"),
    ("number", "Port", 3310),
    ("input", "Username", "root"),
])
def test_another_login_never_gets_the_stored_password(kind, label, value) -> None:
    page = _Page(_typed)
    page.field(label, kind).set_value(value)
    page.test()
    assert page.tested == []
    assert page.said().startswith("Enter the source password.")
    assert page.state.source_config == _config() and page.state.source_verified is False
    page.field("Password").set_value("New-Password")
    page.test()
    assert [password for _config, password in page.tested] == ["New-Password"]


def test_the_default_password_is_used_only_for_the_default_login() -> None:
    page = _Page(defaults=_DEFAULTS)
    page.test()
    assert [password for _config, password in page.tested] == ["Env-Password"]
    page = _Page(defaults=_DEFAULTS)
    page.field("Host").set_value("other.example")
    page.test()
    assert page.tested == [] and "Enter the source password" in page.said()


def test_the_default_port_is_the_engines_when_none_is_set() -> None:
    defaults = ConnectDefaults(source_host="env.example", source_password=_ENV)
    state = SessionConnectionState()
    for source_type, port in ((SourceType.MYSQL, 3306), (SourceType.POSTGRES, 5432)):
        login = dict(source_type=source_type, host="env.example", username=None)
        assert connect.stored_source_password(state, defaults, port=port, **login) is _ENV
        assert connect.stored_source_password(state, defaults, port=1, **login) is None


def test_the_password_of_a_secret_is_not_used_for_a_typed_login() -> None:
    page = _Page(_read)
    next(el for el in page.ui.els if el.kind == "radio").set_value(connect.AUTH_METHOD_PASSWORD)
    page.test()
    assert page.tested == [] and "Enter the source password" in page.said()


def test_a_source_without_a_password_is_still_tested_without_one() -> None:
    page = _Page(lambda state: state.set_source(_config(), None))
    page.test()
    assert [password for _config, password in page.tested] == [None]


# --- A secret's password: only to RDS ------------------------------------------------------------


@pytest.mark.parametrize("host", [
    _RDS,
    "shop.abc123.us-east-1.rds.amazonaws.com",
    "SHOP.ABC123.US-EAST-1.RDS.AMAZONAWS.COM",
    "shop.proxy-abc123.eu-west-1.rds.amazonaws.com",
    "shop.abc123.rds.cn-north-1.amazonaws.com.cn",
    "shop.abc123.cn-northwest-1.rds.amazonaws.com.cn",
    "localhost",
    "127.0.0.1",
    "::1",
])
def test_an_rds_endpoint_or_a_tunnel_may_get_a_secret(host) -> None:
    assert host_may_get_secret(host)


@pytest.mark.parametrize("host", [
    "",
    None,
    "rds.amazonaws.com",
    ".rds.amazonaws.com",
    "evil.example",
    "10.0.0.5",
    "0.0.0.0",
    "169.254.169.254",
    "db.rds.amazonaws.com.evil.example",
    "db.evilrds.amazonaws.com",
    "db.rdsxamazonaws.com",
    "ec2-1-2-3-4.compute-1.amazonaws.com",
    "bucket.s3.amazonaws.com",
    "x.rds.evil.amazonaws.com.cn",
    f"evil.example,{_RDS}",
    f"{_RDS},evil.example",
    f"{_RDS}\n",
    f"{_RDS} host=evil.example",
    f"evil.example/{_RDS}",
    f"evil.example#{_RDS}",
    f"user@evil.example?{_RDS}",
    f"evil.example:3306\\{_RDS}",
    "/tmp/.s.PGSQL.5432",
    "localhost.evil.example",
    "db.rds.amazonaws.com\u3002evil.example",
    "db.rdſ.amazonaws.com",
])
def test_any_other_host_may_not(host) -> None:
    assert not host_may_get_secret(host)


def test_connect_refuses_another_host_before_it_reads_the_secret() -> None:
    page = _Page()
    page.field("Host").set_value("evil.example")
    page.use_secret()
    page.test()
    assert page.resolved == [] and page.tested == []
    assert page.said().startswith(SECRET_HOST_REFUSED)
    assert page.state.source_config is None and page.state.source_password is None


def test_the_host_that_was_checked_is_the_host_that_is_connected_to() -> None:
    page = _Page()
    page.field("Host").set_value(f" {_RDS} ")
    page.use_secret("shop")
    page.on_resolve = lambda: page.field("Host").set_value("evil.example")
    page.test()
    assert page.resolved == [("shop", "us-east-1")]
    assert [(config.host, password) for config, password in page.tested] == [
        (_RDS, "Secret-Password")
    ]
    assert page.state.source_config.host == _RDS and page.state.source_secret_id == "shop"


def test_a_secret_never_stays_beside_a_host_of_another_login() -> None:
    # CDC gives the session's secret and host to the connector, so they change together.
    page = _Page(_read)
    next(el for el in page.ui.els if el.kind == "radio").set_value(connect.AUTH_METHOD_PASSWORD)
    page.field("Host").set_value("evil.example")
    page.field("Password").set_value("anything")
    page.test()
    assert page.during == [None] and page.state.source_secret_id is None


def test_a_failed_test_keeps_no_secret_reference() -> None:
    page = _Page(success=False)
    page.field("Host").set_value(_RDS)
    page.use_secret()
    page.test()
    assert page.during == [_ARN] and page.state.source_secret_id is None


def test_start_over_forgets_that_a_password_was_typed() -> None:
    state = SessionConnectionState()
    _typed(state)
    assert state.source_password_typed
    state.clear()
    assert not state.source_password_typed and state.source_password is None


@pytest.mark.parametrize("host, ok", [(_RDS, True), ("evil.example", False), ("", False)])
def test_cdc_gives_a_secret_only_to_an_rds_host(host, ok) -> None:
    # The session itself may be connected to another host by now: the stack's host decides.
    session = SimpleNamespace(source_secret_id=_ARN, source_config=_config(_RDS))
    secret = _cdc_ui._resolve_cdc_source_secret(  # noqa: SLF001
        session, source_host=host, stack_name="s", aws_profile=None, region="us-east-1"
    )
    assert secret.ok is ok and bool(secret.arn) is ok
    if not ok:
        assert secret.error.startswith(SECRET_HOST_REFUSED) and "Connect step" in secret.error


@pytest.mark.parametrize("host, typed, used", [
    ("evil.example", None, None),
    ("evil.example", ("app", "Typed-Password"), "Typed-Password"),
    (_RDS, None, "Secret-Password"),
])
def test_the_slot_clean_up_gives_a_secret_only_to_an_rds_host(
    monkeypatch, host, typed, used
) -> None:
    read, logins, logs = [], [], []

    def resolve(secret_id, *_a, **_k):  # noqa: ANN001, ANN202
        read.append(secret_id)
        return "app", _READ

    def refuse(config, password):  # noqa: ANN001, ANN202
        logins.append((config.host, password.reveal()))
        raise RuntimeError("stop here")

    monkeypatch.setattr(secrets_module, "resolve_source_secret", resolve)
    monkeypatch.setattr(cdc_pg_slot, "build_pg_source_write_engine", refuse)
    dropped = cdc_deployer._drop_pg_source_replication(  # noqa: SLF001
        SimpleNamespace(log=logs.append),
        stack_name="s",
        stack_params={"SourceDbHostname": host, "PgDatabaseName": "app", "SourceSecretArn": _ARN},
        region="us-east-1",
        aws_profile=None,
        source_credentials=typed,
    )
    assert dropped is False
    assert logins == ([(host, used)] if used else [])
    assert bool(read) is (used == "Secret-Password")
    assert "pg_drop_replication_slot" in logs[-1]
    if not used:
        assert SECRET_HOST_REFUSED in logs[-1]
