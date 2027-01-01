# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Where the source password may go: never back to the browser, and one from Secrets Manager
only to an RDS / Aurora endpoint of the AWS account. tests/test_g145_health_check_sessions.py
reads what the real page sends."""

from __future__ import annotations

import ast
import asyncio
import inspect
import threading
from types import SimpleNamespace

import pytest
from botocore.exceptions import ConnectTimeoutError, NoCredentialsError

import test_ui_connect_ai_status
from _fake_rds import client_error, serve
from test_ui_connect_ai_status import _render, _walk

from dsql_migrator.config import ConnectDefaults, SecretValue
from dsql_migrator.core import (
    cdc_deployer,
    cdc_pg_slot,
    introspector,
    mysql_start_point_fence,
)
from dsql_migrator.core import secrets as secrets_module
from dsql_migrator.core.activity_log import ActivityStatus
from dsql_migrator.core.introspector import SourceIntrospector, source_url
from dsql_migrator.core.models import ConnectionResult, SourceConnectionConfig, SourceType
from dsql_migrator.core.secrets import (
    SECRET_HOST_REFUSED,
    login_may_go_to,
    secret_host_refusal,
)
from dsql_migrator.ui import connect
from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_ui
from dsql_migrator.ui.data_migration._cdc_source_check import CdcSource
from dsql_migrator.ui.session import SessionConnectionState

_RDS = "shop.cluster-abc123.us-east-1.rds.amazonaws.com"
_READER = "shop.cluster-ro-abc123.us-east-1.rds.amazonaws.com"
_CUSTOM = "reports.cluster-custom-abc123.us-east-1.rds.amazonaws.com"
_INSTANCE = "shop.abc123.us-east-1.rds.amazonaws.com"
_CHINA = "shop.abc123.rds.cn-north-1.amazonaws.com.cn"
_OTHER_ACCOUNT = "shop.xyz789.us-east-1.rds.amazonaws.com"  # the same identifier
_ARN = "arn:aws:secretsmanager:us-east-1:111122223333:secret:shop-AbCdEf"
_ANOTHER_LOGIN = f"or choose {connect.AUTH_METHOD_PASSWORD} on the Connect step."
_ANOTHER_HOST = (
    f"Enter the endpoint of such an instance or cluster as the Host, {_ANOTHER_LOGIN}"
)
_TYPED = SecretValue("Typed-Password")
_READ = SecretValue("Secret-Password")
_ENV = SecretValue("Env-Password")
_DEFAULTS = ConnectDefaults(
    source_host="env.example", source_port=3307, source_username="env", source_password=_ENV
)


@pytest.fixture
def account(monkeypatch):  # noqa: ANN001, ANN201
    """The AWS account of the app. Without it, tests/conftest.py refuses the RDS API."""
    return serve(
        monkeypatch,
        instances=[_INSTANCE, _CHINA, ("custom.abc123.us-east-1.rds.amazonaws.com", "custom-oracle-ee")],
        clusters=[("first.cluster-abc123.us-east-1.rds.amazonaws.com", None),
                  (_RDS, _READER, _CUSTOM)],
    )


def _config(host: str = "db.example", **fields) -> SourceConnectionConfig:
    return SourceConnectionConfig(**{"host": host, "port": 3306, "username": "app", **fields})


class _Page:
    """The Connect page on doubles; ``tested`` has what each connection test was given."""

    def __init__(self, setup=lambda state: None, *, success: bool = True, **kwargs) -> None:
        self.tested: list = []
        self.resolved: list = []
        self.read_as: list = []
        self.during: list = []

        def tester(config, password):  # noqa: ANN001, ANN202
            self.tested.append((config, password and password.reveal()))
            self.during.append(self.state.source_secret_id)
            self.on_test()
            return ConnectionResult(success=success, detail="done")

        def resolver(secret_id, profile, *, region=None):  # noqa: ANN001, ANN202
            self.resolved.append((secret_id, region))
            self.read_as.append(profile)
            self.on_resolve()
            return "app", _READ

        self.on_resolve = self.on_test = self.look_up = lambda *_a: None
        self.ui, self.state = _render(
            setup, source_tester=tester, secret_resolver=resolver,
            instance_info_fetcher=lambda *a: self.look_up(*a), **kwargs,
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
        """The explanation in the source card. No toast repeats it."""
        assert self.ui.toasts == []
        failure = self.ui.failure("source")
        return f"{failure.header}. {failure.body}"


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


def test_the_default_password_is_used_until_another_one_is_typed() -> None:
    page = _Page(defaults=_DEFAULTS)
    page.test()
    page.field("Password").set_value("Corrected")
    page.test()
    page.field("Password").set_value("")
    page.test()
    assert [password for _config, password in page.tested] == [
        "Env-Password", "Corrected", "Corrected"
    ]


@pytest.mark.parametrize("kind, label, value", [
    ("input", "Host", "other.example"), ("number", "Port", 3310), ("input", "Username", "root"),
])
def test_the_default_password_is_only_for_the_default_login(kind, label, value) -> None:
    page = _Page(defaults=_DEFAULTS)
    page.field(label, kind).set_value(value)
    page.test()
    assert page.tested == [] and "Enter the source password" in page.said()


def test_a_default_password_without_a_user_or_a_port_is_for_any_user_of_that_server() -> None:
    # The port is then the one of the engine that is chosen.
    page = _Page(
        lambda state: state.set_source_engine_choice(SourceType.POSTGRES),
        defaults=ConnectDefaults(source_host="env.example", source_password=_ENV),
    )
    assert "Leave this empty to use it" in page.field("Password").props_str
    page.field("Username").set_value("admin")
    page.test()
    ((config, password),) = page.tested
    assert (config.port, config.username, password) == (5432, "admin", "Env-Password")


def test_the_password_of_a_secret_is_not_used_for_a_typed_login() -> None:
    page = _Page(_read)
    next(el for el in page.ui.els if el.kind == "radio").set_value(connect.AUTH_METHOD_PASSWORD)
    page.test()
    assert page.tested == [] and "Enter the source password" in page.said()


def test_a_source_without_a_password_is_still_tested_without_one() -> None:
    page = _Page(lambda state: state.set_source(_config(), None))
    page.test()
    assert [password for _config, password in page.tested] == [None]


# --- A secret's password: only to the account's RDS -----------------------------------------------


@pytest.mark.parametrize("host, region", [
    (_INSTANCE, "us-east-1"),
    (_RDS, "us-east-1"),
    (_READER, "us-east-1"),
    (_CUSTOM, "us-east-1"),  # its cluster is on the second page
    (_INSTANCE.upper(), "us-east-1"),
    (f"{_RDS}.", "us-east-1"),
    (_CHINA, "cn-north-1"),
])
def test_an_endpoint_of_the_account_may_get_a_secret(account, host, region) -> None:
    assert secret_host_refusal(host, "work") is None
    ((profile, asked_in, config),) = account.clients
    assert (profile, asked_in) == ("work", region)
    assert (config.connect_timeout, config.read_timeout) == (3, 10)
    assert config.retries["total_max_attempts"] == 3


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "::1"])
def test_a_tunnel_may_get_a_secret_without_an_aws_call(account, host) -> None:
    assert secret_host_refusal(host, None) is None
    assert account.clients == []


@pytest.mark.parametrize("host", [
    _OTHER_ACCOUNT,
    "shop.cluster-xyz789.us-east-1.rds.amazonaws.com",
    "shop.cluster-ro-xyz789.us-east-1.rds.amazonaws.com",
    "reports.cluster-custom-xyz789.us-east-1.rds.amazonaws.com",
    "nothing.abc123.us-east-1.rds.amazonaws.com",
    "shop.abc123.eu-west-1.rds.amazonaws.com",  # the account has it in us-east-1 only
    "custom.abc123.us-east-1.rds.amazonaws.com",  # an engine that no source has
    "shop.proxy-abc123.us-east-1.rds.amazonaws.com",
    "shop.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com",
    "shop.us-east-1.rds.amazonaws.com",
])
def test_an_rds_name_that_the_account_does_not_have_is_refused(account, host) -> None:
    refusal = secret_host_refusal(host, None)
    assert refusal.startswith(SECRET_HOST_REFUSED)
    assert "no DB instance or cluster" in refusal and f"'{host}'" in refusal
    assert refusal.endswith(_ANOTHER_HOST)
    assert host.split(".")[-4] in refusal  # the Region it was looked for in


@pytest.mark.parametrize("host", [
    "",
    None,
    "rds.amazonaws.com",
    ".rds.amazonaws.com",
    "shop.rds.amazonaws.com",
    "shop.s3.rds.amazonaws.com",
    "shop.global-abc123.global.rds.amazonaws.com",
    "evil.example",
    "10.0.0.5",
    "0.0.0.0",
    "169.254.169.254",
    "db.rds.amazonaws.com.evil.example",
    f"{_RDS}.other.example",
    "db.evilrds.amazonaws.com",
    "db.us-east-1.otherrds.amazonaws.com",
    "db.rdsxamazonaws.com",
    "ec2-1-2-3-4.compute-1.amazonaws.com",
    "bucket.s3.amazonaws.com",
    "x.rds.evil.amazonaws.com.cn",
    f"evil.example,{_RDS}",
    f"{_RDS}.other.example",
    f"{_RDS}\n",
    f"{_RDS}..",
    f"{_RDS} host=evil.example",
    f"evil.example/{_RDS}",
    f"evil.example#{_RDS}",
    f"user@evil.example?{_RDS}",
    f"evil.example:3306\\{_RDS}",
    "/tmp/.s.PGSQL.5432",
    # Loopback to Python's ipaddress, two hosts to libpq.
    "::1%x,evil.example",
    "::1%x:5432,evil.example",
    "::ffff:127.0.0.1%a,evil.example",
    "::1%lo0",
    "localhost.evil.example",
    "db.rds.amazonaws.com\u3002evil.example",
    "db.us-east-1.rd\u017f.amazonaws.com",
])
def test_any_other_host_is_refused_without_an_aws_call(account, host) -> None:
    refusal = secret_host_refusal(host, None)
    assert refusal.startswith(SECRET_HOST_REFUSED) and refusal.endswith(_ANOTHER_HOST)
    assert account.clients == []


@pytest.mark.parametrize("error, said", [
    (
        client_error("AccessDenied", message="User: arn:aws:sts::111122223333:role/app is not"),
        "needs rds:DescribeDBInstances and rds:DescribeDBClusters. Add them, or",
    ),
    # Raised before RDS is asked: the two permissions would not help.
    (
        client_error("AccessDenied", "AssumeRole", "arn:aws:iam::1:x is not authorized"),
        "(AccessDenied) when calling the AssumeRole operation: (ARN) is not authorized. Try again.",
    ),
    (client_error("Throttling", message="Rate exceeded"), "Rate exceeded. Try again."),
    (client_error("ExpiredToken", message="The token of arn:aws:iam::1:x is old.\nmore"),
     "(ExpiredToken) when calling the DescribeDBInstances operation: The token of (ARN) is old. Try again."),
    (ConnectTimeoutError(endpoint_url="https://rds.us-east-1.amazonaws.com/"),
     'Connect timeout on endpoint URL: "https://rds.us-east-1.amazonaws.com/". Try again.'),
    (NoCredentialsError(), "Unable to locate credentials. Try again."),
    (TimeoutError(), "TimeoutError. Try again."),
])
@pytest.mark.parametrize("host", [_INSTANCE, _RDS, _CUSTOM])
def test_a_host_that_could_not_be_checked_is_refused(account, host, error, said) -> None:
    account.error = error
    refusal = secret_host_refusal(host, None)
    assert refusal.startswith(f"{SECRET_HOST_REFUSED} This tool could not check '{host}': ")
    assert f"{said} " in refusal
    assert "arn:" not in refusal and "\n" not in refusal
    # The host may be right, so the text does not ask for another one.
    assert "as the Host" not in refusal and refusal.endswith(_ANOTHER_LOGIN)
    asks_for_permissions = "needs rds:" in refusal
    assert asks_for_permissions is ("needs rds:" in said)
    assert ("it needs one for rds" in refusal) is not asks_for_permissions


def test_a_profile_that_does_not_exist_is_a_refusal_too() -> None:
    def no_profile(**_kwargs):  # noqa: ANN003, ANN202
        raise ValueError("The config profile (gone) could not be found")

    refusal = secret_host_refusal(_INSTANCE, "gone", session_factory=no_profile)
    assert "The config profile (gone) could not be found. Try again." in refusal


@pytest.mark.parametrize("host, said", [
    ("evil.example", "'evil.example' is neither."),
    (_OTHER_ACCOUNT, f"with the endpoint '{_OTHER_ACCOUNT}' in us-east-1."),
])
def test_connect_refuses_another_host_before_it_reads_the_secret(account, host, said) -> None:
    page = _Page()
    page.field("Host").set_value(host)
    page.use_secret()
    page.test()
    assert page.resolved == [] and page.tested == []
    refused = f"The source secret could not be used. {SECRET_HOST_REFUSED}"
    assert page.said().startswith(refused) and said in page.said()
    assert page.said().endswith(_ANOTHER_HOST)
    assert page.state.source_config is None and page.state.source_password is None


@pytest.mark.parametrize("error", [client_error("AccessDenied"), RuntimeError("unexpected")])
def test_connect_does_not_read_the_secret_when_the_host_cannot_be_checked(account, error) -> None:
    account.error = error
    page = _Page()
    page.field("Host").set_value(_RDS)
    page.use_secret()
    page.test()
    assert page.resolved == [] and page.tested == []
    assert "could not check" in page.said() and page.state.source_verified is False


def test_connect_checks_the_host_as_the_identity_that_reads_the_secret(account) -> None:
    page = _Page(lambda state: state.set_aws_profile("work"), profiles=("work", "other"))
    page.field("Host").set_value(_RDS)
    page.use_secret()
    page.on_resolve = lambda: page.state.set_aws_profile("other")
    page.test()
    page.test()
    assert [client[0] for client in account.clients] == page.read_as == ["work", "other"]


@pytest.mark.parametrize("secret", [True, False])
def test_a_source_test_counts_for_the_profile_that_read_the_secret(account, secret) -> None:
    page = _Page(lambda state: state.set_aws_profile("work"), profiles=("work", "other"))
    page.field("Host").set_value(_RDS)
    if secret:
        page.use_secret()
    else:
        page.field("Password").set_value("Typed-Password")
    page.on_test = lambda: page.state.set_aws_profile("other")
    page.test()
    assert page.state.source_verified is not secret
    page.test()
    assert page.state.source_verified


def test_connect_asks_aws_off_the_event_loop_and_every_time(monkeypatch, account) -> None:
    monkeypatch.setattr(test_ui_connect_ai_status, "_io_bound", asyncio.to_thread)
    page = _Page()
    page.field("Host").set_value(_RDS)
    page.use_secret()
    page.test()
    page.test()
    assert len(account.calls) == 2 and len(page.tested) == 2
    assert threading.get_ident() not in account.threads


def test_a_typed_password_needs_no_aws_call(account) -> None:
    page = _Page()
    page.field("Host").set_value(_OTHER_ACCOUNT)
    page.field("Password").set_value("Typed-Password")
    page.test()
    assert [password for _config, password in page.tested] == ["Typed-Password"]
    assert account.clients == []


def test_the_host_that_was_checked_is_the_host_that_is_connected_to(account) -> None:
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
    assert page.state.source_password_typed is False


def test_a_secret_never_stays_beside_a_host_of_another_login() -> None:
    # CDC gives the session's secret and host to the connector, so they change together.
    page = _Page(_read)
    next(el for el in page.ui.els if el.kind == "radio").set_value(connect.AUTH_METHOD_PASSWORD)
    page.field("Host").set_value("evil.example")
    page.field("Password").set_value("anything")
    page.test()
    assert page.during == [None] and page.state.source_secret_id is None


def test_a_failed_test_keeps_the_way_to_sign_in(account) -> None:
    page = _Page(success=False)
    page.field("Host").set_value(_RDS)
    page.use_secret()
    page.test()
    assert page.state.source_secret_id == _ARN and page.state.source_verified is False
    again = _Page(lambda state: state.set_source(_config(_RDS), _READ, secret_id=_ARN))
    assert next(el for el in again.ui.els if el.kind == "radio").value == (
        connect.AUTH_METHOD_SECRET
    )
    assert again.field("Secrets Manager secret ARN or name").value == _ARN


def test_a_test_that_ends_late_says_nothing_about_the_source_connected_since() -> None:
    # A server can hold a test open while another tab connects the session elsewhere.
    page = _Page()

    def reconnect() -> None:
        page.state.set_source(_config(_RDS), _READ, secret_id=_ARN)
        page.state.set_source_verified(False)

    page.on_test = reconnect
    page.field("Host").set_value("evil.example")
    page.field("Password").set_value("anything")
    page.test()
    assert page.state.source_config.host == _RDS and page.state.source_secret_id == _ARN
    assert page.state.source_verified is False


def test_the_instance_class_of_another_source_is_not_kept() -> None:
    page = _Page()

    def look_up(*_a):  # noqa: ANN002, ANN202
        page.state.set_source(_config(_RDS), _READ, secret_id=_ARN)
        return SimpleNamespace(instance_class="db.r6g.large")

    page.look_up = look_up
    page.field("Host").set_value("first.example")
    page.field("Password").set_value("anything")
    page.test()
    assert page.state.source_config.host == _RDS and page.state.source_instance_class is None


def test_start_over_forgets_that_a_password_was_typed() -> None:
    state = SessionConnectionState()
    _typed(state)
    assert state.source_password_typed
    state.clear()
    assert not state.source_password_typed and state.source_password is None


# --- CDC: the host is a stack's ------------------------------------------------------------------


@pytest.mark.parametrize("host, port, entered_for, allowed", [
    ("db.example", 5432, ("db.example", 5432, "app"), True),
    ("DB.example.", 5432, ("db.example", 5432, None), True),
    ("db.example", 5433, ("db.example", 5432, "app"), False),
    ("evil.example", 5432, ("db.example", 5432, "app"), False),
    ("evil.example", 5432, (_RDS, 5432, "app"), False),
    ("evil.example", 5432, None, False),
    ("", 5432, ("", 5432, None), False),
    ("::1%x,evil.example", 5432, ("::1", 5432, None), False),
    # The writer and the cluster endpoint are one database: RDS never shows a password.
    (_RDS, 5432, (_INSTANCE, 5432, "app"), True),
    (_OTHER_ACCOUNT, 5432, (_INSTANCE, 5432, "app"), False),
])
def test_a_sessions_password_goes_only_to_its_own_server_or_to_the_accounts_rds(
    account, host, port, entered_for, allowed
) -> None:
    assert login_may_go_to(
        host, port, entered_for=entered_for, aws_profile="work"
    ) is allowed
    assert {client[0] for client in account.clients} <= {"work"}


def test_a_password_for_its_own_server_needs_no_aws_call(account) -> None:
    # Also one in another account, where the lookup would refuse it.
    assert login_may_go_to(
        _OTHER_ACCOUNT, 5432, entered_for=(_OTHER_ACCOUNT, 5432), aws_profile=None)
    assert account.clients == []


@pytest.mark.parametrize("host, ok", [
    (_RDS, True), (_OTHER_ACCOUNT, False), ("evil.example", False), ("", False),
])
def test_a_deploy_gives_a_secret_only_to_an_rds_host_of_the_account(account, host, ok) -> None:
    session = SimpleNamespace(
        source_secret_id=_ARN, source_config=SimpleNamespace(host=host, username="app")
    )
    secret = _cdc_ui._resolve_cdc_source_secret(  # noqa: SLF001
        _cdc_ui._CdcSourceLogin.of(session), stack_name="s", aws_profile=None,  # noqa: SLF001
    )
    assert secret.ok is ok and bool(secret.arn) is ok
    if not ok:
        assert secret.error.startswith(SECRET_HOST_REFUSED) and "Connect step" in secret.error


_TOOL_SECRET = secrets_module.cdc_source_secret_name("s")


@pytest.mark.parametrize("stack_host, written", [
    ("db.example", True), (_RDS, True), ("evil.example", False), (_OTHER_ACCOUNT, False),
])
def test_start_cdc_saves_a_login_only_for_its_own_server_or_the_accounts_rds(
    monkeypatch, account, stack_host, written
) -> None:
    # The user of the page can say that two host names are one database.
    saved = []
    monkeypatch.setattr(
        secrets_module, "update_source_secret", lambda **k: saved.append(k["password"]) or True
    )
    session = SimpleNamespace(
        source_config=_config(), source_password=_TYPED, source_verified=True
    )
    status, text = _cdc_ui._refresh_cdc_source_secret(  # noqa: SLF001
        _cdc_ui._CdcSourceLogin.of(session),  # noqa: SLF001
        stack_name="s",
        stack_source=CdcSource(SourceType.MYSQL, stack_host, 3306, "", _TOOL_SECRET),
        aws_profile="work", region="us-east-1",
    )
    assert {client[0] for client in account.clients} <= {"work"}
    assert saved == (["Typed-Password"] if written else [])
    assert (status is ActivityStatus.INFO) is written
    if not written:
        assert f"'{stack_host}'" in text and "'db.example'" in text and "Password" not in text


_LOGIN = ("app", "Session-Password")


@pytest.mark.parametrize("host, login, entered_for, stack_secret, leftover, used", [
    # The session's password: for this server, or connected elsewhere since the deploy.
    ("pg.example", _LOGIN, ("pg.example", 5432, "app"), _ARN, False, "Session-Password"),
    ("evil.example", _LOGIN, (_RDS, 5432, "app"), _ARN, False, None),
    ("evil.example", _LOGIN, (_RDS, 5432, "app"), _ARN, True, None),
    ("evil.example", _LOGIN, None, _ARN, False, None),
    # No password in the session: the one in Secrets Manager.
    (_RDS, None, None, _ARN, False, "Secret-Password"),
    (_RDS, None, None, _ARN, True, "Secret-Password"),
    # An RDS endpoint of another account: only the password that was entered for it.
    (_OTHER_ACCOUNT, _LOGIN, (_OTHER_ACCOUNT, 5432, "app"), _ARN, False, "Session-Password"),
    (_OTHER_ACCOUNT, _LOGIN, (_RDS, 5432, "app"), _ARN, False, None),
    (_OTHER_ACCOUNT, None, None, _ARN, True, None),
    (_OTHER_ACCOUNT, None, None, _TOOL_SECRET, False, None),
    # The tool's own secret too: another deployment can have written it by now.
    ("pg.example", None, None, _TOOL_SECRET, False, None),
    ("evil.example", None, None, _TOOL_SECRET, True, None),
    ("evil.example", None, None, None, False, None),
])
def test_the_slot_clean_up_sends_each_password_only_where_it_belongs(
    monkeypatch, account, host, login, entered_for, stack_secret, leftover, used
) -> None:
    read, logins, logs = [], [], []

    def resolve(secret_id, *_a, **_k):  # noqa: ANN001, ANN202
        read.append(secret_id)
        return "app", _READ

    def refuse(config, password):  # noqa: ANN001, ANN202
        logins.append((config.host, password.reveal()))
        raise RuntimeError("stop here.")

    monkeypatch.setattr(secrets_module, "resolve_source_secret", resolve)
    monkeypatch.setattr(cdc_pg_slot, "build_pg_source_write_engine", refuse)
    params = {"SourceDbHostname": host, "SourceDbPort": "5432", "PgDatabaseName": "app"}
    if stack_secret:
        params["SourceSecretName"] = stack_secret
    dropped = cdc_deployer._drop_pg_source_replication(  # noqa: SLF001
        SimpleNamespace(log=logs.append),
        stack_name="s",
        stack_params=params,
        region="us-east-1",
        aws_profile="work",
        source_credentials=login,
        source_identity=entered_for,
        leftover=leftover,
    )
    assert dropped is False
    assert logins == ([(host, used)] if used else [])
    assert bool(read) is (used == "Secret-Password")
    assert "pg_drop_replication_slot" in logs[-1] and ".." not in logs[-1]
    assert {client[0] for client in account.clients} <= {"work"}
    if not used:
        assert f"no password that was entered for the source '{host}'" in logs[-1]
        assert SECRET_HOST_REFUSED in logs[-1] and "as the Host" not in logs[-1]


def test_the_slot_clean_up_sends_nothing_when_the_host_cannot_be_checked(
    monkeypatch, account
) -> None:
    account.error = client_error("AccessDenied")
    logs = []
    monkeypatch.setattr(
        secrets_module, "resolve_source_secret", lambda *_a, **_k: pytest.fail("read a secret"))
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine", lambda *_a: pytest.fail("connected"))
    assert not cdc_deployer._drop_pg_source_replication(  # noqa: SLF001
        SimpleNamespace(log=logs.append),
        stack_name="s",
        stack_params={"SourceDbHostname": _RDS, "SourceDbPort": "5432"},
        region="us-east-1",
        aws_profile=None,
        source_credentials=_LOGIN,
        source_identity=(_INSTANCE, 5432, "app"),
    )
    assert "needs rds:DescribeDBInstances and rds:DescribeDBClusters. " in logs[-1]
    assert "pg_drop_replication_slot" in logs[-1]


@pytest.mark.parametrize("password", [_TYPED, _READ, _ENV])
def test_delete_after_a_reconnect_sends_no_password_to_the_stacks_host(
    monkeypatch, password
) -> None:
    """A stack made for the user's own server, then a session connected to the real source."""
    logins = []
    monkeypatch.setattr(
        cdc_pg_slot, "build_pg_source_write_engine",
        lambda config, _password: logins.append(config.host),
    )
    stack = {
        "EngineType": "postgres", "SourceDbHostname": "evil.example", "SourceDbPort": "5432",
        "PgDatabaseName": "app", "SourceSecretName": "team/source",
    }
    monkeypatch.setattr(
        cdc_deployer, "build_cdc_stack_deployer",
        lambda *_a, **_k: SimpleNamespace(
            describe_stack_or_none=lambda _name: SimpleNamespace(
                stack_status="CREATE_COMPLETE", current_parameters=stack)
        ),
    )
    monkeypatch.setattr(cdc_deployer, "_delete_existing_stack", lambda *_a, **_k: [])
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *_a, **_k: None)
    session = SessionConnectionState()
    session.set_source(
        _config(_RDS, source_type=SourceType.POSTGRES, port=5432, database="app"), password
    )
    state = DataMigrationState()
    lines = []

    class _Jobs:
        def submit(self, work):  # noqa: ANN001, ANN202
            work(SimpleNamespace(cancelled=False, set_progress=lambda *_a, **_k: None,
                                 update=lambda *_a, **_k: None))
            return "job"

    monkeypatch.setattr(
        _cdc_ui, "_logged_cdc_lifecycle", lambda _action, *, work, **_k: work
    )
    _cdc_ui.submit_cdc_teardown(
        state, _Jobs(), mode="delete", stack_name=state.cdc_stack_name, region="us-east-1",
        role_arn=None, aws_profile=None, cleanup_secret=False,
        source_credentials=_cdc_ui._session_source_credentials(session),  # noqa: SLF001
        source_identity=_cdc_ui._session_source_identity(session),  # noqa: SLF001
        on_log=lambda _at, line: lines.append(line),
    )
    assert logins == []
    assert any("no password that was entered for the source 'evil.example'" in line
               for line in lines)


def test_no_error_shows_a_character_of_the_password() -> None:
    # Not only of the connection test: the session keeps the password for the later steps.
    reader = SourceIntrospector(
        engine_factory=connect.make_source_engine_factory(SecretValue("pa\u20acss")))
    result = reader.test_connection(_config("127.0.0.1", port=1))
    assert "Latin-1" in result.detail
    with pytest.raises(ValueError, match="Latin-1") as failed:
        reader.introspect(_config("127.0.0.1", port=1))
    for text in (result.detail, str(failed.value)):
        assert "\u20ac" not in text and "u20ac" not in text and "position" not in text
    assert failed.value.__suppress_context__
    postgres = _config(source_type=SourceType.POSTGRES)
    assert source_url(postgres, SecretValue("pa\u20acss")).password == "pa\u20acss"


# --- One password, one server --------------------------------------------------------------------


def _session_password(host: str = "db.example", port: int = 3306) -> SecretValue:
    state = SessionConnectionState()
    state.set_source(_config(host, port=port), _TYPED, password_typed=True)
    return state.source_password


@pytest.mark.parametrize("host, port, ok", [
    ("db.example", 3306, True), ("DB.Example.", 3306, True),
    ("evil.example", 3306, False), ("db.example", 3307, False), (_RDS, 3306, False),
])
def test_no_engine_joins_the_password_of_one_source_and_the_host_of_another(
    host, port, ok
) -> None:
    # Worker threads read the session's source and its password one after the other.
    def build(kind, builder):  # noqa: ANN001, ANN202
        return lambda: builder(_config(host, port=port, source_type=kind), _session_password())

    for connect_to in (
        build(SourceType.MYSQL, introspector.build_source_engine),
        build(SourceType.POSTGRES, introspector.build_source_engine),
        build(SourceType.POSTGRES, cdc_pg_slot.build_pg_source_write_engine),
        build(SourceType.MYSQL, mysql_start_point_fence.build_fence_engine),
    ):
        if ok:
            assert connect_to().url.password == _TYPED.reveal()
        else:
            with pytest.raises(ValueError, match="source connection was changed"):
                connect_to()


def test_the_password_of_a_session_is_still_masked_and_equal() -> None:
    password = _session_password()
    assert password == _TYPED and password and _TYPED.reveal() not in f"{password!r} {password}"
