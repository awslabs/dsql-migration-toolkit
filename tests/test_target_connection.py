# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the target Aurora DSQL connection layer.

Covers:
- IAM token generation: the token is generated and used as the connection
  password (Requirement 5.4).
- Token caching/auto-refresh: a valid token is reused; an expired/near-expiry
  token is regenerated automatically (Requirement 5.4).
- DSQL connection specifics: connections are autocommit and use
  ``sslmode=verify-full`` as the configured username/database (Requirement 5.4).
- Credential confidentiality: the IAM token is never exposed in plaintext via
  repr/str and is redacted from failure messages (Property 7 / Requirement 9.2).
- ``test_connection`` returns success/failure ``ConnectionResult`` appropriately.
"""

from __future__ import annotations

from typing import Any

import certifi
import pytest

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import ConnectionResult, TargetConnectionConfig
from dsql_migrator.core.target_connection import (
    DEFAULT_REFRESH_MARGIN_SECONDS,
    DEFAULT_TOKEN_EXPIRY_SECONDS,
    DsqlConnector,
    target_error_hint,
)


# ---------------------------------------------------------------------------
# Fakes / helpers
# ---------------------------------------------------------------------------


class _RecordingTokenGenerator:
    """A fake token generator that records calls and returns sequential tokens."""

    def __init__(self, prefix: str = "iam-token") -> None:
        self.prefix = prefix
        self.calls: list[tuple[str, str, int]] = []

    def __call__(self, hostname: str, region: str, expires_in: int) -> str:
        self.calls.append((hostname, region, expires_in))
        return f"{self.prefix}-{len(self.calls)}"


class _FakeCursor:
    def __init__(self, connection: "_FakeConnection") -> None:
        self._connection = connection
        self.closed = False

    def execute(self, statement: str, *_: Any) -> None:
        self._connection.executed.append(statement)

    def fetchone(self) -> tuple[int]:
        return (1,)

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    """A minimal psycopg-like connection capturing the kwargs it was built with."""

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.autocommit = bool(kwargs.get("autocommit", False))
        self.executed: list[str] = []
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def close(self) -> None:
        self.closed = True


class _ConnectRecorder:
    """A connect factory that records connection kwargs and returns fakes."""

    def __init__(self) -> None:
        self.connections: list[_FakeConnection] = []

    def __call__(self, **kwargs: Any) -> _FakeConnection:
        connection = _FakeConnection(**kwargs)
        self.connections.append(connection)
        return connection


class _ManualClock:
    """A controllable monotonic clock for deterministic cache tests."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _target_config() -> TargetConnectionConfig:
    return TargetConnectionConfig(
        cluster_endpoint="my-cluster.dsql.us-east-1.on.aws",
        region="us-east-1",
        database="postgres",
        username="admin",
    )


def _connector(
    *,
    generator: _RecordingTokenGenerator | None = None,
    connect: _ConnectRecorder | None = None,
    clock: _ManualClock | None = None,
    config: TargetConnectionConfig | None = None,
    ipv4_resolver=None,
) -> DsqlConnector:
    return DsqlConnector(
        config or _target_config(),
        token_generator=generator or _RecordingTokenGenerator(),
        connect_factory=connect or _ConnectRecorder(),
        clock=clock or _ManualClock(),
        # Default to a no-IPv4 resolver so unit tests do NO real DNS (host-only
        # connect, the pre-pinning behavior). Specific tests inject an IPv4.
        ipv4_resolver=ipv4_resolver if ipv4_resolver is not None else (lambda _host: None),
    )


# ---------------------------------------------------------------------------
# Token generation and use as password
# ---------------------------------------------------------------------------


def test_connect_uses_generated_token_as_password() -> None:
    generator = _RecordingTokenGenerator()
    connect = _ConnectRecorder()
    connector = _connector(generator=generator, connect=connect)

    connector.connect()

    assert len(generator.calls) == 1
    hostname, region, expires_in = generator.calls[0]
    assert hostname == "my-cluster.dsql.us-east-1.on.aws"
    assert region == "us-east-1"
    assert expires_in == DEFAULT_TOKEN_EXPIRY_SECONDS

    kwargs = connect.connections[0].kwargs
    assert kwargs["password"] == "iam-token-1"
    assert kwargs["user"] == "admin"
    assert kwargs["dbname"] == "postgres"
    assert kwargs["host"] == "my-cluster.dsql.us-east-1.on.aws"


def test_connect_pins_ipv4_via_hostaddr_when_resolvable() -> None:
    # DSQL is dual-stack; in an IPv4-only network a reconnect to the IPv6 address
    # fails ("Network is unreachable"). The connector pins the TCP target to the
    # resolved IPv4 via `hostaddr`, while `host` stays the DNS name for TLS SNI.
    connect = _ConnectRecorder()
    connector = _connector(connect=connect, ipv4_resolver=lambda _host: "10.1.2.3")
    connector.connect()
    kwargs = connect.connections[0].kwargs
    assert kwargs["hostaddr"] == "10.1.2.3"        # TCP target pinned to IPv4
    assert kwargs["host"] == "my-cluster.dsql.us-east-1.on.aws"  # SNI/cert unchanged


def test_connect_falls_back_to_host_when_no_ipv4() -> None:
    # No IPv4 resolvable (e.g. IPv6-only env) -> no hostaddr, default host resolution.
    connect = _ConnectRecorder()
    connector = _connector(connect=connect, ipv4_resolver=lambda _host: None)
    connector.connect()
    kwargs = connect.connections[0].kwargs
    assert "hostaddr" not in kwargs
    assert kwargs["host"] == "my-cluster.dsql.us-east-1.on.aws"


def test_connect_passes_a_bounded_connect_timeout() -> None:
    # An unreachable endpoint must fail fast, not block the UI test on the OS
    # default; the connector passes a bounded connect_timeout to psycopg.
    connect = _ConnectRecorder()
    _connector(connect=connect).connect()
    kwargs = connect.connections[0].kwargs
    assert "connect_timeout" in kwargs
    assert isinstance(kwargs["connect_timeout"], int) and kwargs["connect_timeout"] > 0


def test_connect_pins_output_formatting_gucs_matching_source() -> None:
    # The DSQL target connection pins the output-formatting GUCs the checksum render
    # depends on (TimeZone / DateStyle / IntervalStyle), matching the PostgreSQL SOURCE's
    # pins, so a byte-identical value renders identically regardless of any role/cluster
    # default.
    #
    # It must NOT pin lc_numeric: Aurora DSQL REJECTS lc_numeric as a startup/session GUC
    # ("FATAL: setting configuration parameter \"lc_numeric\" not supported"), so passing
    # it makes EVERY DSQL connection fail (regressed in v0.1.435, live-verified & fixed in
    # v0.1.438). It is also unnecessary -- the checksum renders a numeric as
    # round(col, s)::text and numeric_out consults no locale, so the decimal point agrees
    # without it.
    connect = _ConnectRecorder()
    _connector(connect=connect).connect()
    options = connect.connections[0].kwargs["options"]
    assert "-c TimeZone=UTC" in options
    assert "-c DateStyle=ISO" in options
    assert "-c IntervalStyle=postgres" in options
    assert "lc_numeric" not in options

    # extra_float_digits is NOT merely belt-and-suspenders: Validation renders a PostgreSQL
    # source's scalar real/double precision on BOTH ends as to_jsonb(col)::text, whose digit
    # count this GUC controls. DSQL's default (1) and the source's pin (3) agree -- from
    # PostgreSQL 12 on ANY value > 0 selects the same shortest-round-tripping text -- but a
    # role-level ALTER ROLE ... SET to <= 0 truncates and would FALSE-MISMATCH every float
    # column of every table. Live-measured on the DSQL target over 2000 random float8 + 2000
    # random float4 values: the aggregate md5 equals the source's at 1 and at 3, and DIFFERS
    # at 0 and at -5. Unlike lc_numeric, Aurora DSQL ACCEPTS it as a startup option and as a
    # session SET (live-verified), so pinning it cannot break the connection.
    assert "-c extra_float_digits=3" in options


def test_admin_username_selects_admin_token_api() -> None:
    captured: dict[str, Any] = {}

    class _FakeDsqlClient:
        def generate_db_connect_admin_auth_token(self, hostname, region, expires_in):
            captured["api"] = "admin"
            return "admin-token"

        def generate_db_connect_auth_token(self, hostname, region, expires_in):
            captured["api"] = "standard"
            return "standard-token"

    class _FakeSession:
        @staticmethod
        def client(service_name, region_name=None):
            assert service_name == "dsql"
            return _FakeDsqlClient()

    class _FakeBoto3:
        @staticmethod
        def Session(profile_name=None):
            # The default token generator builds its dsql client from the shared
            # boto3.Session; no profile is selected here (default credential chain).
            assert profile_name is None
            return _FakeSession()

    # Inject a fake boto3 so the lazy ``import boto3`` resolves to the fake.
    import sys

    original = sys.modules.get("boto3")
    sys.modules["boto3"] = _FakeBoto3  # type: ignore[assignment]
    try:
        connect = _ConnectRecorder()
        admin = DsqlConnector(
            _target_config(), connect_factory=connect, clock=_ManualClock(),
            ipv4_resolver=lambda _host: None,  # no real DNS lookup
        )
        admin.connect()
        assert captured["api"] == "admin"

        standard_config = TargetConnectionConfig(
            cluster_endpoint="c.example.aws",
            region="us-east-1",
            username="app_user",
        )
        standard = DsqlConnector(
            standard_config, connect_factory=_ConnectRecorder(), clock=_ManualClock(),
            ipv4_resolver=lambda _host: None,  # no real DNS lookup
        )
        standard.connect()
        assert captured["api"] == "standard"
    finally:
        if original is not None:
            sys.modules["boto3"] = original
        else:
            sys.modules.pop("boto3", None)


# ---------------------------------------------------------------------------
# Token caching and auto-refresh
# ---------------------------------------------------------------------------


def test_token_is_cached_and_reused_while_valid() -> None:
    generator = _RecordingTokenGenerator()
    clock = _ManualClock()
    connector = _connector(generator=generator, clock=clock)

    connector.connect()
    # Advance, but stay within the valid window (before expiry - margin).
    clock.advance(DEFAULT_TOKEN_EXPIRY_SECONDS - DEFAULT_REFRESH_MARGIN_SECONDS - 1)
    connector.connect()

    assert len(generator.calls) == 1  # token regenerated only once


def test_token_is_regenerated_when_near_expiry() -> None:
    generator = _RecordingTokenGenerator()
    connect = _ConnectRecorder()
    clock = _ManualClock()
    connector = _connector(generator=generator, connect=connect, clock=clock)

    connector.connect()
    # Advance to exactly the refresh deadline (expiry - margin): must refresh.
    clock.advance(DEFAULT_TOKEN_EXPIRY_SECONDS - DEFAULT_REFRESH_MARGIN_SECONDS)
    connector.connect()

    assert len(generator.calls) == 2
    assert connect.connections[0].kwargs["password"] == "iam-token-1"
    assert connect.connections[1].kwargs["password"] == "iam-token-2"


def test_token_is_regenerated_after_full_expiry() -> None:
    generator = _RecordingTokenGenerator()
    clock = _ManualClock()
    connector = _connector(generator=generator, clock=clock)

    connector.connect()
    clock.advance(DEFAULT_TOKEN_EXPIRY_SECONDS + 10)
    connector.connect()

    assert len(generator.calls) == 2


# ---------------------------------------------------------------------------
# DSQL connection specifics: autocommit + TLS
# ---------------------------------------------------------------------------


def test_connection_is_autocommit_and_requires_tls(monkeypatch) -> None:  # noqa: ANN001
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    connect = _ConnectRecorder()
    connector = _connector(connect=connect)

    connection = connector.connect()

    kwargs = connect.connections[0].kwargs
    assert kwargs["autocommit"] is True
    # Encryption alone accepts any certificate (tests/test_target_certificate.py).
    assert kwargs["sslmode"] == "verify-full"
    assert kwargs["sslrootcert"] == certifi.where()
    assert connection.autocommit is True


def test_connection_autocommit_is_enforced_when_driver_ignores_kwarg() -> None:
    class _NonAutocommitConnection(_FakeConnection):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            # Simulate a driver that did not honor the autocommit kwarg.
            self.autocommit = False

    def connect(**kwargs: Any) -> _NonAutocommitConnection:
        return _NonAutocommitConnection(**kwargs)

    connector = DsqlConnector(
        _target_config(),
        token_generator=_RecordingTokenGenerator(),
        connect_factory=connect,
        clock=_ManualClock(),
        ipv4_resolver=lambda _host: None,  # no real DNS lookup
    )
    connection = connector.connect()
    assert connection.autocommit is True


# ---------------------------------------------------------------------------
# Credential confidentiality (Property 7)
# ---------------------------------------------------------------------------


def test_token_is_never_exposed_in_plaintext() -> None:
    secret = SecretValue("super-secret-iam-token")
    assert "super-secret-iam-token" not in repr(secret)
    assert "super-secret-iam-token" not in str(secret)
    assert secret.reveal() == "super-secret-iam-token"


def test_failure_message_redacts_the_token() -> None:
    token_value = "leaky-iam-token-value"

    def generator(hostname: str, region: str, expires_in: int) -> str:
        return token_value

    def connect(**kwargs: Any) -> Any:
        # Simulate a driver error that echoes the password (token) in its text.
        raise RuntimeError(f"auth failed using password {kwargs['password']}")

    connector = DsqlConnector(
        _target_config(),
        token_generator=generator,
        connect_factory=connect,
        clock=_ManualClock(),
        ipv4_resolver=lambda _host: None,  # no real DNS lookup
    )
    result = connector.test_connection()

    assert result.success is False
    assert token_value not in result.detail
    assert "***" in result.detail


# ---------------------------------------------------------------------------
# test_connection
# ---------------------------------------------------------------------------


def test_test_connection_success_runs_select_1_and_closes() -> None:
    connect = _ConnectRecorder()
    connector = _connector(connect=connect)

    result = connector.test_connection()

    assert isinstance(result, ConnectionResult)
    assert result.success is True
    assert "successful" in result.detail.lower()

    connection = connect.connections[0]
    assert connection.executed == ["SELECT 1"]
    assert connection.closed is True


def test_test_connection_failure_returns_reason() -> None:
    def connect(**kwargs: Any) -> Any:
        raise RuntimeError("could not reach DSQL endpoint")

    connector = DsqlConnector(
        _target_config(),
        token_generator=_RecordingTokenGenerator(),
        connect_factory=connect,
        clock=_ManualClock(),
        ipv4_resolver=lambda _host: None,  # no real DNS lookup
    )
    result = connector.test_connection()

    assert result.success is False
    assert "Connection failed" in result.detail
    assert "could not reach DSQL endpoint" in result.detail


def _fail_with(message: str) -> "ConnectionResult":
    def connect(**kwargs: Any) -> Any:
        raise RuntimeError(message)

    connector = DsqlConnector(
        _target_config(),
        token_generator=_RecordingTokenGenerator(),
        connect_factory=connect,
        clock=_ManualClock(),
        ipv4_resolver=lambda _host: None,  # no real DNS lookup
    )
    return connector.test_connection()


def test_failure_hint_iam_for_auth_errors() -> None:
    result = _fail_with("FATAL: password authentication failed for user admin")
    assert result.success is False
    # The raw reason is preserved AND an actionable IAM hint is appended.
    assert "password authentication failed" in result.detail
    assert result.driver_text == "FATAL: password authentication failed for user admin"
    assert result.header == "Access denied by Aurora DSQL"
    assert "dsql:DbConnectAdmin" in result.body and result.body in result.detail


def test_failure_hint_network_for_unreachable_endpoint() -> None:
    result = _fail_with('could not translate host name "bad.dsql" to address')
    assert result.header == "Cluster endpoint not found"
    result = _fail_with("connection timeout expired")
    assert result.header == "The cluster cannot be reached"
    assert "port 5432" in result.body and "PrivateLink" in result.body


def test_failure_hint_tls_for_ssl_errors() -> None:
    result = _fail_with("server does not support SSL, but SSL was required")
    assert result.header == "The server does not offer TLS"


def test_failure_hint_absent_for_unclassifiable_error() -> None:
    # An opaque error gets no hint -- just the raw reason (no misleading guess).
    result = _fail_with("some entirely unexpected internal error xyz")
    assert "Connection failed: some entirely unexpected internal error xyz" in result.detail
    assert "—" not in result.detail  # no hint separator appended
    # The page shows it under a header that only says that it failed, once.
    assert result.header == "Could not connect to Aurora DSQL"
    assert result.body == "Some entirely unexpected internal error xyz"
    assert result.driver_text == ""


# ---------------------------------------------------------------------------
# Construction guards
# ---------------------------------------------------------------------------


def test_refresh_margin_must_be_smaller_than_expiry() -> None:
    with pytest.raises(ValueError):
        DsqlConnector(
            _target_config(),
            token_generator=_RecordingTokenGenerator(),
            connect_factory=_ConnectRecorder(),
            token_expiry_seconds=60,
            refresh_margin_seconds=60,
        )


# ---------------------------------------------------------------------------
# target_error_hint — actionable hint for a DSQL-side load/DDL failure (audit U6)
# ---------------------------------------------------------------------------


class _TargetError(Exception):
    """A driver-like error exposing an optional ``sqlstate`` (like psycopg)."""

    def __init__(self, message: str, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


def test_target_error_hint_keys_off_sqlstate() -> None:
    assert "optimistic-concurrency" in target_error_hint(_TargetError("x", "40001"))
    assert "per-table limit" in target_error_hint(_TargetError("x", "54000"))
    assert "target constraint" in target_error_hint(_TargetError("x", "23505"))
    assert "could not be stored" in target_error_hint(_TargetError("x", "22001"))


def test_target_error_hint_falls_back_to_message_text() -> None:
    # A RuntimeError wrapping the sanitized first_error has no sqlstate attr, so the
    # hint must also recognize the text.
    assert "target constraint" in target_error_hint(
        RuntimeError("1 batch(es) failed loading 't': duplicate key value violates "
                     "unique constraint \"u\"")
    )
    assert "optimistic-concurrency" in target_error_hint(RuntimeError("OC001 conflict"))


def test_target_error_hint_none_for_unrecognized() -> None:
    assert target_error_hint(_TargetError("some opaque failure")) is None
    assert target_error_hint(RuntimeError("nothing recognizable here")) is None


# ---------------------------------------------------------------------------
# G22: Aurora DSQL's XX000 "server unavailable" -- one named target classifier
# ---------------------------------------------------------------------------


def test_g22_is_server_unavailable_matches_only_xx000() -> None:
    import psycopg

    from dsql_migrator.core.target_connection import (
        SERVER_UNAVAILABLE_SQLSTATE,
        is_server_unavailable,
        is_transient_connection_error,
    )

    assert SERVER_UNAVAILABLE_SQLSTATE == "XX000"
    # psycopg raises InternalError_ for XX000 (its own sqlstate is what is read).
    driver = psycopg.errors.lookup("XX000")("server unavailable")
    assert driver.sqlstate == "XX000"
    assert is_server_unavailable(driver) is True
    assert is_server_unavailable(_TargetError("server unavailable", "XX000")) is True
    # Exactly XX000: XX001 (data corrupted) and XX002 (index corrupted) share its class.
    for state in ("XX001", "XX002", "40001", "08006", None):
        assert is_server_unavailable(_TargetError("x", state)) is False, state
    # Never by text, and never through a wrapper: a deliberately terminal wrapper whose
    # cause was an XX000 is not retried.
    assert is_server_unavailable(RuntimeError("server unavailable")) is False
    wrapper = RuntimeError("dropped but not recreated")
    wrapper.__cause__ = driver
    assert is_server_unavailable(wrapper) is False
    # "A fresh connection fixes it" stays a different contract.
    assert is_transient_connection_error(driver) is False


def test_g22_target_error_hint_explains_server_unavailable() -> None:
    import psycopg

    driver = psycopg.errors.lookup("XX000")("server unavailable")
    wrapped = RuntimeError("1 batch(es) failed loading 't': InternalError_: server unavailable")
    for exc in (driver, wrapped):
        hint = target_error_hint(exc)
        assert hint is not None and "XX000" in hint and "Retry unfinished tables" in hint
        assert "AWS Support" in hint
    # The 40001 hint names the two Settings knobs that set the batches in flight (P3: the
    # rows per batch do not change how many are in flight).
    assert target_error_hint(_TargetError("x", "40001")) == (
        "Aurora DSQL optimistic-concurrency retries were exhausted for this table. "
        "Lower Tables in parallel or Batches per table and re-run — the load is "
        "idempotent (INSERT ... ON CONFLICT), so a re-run is safe"
    )


# ---------------------------------------------------------------------------
# The DSQL IAM hint must name the actionable fix, not a role nobody can edit
# ---------------------------------------------------------------------------


_DENIED = (
    'connection to server at "18.97.33.134", port 5432 failed: FATAL: unable to '
    "accept connection, access denied DETAIL: Session Id: abc HINT: User: "
    "arn:aws:sts::123456789012:assumed-role/mysql-dsql-migrator-TaskRole-X/sess is "
    "not authorized to perform: dsql:DbConnectAdmin on resource: "
    "arn:aws:dsql:us-east-1:123456789012:cluster/exampleclusteraaaaaaaaaaaa because "
    "no identity-based policy allows the dsql:DbConnectAdmin action"
)


def test_granted_cluster_endpoint_is_derived_from_the_arn(monkeypatch) -> None:
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        granted_dsql_cluster_endpoint,
    )

    monkeypatch.delenv(GRANTED_CLUSTER_ENV, raising=False)
    assert granted_dsql_cluster_endpoint() is None, "unset = cannot tell"
    monkeypatch.setenv(GRANTED_CLUSTER_ENV, "")
    assert granted_dsql_cluster_endpoint() is None, "blank = nothing granted"
    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV, " arn:aws:dsql:us-east-1:123456789012:cluster/abc123 "
    )
    assert granted_dsql_cluster_endpoint() == "abc123.dsql.us-east-1.on.aws"
    # A wildcard grant has no single endpoint to name.
    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV, "arn:aws:dsql:us-east-1:123456789012:cluster/*"
    )
    assert granted_dsql_cluster_endpoint() is None
    # Junk must not produce a junk endpoint.
    monkeypatch.setenv(GRANTED_CLUSTER_ENV, "not-an-arn")
    assert granted_dsql_cluster_endpoint() is None


def test_the_granted_clusters_private_host_name_is_used_for_that_cluster_only(monkeypatch) -> None:
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        GRANTED_ENDPOINT_ENV,
        granted_dsql_cluster_endpoint,
    )

    private, public = "abc123.dsql-fnh4.us-east-1.on.aws", "abc123.dsql.us-east-1.on.aws"
    monkeypatch.setenv(GRANTED_ENDPOINT_ENV, private)
    monkeypatch.delenv(GRANTED_CLUSTER_ENV, raising=False)
    assert granted_dsql_cluster_endpoint() is None
    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV, "arn:aws:dsql:us-east-1:123456789012:cluster/abc123"
    )
    assert granted_dsql_cluster_endpoint() == private
    # The stack was moved to another cluster, or has no private name for it.
    for other in ("zzz999.dsql-fnh4.us-east-1.on.aws", "abc1234.dsql-fnh4.us-east-1.on.aws", " "):
        monkeypatch.setenv(GRANTED_ENDPOINT_ENV, other)
        assert granted_dsql_cluster_endpoint() == public


@pytest.mark.parametrize(
    ("endpoint", "told"),
    [
        ("abc123.dsql.us-east-1.on.aws", True),
        (" ABC123.dsql.us-east-1.on.aws. ", True),
        ("abc123.dsql-fnh4.us-east-1.on.aws", False),
        ("dsql.example.com", False),
    ],
)
def test_a_public_name_without_an_answer_points_at_the_private_one(endpoint, told) -> None:
    from dsql_migrator.core.target_connection import explain_target_error

    config = TargetConnectionConfig(cluster_endpoint=endpoint, region="us-east-1")
    header, body = explain_target_error("connection timeout expired", config)
    assert header == "The cluster cannot be reached"
    assert ("abc123.dsql-<suffix>.us-east-1.on.aws" in body) is told
    assert ("get-vpc-endpoint-service-name --identifier abc123 returns it as clusterVpcEndpoint"
            in body) is told


def test_an_unmanaged_run_keeps_the_original_iam_wording(monkeypatch) -> None:
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        explain_target_error,
    )

    monkeypatch.delenv(GRANTED_CLUSTER_ENV, raising=False)
    header, hint = explain_target_error(_DENIED, _target_config())
    assert header == "Access denied by Aurora DSQL"
    assert "dsql:DbConnectAdmin on this cluster" in hint
    assert "DsqlClusterArn" not in hint


def test_a_different_cluster_is_named_instead_of_sending_them_to_iam(monkeypatch) -> None:
    """The task role's Resource is GENERATED from a stack parameter -- one cluster.

    Typing a second cluster's endpoint (reasonable when testing two sources) failed with
    "confirm your AWS identity has dsql:DbConnectAdmin", which on a managed deployment
    points at a role the operator cannot edit. The actionable fix is the parameter.
    """
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        explain_target_error,
    )

    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV,
        "arn:aws:dsql:us-east-1:123456789012:cluster/exampleclusterbbbbbbbbbbbb",
    )
    header, hint = explain_target_error(_DENIED, _target_config())
    assert header == "Access denied by Aurora DSQL"
    assert "exampleclusterbbbbbbbbbbbb.dsql.us-east-1.on.aws" in hint, hint
    assert "DsqlClusterArn" in hint, hint
    assert "cannot be widened by hand" in hint, hint
    assert "confirm your AWS identity" not in hint, hint


def test_no_cluster_granted_at_all_says_so(monkeypatch) -> None:
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        explain_target_error,
    )

    monkeypatch.setenv(GRANTED_CLUSTER_ENV, "")
    header, hint = explain_target_error(_DENIED, _target_config())
    assert header == "Access denied by Aurora DSQL"
    assert "not granted access to ANY" in hint, hint
    assert "DsqlClusterArn parameter is empty" in hint, hint


def test_a_wildcard_grant_falls_back_to_the_iam_wording(monkeypatch) -> None:
    """With cluster/* the cluster SHOULD be reachable, so this is a real IAM/region bug."""
    from dsql_migrator.core.target_connection import (
        GRANTED_CLUSTER_ENV,
        explain_target_error,
    )

    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV, "arn:aws:dsql:us-east-1:123456789012:cluster/*"
    )
    header, hint = explain_target_error(_DENIED, _target_config())
    assert header == "Access denied by Aurora DSQL"
    assert "dsql:DbConnectAdmin on this cluster" in hint
    assert "different one" not in hint


def test_both_templates_attest_the_granted_dsql_cluster() -> None:
    """The app cannot observe its own role, so the TEMPLATE has to tell it."""
    from pathlib import Path

    from dsql_migrator.core.target_connection import GRANTED_CLUSTER_ENV

    root = Path(__file__).resolve().parents[1]
    for name in ("cloudformation.yaml", "cloudformation-ec2.yaml"):
        text = (root / "deploy" / name).read_text(encoding="utf-8")
        assert GRANTED_CLUSTER_ENV in text, f"{name} does not export {GRANTED_CLUSTER_ENV}"
        at = text.index(GRANTED_CLUSTER_ENV)
        assert "DsqlClusterArn" in text[at : at + 200], (
            f"{name} must set {GRANTED_CLUSTER_ENV} from the DsqlClusterArn parameter"
        )
