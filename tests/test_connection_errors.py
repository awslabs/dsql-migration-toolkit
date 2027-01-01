# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A failed connection says what is wrong and what to do, and never shows a credential.

The driver errors are the real classes with the texts the real drivers and servers give
(PyMySQL, psycopg, SQLAlchemy, botocore); nothing connects anywhere.
"""

from __future__ import annotations

import json
import re
from urllib.parse import quote, quote_plus

import botocore.exceptions
import psycopg
import pymysql
import pytest
from sqlalchemy.exc import OperationalError

from dsql_migrator.config import SecretValue
from dsql_migrator.core.connection_errors import (
    SOURCE_TLS_NOT_OFFERED,
    driver_message,
    explain_source_error,
    redact_credentials,
    source_connection_failure,
    source_error_text,
)
from dsql_migrator.core.introspector import SourceIntrospector
from dsql_migrator.core.models import (
    SourceConnectionConfig,
    SourceType,
    TargetConnectionConfig,
)
from dsql_migrator.core.target_connection import (
    GRANTED_CLUSTER_ENV,
    DsqlConnector,
    explain_target_error,
)

_MY, _PG = SourceType.MYSQL, SourceType.POSTGRES
_RDS = "shop.cluster-abc123.eu-west-1.rds.amazonaws.com"


def _conn(source_type: SourceType, **kw) -> SourceConnectionConfig:
    values = {
        "host": "db.example.com",
        "port": 3306 if source_type is _MY else 5432,
        "database": "shop",
        "username": "app",
    }
    return SourceConnectionConfig(source_type=source_type, **{**values, **kw})


def _mysql(code: int, text: str) -> OperationalError:
    return OperationalError(None, None, pymysql.err.OperationalError(code, text))


def _pg(text: str, error: type = psycopg.OperationalError) -> OperationalError:
    return OperationalError(None, None, error(text))


_NO_ANSWER = "The source cannot be reached"
_LOGIN = "Wrong user name or password"
_NAME = "Host name not found"
_DATABASE = "Database not found"
_NO_TLS = "The source requires TLS but does not offer it"
_REFUSED = "The source does not allow this connection"
_FULL = "The source has no free connection"


def _hba(*attempts: str) -> str:
    """libpq's text when pg_hba.conf refused each of these attempts."""
    return "connection failed: " + "\n".join(
        'connection to server at "10.0.0.9", port 5432 failed: FATAL:  no pg_hba.conf entry for '
        f'host "10.0.0.1", user "app", database "shop", {encryption}'
        for encryption in attempts
    )


@pytest.mark.parametrize(
    "source_type, exc, header, says",
    [
        (_MY, _mysql(2003, "Can't connect to MySQL server on 'db.example.com' (timed out)"),
         _NO_ANSWER, "security group must accept this app on that port"),
        (_MY, _mysql(2003, "Can't connect to MySQL server on 'db.example.com' "
                           "([Errno 61] Connection refused)"),
         _NO_ANSWER, "db.example.com on port 3306"),
        # A text no pattern knows: the code says that there is no connection.
        (_MY, _mysql(2003, "Can't connect to MySQL server on 'db.example.com' ([Errno 1] odd)"),
         _NO_ANSWER, "route to the source"),
        (_MY, _mysql(2003, "Can't connect to MySQL server on 'db.example.com' ([Errno 8] "
                           "nodename nor servname provided, or not known)"),
         _NAME, '"db.example.com"'),
        (_MY, _mysql(1045, "Access denied for user 'app'@'10.0.0.1' (using password: YES)"),
         _LOGIN, 'user "app"'),
        (_MY, _mysql(1049, "Unknown database 'shop'"), _DATABASE, '"shop"'),
        (_MY, _mysql(3159, "Connections using insecure transport are prohibited while "
                           "--require_secure_transport=ON."),
         _NO_TLS, "Enable TLS on the source"),
        (_MY, _mysql(1040, "Too many connections"), _FULL, "(max_connections)"),
        (_MY, _mysql(1203, "User app already has more than 'max_user_connections' active "
                           "connections"),
         _FULL, "(max_user_connections)"),
        (_PG, _pg("connection timeout expired"), _NO_ANSWER, "db.example.com on port 5432"),
        (_PG, _pg('connection failed: connection to server at "10.0.0.9", port 5432 failed: '
                  "Connection refused\n\tIs the server running on that host and accepting "
                  "TCP/IP connections?"),
         _NO_ANSWER, "security group"),
        (_PG, _pg("failed to resolve host 'db.example.com': [Errno -2] Name or service not "
                  "known"),
         _NAME, "DNS settings"),
        # libpq tries again without TLS after a refused password: the last line is not the cause.
        (_PG, _pg('connection failed: FATAL:  password authentication failed for user "app"\n'
                  'connection to server at "10.0.0.9", port 5432 failed: FATAL:  no pg_hba.conf '
                  'entry for host "10.0.0.1", user "app", database "shop", no encryption'),
         _LOGIN, 'user "app"'),
        (_PG, _pg("FATAL:  the login was refused", psycopg.errors.InvalidPassword),
         _LOGIN, "Check the user name and the password"),
        (_PG, _pg('connection failed: FATAL:  database "shop" does not exist'),
         _DATABASE, "not of a schema"),
        # A source that offers TLS refuses both attempts, and one that does not offer it the
        # only one. Require TLS helps in neither case.
        (_PG, _pg(_hba("SSL encryption", "no encryption")), _REFUSED, "pg_hba.conf"),
        (_PG, _pg(_hba("no encryption")), _REFUSED, "address of this app"),
        (_PG, _pg(_hba("SSL encryption")), _REFUSED, "Add one"),
        (_PG, _pg('connection failed: FATAL:  pg_hba.conf rejects connection for host '
                  '"10.0.0.1", user "app", database "shop", SSL encryption'),
         _REFUSED, "pg_hba.conf"),
        (_PG, _pg("FATAL:  remaining connection slots are reserved for roles with the "
                  "SUPERUSER attribute"),
         _FULL, "(max_connections)"),
        (_PG, _pg('connection failed: FATAL:  too many connections for role "app"'),
         _FULL, "CONNECTION LIMIT of the role"),
        (_PG, _pg('connection failed: FATAL:  too many connections for database "shop"'),
         _FULL, "CONNECTION LIMIT of the database"),
    ],
)
def test_a_source_error_says_what_is_wrong_and_what_to_do(source_type, exc, header, says) -> None:
    explained = explain_source_error(exc, _conn(source_type))
    assert explained is not None and explained[0] == header
    assert says in explained[1]
    assert "0.0.0.0" not in explained[1] and "MySQL error" not in explained[1]
    # The drivers use TLS without it whenever the server offers TLS.
    assert "Require TLS" not in explained[1]


# A read that failed after the connection was opened.
_LOST = [
    (_MY, _mysql(2013, "Lost connection to MySQL server during query (timed out)")),
    (_MY, _mysql(2013, "Lost connection to MySQL server during query ([Errno 60] Operation "
                       "timed out)")),
    (_PG, _pg("consuming input failed: could not receive data from server: Operation timed out")),
    (_PG, _pg("consuming input failed: SSL SYSCALL error: Connection timed out")),
]


@pytest.mark.parametrize("source_type, exc", _LOST)
def test_a_lost_connection_is_not_called_a_closed_network(source_type, exc) -> None:
    """The login worked, so the security group and the route are not the cause."""
    assert source_error_text(exc, _conn(source_type)) == driver_message(exc)


@pytest.mark.parametrize(
    "source_type, exc",
    [
        *_LOST,
        # The attempt with TLS failed for another reason; the source allows only TLS.
        (_PG, _pg('connection failed: connection to server at "10.0.0.9", port 5432 failed: SSL '
                  f"error: tlsv1 alert internal error\n{_hba('no encryption')}")),
        (_MY, _mysql(1064, "You have an error near 'Access denied for user'")),
        (_MY, _mysql(2003, "Can't connect to MySQL server on 'h' ([SSL: WRONG_VERSION_NUMBER])")),
        (_MY, _mysql(2013, "Lost connection to MySQL server during query")),
        (_PG, _pg('relation "t" does not exist', psycopg.errors.UndefinedTable)),
        (_PG, _pg("timed out", psycopg.errors.QueryCanceled)),
        (_PG, _pg("server closed the connection unexpectedly")),
    ],
)
def test_an_error_with_another_code_or_an_unknown_text_is_not_explained(source_type, exc) -> None:
    """A wrong explanation is worse than the driver's own text."""
    assert explain_source_error(exc, _conn(source_type)) is None
    result = source_connection_failure(exc, _conn(source_type))
    assert result.header == "The source connection failed"
    assert result.body.lower() == driver_message(exc).lower() and result.driver_text == ""


def test_the_advice_follows_where_the_source_runs() -> None:
    exc = _mysql(2003, "Can't connect to MySQL server on 'h' (timed out)")
    _header, elsewhere = explain_source_error(exc, _conn(_MY))
    _header, rds = explain_source_error(exc, _conn(_MY, host=_RDS))
    _header, here = explain_source_error(exc, _conn(_MY, host="127.0.0.1"))
    assert "status Available" in rds and "status Available" not in elsewhere
    # A tunnel on this machine has no security group.
    assert "security group" not in here and "tunnel" in here


def test_a_database_name_that_was_not_entered_is_not_called_wrong() -> None:
    exc = _pg('connection failed: FATAL:  database "app" does not exist')
    _header, body = explain_source_error(exc, _conn(_PG, database=None))
    assert "No database name was entered" in body


def test_what_sqlalchemy_adds_is_cut() -> None:
    exc = _mysql(1045, "Access denied for user 'app'@'10.0.0.1' (using password: YES)")
    assert "sqlalche.me" in str(exc) and "pymysql.err" in str(exc)
    result = source_connection_failure(exc, _conn(_MY), SecretValue("s3cret"))
    assert result.driver_text == (
        "MySQL error 1045: Access denied for user 'app'@'10.0.0.1' (using password: YES)"
    )
    assert result.detail == (
        f"Connection failed: {result.driver_text} — {result.header}. {result.body}"
    )
    postgres = _pg("connection timeout expired")
    assert driver_message(postgres) == "connection timeout expired"
    assert driver_message(RuntimeError(str(postgres))) == "connection timeout expired"
    assert driver_message(TimeoutError()) == "TimeoutError"


def test_the_shared_line_explains_only_an_error_of_the_source() -> None:
    config = _conn(_PG)
    refused = 'connection to server at "10.0.0.9", port 5432 failed: Connection refused'
    assert source_error_text(_pg(refused), config).startswith(f"{_NO_ANSWER}. No connection to")
    # Aurora DSQL is read without SQLAlchemy: its error must not blame the source.
    assert source_error_text(psycopg.OperationalError(refused), config) == refused
    assert source_error_text(_pg(f"{refused}\n\tIs it running?"), None) == refused
    assert source_error_text(KeyError(), config) == "KeyError"


# --- Credentials ------------------------------------------------------------------------------

_PASSWORD = "p@ss w:/?#[]'\"\\%41é&=x"


def _backslashed(text: str) -> str:
    return text.replace("\\", "\\\\").replace("'", "\\'")


@pytest.mark.parametrize(
    "text",
    [
        f"login failed with {_PASSWORD} for app",
        f"bad URL mysql+pymysql://app:{_PASSWORD}@db.example.com:3306/shop",
        f"bad URL postgresql://app:{quote(_PASSWORD, safe='')}@db.example.com/shop",
        f"rejected: {quote(_PASSWORD)}",
        f"rejected: {quote_plus(_PASSWORD)}",
        f"rejected: {quote(_PASSWORD, safe='').lower()}",
        f"rejected: {_backslashed(_PASSWORD)}",
        f"invalid dsn: host=db.example.com password='{_backslashed(_PASSWORD)}' user=app",
        "invalid config: " + json.dumps({"user": "app", "password": _PASSWORD}),
        "invalid config: " + repr({"user": "app", "password": _PASSWORD}),
    ],
)
def test_the_password_is_removed_in_every_spelling(text: str) -> None:
    for conn, exc in (
        (_conn(_MY), _mysql(2003, text)),
        (_conn(_PG), _pg(text)),
        (_conn(_PG), RuntimeError(text)),
    ):
        result = source_connection_failure(exc, conn, SecretValue(_PASSWORD))
        shown = result.model_dump_json() + source_error_text(exc, conn, SecretValue(_PASSWORD))
        assert "***" in result.detail
        for part in ("p@ss", "p%40ss", "%2541", "%41", "&=x", "%26%3dx", "%26%3Dx"):
            assert part not in shown, (part, shown)


@pytest.mark.parametrize(
    "text, kept",
    [
        # Without the password at hand: a URL that was entered as the host, a connection string.
        ("Can't connect to MySQL server on 'mysql://app:hunter/2@x@db.example.com'",
         "@db.example.com"),
        ("failed to resolve host 'postgresql://app:hunter2@db.example.com': unknown",
         "@db.example.com"),
        ("invalid dsn: password=hunter2 host=db", "host=db"),
        (r"invalid dsn: password = 'hun\' hunter2' host=db", "host=db"),
        ('{"password": "hunter2", "host": "db"}', '"host": "db"'),
        ("wrong password: hunter2 for app", "for app"),
        ("host/?Action=DbConnectAdmin&X-Amz-Security-Token=hunter2%2F&X-Amz-Date=1 refused",
         "refused"),
        ("host/?X-Amz-Credential=hunter2/20270101/eu-west-1&X-Amz-Signature=hunter2 refused",
         "refused"),
        ("aws_secret_access_key = hunter2", "aws_secret_access_key"),
        ("{'SecretAccessKey': 'hunter2', 'Expiration': 1}", "Expiration"),
    ],
)
def test_credentials_are_removed_without_knowing_them(text: str, kept: str) -> None:
    clean = redact_credentials(text)
    assert "hunter" not in clean and "***" in clean and kept in clean


@pytest.mark.parametrize(
    "text",
    [
        "Access denied for user 'app'@'10.0.0.1' (using password: YES)",
        "Access denied for user 'app'@'10.0.0.1' (using password: NO)",
        'password authentication failed for user "app"',
        "Error loading SSO Token: Token for corp does not exist",
        "Credential should be scoped to a valid region",
        "The security token included in the request is expired",
    ],
)
def test_an_ordinary_text_is_not_touched(text: str) -> None:
    assert redact_credentials(text) == text


def test_the_explanation_does_not_repeat_a_credential_from_the_fields() -> None:
    url = "mysql://app:hunter2@db.example.com"
    exc = _mysql(2003, f"Can't connect to MySQL server on '{url}' ([Errno 8] nodename nor "
                       "servname provided, or not known)")
    result = source_connection_failure(exc, _conn(_MY, host=url), None)
    assert result.header == _NAME and "hunter2" not in result.model_dump_json()
    # A password that is also the user name: the texts say no more than the driver's text does.
    exc = _pg('FATAL:  password authentication failed for user "hunter2"')
    result = source_connection_failure(exc, _conn(_PG, username="hunter2"), SecretValue("hunter2"))
    assert result.header == _LOGIN and "hunter2" not in result.model_dump_json()


def test_a_long_text_is_cleaned_quickly() -> None:
    """A pattern that starts anywhere in a word costs the square of the length."""
    import time

    token = "X-Amz-Security-Token=" + "Ab%2F9" * 400
    started = time.monotonic()
    for text in ("x" * 20_000, token * 5, "password='" + "\\" * 10_000, "https://" * 2_000):
        redact_credentials(text, SecretValue(token))
    assert time.monotonic() - started < 5


def test_the_connection_test_returns_the_explanation() -> None:
    def refuse(_config):  # noqa: ANN001, ANN202
        raise _mysql(1049, "Unknown database 'shop'")

    result = SourceIntrospector(engine_factory=refuse).test_connection(_conn(_MY))
    assert (result.success, result.header) == (False, _DATABASE)
    assert result.driver_text == "MySQL error 1049: Unknown database 'shop'"


def test_the_tls_text_is_kept_with_the_drivers_own_words() -> None:
    exc = _mysql(2026, "SSL is required but the server doesn't support it")
    result = source_connection_failure(exc, _conn(_MY, require_tls=True))
    assert result.body == SOURCE_TLS_NOT_OFFERED
    assert result.driver_text.startswith("MySQL error 2026")


# --- Aurora DSQL ------------------------------------------------------------------------------

_REGION_TEXT = (
    'connection to server at "18.97.33.134", port 5432 failed: FATAL:  unable to accept '
    "connection, access denied DETAIL: Session Id: abc HINT: Credential should be scoped to a "
    "valid region."
)
_DENIED_TEXT = (
    'connection to server at "18.97.33.134", port 5432 failed: FATAL:  unable to accept '
    "connection, access denied"
)


def _target(**kw) -> TargetConnectionConfig:
    # An id that holds "iam": the cluster's name says nothing about the cause.
    values = {"cluster_endpoint": "aiamb123.dsql.eu-west-1.on.aws", "region": "eu-west-1"}
    return TargetConnectionConfig(**{**values, **kw})


@pytest.mark.parametrize(
    "exc, header, says",
    [
        (psycopg.OperationalError(_DENIED_TEXT),
         "Access denied by Aurora DSQL", "dsql:DbConnectAdmin on this cluster"),
        # Aurora DSQL words this one as a denial too.
        (psycopg.OperationalError(_REGION_TEXT), "The AWS region is wrong", '"eu-west-1"'),
        (botocore.exceptions.InvalidRegionError(region_name="eu west 1"),
         "The AWS region is wrong", "cluster endpoint"),
        (psycopg.OperationalError(f"{_DENIED_TEXT} HINT: Signature expired: 1 is now earlier"),
         "The AWS credentials have expired", "aws sso login"),
        (botocore.exceptions.UnauthorizedSSOTokenError(),
         "The AWS credentials have expired", "aws sso login"),
        (botocore.exceptions.ClientError(
            {"Error": {"Code": "ExpiredToken",
                       "Message": "The security token included in the request is expired"}},
            "AssumeRole"),
         "The AWS credentials have expired", "restart the tool"),
        (botocore.exceptions.NoCredentialsError(), "No AWS credentials found", "task role"),
        (botocore.exceptions.PartialCredentialsError(provider="env", cred_var="x"),
         "No AWS credentials found", "instance profile"),
        (botocore.exceptions.SSOTokenLoadError(error_msg="Token for corp does not exist"),
         "No AWS credentials found", "aws configure"),
        (psycopg.OperationalError("failed to resolve host 'aiamb123.dsql.eu-west-1.on.aws': "
                                  "[Errno 8] nodename nor servname provided, or not known"),
         "Cluster endpoint not found", "Aurora DSQL console"),
        (psycopg.OperationalError("connection timeout expired"),
         "The cluster cannot be reached", "PrivateLink"),
        (psycopg.OperationalError('connection is bad: connection to server at "18.97.33.134", '
                                  "port 5432 failed: Network is unreachable"),
         "The cluster cannot be reached", "route to it"),
    ],
)
def test_a_target_error_says_what_is_wrong_and_what_to_do(monkeypatch, exc, header, says) -> None:
    monkeypatch.delenv(GRANTED_CLUSTER_ENV, raising=False)

    def fail(**_kwargs):  # noqa: ANN202
        raise exc

    result = DsqlConnector(
        _target(), token_generator=lambda *_a, **_k: "t0ken-value", connect_factory=fail,
        ipv4_resolver=lambda _host: None,
    ).test_connection()
    assert result.header == header and says in result.body
    assert result.driver_text and result.driver_text.splitlines()[0] in str(exc)


@pytest.mark.parametrize(
    "text",
    [
        "An error occurred (AccessDenied) when calling the AssumeRole operation: User: x is not "
        "authorized to perform: sts:AssumeRole",
        'could not reach aiamb123.dsql.eu-west-1.on.aws',
        'Could not connect to the endpoint URL: "https://sts.eu-west-1.amazonaws.com/"',
    ],
)
def test_a_target_error_with_another_cause_is_not_explained(text: str) -> None:
    assert explain_target_error(text, _target()) is None


def test_a_url_in_the_region_is_shown_without_its_password() -> None:
    url = "postgresql://app:hunter2@db.example.com/shop"
    exc = botocore.exceptions.InvalidRegionError(region_name=url)
    header, body = explain_target_error(str(exc), _target(region=url))
    assert header == "The AWS region is wrong"
    assert "hunter2" not in body and "@db.example.com" in body


def test_another_database_role_needs_another_permission(monkeypatch) -> None:
    monkeypatch.delenv(GRANTED_CLUSTER_ENV, raising=False)
    _header, body = explain_target_error(_DENIED_TEXT, _target(username="loader"))
    assert "dsql:DbConnect on this cluster" in body and "DbConnectAdmin" not in body
    assert '"loader"' in body and "AWS IAM GRANT" in body


@pytest.mark.parametrize(
    "endpoint", ["aiamb123.dsql.eu-west-1.on.aws", "AIAMB123.dsql-x1.eu-west-1.on.aws"]
)
def test_the_granted_cluster_is_not_called_a_different_one(monkeypatch, endpoint: str) -> None:
    monkeypatch.setenv(
        GRANTED_CLUSTER_ENV, "arn:aws:dsql:eu-west-1:123456789012:cluster/aiamb123"
    )
    _header, body = explain_target_error(_DENIED_TEXT, _target(cluster_endpoint=endpoint))
    assert "different one" not in body and "dsql:DbConnectAdmin on this cluster" in body


def test_the_token_is_removed_from_every_text() -> None:
    token = (
        "aiamb123.dsql.eu-west-1.on.aws/?Action=DbConnectAdmin&X-Amz-Algorithm=AWS4-HMAC-SHA256"
        "&X-Amz-Credential=AKIDEXAMPLE%2F20270101&X-Amz-Security-Token=IQoJb3%2F%2BzZ"
        "&X-Amz-Signature=deadbeef"
    )
    for sent in (token, quote(token, safe=""), token[60:]):

        def fail(**_kwargs):  # noqa: ANN202
            raise psycopg.OperationalError(f"access denied for {sent} on this server")

        result = DsqlConnector(
            _target(), token_generator=lambda *_a, **_k: token, connect_factory=fail,
            ipv4_resolver=lambda _host: None,
        ).test_connection()
        shown = result.model_dump_json()
        assert not re.search("AKIDEXAMPLE|IQoJb3|deadbeef", shown), shown
