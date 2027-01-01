# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The IAM token goes only to the cluster it is for: the connector verifies the server's
certificate and host name before it sends anything.

The real driver connects to a TLS server on the loopback interface that speaks the first messages
of the PostgreSQL protocol and records the password it is given. Encryption alone
(``sslmode=require``) accepts any certificate, so anyone on the network path received the token
and then the rows.
"""

from __future__ import annotations

import shutil
import socket
import ssl
import struct
import subprocess
import threading
from pathlib import Path

import certifi
import psycopg
import pytest

from dsql_migrator.core.models import TargetConnectionConfig
from dsql_migrator.core.target_connection import DsqlConnector, target_error_hint

_ENDPOINT = "abcdefghijiamlmnopqrstuvwx.dsql.us-east-1.on.aws"  # an id can spell "iam"
_TOKEN = "the-iam-token"

pytestmark = pytest.mark.skipif(
    shutil.which("openssl") is None, reason="creates its test certificates with openssl"
)


@pytest.fixture(scope="module")
def certificate(tmp_path_factory):  # noqa: ANN001, ANN201
    """A self-signed certificate for a name: ``certificate(name)`` -> (certificate, key)."""
    directory = tmp_path_factory.mktemp("certificates")

    def create(name: str) -> tuple[Path, Path]:
        cert, key = directory / f"{name}.crt", directory / f"{name}.key"
        if not cert.exists():
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                 "-subj", f"/CN={name}", "-out", str(cert), "-keyout", str(key)],
                check=True, capture_output=True,
            )
        return cert, key

    return create


@pytest.fixture(autouse=True)
def _no_ca_settings(monkeypatch, tmp_path) -> None:  # noqa: ANN001
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))  # no ~/.postgresql/root.crt of this machine


class _Server:
    """Answers one connection with ``certificate`` and records the password it receives."""

    def __init__(self, certificate: tuple[Path, Path]) -> None:
        self._tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._tls.load_cert_chain(*certificate)
        self._socket = socket.create_server(("127.0.0.1", 0))
        self.port = self._socket.getsockname()[1]
        self.passwords: list[str] = []
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        def message(connection: ssl.SSLSocket) -> bytes:
            (length,) = struct.unpack("!I", connection.recv(4))
            return connection.recv(length - 4)

        plain, _ = self._socket.accept()
        with plain:
            plain.settimeout(10)
            plain.recv(8)  # SSLRequest
            plain.sendall(b"S")
            try:
                with self._tls.wrap_socket(plain, server_side=True) as connection:
                    message(connection)  # the startup message
                    connection.sendall(b"R" + struct.pack("!II", 8, 3))  # asks for the password
                    connection.recv(1)
                    self.passwords.append(message(connection).rstrip(b"\0").decode())
            except (ssl.SSLError, OSError, struct.error):
                pass  # the client refused the certificate

    def finish(self) -> list[str]:
        self._thread.join(timeout=10)
        self._socket.close()
        return self.passwords


def _connect(certificate: tuple[Path, Path]) -> tuple[list[str], str]:
    """Test the connection to a server with ``certificate``: the passwords it received and
    what the Connect screen says."""
    server = _Server(certificate)
    connector = DsqlConnector(
        TargetConnectionConfig(
            cluster_endpoint=_ENDPOINT, region="us-east-1", database="postgres", username="admin",
        ),
        token_generator=lambda *_args: _TOKEN,
        connect_factory=lambda **kwargs: psycopg.connect(**{**kwargs, "port": server.port}),
        ipv4_resolver=lambda _host: "127.0.0.1",
    )
    result = connector.test_connection()
    assert result.success is False  # the test server never completes the sign-in
    return server.finish(), result.detail


def test_a_server_with_an_unknown_certificate_gets_no_token(certificate) -> None:  # noqa: ANN001
    received, detail = _connect(certificate(_ENDPOINT))
    assert received == []
    assert "certificate verify failed" in detail
    assert "nothing was sent" in detail and "SSL_CERT_FILE" in detail
    assert certifi.where() in detail
    assert "dsql:DbConnectAdmin" not in detail  # not an IAM problem


def test_a_server_with_another_names_certificate_gets_no_token(
    certificate, monkeypatch  # noqa: ANN001
) -> None:
    other = certificate("other.example")
    monkeypatch.setenv("SSL_CERT_FILE", str(other[0]))
    received, detail = _connect(other)
    assert received == []
    assert "does not match host name" in detail
    assert "nothing was sent" in detail and "Check the cluster endpoint" in detail
    assert "dsql:DbConnectAdmin" not in detail


def test_ssl_cert_file_adds_the_ca_of_a_proxy_that_inspects_tls(
    certificate, monkeypatch  # noqa: ANN001
) -> None:
    # Also: connecting to the pinned IPv4 address still verifies the endpoint's name.
    mine = certificate(_ENDPOINT)
    monkeypatch.setenv("SSL_CERT_FILE", str(mine[0]))
    received, _detail = _connect(mine)
    assert received == [_TOKEN]


@pytest.mark.parametrize("value", ["", "  ", "/no/such/bundle.pem"])
def test_an_ssl_cert_file_that_names_no_file_is_ignored(
    value: str, certificate, monkeypatch  # noqa: ANN001
) -> None:
    monkeypatch.setenv("SSL_CERT_FILE", value)
    received, detail = _connect(certificate(_ENDPOINT))
    assert received == []
    assert certifi.where() in detail


def test_an_unreadable_ssl_cert_file_is_named(
    certificate, monkeypatch, tmp_path  # noqa: ANN001
) -> None:
    broken = tmp_path / "bundle.pem"
    broken.write_text("not a certificate")
    monkeypatch.setenv("SSL_CERT_FILE", str(broken))
    received, detail = _connect(certificate(_ENDPOINT))
    assert received == []
    assert f"The CA certificates in {broken} could not be read" in detail


def test_the_environment_cannot_switch_the_verification_off(
    certificate, monkeypatch  # noqa: ANN001
) -> None:
    monkeypatch.setenv("PGSSLMODE", "require")
    monkeypatch.setenv("PGSSLROOTCERT", str(certificate(_ENDPOINT)[0]))
    received, _detail = _connect(certificate(_ENDPOINT))
    assert received == []


def test_a_load_that_meets_the_refusal_says_the_same() -> None:
    error = RuntimeError("OperationalError: SSL error: certificate verify failed")
    assert "SSL_CERT_FILE" in (target_error_hint(error) or "")


def test_the_bundle_holds_the_roots_aurora_dsql_uses() -> None:
    bundle = Path(certifi.where()).read_text(encoding="utf-8")
    for root in range(1, 5):
        assert f"Amazon Root CA {root}" in bundle
