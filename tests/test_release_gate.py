# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Offline guards for the live release gate (scripts/release_gate.py).

The gate's VALUE is that it fails when a live DSQL connection can't be made or its
options are rejected (the v0.1.438 lc_numeric regression class). These tests prove the
gate FAILS CLOSED — it never reports PASS when the target is unset or the real connector
raises — without touching AWS. (The gate's happy path is exercised live before a release,
not in CI; only the ``--roundtrip`` load through the Full Load write path also runs here,
on doubles, so its code path is covered and its read-back check fails closed.)
"""
from __future__ import annotations

import importlib
import os
import sys

import pytest

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(_ROOT, "scripts"))


@pytest.fixture()
def gate(monkeypatch):
    mod = importlib.import_module("release_gate")
    # Neutralize any real .env so cfg() sees only what the test sets.
    monkeypatch.setattr(mod, "_ENV", {}, raising=False)
    for k in ("TARGET_ENDPOINT", "TARGET_REGION", "TARGET_DATABASE", "TARGET_USERNAME"):
        monkeypatch.delenv(k, raising=False)
    return mod


def test_gate_fails_closed_when_target_unset(gate):
    ok, detail = gate.check_dsql(roundtrip=False)
    assert ok is False
    assert "TARGET_ENDPOINT" in detail


def test_gate_fails_closed_when_dsql_connect_raises(gate, monkeypatch):
    # A configured target, but the REAL connector raises (as it did on the lc_numeric
    # FATAL). The gate must surface that as FAIL, never swallow it into PASS.
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")

    import dsql_migrator.core.target_connection as tc

    class _Boom:
        def __init__(self, *a, **k):
            pass

        def connect(self):
            raise RuntimeError('FATAL: setting configuration parameter "lc_numeric" not supported')

    monkeypatch.setattr(tc, "DsqlConnector", _Boom)
    ok, detail = gate.check_dsql(roundtrip=False)
    assert ok is False
    assert "FAILED" in detail and "lc_numeric" in detail


class _DbError(Exception):
    """A driver error carrying its SQLSTATE, as psycopg's errors do."""

    def __init__(self, sqlstate: str, message: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _GateServer:
    """The scratch statements of ``--roundtrip`` against an in-memory target, reached by
    every connection the (doubled) connector opens -- the gate's own and the importer's.

    ``faults`` maps a statement prefix to the outcomes of its next statements, in order:
    an error to raise, or ``None`` to run it. ``lose_connection_on`` is a prefix whose
    statement loses the connection (08006); every statement after it raises 08003."""

    def __init__(self, *, lose_a_row: bool = False, lose_connection_on: str = "") -> None:
        self.gate_rows: list = []
        self.importer_inserts: list = []  # the rendered statements as sent, in order
        self.importer_params: list = []  # their parameters, as bound
        self.statements: list = []  # every statement, in order
        self.lose_a_row = lose_a_row
        self.faults: dict = {}
        self.lose_connection_on = lose_connection_on
        self.lost = False


class _GateCursor:
    def __init__(self, server: _GateServer) -> None:
        self._server = server
        self._result: list = []
        self.rowcount = -1

    def execute(self, query, params=None):
        from decimal import Decimal

        text = query if isinstance(query, str) else query.as_string(None)
        server = self._server
        server.statements.append(text)
        if server.lost:
            raise _DbError("08003", "the connection is closed")
        for prefix, outcomes in server.faults.items():
            outcome = outcomes.pop(0) if text.startswith(prefix) and outcomes else None
            if outcome is not None:
                raise outcome
        if server.lose_connection_on and text.startswith(server.lose_connection_on):
            server.lost = True
            raise _DbError("08006", "SSL connection has been closed unexpectedly")
        if text == "SELECT 1":
            self._result = [(1,)]
        elif text.startswith("SHOW "):
            self._result = [("ISO",)]
        elif text.startswith(("DROP SCHEMA", "CREATE SCHEMA", "CREATE TABLE")):
            self._result = []
        elif text.startswith('INSERT INTO "release_gate_smoke"."gate" '):
            self._result = []  # the literal one-row INSERT
        elif text.startswith("SELECT amount, note"):
            self._result = [(Decimal("3.14"), "gate")]
        elif text.startswith('INSERT INTO "release_gate_smoke"."gate_rows" '):
            server.importer_inserts.append(text)
            server.importer_params.append(list(params))
            width = 8
            rows = [tuple(params[i : i + width]) for i in range(0, len(params), width)]
            server.gate_rows.extend(rows)
            self.rowcount = len(rows)
        elif text.startswith("SELECT id, amount, note, ts"):
            rows = sorted(server.gate_rows, key=lambda row: row[0])
            self._result = rows[:-1] if server.lose_a_row else rows
        else:
            raise AssertionError(f"unexpected statement: {text[:80]}")

    def fetchone(self):
        return self._result[0]

    def fetchall(self):
        return list(self._result)

    def close(self):
        pass


class _GateConnection:
    def __init__(self, server: _GateServer) -> None:
        self._server = server
        self.autocommit = True

    def cursor(self):
        return _GateCursor(self._server)

    def close(self):
        pass


def _doubled_connector(monkeypatch, server: _GateServer) -> None:
    import dsql_migrator.core.target_connection as tc

    class _Connector:
        def __init__(self, *a, **k):
            pass

        def connect(self):
            return _GateConnection(server)

    monkeypatch.setattr(tc, "DsqlConnector", _Connector)


def test_roundtrip_loads_rows_through_the_full_load_write_path(gate, monkeypatch):
    # The --roundtrip tier runs the real BatchedImporter on the connector's connections:
    # rendered multi-row INSERTs with $n placeholders, two rows per batch.
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    server = _GateServer()
    _doubled_connector(monkeypatch, server)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is True, detail
    assert ("importer round-trip ok (5 rows in 3 multi-row INSERTs, inet/cidr/macaddr "
            "included)") in detail
    inserts = server.importer_inserts
    assert len(inserts) == 3
    assert inserts[0] == inserts[1] == (
        'INSERT INTO "release_gate_smoke"."gate_rows" ("id", "amount", "note", "ts", '
        '"pct%off", "ip", "net", "mac") VALUES ($1, $2, $3, $4, $5, $6, $7, $8), '
        '($9, $10, $11, $12, $13, $14, $15, $16) '
    )
    assert inserts[2].endswith("VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ")
    # The values were bound, never interpolated -- the placeholder-looking one included.
    assert all("100%" not in text for text in inserts)
    assert [row[0] for row in server.gate_rows] == [1, 2, 3, 4, 5]


def test_roundtrip_round_trips_native_network_address_columns(gate, monkeypatch):
    # FAILS WITHOUT THE FIX: the live gate never exercised Aurora DSQL's parsing of the
    # inet, cidr and macaddr types Schema Conversion keeps native since v0.1.592.
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    server = _GateServer()
    _doubled_connector(monkeypatch, server)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is True, detail
    (create,) = [s for s in server.statements if '"gate_rows" (' in s and "CREATE" in s]
    assert create.endswith('"pct%off" integer, ip inet, net cidr, mac macaddr)')
    # Each value is sent as a Python str -- psycopg's unknown-typed literal, the way Full Load
    # binds a network-address value it read as text -- never interpolated.
    sent = [value for params in server.importer_params for value in params]
    for value in ("192.0.2.1/32", "2001:db8::/32", "08:00:2b:01:02:03", "::ffff:1.2.3.4/128"):
        assert value in sent
        assert all(value not in text for text in server.importer_inserts)
    # Read back as their text output, which the gate compares value for value.
    (select,) = [s for s in server.statements if s.startswith("SELECT id, amount, note, ts")]
    assert ('"pct%off", CAST(ip AS text), CAST(net AS text), CAST(mac AS text) FROM '
            '"release_gate_smoke"."gate_rows" ORDER BY id') in select
    # Still a scratch table: the scratch schema is dropped at the end.
    assert server.statements[-1] == 'DROP SCHEMA IF EXISTS "release_gate_smoke" CASCADE'


def test_roundtrip_fails_closed_when_a_network_value_comes_back_different(gate, monkeypatch):
    # A text output that differs from what was sent (e.g. a dropped netmask) fails the gate.
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    server = _GateServer()
    _doubled_connector(monkeypatch, server)
    real_execute = _GateCursor.execute

    def _execute(self, query, params=None):
        real_execute(self, query, params)
        text = query if isinstance(query, str) else query.as_string(None)
        if text.startswith("SELECT id, amount, note, ts"):
            self._result = [
                tuple("192.0.2.1" if v == "192.0.2.1/32" else v for v in row)
                for row in self._result
            ]

    monkeypatch.setattr(_GateCursor, "execute", _execute)
    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert "mismatch on id(s) [1]" in detail


def test_roundtrip_fails_closed_when_the_rows_do_not_come_back(gate, monkeypatch):
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    _doubled_connector(monkeypatch, _GateServer(lose_a_row=True))

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert "DSQL smoke FAILED" in detail and "mismatch on id(s) [5]" in detail


_CONFLICT = "change conflicts with another transaction, retry as needed (OC000)"
_CREATE_GATE = 'CREATE TABLE "release_gate_smoke"."gate" ('
_DROP = 'DROP SCHEMA IF EXISTS "release_gate_smoke" CASCADE'


@pytest.fixture()
def slept(gate, monkeypatch):
    """The gate's backoff sleeps, recorded instead of slept."""
    calls: list = []
    monkeypatch.setattr(gate, "_sleep", calls.append, raising=False)
    return calls


def _roundtrip_server(monkeypatch, **kwargs) -> _GateServer:
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    server = _GateServer(**kwargs)
    _doubled_connector(monkeypatch, server)
    return server


def _fail(server: _GateServer, prefix: str, sqlstate: str, message: str, times: int = 1):
    server.faults[prefix] = [_DbError(sqlstate, message)] * times


@pytest.mark.parametrize(
    ("prefix", "step"),
    [
        ("DROP SCHEMA", "DROP SCHEMA (before)"),
        ("CREATE SCHEMA", "CREATE SCHEMA"),
        (_CREATE_GATE, "CREATE TABLE gate"),
        ('INSERT INTO "release_gate_smoke"."gate" ', "INSERT gate"),
        ("SELECT amount, note", "SELECT gate"),
        ('CREATE TABLE "release_gate_smoke"."gate_rows"', "CREATE TABLE gate_rows"),
        ("SELECT id, amount, note, ts", "SELECT gate_rows"),
    ],
)
def test_an_occ_conflict_on_a_scratch_statement_is_retried_and_listed(
    gate, slept, monkeypatch, prefix, step
):
    # FAILS WITHOUT THE FIX: one 40001 (OC000 / OC001) on any of the gate's own scratch
    # statements failed the gate, though the tool retries a 40001 on every DDL and batch.
    server = _roundtrip_server(monkeypatch)
    _fail(server, prefix, "40001", _CONFLICT)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is True, detail
    assert detail.endswith(f"; OCC retries: {step}")
    assert slept == [1.0]
    assert server.statements[-1] == _DROP


def test_a_step_retried_several_times_is_listed_with_its_count(gate, slept, monkeypatch):
    server = _roundtrip_server(monkeypatch)
    _fail(server, _CREATE_GATE, "40001", _CONFLICT, times=3)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is True, detail
    assert detail.endswith("; OCC retries: CREATE TABLE gate x3")
    assert slept == [1.0, 2.0, 4.0]


def test_an_occ_conflict_that_outlasts_the_retries_fails_naming_the_step(
    gate, slept, monkeypatch
):
    # FAILS WITHOUT THE FIX: the FAIL line named neither the step nor the SQLSTATE.
    server = _roundtrip_server(monkeypatch)
    _fail(server, "CREATE SCHEMA", "40001", _CONFLICT, times=99)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert detail == (
        f"DSQL smoke FAILED: CREATE SCHEMA (SQLSTATE 40001, 6 attempts): {_CONFLICT}"
    )
    assert slept == [1.0, 2.0, 4.0, 8.0, 16.0]  # bounded: about 31 s
    assert server.statements.count('CREATE SCHEMA "release_gate_smoke"') == 6


def test_an_error_other_than_an_occ_conflict_fails_at_once(gate, slept, monkeypatch):
    # Guard: only a 40001 is retried; a refused statement fails the gate at once.
    server = _roundtrip_server(monkeypatch)
    _fail(server, _CREATE_GATE, "0A000", "unsupported feature", times=99)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert "unsupported feature" in detail
    assert slept == []
    assert len([s for s in server.statements if s.startswith(_CREATE_GATE)]) == 1


def test_a_failure_after_create_schema_still_drops_the_scratch_schema(
    gate, slept, monkeypatch
):
    # FAILS WITHOUT THE FIX: the closing DROP SCHEMA never ran, leaving the schema behind.
    server = _roundtrip_server(monkeypatch)
    _fail(server, _CREATE_GATE, "0A000", "unsupported feature")

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert server.statements[-1] == _DROP
    assert detail == "DSQL smoke FAILED: CREATE TABLE gate (SQLSTATE 0A000): unsupported feature"


def test_a_cleanup_drop_that_also_fails_never_hides_the_first_error(
    gate, slept, monkeypatch
):
    # FAILS WITHOUT THE FIX: the connection is lost on CREATE TABLE gate, so the cleanup
    # DROP SCHEMA fails too; the gate's FAIL line names the first error, then the cleanup's.
    _roundtrip_server(monkeypatch, lose_connection_on=_CREATE_GATE)

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert detail == (
        "DSQL smoke FAILED: CREATE TABLE gate (SQLSTATE 08006): SSL connection has been "
        "closed unexpectedly (cleanup DROP SCHEMA also failed: DROP SCHEMA (after) "
        "(SQLSTATE 08003): the connection is closed)"
    )


def test_a_cleanup_drop_that_fails_after_a_clean_round_trip_fails_the_gate(
    gate, slept, monkeypatch
):
    # Guard: a scratch schema left behind is no pass.
    server = _roundtrip_server(monkeypatch)
    # The first DROP SCHEMA runs; the closing one fails.
    server.faults["DROP SCHEMA"] = [None, _DbError("XX000", "internal error")]

    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert detail == "DSQL smoke FAILED: DROP SCHEMA (after) (SQLSTATE XX000): internal error"


def test_a_connect_failure_is_never_retried(gate, slept, monkeypatch):
    # Guard: the connection-option class this gate exists for fails at connect, which no
    # retry reaches -- even an error that carries SQLSTATE 40001.
    monkeypatch.setenv("TARGET_ENDPOINT", "c.dsql.ap-northeast-2.on.aws")
    import dsql_migrator.core.target_connection as tc

    connects: list = []

    class _Conflicting:
        def __init__(self, *a, **k):
            pass

        def connect(self):
            connects.append(1)
            raise _DbError("40001", _CONFLICT)

    monkeypatch.setattr(tc, "DsqlConnector", _Conflicting)
    ok, detail = gate.check_dsql(roundtrip=True)

    assert ok is False
    assert detail.startswith("DSQL connect FAILED")
    assert connects == [1] and slept == []


def test_main_exits_non_zero_when_a_check_fails(gate, monkeypatch):
    # Guard: the gate exits 1 on FAIL; piped through tee or tail, the pipe's status is the
    # last command's, so a runbook that pipes it needs set -o pipefail.
    monkeypatch.setattr(gate, "check_dsql", lambda roundtrip: (False, "boom"))
    monkeypatch.setattr(sys, "argv", ["release_gate.py", "--skip-source"])

    assert gate.main() == 1


def test_source_check_skips_when_unconfigured(gate, monkeypatch):
    for k in ("DB_HOST", "DB_PASSWORD", "SOURCE_TYPE"):
        monkeypatch.delenv(k, raising=False)
    ok, detail = gate.check_source()
    assert ok is True
    assert "skipped" in detail.lower()
