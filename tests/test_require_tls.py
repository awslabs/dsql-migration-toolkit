# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Require TLS for the source connection: off changes nothing; on refuses plaintext everywhere.

The drivers (PyMySQL, libpq, Debezium) use TLS when the server offers it and otherwise fall
back to plaintext. A loopback server that offers no TLS shows what the real drivers do.
"""

from __future__ import annotations

import asyncio
import socket
import ssl
import struct
import threading
from pathlib import Path
from types import SimpleNamespace

import pymysql
import pytest

from dsql_migrator.config import SecretValue, load_connect_defaults
from dsql_migrator.core import cdc_deployer, cdc_pg_slot
from dsql_migrator.core.cdc import CDC_SOURCE_REQUIRE_TLS_PARAM, CdcPipelineOrchestrator
from dsql_migrator.core.cdc_connector_diagnosis import diagnose_connector_log
from dsql_migrator.core.cdc_deployer import run_cdc_start
from dsql_migrator.core.cdc_postgres import (
    dispatch_cdc_infra_params,
    dispatch_cdc_stack_params,
    dispatch_source_config,
)
from dsql_migrator.core.introspector import (
    PG_ROOT_CERT_REFUSED,
    SOURCE_TLS_NOT_OFFERED,
    SourceIntrospector,
    build_source_engine,
)
from dsql_migrator.core.models import (
    ConnectionResult,
    SourceConnectionConfig,
    SourceType,
    TableDef,
)
from dsql_migrator.core.mysql_start_point_fence import build_fence_engine
from dsql_migrator.core.session_state_store import SessionSnapshot
from dsql_migrator.core.source_dialect import postgres as pg_dialect
from dsql_migrator.ui.connect import check_source_connection

from tests.test_cdc_deploy_stages import SINK, SRC, STACK, _FakeDeployer, _FakeHandle, _watermark
from tests.test_cdc_exact_table_include import _resolve, _template
from tests.test_rr_a1_cdc_teardown_paths import _reconnect
from tests.test_rr_int_teardown_retry_source import SOURCE_A, _retry, page  # noqa: F401
from tests.test_ui_connect_ai_status import _render

_PW = SecretValue("pw")
_BOTH = [SourceType.MYSQL, SourceType.POSTGRES]


def _config(source_type: SourceType, *, require_tls: bool = False, **kw) -> SourceConnectionConfig:
    fields = {"host": "db.example", "port": 1234, "database": "app", "username": "reader", **kw}
    return SourceConnectionConfig(source_type=source_type, require_tls=require_tls, **fields)


# --- the drivers, against a server that offers no TLS ----------------------------------------


def _serve_mysql(sock: socket.socket, got: list) -> None:
    capabilities = 0xF7FF | (0x0008 << 16)  # everything the driver needs but CLIENT_SSL
    assert not capabilities & 0x0800
    greeting = (
        b"\x0a8.0.40\x00" + struct.pack("<I", 7) + b"12345678\x00"
        + struct.pack("<H", capabilities & 0xFFFF) + b"\x2d" + struct.pack("<H", 2)
        + struct.pack("<H", capabilities >> 16) + b"\x15" + b"\x00" * 10
        + b"123456789012\x00" + b"mysql_native_password\x00"
    )
    sock.sendall(struct.pack("<I", len(greeting))[:3] + b"\x00" + greeting)
    data = sock.recv(4096)
    got.append(data)
    if data:
        error = b"\xff" + struct.pack("<H", 1045) + b"#28000Access denied"
        sock.sendall(struct.pack("<I", len(error))[:3] + b"\x02" + error)


def _serve_postgres(sock: socket.socket, got: list) -> None:
    while True:
        data = sock.recv(4096)
        if len(data) == 8:  # SSLRequest (or GSSENCRequest): refused
            sock.sendall(b"N")
            continue
        got.append(data)
        if data:
            body = b"SFATAL\x00C28P01\x00Mpassword authentication failed\x00\x00"
            sock.sendall(b"E" + struct.pack(">I", len(body) + 4) + body)
        return


@pytest.fixture
def plaintext_server():
    """Start a loopback server that offers no TLS: ``start(engine) -> (port, received)``."""
    listeners: list = []

    def start(source_type: SourceType):
        listener = socket.create_server(("127.0.0.1", 0))
        listeners.append(listener)
        got: list = []
        serve = _serve_mysql if source_type is SourceType.MYSQL else _serve_postgres

        def loop() -> None:
            while True:
                try:
                    sock, _addr = listener.accept()
                except OSError:
                    return
                with sock:
                    sock.settimeout(5)
                    try:
                        serve(sock, got)
                    except OSError:
                        pass

        threading.Thread(target=loop, daemon=True).start()
        return listener.getsockname()[1], got

    yield start
    for listener in listeners:
        listener.close()


@pytest.mark.parametrize("source_type", _BOTH)
def test_a_server_without_tls_is_refused_only_when_tls_is_required(
    source_type, plaintext_server, monkeypatch
) -> None:
    monkeypatch.setenv("PGSSLMODE", "disable")  # the environment must not weaken it
    port, got = plaintext_server(source_type)
    where = {"host": "127.0.0.1", "port": port}

    result = check_source_connection(_config(source_type, require_tls=True, **where), _PW)
    assert result.success is False
    assert result.detail == f"Connection failed: {SOURCE_TLS_NOT_OFFERED}"
    assert not any(b"reader" in data for data in got)  # no login was sent

    monkeypatch.delenv("PGSSLMODE")
    result = check_source_connection(_config(source_type, **where), _PW)
    assert "denied" in result.detail or "authentication failed" in result.detail
    assert any(b"reader" in data for data in got)  # the default went on without TLS


def _connect_args(engine) -> dict:  # noqa: ANN001
    try:
        return engine.dialect.create_connect_args(engine.url)[1]
    finally:
        engine.dispose()


def test_mysql_requires_tls_without_checking_the_certificate() -> None:
    config = _config(SourceType.MYSQL, require_tls=True)
    for engine in (build_source_engine(config, _PW), build_fence_engine(config, _PW)):
        args = _connect_args(engine)
        for _ in range(2):  # the pool reuses these arguments for every connection
            connection = pymysql.connect(**args, defer_connect=True)
            assert connection._ssl_required is True
            assert connection.ctx.verify_mode is ssl.CERT_NONE
            assert connection.ctx.check_hostname is False
    for engine in (
        build_source_engine(_config(SourceType.MYSQL), _PW),
        build_fence_engine(_config(SourceType.MYSQL), _PW),
    ):
        assert "ssl" not in _connect_args(engine) and not engine.url.query


def test_every_postgresql_engine_requires_tls() -> None:
    def engines(config):  # noqa: ANN001, ANN202
        read = build_source_engine(config, _PW)
        # The TimeZone probe is built from the read engine's URL alone.
        return read, cdc_pg_slot.build_pg_source_write_engine(config, _PW), (
            pg_dialect._settings_probe_engine(read.url)
        )

    for engine in engines(_config(SourceType.POSTGRES, require_tls=True)):
        assert _connect_args(engine)["sslmode"] == "require"
    for engine in engines(_config(SourceType.POSTGRES)):
        assert "sslmode" not in _connect_args(engine)


# --- the setting: payloads, .env, Connect ------------------------------------------------------


def test_the_setting_is_left_out_of_a_payload_while_off() -> None:
    assert "require_tls" not in _config(SourceType.MYSQL).model_dump()
    on = _config(SourceType.MYSQL, require_tls=True)
    assert SourceConnectionConfig.model_validate_json(on.model_dump_json()) == on
    old = {"host": "h", "port": 3306}
    assert SourceConnectionConfig.model_validate(old).require_tls is False

    assert "source_require_tls" not in SessionSnapshot(session_id="s").model_dump()
    kept = SessionSnapshot(session_id="s", source_require_tls=True)
    assert SessionSnapshot.model_validate_json(kept.model_dump_json()).source_require_tls is True


@pytest.mark.parametrize("require_tls", [True, False])
def test_a_restored_session_keeps_the_setting(require_tls) -> None:
    from dsql_migrator.ui.session_persistence import (
        apply_session_snapshot,
        capture_session_snapshot,
    )
    from tests.test_rr_a4_session_signature import _states

    states = _states()
    states[0].set_source(_config(SourceType.POSTGRES, require_tls=require_tls), _PW)
    snapshot = capture_session_snapshot("s1", *states)
    fresh = _states()
    apply_session_snapshot(snapshot, *fresh)
    assert fresh[0].source_config.require_tls is require_tls


@pytest.mark.parametrize(
    "value, expected", [("true", True), ("1", True), ("false", False), ("", False), (None, False)]
)
def test_the_environment_sets_the_default(value, expected) -> None:
    env = {} if value is None else {"DB_REQUIRE_TLS": value}
    assert load_connect_defaults(env).source_require_tls is expected


def _switch(ui):  # noqa: ANN001, ANN202
    return next(el for el in ui.els if el.kind == "switch" and el.text == "Require TLS")


def test_the_connect_switch_needs_a_new_test_and_reaches_the_config() -> None:
    def setup(state) -> None:  # noqa: ANN001
        state.set_source(_config(SourceType.MYSQL), _PW, password_typed=True)
        state.set_source_verified(True)
        state.set_target_verified(True)

    tested: list = []

    def tester(config, _password):  # noqa: ANN001, ANN202
        tested.append(config)
        return ConnectionResult(success=False, detail="refused")

    ui, state = _render(setup, source_tester=tester)
    assert _switch(ui).value is False
    _switch(ui).set_value(True)
    assert state.source_verified is False and state.workflow_unlocked()  # progress is kept
    asyncio.run(ui.find_button("Test source connection").click())
    assert tested[0].require_tls is True and state.source_config.require_tls is True


@pytest.mark.parametrize(
    "source, expected",
    [
        (None, True),
        # Restored: no password yet, so it must be tested again and .env applies to it.
        ((_config(SourceType.MYSQL), None), True),
        # Tested in this session with the switch off: that choice stays.
        ((_config(SourceType.MYSQL), _PW), False),
    ],
)
def test_the_connect_switch_starts_from_the_session_or_the_environment(source, expected) -> None:
    defaults = load_connect_defaults({"DB_REQUIRE_TLS": "true"})
    ui, _state = _render(
        lambda state: source and state.set_source(*source), defaults=defaults
    )
    assert _switch(ui).value is expected


def test_the_switch_says_a_running_cdc_does_not_change() -> None:
    ui, _state = _render(lambda state: None)
    text = next(el.text for el in ui.els if "connect only over TLS" in str(el.text))
    assert "next Start CDC" in text and "Stop CDC first" in text


@pytest.mark.parametrize("source_type, require_tls, named", [
    (SourceType.POSTGRES, True, True),
    (SourceType.POSTGRES, False, False),
    (SourceType.MYSQL, True, False),
])
def test_a_certificate_libpq_refuses_is_explained(source_type, require_tls, named) -> None:
    # libpq checks the certificate under sslmode=require when it finds a root CA file.
    def refuse(_config):  # noqa: ANN001, ANN202
        raise RuntimeError("connection failed: SSL error: certificate verify failed")

    result = SourceIntrospector(engine_factory=refuse).test_connection(
        _config(source_type, require_tls=require_tls)
    )
    assert result.success is False
    assert (result.detail == f"Connection failed: {PG_ROOT_CERT_REFUSED}") is named


def test_turning_it_on_keeps_the_teardowns_source_identity() -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import _session_source_identity

    off, on = (
        SimpleNamespace(source_config=_config(SourceType.POSTGRES, require_tls=value))
        for value in (False, True)
    )
    assert _session_source_identity(off) == _session_source_identity(on)


# --- CDC ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "resource, key, value",
    [
        ("DebeziumSourceConnector", "database.ssl.mode", "required"),
        ("PostgresSourceConnector", "database.sslmode", "require"),
    ],
)
def test_the_template_requires_tls_on_the_source_connector(resource, key, value) -> None:
    doc = _template()
    param = doc["Parameters"][CDC_SOURCE_REQUIRE_TLS_PARAM]
    assert param["Default"] == "false" and param["AllowedValues"] == ["true", "false"]
    node = doc["Resources"][resource]["Properties"]["ConnectorConfiguration"][key]
    params = {"AWS::NoValue": None}
    assert _resolve(node, doc, {**params, CDC_SOURCE_REQUIRE_TLS_PARAM: "true"}) == value
    # Off: the key is omitted, so an existing connector's configuration does not change.
    assert _resolve(node, doc, {**params, CDC_SOURCE_REQUIRE_TLS_PARAM: "false"}) is None


def _params(source_type: SourceType, require_tls: bool, *, infra: bool = False):  # noqa: ANN202
    tables = [TableDef(name="shop.orders", columns=[], primary_key=["id"])]
    source = dispatch_source_config(
        source_type, tables, _watermark(), database="app", stack_name=STACK,
        require_tls=require_tls,
    )
    assert source.require_tls is require_tls
    assert ("require_tls" in source.model_dump()) is require_tls
    sink = CdcPipelineOrchestrator().build_sink_config("dsql-sink", tables, "dlq")
    if not infra:
        return dispatch_cdc_stack_params(source, sink, target_endpoint="ep.on.aws")
    return dispatch_cdc_infra_params(
        source, sink, vpc_id="vpc-1", plugin_bucket_arn="", debezium_plugin_s3_key="",
        dsql_sink_plugin_s3_key="", source_db_hostname="h", source_secret_arn="",
        source_secret_name="", dsql_cluster_arn="", target_endpoint="ep.on.aws",
    )


@pytest.mark.parametrize("infra", [False, True])
@pytest.mark.parametrize("source_type", _BOTH)
def test_the_builders_send_the_parameter_only_when_on(source_type, infra) -> None:
    off, on = (_params(source_type, value, infra=infra).filled for value in (False, True))
    assert [pair for pair in on if pair not in off] == [(CDC_SOURCE_REQUIRE_TLS_PARAM, "true")]
    assert [pair for pair in off if pair not in on] == []


@pytest.mark.parametrize("require_tls", [True, False])
@pytest.mark.parametrize("source_type", _BOTH)
def test_the_uis_start_sends_the_sources_setting(source_type, require_tls) -> None:
    from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_ui

    session = SimpleNamespace(source_config=_config(source_type, require_tls=require_tls))
    _source, _sink, params = _cdc_ui._cdc_start_connector_params(
        DataMigrationState(), session,
        [TableDef(name="shop.orders", columns=[], primary_key=["id"])],
        watermark=_watermark(), seed=_watermark(), start_facts=None, exclude_list=None,
    )
    assert dict(params.filled).get(CDC_SOURCE_REQUIRE_TLS_PARAM) == (
        "true" if require_tls else None
    )


def test_the_uis_infrastructure_deploy_carries_the_sources_setting(monkeypatch) -> None:
    from dsql_migrator.core.cdc import MskSeedAdmission
    from dsql_migrator.ui.data_migration import _cdc_ui
    from tests.test_ui_data_migration import _drive_infra_deploy_submit

    built: list = []
    real = _cdc_ui.dispatch_source_config
    monkeypatch.setattr(
        _cdc_ui, "dispatch_source_config",
        lambda *args, **kwargs: built.append(real(*args, **kwargs)) or built[-1],
    )
    monkeypatch.setattr(_cdc_ui, "_cdc_source_require_tls", lambda _session: True)
    _drive_infra_deploy_submit(monkeypatch, admission=MskSeedAdmission())
    assert [config.require_tls for config in built] == [True]


def _start(require_tls: bool, stack: dict, *, running: bool = False) -> list:
    params = _params(SourceType.MYSQL, require_tls)
    current = {"DeploySink": "true", "MskBootstrapServers": "b-1:9098", **stack}
    if running:  # deployed with exactly this configuration, but for ``stack``
        current = {**dict(_params(SourceType.MYSQL, False).filled), **current}
    states = ["RUNNING"] if running else ["CREATING", "RUNNING"]
    deployer = _FakeDeployer(
        connector_states={SRC: list(states), SINK: list(states)}, discovery_params=current
    )
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=params, deployer=deployer,
        on_log=lambda _ts, _msg: None, sleep=lambda _s: None, watermark=_watermark(),
        template_body="BUNDLED", connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
    )
    return [dict(update).get(CDC_SOURCE_REQUIRE_TLS_PARAM) for update in deployer.updates]


def test_start_cdc_sends_it_when_on_and_turns_it_back_off() -> None:
    carries = {CDC_SOURCE_REQUIRE_TLS_PARAM: "true"}
    assert _start(True, {}) == ["true"]
    assert _start(False, {}) == [None]  # an older stack is sent nothing
    assert _start(False, carries) == ["false"]
    # Running connectors are updated when it changed, and left alone when it did not.
    assert _start(True, {}, running=True) == ["true"]
    assert _start(True, carries, running=True) == []
    assert _start(False, carries, running=True) == ["false"]
    assert _start(False, {}, running=True) == []


@pytest.mark.parametrize(
    "value, session, expected",
    [
        ("true", None, True), ("false", None, False), (None, None, False),
        # The session's setting may have changed since the stack was started: it wins.
        (None, True, True), ("false", True, True), ("true", False, False),
    ],
)
def test_the_teardown_drops_the_slot_with_the_sessions_setting_else_the_stacks(
    monkeypatch, value, session, expected
) -> None:
    seen: list = []

    def connect(config, _password):  # noqa: ANN001, ANN202
        seen.append(config.require_tls)
        raise RuntimeError("stop here")

    monkeypatch.setattr(cdc_pg_slot, "pg_source_write_connection", connect)
    stack = {"SourceDbHostname": "pg.example", "PgDatabaseName": "app"}
    if value is not None:
        stack[CDC_SOURCE_REQUIRE_TLS_PARAM] = value
    cdc_deployer._drop_pg_source_replication(
        SimpleNamespace(log=lambda _m: None), stack_name=STACK, stack_params=stack,
        region=None, aws_profile=None, source_credentials=("u", "pw"),
        source_identity=("pg.example", 5432, "app"), source_require_tls=session,
    )
    assert seen == [expected]


def test_start_over_and_its_retries_keep_the_sessions_setting(page) -> None:
    page.session.source_config = page.session.source_config.model_copy(
        update={"require_tls": True}
    )
    page.hooks["on_reset_cdc"]("delete")
    job = page.state.cdc_teardown_job_id
    page.hooks["on_reset"]()
    page.jm.run(job)
    assert page.calls["delete"][-1]["source_require_tls"] is True
    # The session is empty now: the retry still knows, and so does the next one.
    assert _retry(page)["source_require_tls"] is True
    assert _retry(page)["source_require_tls"] is True
    # Reconnected to the same source with it off: the live choice.
    _reconnect(page.session, host=SOURCE_A[0], user="u", password="pw")
    assert _retry(page)["source_require_tls"] is False


def test_the_cdc_steps_delete_passes_it_for_its_own_stack_only(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_ui

    seen: list = []
    monkeypatch.setattr(cdc_deployer, "build_cdc_stack_deployer", lambda *a, **k: None)
    monkeypatch.setattr(
        cdc_deployer, "run_cdc_delete", lambda _h, **kw: seen.append(kw["source_require_tls"])
    )
    state = DataMigrationState()
    state.set_cdc_stack_name(STACK)
    works: list = []
    jobs = SimpleNamespace(
        submit=lambda work: works.append(work) or f"job-{len(works)}",
        get_status=lambda _job: SimpleNamespace(status="DONE"),
    )
    for stack in (STACK, f"{STACK}-other"):
        _cdc_ui.submit_cdc_teardown(
            state, jobs, mode="delete", stack_name=stack, region="r", role_arn=None,
            aws_profile=None, cleanup_secret=False, source_credentials=None,
            source_identity=("h", 1, "d"), source_require_tls=True, on_log=lambda *_a: None,
        )
        works[-1](_FakeHandle())
    assert seen == [True, None]


# --- the scripts that read the same .env -----------------------------------------------------------


def test_the_scripts_pymysql_arguments_require_tls_only_when_set() -> None:
    from scripts._common import pymysql_tls_kwargs

    assert pymysql_tls_kwargs("") == pymysql_tls_kwargs("false") == {}
    connection = pymysql.connect(**pymysql_tls_kwargs("true"), defer_connect=True)
    assert connection._ssl_required is True and connection.ctx.verify_mode is ssl.CERT_NONE


def test_no_script_logs_in_to_mysql_without_the_setting() -> None:
    scripts = Path(__file__).resolve().parents[1] / "scripts"
    for path in scripts.glob("*.py"):
        text = path.read_text(encoding="utf-8")
        for call in ("pymysql.connect(", "sqlalchemy.create_engine("):
            for rest in text.split(call)[1:]:
                assert "pymysql_tls_kwargs(" in rest[:500], (path.name, call)


@pytest.mark.parametrize(
    "line",
    [
        # The texts in the shipped jars: pgjdbc, the binlog client, Connector/J.
        "org.postgresql.util.PSQLException: The server does not support SSL.",
        "java.io.IOException: MySQL server does not support SSL",
        "Communications link failure\nCaused by: SSL Connection required, but not provided "
        "by server.",
    ],
)
def test_a_tls_refusal_in_the_worker_log_is_named(line) -> None:
    found = diagnose_connector_log("src", f"ERROR Failed testing connection\n{line}")
    assert found is not None
    assert found.headline == "the source offers no TLS and Require TLS is on"


# --- the deploy command's --region help ----------------------------------------------------------


def test_the_region_help_says_where_each_command_gets_it(capsys) -> None:
    from dsql_migrator.cli.main import main

    for command, default in (
        ("deploy", "the cluster's, else AWS_REGION, else the profile's"),
        ("status", "AWS_REGION, else the profile's"),
        ("destroy", "AWS_REGION, else the profile's"),
    ):
        with pytest.raises(SystemExit):
            main([command, "--help"])
        assert f"(default: {default})" in " ".join(capsys.readouterr().out.split())
