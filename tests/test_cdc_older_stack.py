# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A CDC stack that version 0.1.617 or earlier deployed, and the start position of a new one.

An older stack keeps its own template, so Start CDC may send only the parameters that template
has. No AWS: the decisions are pure and the deployer is a fake.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from dsql_migrator.core import cdc
from dsql_migrator.core.cdc_stack_deployer import CdcDeployError
from dsql_migrator.core.models import Watermark
from tests import test_cdc_deploy_stages as stages
from tests.test_cdc_deploy_stages import SINK, SRC, _FakeDeployer, _start_params, _start_with_mode

_KEYS = ("WatermarkBinlogFile", "WatermarkBinlogPos", "WatermarkGtids", "WatermarkTsSec")
_TS = datetime(2026, 6, 27, 12, 0, tzinfo=timezone.utc)
_POINT = {_KEYS[0]: "bin.000042", _KEYS[1]: "100", _KEYS[2]: "", _KEYS[3]: "1"}
_NEW = {"EngineType": "mysql", "DeploySink": "true"}
_LAMBDA = {**_NEW, "LambdaSeederS3Key": "k.zip", "SeedMode": "Lambda"}
_EXTERNAL = {**_LAMBDA, "SeedMode": "External"}


def _wm(file="bin.000042", pos=100, gtids=None) -> Watermark:
    return Watermark(
        binlog_file=file, binlog_position=pos, gtid_executed=gtids, snapshot_timestamp=_TS
    )


# --- which stack is it ---------------------------------------------------------------------------


@pytest.mark.parametrize("parameters, older, has_lambda", [
    (None, False, False),
    ({}, False, False),
    (_NEW, False, False),
    (_LAMBDA, True, True),
    ({"LambdaSeederS3Key": "k.zip"}, True, True),  # before EngineType and SeedMode existed
    (_EXTERNAL, True, False),
    ({**_LAMBDA, "EngineType": "postgres"}, True, False),
])
def test_an_older_stack_is_one_that_declares_the_lambda_artifact(
    parameters, older, has_lambda
) -> None:
    assert cdc.cdc_stack_is_older(parameters) is older
    assert cdc.stack_has_seeder_lambda(parameters) is has_lambda
    assert cdc.cdc_teardown_estimate(has_seeder_lambda=has_lambda) == (
        "~15-25 min" if has_lambda else "~2-5 min"
    )
    assert ("Lambda" in cdc.cdc_teardown_reason(has_seeder_lambda=has_lambda)) is has_lambda


# --- can this version start it -------------------------------------------------------------------


@pytest.mark.parametrize("parameters, watermark, says", [
    ({}, _wm(), None),
    (_NEW, _wm(), None),
    (_LAMBDA, _wm(), None),
    ({**_LAMBDA, "DeploySink": "false"}, _wm(), None),
    ({**_LAMBDA, "EngineType": "postgres", "DeploySink": "false"}, None, None),
    ({**_EXTERNAL, "DeploySink": "false"}, _wm(), "CDC has not started on it"),
    ({**_EXTERNAL, "DeploySink": "false", "EngineType": "postgres"}, None, "CDC has not started on it"),
    ({**_EXTERNAL, "EngineType": "postgres"}, None, None),
    ({**_EXTERNAL, **_POINT}, None, None),
    ({**_EXTERNAL, **_POINT}, _wm(), None),
    ({**_EXTERNAL, **_POINT}, _wm(pos=99), None),
    ({**_EXTERNAL, **_POINT}, _wm(pos=101), "new start point bin.000042:101"),
    ({**_EXTERNAL, **_POINT}, _wm(file="bin.000043", pos=4), "new start point bin.000043:4"),
    ({**_EXTERNAL, **_POINT}, _wm(None, None, "a:1-9"), None),  # no file:position to compare
    (_EXTERNAL, _wm(), "new start point bin.000042:100"),  # its last start point is unknown
])
def test_only_an_older_external_stack_that_nobody_would_prepare_is_refused(
    parameters, watermark, says
) -> None:
    refusal = cdc.older_stack_start_refusal("dsql-cdc-stack", parameters, watermark)
    if says is None:
        assert refusal is None
        return
    assert says in refusal and "'dsql-cdc-stack'" in refusal
    assert "No connectors were changed." in refusal and "Delete CDC infrastructure" in refusal
    # What the delete costs a PostgreSQL source.
    assert ("drops the replication slot" in refusal) is (parameters.get("EngineType") == "postgres")


@pytest.mark.parametrize("filled, parameters, missing, sent", [
    ([("A", "1"), ("B", "")], _NEW, None, ["A", "B"]),
    ([("DeploySink", "true")], _LAMBDA, None, ["DeploySink"]),
    ([("DeploySink", "true"), ("B", "")], _LAMBDA, None, ["DeploySink"]),
    ([("DeploySink", "true"), ("B", "x"), ("C", "false")], _LAMBDA, "B, C", ["DeploySink"]),
])
def test_an_older_stack_is_sent_only_what_its_template_has(
    filled, parameters, missing, sent
) -> None:
    refusal = cdc.older_stack_parameter_refusal("s", filled, parameters)
    assert (refusal is None) if missing is None else (f"needs: {missing}." in refusal)
    assert [k for k, _v in cdc.declared_parameters(filled, parameters)] == sent


# --- the start position --------------------------------------------------------------------------


@pytest.mark.parametrize("parameters, watermark, running, sent", [
    (_NEW, _wm(gtids="a:1-9"), False, ("bin.000042", "100", "a:1-9")),
    (_NEW, _wm(), False, ("bin.000042", "100", "")),
    (_NEW, _wm(), True, None),
    (_NEW, None, False, None),
    (_NEW, _wm(None, None, "a:1-9"), False, None),
    ({}, _wm(), False, ("bin.000042", "100", "")),
    (_LAMBDA, _wm(), True, ("bin.000042", "100", "")),
    (_LAMBDA, None, False, ("", "", "")),
    (_EXTERNAL, _wm(), False, None),
])
def test_when_a_start_position_is_sent(parameters, watermark, running, sent) -> None:
    found = dict(cdc.start_position_params(watermark, parameters, source_running=running))
    # Only the Lambda of an older stack takes the time too.
    keys = _KEYS if parameters is _LAMBDA else _KEYS[:3]
    assert set(found) == (set() if sent is None else set(keys))
    if sent is not None:
        assert tuple(found[k] for k in _KEYS[:3]) == sent


# --- run_cdc_start -------------------------------------------------------------------------------

_STATES = {SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]}


def _deployed(**changes) -> dict:
    """An older stack's parameters: those Start sends, and its own ones."""
    own = {**{k: "" for k, _v in _start_params().filled}, **{k: "" for k in _KEYS}}
    return {**own, "MskBootstrapServers": "", **_LAMBDA, **changes}


def test_an_older_stack_starts_with_its_own_template_and_parameters() -> None:
    parameters = _deployed()
    for new in ("StartGtidMode", "ExactTableIncludeList"):
        parameters.pop(new, None)
    deployer = _FakeDeployer(connector_states=_STATES, discovery_params=parameters)
    staged = []
    deployer.preflight_template = staged.append
    log = _start_with_mode(deployer, start_gtid_mode="ON", watermark=None)
    assert deployer.template_bodies == [None] and staged == [None]
    sent = dict(deployer.updates[0])
    assert set(sent) <= set(parameters)
    assert [sent[k] for k in _KEYS[:3]] == ["", "", ""]  # its Lambda wants them at every Start
    assert any("keeps its own template" in line for line in log)


def test_an_older_stack_without_the_newer_parameters_starts_too(monkeypatch) -> None:
    """Its plugins know neither parameter, so what this version would send is routed for them
    before it is compared with the template."""
    params = cdc.with_source_text(_start_params(), "mysql80")
    params = params.model_copy(update={"filled": [*params.filled, ("SinkKeyColumns", "")]})
    monkeypatch.setattr(stages, "_start_params", lambda: params)
    newer = ("SourceValueConverter", "SourceTextColumns", "SinkKeyColumns")
    parameters = {k: v for k, v in _deployed(PluginVersion="v53").items() if k not in newer}
    deployer = _FakeDeployer(connector_states=_STATES, discovery_params=parameters)
    _start_with_mode(deployer, start_gtid_mode=None)
    assert deployer.updates and set(dict(deployer.updates[0])) <= set(parameters)


def test_a_new_stack_is_sent_the_bundled_template() -> None:
    deployer = _FakeDeployer(connector_states=_STATES, discovery_params=_NEW)
    log = _start_with_mode(deployer, start_gtid_mode=None)
    assert deployer.template_bodies == ["BUNDLED-TEMPLATE"]
    assert not any("earlier version" in line for line in log)


def test_a_running_source_connector_gets_no_new_start_position() -> None:
    # The sink is down and the table set changed: an update goes out, but the start position
    # in it would only restart the source connector.
    deployer = _FakeDeployer(
        connector_states={SRC: ["RUNNING"], SINK: ["FAILED", "RUNNING"]}, discovery_params=_NEW
    )
    log = _start_with_mode(deployer, start_gtid_mode=None)
    assert not set(_KEYS) & set(dict(deployer.updates[0]))
    assert not any("Start position" in line for line in log)


@pytest.mark.parametrize("parameters, says", [
    (_deployed(SeedMode="External", DeploySink="false"), "CDC has not started on it"),
    (_deployed(SeedMode="External", **_POINT), "cannot move it to the new start point"),
    ({k: v for k, v in _deployed().items() if k != "SinkTopics"}, "needs: SinkTopics."),
])
def test_an_older_stack_is_refused_before_anything_changes(parameters, says) -> None:
    deployer = _FakeDeployer(connector_states=_STATES, discovery_params=parameters)
    with pytest.raises(CdcDeployError, match=says):
        _start_with_mode(deployer, start_gtid_mode=None)
    assert deployer.updates == [] and "get_bootstrap_brokers" not in deployer.calls


def test_an_older_external_stack_starts_again_at_the_same_point() -> None:
    same = {_KEYS[0]: "mysql-bin.000042", _KEYS[1]: "15324"}
    deployer = _FakeDeployer(
        connector_states=_STATES, discovery_params=_deployed(SeedMode="External", **same)
    )
    _start_with_mode(deployer, start_gtid_mode=None)
    assert not set(_KEYS) & set(dict(deployer.updates[0]))
