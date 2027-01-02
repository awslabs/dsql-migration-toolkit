# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The CDC step for a stack that version 0.1.617 or earlier deployed, and for a new one.

What an older stack cannot do is said on the card, before the click, from the parameters the
last stack probe read; the click and the job judge it again. How long a delete takes comes from
the same parameters. No AWS and no database: the deployer is a fake.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import (
    OLDER_STACK_START_HEADER,
    cdc_teardown_estimate,
    with_source_text,
)
from dsql_migrator.core.models import SourceType, TableSelection
from dsql_migrator.ui.data_migration import DataMigrationState, DataMigrationStore, _cdc_ui
from dsql_migrator.ui.data_migration import _cdc_status as st
from dsql_migrator.ui.data_migration._models import cdc_stack_has_lambda

from tests.test_g25_cdc_r7 import _JM, _W1, _ButtonUi, _never_started, _stopped
from tests.test_ui_data_migration import _inventory, _RecordingUi, _run_start_cdc_capture

_SHORT = cdc_teardown_estimate(has_seeder_lambda=False)
_LONG = cdc_teardown_estimate(has_seeder_lambda=True)


def _sent(monkeypatch) -> dict:
    """The parameters a first Start sends to a new stack, blank: what a template that has all
    of them declares."""
    run = _start(monkeypatch, _state())
    return {key: "" for key, _value in run["kwargs"]["params"].filled}


def _state(parameters=None, *, started=False) -> DataMigrationState:
    state = _stopped() if started else _never_started()
    state.set_selection(TableSelection(selected_tables=["orders"]))
    state.set_cdc_deployed_parameters(parameters)
    return state


def _older(seed_mode, declared, **values) -> dict:
    return {
        **declared, "EngineType": "mysql", "DeploySink": "false", "LambdaSeederS3Key": "k.zip",
        "SeedMode": seed_mode, **values,
    }


def _start_card(state) -> _ButtonUi:
    session = SimpleNamespace(
        target_config=SimpleNamespace(
            region="us-east-1", cluster_endpoint="ep.dsql.amazonaws.com", database="postgres",
            username="admin",
        ),
        source_config=SimpleNamespace(source_type=SourceType.MYSQL, database="app", port=3306),
        source_secret_id=None, source_password=None, aws_profile=None,
    )
    ui = _ButtonUi()
    _cdc_ui._render_cdc_start_button(
        ui, state, _JM(_W1), lambda: None, inventory=_inventory(), session=session
    )
    return ui


# --- Start CDC -----------------------------------------------------------------------------------


def test_the_card_says_an_older_stack_cannot_start_before_the_click(monkeypatch) -> None:
    declared = _sent(monkeypatch)
    ui = _start_card(_state(_older("External", declared)))
    text = " ".join(ui.texts)
    assert OLDER_STACK_START_HEADER in text
    assert "Choose Delete CDC infrastructure on the CDC step, deploy it again" in text
    assert "Ready to start CDC" not in text
    assert ui.start_disabled is True
    assert ui.start_tooltip == OLDER_STACK_START_HEADER


@pytest.mark.parametrize("parameters", [
    pytest.param(None, id="not read"),
    pytest.param({"EngineType": "mysql", "DeploySink": "false"}, id="new"),
    pytest.param("lambda", id="older, with the Lambda"),
])
def test_the_card_starts_every_stack_that_can(monkeypatch, parameters) -> None:
    declared = _sent(monkeypatch)
    if parameters == "lambda":
        parameters = _older("Lambda", declared)
    ui = _start_card(_state(parameters))
    text = " ".join(ui.texts)
    assert OLDER_STACK_START_HEADER not in text
    assert "Ready to start CDC" in text and "Lambda" not in text
    assert ui.start_disabled is False


def test_the_card_names_the_setting_an_older_stack_does_not_have(monkeypatch) -> None:
    declared = _sent(monkeypatch)
    declared.pop("TableIncludeList")
    ui = _start_card(_state(_older("Lambda", declared)))
    text = " ".join(ui.texts)
    assert OLDER_STACK_START_HEADER in text and "TableIncludeList" in text
    assert ui.start_disabled is True


def _stopped_on_the_host(declared) -> dict:
    """A stack that a single EC2 host started before the start point of ``_W1``."""
    return _older(
        "External", declared, DeploySink="true", WatermarkBinlogFile="mysql-bin.000080",
        WatermarkBinlogPos="4",
    )


@pytest.mark.parametrize("tables", [["orders"], []])
def test_the_card_does_not_offer_a_later_start_point_that_nothing_would_set(
    monkeypatch, tables
) -> None:
    state = _state(_stopped_on_the_host(_sent(monkeypatch)))
    state.set_selection(TableSelection(selected_tables=tables))
    text = " ".join(_start_card(state).texts)
    assert OLDER_STACK_START_HEADER in text
    assert "cannot move it to the new start point" in text


def test_the_card_compares_what_the_stacks_plugins_are_sent(monkeypatch) -> None:
    declared = _sent(monkeypatch)
    build = _cdc_ui._cdc_start_connector_params

    def converting(*args, **kwargs):
        source, sink, params = build(*args, **kwargs)
        return source, sink, with_source_text(params, "mysql80")

    monkeypatch.setattr(_cdc_ui, "_cdc_start_connector_params", converting)
    for plugins, starts in (("v62", True), ("v64", False)):
        parameters = _older("Lambda", declared, PluginVersion=plugins)
        parameters.pop("SourceValueConverter", None)
        parameters.pop("SourceTextColumns", None)
        text = " ".join(_start_card(_state(parameters)).texts)
        assert (OLDER_STACK_START_HEADER not in text) is starts, plugins


def _prep_section(state, status) -> str:
    """What the Prerequisites step says about this deployed stack."""
    state.set_cdc_stack_phase("infra", status=status)
    ui = _RecordingUi()
    _cdc_ui._render_cdc_infra_prep_section(
        ui, state, _JM(_W1), lambda: None, inventory=_inventory(), session=None
    )
    return " ".join(ui.texts)


def test_the_prerequisites_step_does_not_call_a_stack_ready_that_cannot_start() -> None:
    text = _prep_section(_state(_older("External", {}, EngineType="postgres")), "CREATE_COMPLETE")
    assert OLDER_STACK_START_HEADER in text and "drops the replication slot" in text
    assert "is ready" not in text and "Deploy again" in text
    for parameters in (None, {"EngineType": "mysql"}, _older("Lambda", {})):
        text = _prep_section(_state(parameters), "CREATE_COMPLETE")
        assert "is ready" in text and OLDER_STACK_START_HEADER not in text


@pytest.mark.parametrize("seed_mode, says, other", [
    ("Lambda", _LONG, _SHORT), ("External", _SHORT, _LONG),
])
def test_the_prerequisites_step_says_how_long_the_delete_takes(seed_mode, says, other) -> None:
    state = _state(_older(seed_mode, {}))
    if seed_mode == "Lambda":
        state.set_cdc_lambda_stacks({state.cdc_stack_name})
    text = _prep_section(state, "DELETE_IN_PROGRESS")
    assert says in text and other not in text


def _start(monkeypatch, state, **kw) -> dict:
    # In a context of its own: the capture records notices instead of rendering them.
    with monkeypatch.context() as patch:
        return _run_start_cdc_capture(
            patch, source_type=SourceType.MYSQL, job_watermark=_W1, state=state, catch=True, **kw,
        )


def test_the_click_refuses_an_older_stack_without_a_job(monkeypatch) -> None:
    declared = _sent(monkeypatch)
    run = _start(monkeypatch, _state(_older("External", declared)))
    assert not run["submitted"] and run["kwargs"] == {}
    assert [(n["tone"], n["header"]) for n in run["notices"]] == [
        ("error", OLDER_STACK_START_HEADER)
    ]


def test_the_job_refuses_an_older_stack_the_page_had_not_read(monkeypatch) -> None:
    from dsql_migrator.core import s3_provision

    parameters = _older("External", _sent(monkeypatch))
    buckets: list = []
    monkeypatch.setattr(
        s3_provision, "ensure_plugin_bucket", lambda *a, **k: buckets.append(a) or "bucket"
    )
    state = _state()  # the page read no parameters
    run = _start(monkeypatch, state, describe_params=parameters)
    assert run["submitted"] and run["kwargs"] == {} and buckets == []
    assert str(run["error"]).startswith(f"Start CDC blocked: {OLDER_STACK_START_HEADER}")
    tone, header = state.cdc_start_refusal_notice[1], state.cdc_start_refusal_notice[3]
    assert (tone, header) == ("error", OLDER_STACK_START_HEADER)
    # The card says it from now on.
    assert state.cdc_deployed_parameters == parameters
    assert OLDER_STACK_START_HEADER in " ".join(_start_card(state).texts)


def test_the_job_refuses_a_later_start_point_that_nothing_would_set(monkeypatch) -> None:
    parameters = _stopped_on_the_host(_sent(monkeypatch))
    run = _start(monkeypatch, _state(), describe_params=parameters)
    assert run["submitted"] and run["kwargs"] == {}
    assert "cannot move it to the new start point" in str(run["error"])


def test_an_older_stack_that_can_start_keeps_its_own_template(monkeypatch) -> None:
    declared = _sent(monkeypatch)
    older = _start(monkeypatch, _state(), describe_params=_older("Lambda", declared))
    assert older["error"] is None and older["kwargs"]["template_body"] is None
    new = _start(monkeypatch, _state(), describe_params={"EngineType": "mysql"})
    assert new["error"] is None and new["kwargs"]["template_body"] == "TEMPLATE-BODY"


# --- what the probe reads ------------------------------------------------------------------------


class _Deployer:
    """The session's stack and one other one."""

    def __init__(self, own, other):
        self._by_name = {"other": other}
        self._own = own

    def list_cdc_stacks(self):
        return [("other", "CREATE_COMPLETE")]

    def describe_stack_or_none(self, name):
        return SimpleNamespace(
            stack_status="CREATE_COMPLETE",
            is_stable=True,
            current_parameters=self._by_name.get(name, self._own),
        )


_LAMBDA = {"EngineType": "mysql", "LambdaSeederS3Key": "k.zip", "SeedMode": "Lambda"}


def _probe(monkeypatch, state, own, other=None) -> None:
    import dsql_migrator.core.cdc_deployer as dep

    monkeypatch.setattr(
        dep, "build_cdc_stack_deployer", lambda *_a, **_k: _Deployer(own, other or {})
    )
    st._probe_cdc_stack_phase(
        state, SimpleNamespace(target_config=SimpleNamespace(region="us-east-1"), aws_profile=None)
    )


def test_the_probe_records_the_parameters_and_which_stacks_have_the_lambda(monkeypatch) -> None:
    store = DataMigrationStore()
    state = store.get_or_create("session")
    assert cdc_stack_has_lambda(state) is False  # nothing read yet

    _probe(monkeypatch, state, {"EngineType": "mysql"}, _LAMBDA)
    assert state.cdc_deployed_parameters == {"EngineType": "mysql"}
    assert cdc_stack_has_lambda(state) is False
    assert cdc_stack_has_lambda(state, "other") is True

    _probe(monkeypatch, state, _LAMBDA, {**_LAMBDA, "SeedMode": "External"})
    assert cdc_stack_has_lambda(state) is True
    assert cdc_stack_has_lambda(state, "other") is False
    # Start over clears the session while the delete runs on; its texts still need the fact.
    name = state.cdc_stack_name
    store.reset_in_place("session")
    assert state.cdc_deployed_parameters is None
    assert cdc_stack_has_lambda(state, name) is True


# --- how long a delete takes ---------------------------------------------------------------------


def _deleting(lambda_stack: bool) -> DataMigrationState:
    state = DataMigrationState()
    state.set_cdc_stack_phase("unstable", status="DELETE_IN_PROGRESS")
    if lambda_stack:
        state.set_cdc_lambda_stacks({state.cdc_stack_name, "other"})
    return state


def _lock_text(state) -> str:
    from dsql_migrator.ui.data_migration._table_set_lock import cdc_delete_eta

    return " ".join(cdc_delete_eta(state))


def _other_stack_text(state) -> str:
    from dsql_migrator.ui.data_migration import _render_cdc_existing_infra_banner

    ui = _RecordingUi()
    state.set_cdc_other_stacks([("other", "DELETE_IN_PROGRESS")])
    _render_cdc_existing_infra_banner(ui, state, lambda: None)
    return " ".join(ui.texts)


def _banner_text(state) -> str:
    from dsql_migrator.ui.start_over import _cdc_teardown_banner_copy

    return _cdc_teardown_banner_copy({
        "state": "running", "kind": "delete", "stack": state.cdc_stack_name,
        "has_lambda": cdc_stack_has_lambda(state),
    })[2]


@pytest.mark.parametrize("text_of", [_lock_text, _other_stack_text, _banner_text])
def test_only_a_stack_with_the_lambda_is_said_to_take_long(text_of) -> None:
    new = text_of(_deleting(False))
    assert _SHORT in new and _LONG not in new
    assert "Lambda" not in new and "network interface" not in new
    assert _LONG in text_of(_deleting(True))


# --- Start CDC's progress ------------------------------------------------------------------------


def test_the_connector_stage_says_why_many_tables_take_longer() -> None:
    from tests.test_ui_data_migration import _render_deploy_stages_for

    running = " ".join(_render_deploy_stages_for("start", running_stage="stack_connectors").texts)
    assert "Creating the CDC topics and both connectors" in running
    assert "about 250 partitions in 5 minutes" in running
    later = [s for s in st._CDC_STAGE_LABELS["start"] if s != "stack_connectors"][-1]
    assert "250 partitions" not in " ".join(
        _render_deploy_stages_for("start", running_stage=later).texts
    )
