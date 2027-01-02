# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A stack gets the plugins of a later version from Stop CDC + Start CDC, without a new deploy."""

from __future__ import annotations

import ast
import asyncio
import inspect
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, cdc_deployer, s3_provision
from dsql_migrator.core.cdc_deployer import CdcDeployError, run_cdc_start
from dsql_migrator.core.cdc_stack_deployer import (
    NOTHING_OFFERED,
    rolled_back_start_offer_from_events,
)
from dsql_migrator.core.models import SourceInventory, SourceType
from dsql_migrator.core.s3_provision import PluginUploadResult, S3ProvisionError
from dsql_migrator.ui.data_migration import DataMigrationState, MigrationType
from dsql_migrator.ui.data_migration import _cdc_auto_start, _cdc_status, _cdc_ui
from dsql_migrator.ui.data_migration._cdc_auto_start import waits_for
from tests.test_cdc_auto_start import _Jobs, _World
from tests.test_cdc_deploy_stages import (
    SINK, SRC, STACK, _FakeDeployer, _FakeHandle, _start_params,
)
from tests.test_data_migration_states import BOTH, _state as pipeline_state
from tests.test_exclusion_review_fixes import _missing_col_state
from tests.test_g25_pg import AT_START
from tests.test_g25_pg_r4 import _start as _start_job
from tests.test_g26_cdc import (
    _BEGAN, _CONNECTOR, _OFFER, _ROLLING_BACK, _event, _rolled_back_start, _stack_event,
)
from tests.test_g26_cdc import _STACK as STACK_A
from tests.test_g26_repair_cdc import _W0, _W1, _W2, _click, _LiveCfn, _page, _probe, _stale_page
from tests.test_g27_cdc import _dialog as _start_dialog
from tests.test_ui_data_migration import _ConfirmDialogUi, _RecordingUi

_OLD, _NEXT = "v66", "v67"
_STOPPED = {"EngineType": "mysql", "PluginVersion": _OLD, "MskBootstrapServers": "",
            "DeploySink": "true"}
_RUNNING = {**_STOPPED, "MskBootstrapServers": "b-1:9098"}
_LAMBDA_STACK = {**_STOPPED, "PluginVersion": "v64", "LambdaSeederS3Key": "k.zip"}


@pytest.fixture(autouse=True)
def _a_later_version(monkeypatch):
    """This tool as the version after the next change of the plugins."""
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", _NEXT)
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", (*cdc.SINK_PLUGIN_BUMPS, (_NEXT, None)))
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", _NEXT)


@pytest.mark.parametrize(
    ("parameters", "in_place", "at_start"),
    [
        (_STOPPED, True, True),
        (_RUNNING, True, False),
        ({**_STOPPED, "PluginVersion": _NEXT}, False, False),
        (_LAMBDA_STACK, False, False),
        ({}, False, False),
        (None, False, False),
    ],
)
def test_which_stack_gets_the_new_plugins(parameters, in_place, at_start) -> None:
    assert cdc.plugins_update_in_place(parameters, _NEXT) is in_place
    assert cdc.start_updates_plugins(parameters, _NEXT) is at_start
    # After a failed start the plugins of the stack are the way to run CDC again.
    assert not cdc.start_updates_plugins(
        parameters, _NEXT, stack_status="UPDATE_ROLLBACK_COMPLETE")


# ---------------------------------------------------------------------------
# Start CDC
# ---------------------------------------------------------------------------


def _deployer(parameters, status="UPDATE_COMPLETE") -> _FakeDeployer:
    return _FakeDeployer(
        connector_states={SRC: ["CREATING", "RUNNING"], SINK: ["CREATING", "RUNNING"]},
        discovery_params=parameters, discovery_status=status,
    )


def _start(parameters, *, uploads, error=None, deployer=None, **changes):
    def upload(*, on_progress, source_engine):
        uploads.append(source_engine)
        if error:
            raise error
        return PluginUploadResult(
            bucket_name="b", bucket_arn="arn:aws:s3:::b", plugin_version=_NEXT,
            debezium_key="new/mysql.zip" if source_engine is SourceType.MYSQL else "",
            dsql_sink_key="new/sink.zip",
            debezium_pg_key="new/pg.zip" if source_engine is SourceType.POSTGRES else "",
        )

    deployer = deployer or _deployer(parameters)
    logs: list = []
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=_start_params(), deployer=deployer,
        on_log=lambda _ts, line: logs.append(line), sleep=lambda _s: None,
        connector_timeout_seconds=5.0, poll_interval_seconds=0.0, template_body="NEW",
        upload_plugins=upload, **changes,
    )
    return deployer, logs


@pytest.mark.parametrize(
    ("engine", "source_type", "key"),
    [("mysql", SourceType.MYSQL, {"DebeziumPluginS3Key": "new/mysql.zip"}),
     ("postgres", SourceType.POSTGRES, {"DebeziumPostgresPluginS3Key": "new/pg.zip"})],
)
def test_a_start_sends_the_new_plugins_with_the_connectors(engine, source_type, key) -> None:
    uploads: list = []
    deployer, logs = _start({**_STOPPED, "EngineType": engine}, uploads=uploads)
    assert uploads == [source_type] and len(deployer.updates) == 1
    sent = dict(deployer.updates[0])
    assert sent["MskBootstrapServers"] == "b-1:9098" and sent["DeploySink"] == "true"
    plugins = {k: v for k, v in sent.items() if "Plugin" in k}
    assert plugins == {
        "PluginBucketArn": "arn:aws:s3:::b", "DsqlSinkPluginS3Key": "new/sink.zip",
        "PluginVersion": _NEXT, **key}
    assert f"Updating the CDC plugins from {_OLD} to {_NEXT}." in logs


@pytest.mark.parametrize("parameters", [
    _RUNNING, {**_STOPPED, "PluginVersion": _NEXT}, _LAMBDA_STACK | {"SeedMode": "Lambda"},
])
def test_other_starts_keep_the_plugins(parameters) -> None:
    uploads: list = []
    filled = {k: "" for k, _v in _start_params().filled}
    deployer, _logs = _start({**filled, **parameters}, uploads=uploads)
    assert uploads == []
    assert not [k for update in deployer.updates for k, _v in update if "Plugin" in k]


def test_a_failed_upload_changes_nothing() -> None:
    deployer = _deployer(_STOPPED)
    with pytest.raises(CdcDeployError, match="could not be uploaded: no access"):
        _start(_STOPPED, uploads=[], error=S3ProvisionError("no access"), deployer=deployer)
    assert deployer.updates == []


def test_the_start_after_a_rolled_back_one_keeps_the_plugins() -> None:
    filled = {k: "" for k, _v in _start_params().filled}
    deployer, uploads = _deployer({**filled, **_STOPPED}, "UPDATE_ROLLBACK_COMPLETE"), []
    _start(_STOPPED, uploads=uploads, deployer=deployer)
    assert uploads == [] and deployer.updates
    assert not [k for update in deployer.updates for k, _v in update if "Plugin" in k]


@pytest.mark.parametrize("plugins", [_NEXT, _OLD])
def test_what_is_sent_is_judged_by_the_plugins_that_cdc_starts_with(monkeypatch, plugins) -> None:
    judged: list = []
    monkeypatch.setattr(
        cdc_deployer, "choose_source_text",
        lambda params, plugin: (judged.append(plugin), params)[1])
    monkeypatch.setattr(
        cdc_deployer, "choose_rekey_routing",
        lambda params, plugin: (judged.append(plugin), params)[1])
    _start({**_STOPPED, "PluginVersion": plugins}, uploads=[])
    assert judged == [_NEXT, _NEXT]
    judged.clear()
    _start({**{k: "" for k, _v in _start_params().filled}, **_RUNNING,
            "PluginVersion": plugins}, uploads=[])
    assert judged == [plugins, plugins]


@pytest.mark.parametrize("parameters", [_STOPPED, _RUNNING])
def test_the_start_job_gives_the_upload_and_says_what_it_updated(monkeypatch, parameters) -> None:
    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="UPDATE_COMPLETE")
    monkeypatch.setattr(_cdc_ui, "_live_decided_types", lambda *_a: {})
    run = _start_job(monkeypatch, state=state, confirmed=AT_START, describe_params=parameters)
    upload = run["kwargs"]["upload_plugins"]
    assert run["error"] is None and upload.func is s3_provision.ensure_and_upload_plugins
    s3, sts, region = upload.args
    assert s3 is s3_provision.build_s3_client() and sts.get_caller_identity() and region == "us-east-1"
    updated = [k["detail"] for action, k in run["events"] if action == "CDC plugins updated"]
    assert updated == ([f"{_OLD} to {_NEXT}"] if parameters is _STOPPED else [])


# ---------------------------------------------------------------------------
# The notice and its button
# ---------------------------------------------------------------------------


def _state(parameters, phase) -> DataMigrationState:
    state = DataMigrationState()
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.set_cdc_stack_phase(phase, status="UPDATE_COMPLETE")
    state.set_cdc_deployed_parameters(parameters)
    state.set_cdc_deployed_plugin_version((parameters or {}).get("PluginVersion"))
    return state


def _session(source_type=SourceType.MYSQL):
    return SimpleNamespace(
        target_config=SimpleNamespace(region="r", cluster_endpoint="abc.dsql.r.on.aws"),
        source_config=SimpleNamespace(source_type=source_type), aws_profile=None,
    )


def test_a_stopped_stack_gets_no_notice_and_is_judged_by_the_new_plugins() -> None:
    state = _state(_STOPPED, "infra")
    assert _cdc_ui.cdc_plugin_advisory(state, _session()) is None
    assert _cdc_ui._judged_sink_plugin(state, deploy=False) == _NEXT
    running = _state(_RUNNING, "running")
    assert _cdc_ui._judged_sink_plugin(running, deploy=False) == _OLD


def test_a_running_stack_is_told_how_to_get_them(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    tone, header, body = _cdc_ui.cdc_plugin_advisory(state, _session())
    assert (tone, header) == ("warning", "This CDC infrastructure runs older CDC plugins")
    assert "stopped and started again" in body and "Delete" not in body
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", _OLD)
    monkeypatch.setattr(
        cdc, "SINK_PLUGIN_BUMPS", (*cdc.SINK_PLUGIN_BUMPS[:-1], (_NEXT, "a reason has more")))
    tone, _header, body = _cdc_ui.cdc_plugin_advisory(state, _session())
    assert tone == "info" and "No action is needed" in body and "a reason has more" in body
    # Nothing to say about the difference, but the button must not be missing.
    monkeypatch.setattr(
        cdc, "SINK_PLUGIN_BUMPS", (*cdc.SINK_PLUGIN_BUMPS[:-1], (_NEXT, "")))
    tone, _header, body = _cdc_ui.cdc_plugin_advisory(state, _session())
    assert tone == "info" and "write every change the same way. CDC gets" in body
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", "v63")
    assert _cdc_ui.cdc_plugin_advisory(_state(_LAMBDA_STACK, "running"), _session()) is None


def test_after_a_rolled_back_start_the_stack_is_judged_by_its_own_plugins() -> None:
    state = _state(_STOPPED, "infra")
    state.set_cdc_stack_phase("infra", status="UPDATE_ROLLBACK_COMPLETE")
    tone, header, body = _cdc_ui.cdc_plugin_advisory(state, _session())
    assert (tone, header) == ("info", "Start CDC keeps the older CDC plugins")
    assert f"uses the plugins {_OLD} again" in body
    assert _cdc_ui._judged_sink_plugin(state, deploy=False) == _OLD


def test_a_stack_of_an_earlier_version_still_needs_a_new_deploy() -> None:
    _tone, _header, body = _cdc_ui.cdc_plugin_advisory(_state(_LAMBDA_STACK, "running"), _session())
    assert "until you Delete CDC infrastructure and deploy it again" in body


class _Ui(_ConfirmDialogUi):
    def press(self, label) -> None:
        """The newest button of that name."""
        answer = [handler for text, handler in self.handlers if text == label][-1]()
        if asyncio.iscoroutine(answer):
            asyncio.run(answer)


def _render(monkeypatch, state, *, hold=None, phase="running", source_type=SourceType.MYSQL):
    """The notice; ``calls`` gets what the button does."""
    ui, calls = _Ui(), []

    async def start_hold(judged, *_a, **_k):
        calls.append(("checks", judged))
        return hold

    def stop(*_a, **_k):
        calls.append(("stop", state.cdc_auto_start.armed))
        return "stop-job"

    monkeypatch.setattr(_cdc_ui, "cdc_start_hold", start_hold)
    monkeypatch.setattr(_cdc_ui, "_start_cdc_stop", stop)
    monkeypatch.setattr(
        _cdc_ui, "follow_job", lambda _state, _jobs, job_id, **_k: calls.append(("follow", job_id)))
    _cdc_ui._render_cdc_plugin_advisory(
        ui, state, _session(source_type), job_manager=SimpleNamespace(), refresh=lambda: None,
        offers_update=phase == "running",
    )
    return ui, calls


def test_the_button_stops_cdc_and_starts_it_again(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    ui, calls = _render(monkeypatch, state)
    ui.press("Update CDC plugins")
    assert [name for name, _ in calls] == ["checks"]
    text = " ".join(ui.texts)
    assert f"with the plugins {_NEXT}" in text and "no change is lost" in text
    assert cdc.CDC_PLUGIN_UPDATE_TIME in text and "snapshot" not in text
    ui.press("Update CDC plugins")
    assert calls[1:] == [("stop", False), ("follow", "stop-job")]
    assert state.cdc_auto_start.armed and state.cdc_auto_start.restarts


def test_the_checks_judge_cdc_as_the_stop_leaves_it(monkeypatch) -> None:
    """A Start that continues does not read from the start point again, so a start point whose
    log the source has deleted since must not hold the update."""
    state = _state(_RUNNING, "running")
    state.set_cdc_connector_names([SRC, SINK])
    state.set_cdc_deployed_snapshot_mode("recovery")
    ui, calls = _render(monkeypatch, state)
    ui.press("Update CDC plugins")
    judged = calls[0][1]
    assert _cdc_ui.cdc_start_resumes(judged, None, SourceType.MYSQL)
    assert not _cdc_ui.cdc_start_resumes(state, None, SourceType.MYSQL)
    assert _cdc_ui.mysql_start_facts(judged, None).live_mode is None
    assert _cdc_ui.cdc_plugin_advisory(judged, _session()) is None
    assert judged.cdc_stack_name == state.cdc_stack_name and not judged.cdc_connector_names
    assert state.cdc_deployed_parameters["MskBootstrapServers"] == "b-1:9098"


def test_what_would_hold_the_start_stops_nothing(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    ui, calls = _render(monkeypatch, state, hold=("The target has foreign keys", "Drop them."))
    notices: list = []
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda _ui, **kw: notices.append(kw))
    ui.press("Update CDC plugins")
    assert [n["header"] for n in notices] == ["The target has foreign keys"]
    assert "nothing was stopped" in " ".join(ui.texts)
    assert ui.buttons == ["Update CDC plugins", "Close"] and len(calls) == 1
    assert not state.cdc_auto_start.armed


def test_a_column_the_target_lacks_is_found_before_cdc_is_stopped(monkeypatch) -> None:
    """The start refuses it, and it is not looked for while CDC runs."""
    state, inventory = _missing_col_state()
    state.set_cdc_stack_phase("running", status="UPDATE_COMPLETE")
    state.set_cdc_connector_names([SRC, SINK])
    table = inventory.tables[0]

    def refused(judged):
        return _cdc_ui._captured_tables_refusal(
            judged, _Jobs(), session=_session(), inventory=inventory, tables=[table],
            capture=_cdc_ui.cdc_capture_exclusions(judged, inventory, [table]))

    assert refused(state) is None
    refusal = refused(_cdc_ui._AsStopped(state))
    assert refusal["header"] == "A source column is missing from the Aurora DSQL table"
    assert "shop.docs.note" in refusal["body"]


def test_the_checks_cover_every_refusal_of_the_start() -> None:
    """A refusal that only the start knows would leave CDC stopped after Update CDC plugins."""
    start = ast.parse(inspect.getsource(_cdc_ui._start_cdc_deploy)).body[0]
    nested = {id(n) for f in ast.walk(start) if isinstance(f, ast.FunctionDef) and f is not start
              for n in ast.walk(f)}
    conditions = [
        ast.unparse(node.test)
        for node in ast.walk(start)
        if isinstance(node, ast.If) and id(node) not in nested
        and isinstance(node.body[-1], ast.Return) and isinstance(node.body[-1].value, ast.Call)
        and getattr(node.body[-1].value.func, "id", None) == "_refuse"
    ]
    assert sorted(conditions) == sorted([
        # of this moment: another operation, a load, another stack under the name
        "_operation is not None or cdc_infra_deploy_in_flight(migration_state, job_manager)",
        "_another is not None", "full_load_running(job)",
        # cdc_start_hold asks the same
        "_restore_block", "_source_block is not None", "_tables_refused is not None",
        "_tables_held is not None and _tables_held.blocks",
        # _cdc_start_checks does
        "_uncovered", "_newer is not None",
        # of a start point: CDC continues from where it stopped
        "_seed_refusal", "_split_refusal",
        # of a stack that cannot be updated in place
        "_older",
    ])


def test_an_operation_of_another_tab_is_not_followed(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    ui, calls = _render(monkeypatch, state)
    ui.press("Update CDC plugins")
    monkeypatch.setattr(_cdc_ui, "cdc_operation_in_flight", lambda *_a: "stop")
    ui.press("Update CDC plugins")
    assert len(calls) == 1 and not state.cdc_auto_start.armed


def test_a_postgresql_source_is_told_about_its_first_snapshot(monkeypatch) -> None:
    state = _state({**_RUNNING, "EngineType": "postgres"}, "running")
    ui, _calls = _render(monkeypatch, state, source_type=SourceType.POSTGRES)
    ui.press("Update CDC plugins")
    assert "first snapshot" in " ".join(ui.texts)


def test_a_stop_that_was_not_possible_starts_nothing(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    ui, calls = _render(monkeypatch, state)
    ui.press("Update CDC plugins")
    monkeypatch.setattr(_cdc_ui, "_start_cdc_stop", lambda *_a, **_k: None)
    ui.press("Update CDC plugins")
    assert len(calls) == 1 and not state.cdc_auto_start.armed


@pytest.mark.parametrize("phase", ["provisioning", "running", "partial", "infra"])
def test_the_cdc_card_gives_the_notice_what_its_button_needs(monkeypatch, phase) -> None:
    drawn: list = []
    monkeypatch.setattr(
        _cdc_ui, "_render_cdc_plugin_advisory",
        lambda _ui, _state, session, **kwargs: drawn.append((session, kwargs)))
    names = {"provisioning": BOTH, "running": BOTH, "partial": BOTH[:1]}.get(phase, [])
    state = pipeline_state(
        phase="infra" if phase == "infra" else "running", names=names,
        running=[] if phase == "provisioning" else names)
    assert _cdc_ui.cdc_card_state(state).phase == phase
    session, jobs, inventory = _session(), _Jobs(), SourceInventory(tables=[])

    def refresh() -> None: ...

    _cdc_ui._render_cdc_start_action(
        _RecordingUi(), state, jobs, refresh, inventory=inventory, session=session)
    assert drawn == [(session, {
        "job_manager": jobs, "refresh": refresh, "inventory": inventory,
        "offers_update": phase == "running"})]


@pytest.mark.parametrize(("parameters", "phase"), [
    (_RUNNING, "provisioning"), (_RUNNING, "partial"), (_LAMBDA_STACK, "running"),
])
def test_no_button_where_it_cannot_work(monkeypatch, parameters, phase) -> None:
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda *_a, **_k: None)
    ui, _calls = _render(monkeypatch, _state(parameters, phase), phase=phase)
    assert ui.buttons == []


@pytest.mark.parametrize(("status", "updates"), [
    ("UPDATE_COMPLETE", True), ("UPDATE_ROLLBACK_COMPLETE", False)])
def test_the_start_dialog_says_whether_the_plugins_change(monkeypatch, status, updates) -> None:
    state = _state(_STOPPED, "infra")
    state.set_cdc_stack_phase("infra", status=status)
    text = " ".join(_start_dialog(monkeypatch, state, None, session=_session()).labels)
    assert ("The CDC plugins are updated to those of this version" in text) is updates
    assert ("The MSK cluster, plugins and IAM role are reused" in text) is not updates


# ---------------------------------------------------------------------------
# The start that follows
# ---------------------------------------------------------------------------


def _restart(monkeypatch, **kwargs) -> _World:
    world = _World(monkeypatch, **kwargs)
    world.auto.arm(restarts=True)
    world.state.set_cdc_deploy_job_id("stop", kind="stop")
    world.jobs.status["stop"] = "DONE"
    return world


def test_cdc_starts_again_when_it_has_stopped(monkeypatch) -> None:
    # The session may not know the load any more; CDC ran, so it is done.
    world = _restart(monkeypatch, load="FAILED")
    world.jobs.status["stop"] = "RUNNING"
    world.run()
    assert world.starts == world.reads == 0
    assert waits_for(world.state, world.jobs, world.session) == "its connectors are removed"
    world.jobs.status["stop"] = "DONE"
    world.run()
    assert world.starts == 1 and not world.auto.armed and not world.auto.restarts
    assert world.events == [("CDC started by itself", "to run the CDC plugins of this version")]


def test_a_failed_read_after_the_stop_does_not_leave_it_stopped(monkeypatch) -> None:
    """The page's reading of before the Stop must not count as "CDC runs already"."""
    monkeypatch.setattr(_cdc_auto_start, "_READ_AGAIN_SECONDS", (0.0, 0.0))

    def world_with(failures) -> _World:
        world = _restart(monkeypatch, phase="running")
        world.state.set_cdc_stack_phase("running", status="UPDATE_COMPLETE")
        world.state.set_cdc_connector_names([SRC, SINK])

        def read(state, _session):
            world.reads += 1
            if world.reads <= failures:
                state.cdc_probe_error = "Rate exceeded"
            else:
                state.set_cdc_stack_phase("infra", status="UPDATE_COMPLETE")

        monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", read)
        world.run()
        return world

    world = world_with(2)
    assert (world.reads, world.starts) == (3, 1) and world.auto.held is None
    world = world_with(3)
    assert (world.reads, world.starts) == (3, 0)
    assert world.auto.held == ("The CDC infrastructure could not be read", "Rate exceeded")


@pytest.mark.parametrize(("phase", "starts"), [("infra", 1), ("running", 0)])
def test_connectors_still_listed_do_not_keep_it_stopped(monkeypatch, phase, starts) -> None:
    """MSK Connect can list them a little longer than the stack has them. After a Stop that
    failed they run on, and its job says so."""
    world = _restart(monkeypatch, phase=phase)
    world.state.set_cdc_connector_names([SRC, SINK])
    world.run()
    assert world.starts == starts and not world.auto.armed and world.auto.held is None


def test_what_holds_it_after_all_is_said(monkeypatch) -> None:
    world = _restart(monkeypatch, hold=("The target cannot be read", "Try again."))
    world.run()
    assert world.starts == 0 and world.auto.held == ("The target cannot be read", "Try again.")


def test_stop_returns_the_job_to_follow(monkeypatch) -> None:
    state = _state(_RUNNING, "running")
    monkeypatch.setattr(_cdc_ui, "submit_cdc_teardown", lambda *_a, **_k: ("job-7", True))
    ui = SimpleNamespace(notify=lambda *_a, **_k: None)
    assert _cdc_ui._start_cdc_stop(
        ui, state, None, lambda: None, session=_session()) == "job-7"
    assert (state.cdc_deploy_job_id, state.cdc_action_kind) == ("job-7", "stop")


# ---------------------------------------------------------------------------
# A first start that failed before its connectors were created
# ---------------------------------------------------------------------------


_PLUGIN = "AWS::KafkaConnect::CustomPlugin"
_INFRA = _rolled_back_start()[_rolled_back_start().index(_BEGAN) + 1:]
#: Newest first: the new sink plugin was refused, so no connector was created.
_PLUGIN_REFUSED = [
    _stack_event("UPDATE_ROLLBACK_COMPLETE"),
    _event("DsqlSinkPlugin", "DELETE_COMPLETE", "{}", _PLUGIN),
    _ROLLING_BACK,
    _event("DsqlSinkPlugin", "CREATE_FAILED", "{}", _PLUGIN),
    _event("DsqlSinkPlugin", "UPDATE_IN_PROGRESS", "{}", _PLUGIN),
    _BEGAN,
]


@pytest.mark.parametrize(("events", "offer"), [
    (_PLUGIN_REFUSED + _INFRA, NOTHING_OFFERED),
    # Two of them, and one after a start that did offer a position.
    (_PLUGIN_REFUSED + _PLUGIN_REFUSED + _INFRA, NOTHING_OFFERED),
    (_PLUGIN_REFUSED + _rolled_back_start(), _OFFER),
    # Not known: the creation is not reached, a start that offered none, one that completed.
    (_PLUGIN_REFUSED, None),
    (_PLUGIN_REFUSED + _INFRA[:-1], None),
    (_PLUGIN_REFUSED + _rolled_back_start(seeder=False), None),
    (_PLUGIN_REFUSED + [
        _stack_event("UPDATE_COMPLETE"),
        _event("PostgresSourceConnector", "CREATE_COMPLETE", "{}", _CONNECTOR), _BEGAN, *_INFRA,
    ], None),
    (_INFRA, None),
])
def test_a_start_that_never_came_to_its_connectors_offered_nothing(events, offer) -> None:
    assert rolled_back_start_offer_from_events(events, STACK_A) == offer


def test_after_it_cdc_starts_from_any_point_also_after_an_app_restart(monkeypatch) -> None:
    """FAILS WITHOUT THE FIX: the position was called "no longer known", so CDC could only be
    deployed again."""
    cfn = _LiveCfn()
    cfn.status, cfn.events = "UPDATE_ROLLBACK_COMPLETE", _PLUGIN_REFUSED + _INFRA
    state = _page(monkeypatch, cfn)
    assert state.cdc_stack_phase == "infra" and state.cdc_rolled_back_before_connectors
    assert not _cdc_status.cdc_start_rolled_back(state)
    assert not _cdc_status.cdc_stack_has_streamed(state)
    for point in (_W0, _W1, _W2):
        assert _cdc_ui.newer_start_point_refusal(state, point, SourceType.MYSQL) is None
    run = _click(monkeypatch, cfn, state, _W2)
    assert run["error"] is None and run["kwargs"]["watermark"].binlog_file == _W2.binlog_file
    # Another stack, or a later start that came further, is judged by itself.
    cfn.first_start_rolled_back()
    state = _page(monkeypatch, cfn)
    assert _cdc_status.cdc_start_rolled_back(state) and state.cdc_offered_seed == _OFFER
    cfn.events = _PLUGIN_REFUSED + _INFRA
    _probe(monkeypatch, cfn, state)
    assert state.cdc_offered_seed is None and state.cdc_rolled_back_before_connectors
    assert state.set_cdc_stack_name("dsql-cdc-orders")
    assert not state.cdc_rolled_back_before_connectors


def test_the_job_reads_it_when_the_page_has_not(monkeypatch) -> None:
    cfn, state = _stale_page(monkeypatch)
    cfn.events = _PLUGIN_REFUSED + _INFRA
    run = _click(monkeypatch, cfn, state, _W2)
    assert run["error"] is None and run["kwargs"]["watermark"].binlog_file == _W2.binlog_file
    assert cfn.event_calls == [None]
