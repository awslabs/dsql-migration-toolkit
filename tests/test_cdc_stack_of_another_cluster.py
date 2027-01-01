# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A cdc-stack that writes to another Aurora DSQL cluster is another migration's, also when it
has this session's stack name: every copy of the app uses the same default name.

It was shown as this session's CDC on every screen, Stop CDC and Delete CDC infrastructure
acted on it, and Start CDC redirected it to this session's cluster. These tests go from the
probe to the screens and to each click. Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import dsql_migrator.core.cdc_deployer as deployer
from dsql_migrator.config import SecretValue
from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.dsql_metadata import other_dsql_cluster
from dsql_migrator.core.models import SourceType, StepStatus, TargetConnectionConfig
from dsql_migrator.core.s3_provision import PLUGIN_VERSION
from dsql_migrator.core.table_selection import TableSelection
from dsql_migrator.ui.cdc_now import cdc_state_note
from dsql_migrator.ui.data_migration import (
    DataMigrationState,
    MigrationType,
    _cdc_status,
    _cdc_ui,
    cdc_discovery_fingerprint,
    data_migration_step_after_cdc,
)
from dsql_migrator.ui.data_migration._cdc_source_check import stack_of_another_cluster
from dsql_migrator.ui.data_migration._cdc_state import (
    CdcShown,
    cdc_pipeline_live,
    cdc_shown_state,
    cdc_streaming_started,
)
from dsql_migrator.ui.data_migration._full_load_engine import (
    NEW_START_POINT_HEADER,
    NEW_START_POINT_NAME_HEADER,
    NEW_START_POINT_TEST_HEADER,
    NEW_START_POINT_UNREAD_HEADER,
    new_start_point_block,
    new_start_point_refusal,
)
from dsql_migrator.ui.data_migration._step_view import cdc_step_view
from dsql_migrator.ui.data_migration._table_set_lock import (
    TABLE_SET_WAIT_CDC_CHECK,
    TABLE_SET_WAIT_CDC_UNREAD,
    cdc_addition_block_reason,
    table_set_wait_reason,
)
from dsql_migrator.ui.validation import _cdc_state_unread
from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status
from tests import test_ui_data_migration as udm
from tests.test_cdc_stack_source_check import (
    PROD,
    _banner,
    _button,
    _config,
    _params,
    _Ui,
)
from tests.test_cdc_stack_source_check import _session as _untested_session

MINE, THEIRS = "x", "y"  # the cluster ids; ``_session`` is connected to MINE
STACK = DataMigrationState().cdc_stack_name
HEADER = f"The CDC stack {STACK} belongs to another migration"
UNTESTED = f"Test the target connection first: the CDC stack {STACK} writes to another cluster"
NO_JOBS = udm._StubJobManager({})
RUNNING = {"DeploySink": "true", "MskBootstrapServers": "b-1.example:9098"}


def _arn(cluster, region="us-east-1", partition="aws", sep="/") -> str:
    return f"arn:{partition}:dsql:{region}:111122223333:cluster{sep}{cluster}"


def _endpoint(cluster, region="us-east-1") -> str:
    return f"{cluster}.dsql.{region}.on.aws"


def _session(config=None):
    session = _untested_session(config)
    session.set_target_verified(True)
    return session


# --- Is it another cluster? -----------------------------------------------------------------


@pytest.mark.parametrize("arn, endpoint, other", [
    (_arn("y"), _endpoint("x"), "y"),
    (_arn("y", sep=":"), _endpoint("x"), "y"),
    (_arn("y", partition="aws-us-gov"), _endpoint("x"), "y"),
    (_arn("Y").upper(), _endpoint("x"), "y"),
    (_arn("y"), "x.dsql-fnh4.us-east-1.on.aws", "y"),
    # This session's own, in every form.
    (_arn("x"), _endpoint("x"), None),
    (_arn("x", sep=":"), _endpoint("x"), None),
    (_arn("X").upper(), f" {_endpoint('x')} ", None),
    (_arn("x"), _endpoint("X").upper(), None),
    (_arn("x"), "x.dsql-fnh4.us-east-1.on.aws", None),
    # A linked multi-Region cluster has another id in each Region.
    (_arn("y", region="us-east-2"), _endpoint("x"), None),
    # An endpoint that does not name its cluster, and nothing known.
    (_arn("y"), "db.example.com", None),
    (_arn("y"), "vpce-0123-abcd.dsql-fnh4.us-east-1.vpce.amazonaws.com", None),
    (_arn("y"), "", None),
    (_arn("y"), None, None),
    ("", _endpoint("x"), None),
    (None, _endpoint("x"), None),
    ("y", _endpoint("x"), None),
    # An id alone, as Start over lists it.
    (_arn("y"), "x", "y"),
    (_arn("x", sep=":"), "X ", None),
    (_arn("y"), "x-1", None),
])
def test_two_clusters_are_told_apart_only_when_it_is_certain(arn, endpoint, other) -> None:
    assert other_dsql_cluster(arn, endpoint) == other


# --- What the session takes from such a stack -----------------------------------------------


def _discover(monkeypatch, state, session, stacks, on_describe=lambda _name: None) -> list:
    """The whole discovery of a page over the account's ``stacks`` ({name: parameters}).
    Returns what was asked of MSK Connect."""
    import dsql_migrator.core.msk_connect_controller as msk_connect

    asked: list = []

    class _Deployer:
        def describe_stack_or_none(self, name):
            on_describe(name)
            if name not in stacks:
                return None
            return SimpleNamespace(
                stack_status="UPDATE_COMPLETE", is_stable=True,
                current_parameters=stacks[name])

        def list_cdc_stacks(self):
            return [(name, "UPDATE_COMPLETE") for name in stacks]

    class _Controller:
        def list_connectors(self):
            asked.append("connectors")
            return [
                {"connectorName": name, "connectorState": "RUNNING"}
                for name in cdc_expected_connector_names(STACK) if STACK in stacks]

    monkeypatch.setattr(deployer, "build_cdc_stack_deployer", lambda *a, **k: _Deployer())
    monkeypatch.setattr(
        msk_connect, "build_msk_connect_controller", lambda *a, **k: _Controller())
    state._cdc_discovery_monotonic = None  # not within the 5 s in which a read is not repeated
    _cdc_status._discover_cdc_controller(state, session)
    return asked


def _running(cluster, **extra) -> dict:
    return _params(PROD, DsqlClusterArn=_arn(cluster) if cluster else "", **RUNNING, **extra)


def _found(monkeypatch, cluster=THEIRS, *, engine=SourceType.MYSQL, **extra):
    """A session connected to MINE, after it read a running stack with its name that writes to
    ``cluster``."""
    state = udm._cdc_state_ready_for_deploy()
    state.migration_type = MigrationType.CDC_ONLY
    state.set_selection(TableSelection(selected_tables=["app.orders"]))
    session = _session(_config(engine=engine))
    state.bind_session(session)
    _discover(monkeypatch, state, session, {STACK: _running(cluster, **extra)})
    return state, session


def _connect(session, endpoint, *, tested=True) -> None:
    """As the Connect step does it: the target is recorded, then the test's result."""
    session.set_target_verified(False)  # the edit
    session.set_target(TargetConnectionConfig(cluster_endpoint=endpoint, region="us-east-1"))
    session.set_target_verified(tested)


def test_nothing_of_another_migrations_stack_is_taken_for_this_sessions(monkeypatch) -> None:
    state, session = _found(monkeypatch, PgSlotName="their_slot", LambdaSeederS3Key="seeder.zip")
    assert state.cdc_stack_phase == "absent" and state.cdc_deployed_parameters is None
    assert state.cdc_connector_names == [] and not cdc_pipeline_live(state)
    assert stack_of_another_cluster(state) == THEIRS
    assert cdc_shown_state(state, NO_JOBS) is CdcShown.NAME_IN_USE
    assert get_status(session.workflow, WorkflowStep.CDC) is not StepStatus.IN_PROGRESS
    # A deploy comes next for this session, with the plugins of this version.
    assert _cdc_ui._cdc_plugin_in_use(state, NO_JOBS) == PLUGIN_VERSION
    # Whose it is stays known for Start over, where the operator can choose to delete it.
    assert state.cdc_stack_clusters == {STACK: THEIRS}
    assert state.cdc_deployed_source.host == PROD
    assert state.cdc_deployed_slot_name == "their_slot"
    assert state.cdc_lambda_stacks == {STACK}


def test_the_connectors_of_another_migrations_stack_are_not_read(monkeypatch) -> None:
    state, session = _found(monkeypatch, MINE)
    assert cdc_expected_connector_names(STACK)[0] in state.cdc_connector_names
    # The name was taken by another migration since: this session's stack is gone.
    session.workflow = with_status(session.workflow, WorkflowStep.CDC, StepStatus.IN_PROGRESS)
    assert _discover(monkeypatch, state, session, {STACK: _running(THEIRS)}) == []
    assert state.cdc_connector_names == state.cdc_connector_running_names == []
    assert get_status(session.workflow, WorkflowStep.CDC) is not StepStatus.IN_PROGRESS


@pytest.mark.parametrize("cluster, endpoint", [
    (MINE, _endpoint(MINE)),
    (MINE.upper(), _endpoint(MINE)),
    (MINE, _endpoint(MINE).upper()),
    (MINE, "x.dsql-fnh4.us-east-1.on.aws"),
    (THEIRS, "db.example.com"),           # not known: as before
    (THEIRS, _endpoint("z", "us-east-2")),  # one linked cluster, perhaps
    (None, _endpoint(MINE)),              # an older stack that does not say
])
def test_this_sessions_own_stack_is_never_locked_out(monkeypatch, cluster, endpoint) -> None:
    state, session = DataMigrationState(), _session(_config())
    _connect(session, endpoint)
    state.bind_session(session)
    _discover(monkeypatch, state, session, {STACK: _running(cluster)})
    assert stack_of_another_cluster(state) is None
    assert state.cdc_stack_phase == "running" and cdc_pipeline_live(state)
    ui, _ = _card(state, session)
    assert HEADER not in ui.texts and _button(ui, "Stop CDC")


def test_the_target_of_this_moment_counts(monkeypatch) -> None:
    state, session = _found(monkeypatch, MINE)
    assert cdc_pipeline_live(state)
    _connect(session, _endpoint(THEIRS))  # on the Connect step; nothing was read again yet
    assert not cdc_pipeline_live(state)
    assert cdc_shown_state(state, NO_JOBS) is CdcShown.NAME_IN_USE
    _connect(session, _endpoint(MINE))
    assert cdc_pipeline_live(state)


def test_an_endpoint_whose_test_failed_does_not_take_the_own_stack_away(monkeypatch) -> None:
    """FAILS WITHOUT THE FIX: a mistyped endpoint is recorded before it is tested. The running
    pipeline became another migration's, and Stop and Delete were gone."""
    state, session = _found(monkeypatch, MINE)
    names, shown = list(state.cdc_connector_names), cdc_shown_state(state, NO_JOBS)
    _connect(session, _endpoint("typo"), tested=False)
    assert stack_of_another_cluster(state) is None and cdc_streaming_started(state, NO_JOBS)
    _discover(monkeypatch, state, session, {STACK: _running(MINE)})
    assert state.cdc_stack_phase == "running" and state.cdc_connector_names == names != []
    assert cdc_shown_state(state, NO_JOBS) is shown
    ui, _ = _card(state, session)
    assert HEADER not in ui.texts
    assert _button(ui, "Stop CDC") and _button(ui, "Delete CDC infrastructure")


@pytest.mark.parametrize("endpoint", [_endpoint(THEIRS), "db.example.com"])
def test_connecting_to_that_stacks_cluster_asks_for_a_new_read(monkeypatch, endpoint) -> None:
    """Nothing of it was kept, so "there is no stack" is not known to be true any more."""
    state, session = _found(monkeypatch)
    _connect(session, endpoint)
    assert cdc_shown_state(state, NO_JOBS) is CdcShown.UNREAD
    assert _cdc_ui.cdc_state_is_undetermined(state)
    assert _cdc_ui.cdc_infra_prep_state(state, NO_JOBS) == "unknown"
    _discover(monkeypatch, state, session, {STACK: _running(THEIRS)})
    assert cdc_pipeline_live(state) and state.cdc_stack_phase == "running"


@pytest.mark.parametrize("engine", [SourceType.MYSQL, SourceType.POSTGRES])
@pytest.mark.parametrize("error", [None, "AccessDenied"])
def test_what_waits_for_the_stack_waits_until_that_read(monkeypatch, engine, error) -> None:
    """FAILS WITHOUT THE FIX: the session connected to the cluster of a stack that streams, and
    until the next good read a new Full Load was offered: its rows, then the older changes."""
    state, session = _found(monkeypatch, engine=engine)
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    assert state.cdc_stack_phase_checked
    _connect(session, _endpoint(THEIRS))
    state.set_cdc_probe_error(error)
    assert new_start_point_block(state, engine)[0] == NEW_START_POINT_UNREAD_HEADER
    wait = table_set_wait_reason(state, NO_JOBS, status=StepStatus.DONE)
    assert wait == (TABLE_SET_WAIT_CDC_UNREAD if error else TABLE_SET_WAIT_CDC_CHECK)
    assert "the CDC state" in cdc_addition_block_reason(state, NO_JOBS, ["app.orders"])
    assert _cdc_state_unread(state)
    _discover(monkeypatch, state, session, {STACK: _running(THEIRS)})
    assert new_start_point_block(state, engine)[0] == NEW_START_POINT_HEADER


def test_the_page_never_says_not_started_while_the_other_stacks_are_read(monkeypatch) -> None:
    state, session = _found(monkeypatch, MINE)
    shown: dict = {}
    _discover(
        monkeypatch, state, session, {STACK: _running(THEIRS), "dsql-cdc-old": {}},
        lambda name: shown.update({name: cdc_shown_state(state, NO_JOBS)}))
    assert shown["dsql-cdc-old"] is CdcShown.NAME_IN_USE


def test_this_sessions_own_delete_needs_no_new_read(monkeypatch) -> None:
    state, _session_ = _found(monkeypatch, MINE)
    state.set_cdc_stack_phase("absent")  # as the delete job records it
    assert not _cdc_ui.cdc_state_is_undetermined(state)
    assert _cdc_ui.cdc_infra_prep_state(state, NO_JOBS) == "deploy"


def test_a_deleted_stack_leaves_its_name_free(monkeypatch) -> None:
    state, session = _found(monkeypatch)
    _discover(monkeypatch, state, session, {})
    assert stack_of_another_cluster(state) is None
    assert cdc_shown_state(state, NO_JOBS) is CdcShown.NOT_STARTED
    assert _cdc_ui.cdc_infra_prep_state(state, NO_JOBS) == "deploy"


def test_the_page_is_drawn_again_when_the_owner_of_a_stack_changes(monkeypatch) -> None:
    state, session = _found(monkeypatch)
    before = cdc_discovery_fingerprint(state)
    _discover(monkeypatch, state, session, {STACK: _running("z")})
    assert cdc_discovery_fingerprint(state) != before


# --- What is kept of a stack while the target is not tested ----------------------------------


def _after_a_restart(
    monkeypatch, cluster, *, mtype=MigrationType.CDC_ONLY, tables="app.orders", **extra
):
    """A session that was restored: its target MINE is not tested, and no table is chosen. The
    page has read a running stack with its name that writes to ``cluster``."""
    state, session = DataMigrationState(), _untested_session(_config())
    state.bind_session(session)
    state.migration_type = mtype
    _discover(monkeypatch, state, session, {
        STACK: _running(cluster, TableIncludeList=tables, OffsetCommitted="x", **extra)})
    return state, session


@pytest.mark.parametrize("cluster, own", [(MINE, True), (None, True), (THEIRS, False)])
@pytest.mark.parametrize("mtype", [MigrationType.CDC_ONLY, MigrationType.FULL_LOAD_AND_CDC])
def test_only_this_sessions_pipeline_completes_the_step_and_gives_its_tables(
    monkeypatch, mtype, cluster, own
) -> None:
    """FAILS WITHOUT THE FIX: after a restart the running stack of another migration completed
    this session's Data Migration step and its tables became this session's, for good."""
    state, session = _after_a_restart(monkeypatch, cluster, mtype=mtype)
    tables = SimpleNamespace(tables=[SimpleNamespace(name="app.orders")])
    promoted = data_migration_step_after_cdc(
        StepStatus.NOT_STARTED, cdc_streaming=cdc_pipeline_live(state))
    assert promoted is (StepStatus.DONE if own else None)
    assert bool(_cdc_status.adopt_stack_tables_if_safe(state, session, tables)) is own
    assert state.selection.selected_tables == (["app.orders"] if own else [])
    # Until the test tells whose it is, it is shown as this session's.
    assert cdc_streaming_started(state, NO_JOBS)


@pytest.mark.parametrize("cluster, own", [(MINE, True), (THEIRS, False)])
def test_the_page_keeps_the_step_open_beside_another_migrations_pipeline(
    monkeypatch, cluster, own
) -> None:
    from tests.test_g25_wire_r6b import _screen

    page = _screen(monkeypatch, SourceType.MYSQL, stack="absent")
    _connect(page.session, _endpoint(MINE), tested=False)
    _discover(monkeypatch, page.state, page.session, {STACK: _running(cluster)})
    page.content(lambda: None)
    done = get_status(page.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.DONE
    assert done is own


@pytest.mark.parametrize("tested", [False, True])
@pytest.mark.parametrize("cluster, own", [(MINE, True), (THEIRS, False)])
def test_connectors_found_by_name_complete_nothing_while_the_stack_cannot_be_read(
    monkeypatch, cluster, own, tested
) -> None:
    """FAILS WITHOUT THE FIX: the first read of the stack after a restart failed, the connectors
    with its name were found all the same, and they completed the step for good."""
    from tests.test_g25_wire_r6b import _screen

    def fails(_name):
        raise RuntimeError("Throttling: Rate exceeded")

    page = _screen(monkeypatch, SourceType.MYSQL, stack="absent")
    page.state.cdc_stack_phase, page.state.cdc_stack_phase_checked = None, False
    _connect(page.session, _endpoint(MINE), tested=tested)

    def done() -> bool:
        page.content(lambda: None)
        return get_status(page.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.DONE

    stacks = {STACK: _running(cluster)}
    _discover(monkeypatch, page.state, page.session, stacks, fails)
    assert page.state.cdc_connector_names and not done()
    _discover(monkeypatch, page.state, page.session, stacks)
    assert done() is own
    # A stack that was read before stays known while a later read fails.
    _discover(monkeypatch, page.state, page.session, stacks, fails)
    assert cdc_pipeline_live(page.state) is own


@pytest.mark.parametrize("cluster, own", [(MINE, True), (THEIRS, False)])
def test_only_this_sessions_stack_gives_its_excluded_columns(monkeypatch, cluster, own) -> None:
    from tests import test_exclusion_adoption as adoption

    state, session = _after_a_restart(
        monkeypatch, cluster, ColumnExcludeList=adoption.LIVE_VALUE,
        tables=",".join(t.name for t in adoption._inventory().tables))
    adopted = _cdc_status.adopt_deployed_exclusions_if_safe(
        state, session, adoption._inventory(), facts_reader=adoption._facts())
    assert bool(adopted) is own and any(state.lob_exclusions().values()) is own


# --- The screens ----------------------------------------------------------------------------


def _card(state, session, render=None, typed=""):
    ui, refreshed = _Ui(), []
    ui.typed = typed
    (render or _cdc_ui._render_cdc_start_action)(
        ui, state, NO_JOBS, lambda: refreshed.append(1), session=session)
    return ui, refreshed


@pytest.mark.parametrize("render", [
    _cdc_ui._render_cdc_start_action, _cdc_ui._render_cdc_infra_prep_section,
])
def test_the_card_says_whose_the_stack_is_and_offers_another_name_only(monkeypatch, render):
    state, session = _found(monkeypatch)
    notices: list = []
    import dsql_migrator.ui.data_migration._cdc_source_check as source_check

    real = source_check.render_notice
    for module in (source_check, _cdc_ui):
        monkeypatch.setattr(
            module, "render_notice",
            lambda ui, **kw: notices.append(kw) or real(ui, **kw))
    ui, refreshed = _card(state, session, render, typed="orders")
    ((tone, header, body),) = [(n["tone"], n["header"], n["body"]) for n in notices]
    assert (tone, header) == ("warning", HEADER)
    assert f"cluster {THEIRS}." in body and f"connected to {MINE}," in body
    assert "enter another CDC stack name" in body and "on the Connect step" in body
    # No Start, Stop, Delete, Retry or Deploy.
    assert [b.text for b in ui.buttons] == ["Use this name"]
    _button(ui, "Use this name").on_click()
    assert state.cdc_stack_name == "dsql-cdc-orders" and refreshed == [1]
    assert stack_of_another_cluster(state) is None
    assert cdc_shown_state(state, NO_JOBS) is not CdcShown.NAME_IN_USE
    # The new name is free: the deploy is offered for it.
    _discover(monkeypatch, state, session, {STACK: _running(THEIRS)})
    assert _cdc_ui.cdc_infra_prep_state(state, NO_JOBS) in ("adopt", "deploy")


def test_the_step_header_says_it_once_the_load_is_done(monkeypatch) -> None:
    state, session = _found(monkeypatch)
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    assert cdc_step_view(session, state, NO_JOBS) is None  # the Full Load is the news
    state.job_id = "load"
    session.workflow = with_status(session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
    view = cdc_step_view(session, state, NO_JOBS)
    assert view.label == "Full Load done - CDC needs another stack name"
    assert view.tone == "warning" and view.action.label == "Continue to CDC"


@pytest.mark.parametrize("kind, ended, shown", [
    ("delete", "DONE", CdcShown.DELETED),
    ("stop", "DONE", CdcShown.STOPPED),
    # A Stop or a Delete before the app restarted: the stack can still be there.
    (None, None, CdcShown.STOPPED),
    ("delete", "FAILED", CdcShown.NAME_IN_USE),  # it should still run
    ("stop", "FAILED", CdcShown.NAME_IN_USE),
    ("start", "DONE", CdcShown.NAME_IN_USE),
    ("infra", "DONE", CdcShown.NAME_IN_USE),     # deployed again, to start again
])
def test_a_migration_that_ended_its_cdc_needs_no_other_name(
    monkeypatch, kind, ended, shown
) -> None:
    """FAILS WITHOUT THE FIX: a finished migration deleted its CDC and another one took the
    default stack name; it was then told that its changes were never copied, and to deploy."""
    state, session = _found(monkeypatch, MINE)
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    state.job_id = "load"
    session.workflow = with_status(session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE)
    state.set_cdc_ops_window_start(datetime(2026, 1, 1, tzinfo=timezone.utc))
    if kind is not None:
        state.set_cdc_deploy_job_id("ended", kind=kind)
    jobs = udm._StubJobManager({"ended": SimpleNamespace(status=ended)})
    _discover(monkeypatch, state, session, {STACK: _running(THEIRS)})
    assert cdc_shown_state(state, jobs) is shown
    view = cdc_step_view(session, state, jobs)
    tone, _header, body = cdc_state_note(state.migration_type, shown)
    if shown is CdcShown.NAME_IN_USE:
        assert view.tone == tone == "warning"
    else:
        assert (view.label, view.tone, view.action) == (shown.label, "neutral", None)
        assert tone == "info" and "deploy" not in body
    # CDC ran before: its changes until then are on the target.
    assert "after the Full Load started" not in body
    ui, _ = _card(state, session)
    assert HEADER in ui.texts and [b.text for b in ui.buttons] == ["Use this name"]


@pytest.mark.parametrize("name, cluster, offered", [
    ("dsql-cdc-theirs", THEIRS, False), ("dsql-cdc-mine", MINE, True),
    ("dsql-cdc-old", None, True),  # it does not say
])
@pytest.mark.parametrize("tested", [True, False])
def test_a_stack_of_another_cluster_cannot_be_attached(
    monkeypatch, name, cluster, offered, tested
) -> None:
    state, session = DataMigrationState(), _untested_session(_config())
    session.set_target_verified(tested)
    _discover(monkeypatch, state, session, {name: _running(cluster)})
    ui = _Ui()
    _banner(ui, state, lambda: None, session)
    assert (f"Attach to {name}" in [b.text for b in ui.buttons]) is offered
    said = f"{name} belongs to another migration" if tested else UNTESTED.replace(STACK, name)
    assert (said in ui.texts) is not offered


# --- The clicks -----------------------------------------------------------------------------


class _ClickUi:
    def __init__(self) -> None:
        self.said: list = []

    def notify(self, text, **_k) -> None:
        self.said.append(text)


def _click_deploy(ui, state, jobs, refresh, *, session) -> None:
    asyncio.run(_cdc_ui._start_cdc_infra_deploy(ui, state, jobs, refresh, session=session))


@pytest.mark.parametrize("click", [
    _cdc_ui._start_cdc_stop, _cdc_ui._start_cdc_delete, _click_deploy,
])
def test_a_page_drawn_before_the_target_changed_cannot_touch_that_stack(monkeypatch, click):
    submitted: list = []

    class _Jobs:
        def submit(self, work):
            submitted.append(work)
            return "job"

        def get_status(self, _job_id):
            return None

    state, session = _found(monkeypatch, MINE)
    ui, refreshed = _ClickUi(), []
    _connect(session, _endpoint(THEIRS))  # in another tab
    click(ui, state, _Jobs(), lambda: refreshed.append(1), session=session)
    assert submitted == [] and refreshed == [1] and state.cdc_deploy_job_id is None
    assert ui.said == [f"{HEADER}. Nothing was changed."]


@pytest.mark.parametrize("cluster, endpoint", [
    (THEIRS, _endpoint(MINE)),  # a restored session, and another migration took the name
    (MINE, _endpoint("typo")),
])
@pytest.mark.parametrize("click", [
    _cdc_ui._start_cdc_stop, _cdc_ui._start_cdc_delete, _click_deploy,
])
def test_a_click_waits_for_the_test_that_tells_whose_the_stack_is(
    monkeypatch, click, cluster, endpoint
) -> None:
    state, session = udm._cdc_state_ready_for_deploy(), _untested_session(_config())
    _connect(session, endpoint, tested=False)
    state.bind_session(session)
    _discover(monkeypatch, state, session, {STACK: _running(cluster)})
    ui, refreshed = _ClickUi(), []
    click(ui, state, udm._StubJobManager({}), lambda: refreshed.append(1), session=session)
    assert ui.said == [f"{UNTESTED}. Nothing was changed."] and refreshed == [1]
    assert state.cdc_deploy_job_id is None


@pytest.mark.parametrize("click, kind", [
    (_cdc_ui._start_cdc_stop, "stop"), (_cdc_ui._start_cdc_delete, "delete"),
])
def test_stop_and_delete_still_act_on_this_sessions_stack(monkeypatch, click, kind) -> None:
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *a, **k: None)
    calls: list = []
    monkeypatch.setattr(
        _cdc_ui, "submit_cdc_teardown",
        lambda *_a, **k: calls.append((k["mode"], k["stack_name"])) or ("job", True))
    state, session = _found(monkeypatch, MINE)
    click(_ClickUi(), state, NO_JOBS, lambda: None, session=session)
    assert calls == [(kind, STACK)]


def _start(monkeypatch, *, read, now, tested=True):
    """Start CDC from a session connected to MINE. ``read``: the cluster the last probe read for
    the stack; ``now``: the one a describe finds at the click."""
    real = _cdc_ui._start_cdc_deploy

    def _connected(ui, state, jobs, refresh, *, inventory=None, session=None):
        session.source_config.host = PROD
        session.target_config.cluster_endpoint = _endpoint(MINE)
        session.target_verified = tested
        return real(ui, state, jobs, refresh, inventory=inventory, session=session)

    monkeypatch.setattr(_cdc_ui, "_start_cdc_deploy", _connected)
    state = DataMigrationState()
    state.migration_type = MigrationType.CDC_ONLY
    state.set_selection(TableSelection(selected_tables=["app.orders"]))
    state.set_cdc_stack_cluster_arns({STACK: _arn(read)} if read else {})
    udm._g5_patch_source(monkeypatch, live={"app.orders": udm._g5_live(udm._G5_OLD)})
    return udm._g5_run(
        monkeypatch, state=state, source_password=SecretValue("pw"),
        describe_params=_params(PROD, DsqlClusterArn=_arn(now) if now else ""))


def test_start_does_not_redirect_the_stack_of_another_migration(monkeypatch) -> None:
    run = _start(monkeypatch, read=THEIRS, now=THEIRS)
    assert not run["submitted"] and run["kwargs"] == {}
    assert [n["header"] for n in run["notices"]] == [HEADER]


def test_start_asks_for_a_test_of_a_target_that_the_stack_does_not_write_to(monkeypatch) -> None:
    run = _start(monkeypatch, read=THEIRS, now=THEIRS, tested=False)
    assert not run["submitted"] and [n["header"] for n in run["notices"]] == [UNTESTED]


@pytest.mark.parametrize("read", [None, MINE])
def test_the_start_job_judges_the_stack_it_finds(monkeypatch, read) -> None:
    changed: list = []
    monkeypatch.setattr(
        _cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: changed.append("overlay"))
    run = _start(monkeypatch, read=read, now=THEIRS)
    assert run["submitted"] and run["kwargs"] == {} and changed == []
    message = str(run["error"])
    assert message.startswith(f"Start CDC blocked: {HEADER}") and f"cluster {THEIRS}." in message


@pytest.mark.parametrize("read, now", [(MINE, MINE), (None, MINE), (None, None)])
def test_start_runs_on_this_sessions_stack(monkeypatch, read, now) -> None:
    run = _start(monkeypatch, read=read, now=now)
    assert run["error"] is None and run["kwargs"]


# --- What starts without a click, and the Full Load ------------------------------------------


@pytest.mark.parametrize("cluster, held", [(THEIRS, (HEADER, "")), (MINE, None)])
def test_cdc_does_not_start_by_itself_on_that_stack(monkeypatch, cluster, held) -> None:
    from tests.test_cdc_auto_start import _World

    world = _World(monkeypatch)
    world.session.target_config = TargetConnectionConfig(
        cluster_endpoint=_endpoint(MINE), region="us-east-1")
    world.session.target_verified = True

    def read_stack(state, _session) -> None:
        state.set_cdc_stack_phase("absent" if held else "infra", status="CREATE_COMPLETE")
        state.set_cdc_stack_cluster_arns({STACK: _arn(cluster)})

    monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", read_stack)
    world.run()
    assert world.auto.held == held and world.starts == (0 if held else 1)


@pytest.mark.parametrize("engine, held", [(SourceType.POSTGRES, True), (SourceType.MYSQL, False)])
def test_a_postgresql_load_does_not_take_the_slot_of_that_stack(monkeypatch, engine, held):
    """The load creates its replication slot under the CDC stack name."""
    state, _ = _found(monkeypatch, engine=engine)
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    block = new_start_point_block(state, engine)
    assert (block is not None) is held
    if held:
        header, _body, line = block
        assert header == NEW_START_POINT_NAME_HEADER and STACK in line and len(line) <= 300
        assert state.adopt_cdc_stack("dsql-cdc-orders")
        state.set_cdc_stack_phase("absent")
        assert new_start_point_block(state, engine) is None


@pytest.mark.parametrize("cluster, engine, held", [
    (THEIRS, SourceType.POSTGRES, True),
    (MINE, SourceType.POSTGRES, False),
    (None, SourceType.POSTGRES, False),
    (THEIRS, SourceType.MYSQL, False),  # it creates no slot
])
def test_a_postgresql_load_waits_for_the_test_that_tells_whose_the_slot_is(
    monkeypatch, cluster, engine, held
) -> None:
    """FAILS WITHOUT THE FIX: with a target that is not tested the load started, and dropped the
    replication slot that another migration streams from. Deployed, and not started yet."""
    state, session = DataMigrationState(), _untested_session(_config(engine=engine))
    state.bind_session(session)
    state.migration_type = MigrationType.FULL_LOAD_AND_CDC
    _discover(monkeypatch, state, session, {
        STACK: _params(PROD, DsqlClusterArn=_arn(cluster) if cluster else "")})
    state.set_cdc_connector_names([])
    block, refusal = new_start_point_block(state, engine), new_start_point_refusal(state, engine)
    assert (block is not None) is (refusal is not None) is held
    if held:
        header, _body, line = block
        assert header == NEW_START_POINT_TEST_HEADER and len(line) <= 300
        assert line.startswith("Test the target connection on the Connect step")
        assert refusal == line


@pytest.mark.parametrize("cluster, starts", [(MINE, True), (THEIRS, False)])
def test_the_start_of_that_load_is_refused_at_the_click(monkeypatch, cluster, starts) -> None:
    from tests.test_g25_wire_r6b import NEVER_STARTED, _screen, _step_callbacks

    page = _screen(monkeypatch, SourceType.POSTGRES, stack=NEVER_STARTED)
    callbacks = _step_callbacks(monkeypatch, page)
    _connect(page.session, _endpoint(MINE), tested=False)  # a field was edited in another tab
    page.state.set_cdc_stack_cluster_arns({STACK: _arn(cluster)})
    callbacks["start_full_load"]()
    assert bool(page.jobs.submitted) is starts
    toasts = [text for text, _kw in page.ui.notified]
    assert toasts == ([] if starts else [
        new_start_point_block(page.state, SourceType.POSTGRES)[2]])
