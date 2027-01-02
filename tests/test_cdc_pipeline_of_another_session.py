# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A CDC pipeline this session did not start still blocks what would break it.

A new session, a second operator or one that lost its history does not know the pipeline that
streams into its target. A Full Load (any migration type, a Retry or a Reload too) and a schema
REPLACE then dropped and reloaded tables the sink writes to, with no warning. Both now read the
account's cdc-stacks at the click, the Full Load again on the job thread, and refuse a table a
running pipeline on the SAME cluster captures. A stopped pipeline, one on another cluster, one
over other tables and a failed read never block; the read changes nothing in the session.

And a CDC migration with no history takes the running pipeline's table set as its selection,
instead of every table.

The REAL ``CdcStackDeployer`` over a fake boto session: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
import functools
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import CDC_DEFAULT_STACK_NAME
from dsql_migrator.core.cdc_stack_deployer import CdcStackDeployer
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteReport,
    PrerequisiteResult,
    PrerequisiteStatus,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TableSelection,
    TargetConnectionConfig,
)
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration import _cdc_live_writers as live
from dsql_migrator.ui.data_migration._cdc_status import (
    _probe_cdc_stack_phase,
    adopt_stack_tables_if_safe,
    cdc_attach_scope_mismatch,
    cdc_attach_scope_tables,
    cdc_discovery_fingerprint,
)
from dsql_migrator.ui.data_migration._cdc_ui import _cdc_tables_for_config
from dsql_migrator.ui.data_migration._full_load_engine import (
    FullLoadRefusedError,
    run_full_load_retry,
)
from dsql_migrator.ui.data_migration._state import DataMigrationState
from dsql_migrator.ui.schema_conversion_apply import ApplyMode
from dsql_migrator.ui.workflow import (
    WorkflowStep,
    get_status,
    is_prerequisite_met,
    with_status,
)

import tests.test_g25_wire_r6b as wire
import tests.test_v596_replace_trigger_disclosure as replace_screen
from tests.test_g12_table_set_after_load import _c, _job, _Jobs, _loaded, _retry_route
from tests.test_g25_fl_r6 import _click
from tests.test_ui_data_migration import _ConfirmDialogUi

FLO = MigrationType.FULL_LOAD_ONLY
FLC = MigrationType.FULL_LOAD_AND_CDC
OTHER = "dsql-cdc-prod"
ENDPOINT = "abc123.dsql.us-east-1.on.aws"
CLUSTER = "arn:aws:dsql:us-east-1:111122223333:cluster/"
BLOCKED = live.CDC_WRITERS_HEADER
UNREAD = "could not check whether a running CDC pipeline"


def _stack(name=OTHER, *, tables="app.a,app.b", cluster="abc123", status="UPDATE_COMPLETE",
           brokers="b-1:9098", **params):
    return name, status, {
        "DeploySink": "true", "MskBootstrapServers": brokers, "TableIncludeList": tables,
        "DsqlClusterArn": f"{CLUSTER}{cluster}", **params,
    }


class _Account:
    """A fake boto session over the CloudFormation stacks of one Region."""

    def __init__(self, *stacks, list_fails=False, describe_fails=False):
        self.stacks = list(stacks)
        self.list_fails, self.describe_fails = list_fails, describe_fails
        self.calls: list = []

    def client(self, _service, **_kwargs):
        return self

    def list_stacks(self, **_kwargs):
        self.calls.append("list")
        if self.list_fails:
            raise RuntimeError("AccessDenied: cloudformation:ListStacks")
        return {"StackSummaries": [
            {"StackName": n, "StackStatus": status} for n, status, _p in self.stacks
        ]}

    def describe_stacks(self, StackName):  # noqa: N803 - the boto3 keyword
        self.calls.append(StackName)
        if self.describe_fails:
            raise RuntimeError("AccessDenied: cloudformation:DescribeStacks")
        for name, status, params in self.stacks:
            if name == StackName:
                return {"Stacks": [{"StackStatus": status, "Parameters": [
                    {"ParameterKey": k, "ParameterValue": v} for k, v in params.items()
                ]}]}
        raise RuntimeError(f"Stack with id {StackName} does not exist")


def _use(monkeypatch, account) -> _Account:
    """Both readers of the account: the click's, and the CDC discovery's."""
    import dsql_migrator.core.cdc_deployer as dep

    def _deployer(region, **_kwargs):
        return CdcStackDeployer(region, session=account)

    monkeypatch.setattr(dep, "build_cdc_stack_deployer", _deployer)
    monkeypatch.setattr(live, "stack_reader", lambda *_a: _deployer("us-east-1"))
    return account


def _session(endpoint=ENDPOINT):
    return SimpleNamespace(
        target_config=(
            TargetConnectionConfig(cluster_endpoint=endpoint, region="us-east-1")
            if endpoint else None
        ),
        aws_profile=None, source_config=None,
    )


def _read(monkeypatch, *stacks, tables=("app.a", "app.b"), session=None, **account):
    used = _use(monkeypatch, _Account(*stacks, **account))
    return live.read_cdc_writers(
        session or _session(), DataMigrationState(), list(tables)
    ), used


# ---------------------------------------------------------------------------
# The read
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", [OTHER, CDC_DEFAULT_STACK_NAME, "mysql-dsql-cdc-old"])
def test_a_running_pipeline_on_this_cluster_is_found_with_the_shared_tables(
    monkeypatch, name
) -> None:
    found, account = _read(monkeypatch, _stack(name, tables="app.a,app.z"))
    assert found.read_ok
    assert [(w.stack, w.tables) for w in found.found] == [(name, ("app.a",))]
    assert account.calls == ["list", name]  # one list, one describe


@pytest.mark.parametrize("stack", [
    pytest.param(_stack(cluster="other1"), id="another cluster"),
    pytest.param(_stack(tables="app.x"), id="other tables"),
    pytest.param(_stack(brokers=""), id="stopped, or never started"),
    pytest.param(_stack(status="UPDATE_IN_PROGRESS", brokers=""), id="a Stop in progress"),
    pytest.param(_stack(status="DELETE_IN_PROGRESS"), id="being deleted"),
    pytest.param(_stack(DsqlClusterArn=""), id="no cluster recorded"),
    pytest.param(_stack("billing-app"), id="not a cdc-stack"),
])
def test_a_stack_that_does_not_write_these_tables_is_not_found(monkeypatch, stack) -> None:
    found, _account = _read(monkeypatch, stack)
    assert found == live.CdcWriters()


def test_a_start_in_progress_counts_as_writing(monkeypatch) -> None:
    found, _account = _read(monkeypatch, _stack(status="UPDATE_IN_PROGRESS"))
    assert [w.stack for w in found.found] == [OTHER]


# A failed update leaves the stack whole, with its connectors as they were.
_AFTER_A_FAILED_UPDATE = [
    "UPDATE_ROLLBACK_FAILED", "UPDATE_FAILED", "UPDATE_ROLLBACK_IN_PROGRESS",
    "UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS",
]


@pytest.mark.parametrize("status", _AFTER_A_FAILED_UPDATE)
def test_a_pipeline_whose_update_failed_counts_as_writing(monkeypatch, status) -> None:
    # FAILS WITHOUT THE FIX: found nothing and said that the read was good.
    found, _account = _read(monkeypatch, _stack(status=status))
    assert [(w.stack, w.tables) for w in found.found] == [(OTHER, ("app.a", "app.b"))]
    # Its parameters show no brokers: a failed Start or Stop may have left a connector.
    found, _account = _read(monkeypatch, _stack(status=status, brokers=""))
    assert found == live.CdcWriters(read_ok=False)
    found, _account = _read(monkeypatch, _stack(status=status, brokers="", cluster="other1"))
    assert found == live.CdcWriters()


@pytest.mark.parametrize("mtype", [FLO, FLC])
@pytest.mark.parametrize("status,command", [
    ("UPDATE_ROLLBACK_FAILED",
     f"aws cloudformation continue-update-rollback --stack-name {OTHER} --region us-east-1 "
     "--resources-to-skip <the resources that are UPDATE_FAILED>"),
    ("UPDATE_FAILED",
     f"aws cloudformation rollback-stack --stack-name {OTHER} --region us-east-1"),
])
def test_a_stuck_pipeline_is_undone_before_it_is_stopped(
    monkeypatch, mtype, status, command
) -> None:
    s = _screen(monkeypatch, _stack(status=status), mtype=mtype)
    dialog = _start_dialog(monkeypatch, s)
    text = _text(dialog)
    assert BLOCKED in text and dialog.start().enabled is False
    assert (f"First undo the failed update of {OTHER}, with the command below. Then choose "
            "Stop CDC in the session that started it.") in text
    assert f"attach {OTHER}" in text and command in text
    first = live.cdc_writers_refusal(s.session, s.state, ["app.a"]).split("\n", 1)[0]
    assert "undo its failed update, then attach it in Data Migration and choose Stop CDC" in first
    # The screen names the command once, and offers no attach that cannot stop it.
    if mtype is FLC:
        _probe_cdc_stack_phase(s.state, s.session)
        s.ui.texts.clear()
        s.content(lambda: None)
        text = _text(s.ui)
        assert f"{OTHER} is writing to 2 of the selected tables now" in text
        assert f"First undo the failed update of {OTHER}, as described above. Then" in text
        assert not any(b.text == f"Attach to {OTHER}" for b in s.ui.buttons)


def test_a_pipeline_being_rolled_back_is_waited_for(monkeypatch) -> None:
    s = _screen(monkeypatch, _stack(status="UPDATE_ROLLBACK_IN_PROGRESS"), mtype=FLC)
    text = _text(_start_dialog(monkeypatch, s))
    assert (f"First wait until {OTHER} is UPDATE_ROLLBACK_COMPLETE. Then choose Stop CDC in "
            "the session that started it.") in text
    assert "aws cloudformation" not in text
    first = live.cdc_writers_refusal(s.session, s.state, ["app.a"]).split("\n", 1)[0]
    assert "wait until its failed update is undone, then attach it in Data Migration" in first


def test_names_match_whatever_their_case_and_the_lists_escaping(monkeypatch) -> None:
    found, _account = _read(
        monkeypatch, _stack(tables=r"Shop.Orders, shop.orders\.v2"),
        tables=["shop.ORDERS", "shop.orders.v2", "shop.items"],
    )
    assert found.found[0].tables == ("shop.ORDERS", "shop.orders.v2")


@pytest.mark.parametrize("session,tables", [
    (_session(None), ["app.a"]), (_session(), []),
])
def test_no_aws_call_without_a_target_or_a_table(monkeypatch, session, tables) -> None:
    found, account = _read(monkeypatch, _stack(), session=session, tables=tables)
    assert found == live.CdcWriters() and account.calls == []


def test_an_unreadable_account_is_unknown_not_none(monkeypatch) -> None:
    found, account = _read(monkeypatch, _stack(), describe_fails=True)
    assert found == live.CdcWriters(read_ok=False)
    # Not allowed to list: this session's own stack is still described.
    found, account = _read(monkeypatch, _stack(CDC_DEFAULT_STACK_NAME), list_fails=True)
    assert not found.read_ok and [w.stack for w in found.found] == [CDC_DEFAULT_STACK_NAME]
    assert account.calls == ["list", CDC_DEFAULT_STACK_NAME]


def test_the_read_never_waits_longer_than_its_limit(monkeypatch) -> None:
    import threading

    stop = threading.Event()
    monkeypatch.setattr(live, "READ_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(live, "stack_reader", lambda *_a: stop.wait(10))
    assert live.read_cdc_writers(_session(), DataMigrationState(), ["app.a"]) == (
        live.CdcWriters(read_ok=False)
    )
    stop.set()


# ---------------------------------------------------------------------------
# The Full Load click
# ---------------------------------------------------------------------------


def _screen(monkeypatch, *stacks, mtype=FLO, job=None, status=StepStatus.NOT_STARTED,
            engine=SourceType.MYSQL, **account):
    """The real Data Migration screen of a session that knows nothing of ``stacks``."""
    s = wire._screen(
        monkeypatch, engine, job=job, status=status, jobs=_Jobs({"job-1": job} if job else {}),
        stack="absent",
    )
    s.session.set_migration_type(mtype)
    s.session.set_target(TargetConnectionConfig(cluster_endpoint=ENDPOINT, region="us-east-1"))
    s.session.set_target_verified(True)
    s.account = _use(monkeypatch, _Account(*stacks, **account))
    return s


def _start_dialog(monkeypatch, s):
    s.header_run()
    return wire._open_header_dialog(monkeypatch, s, rows=wire.NAMES)


def _text(ui) -> str:
    return "\n".join(ui.texts)


@pytest.mark.parametrize("engine", [SourceType.MYSQL, SourceType.POSTGRES])
@pytest.mark.parametrize("mtype", [FLO, FLC])
@pytest.mark.parametrize("name", [OTHER, CDC_DEFAULT_STACK_NAME])
def test_a_full_load_over_tables_a_pipeline_writes_does_not_start(
    monkeypatch, engine, mtype, name
) -> None:
    # FAILS WITHOUT THE FIX: the dialog offered Drop & reload and its confirm submitted it.
    s = _screen(monkeypatch, _stack(name), mtype=mtype, engine=engine)
    runs = wire._record_new_start_point_runs(monkeypatch)
    before = cdc_discovery_fingerprint(s.state)
    dialog = _start_dialog(monkeypatch, s)
    text = _text(dialog)
    assert dialog.opened == 1 and BLOCKED in text
    assert f"{name} is writing to app.a, app.b now." in text
    assert "choose Stop CDC on the CDC step" in text
    assert ("change the migration type to Full load + CDC" in text) is (mtype is FLO)
    assert (f"attach {name}" in text) is (name == OTHER)
    assert not any("Drop & reload — DROP" in t for t in dialog.texts)
    assert dialog.start().enabled is False
    wire._confirm_dialog(dialog)
    assert s.jobs.submitted == [] and runs == []
    # The read is the click's own: the session's CDC state is what its discovery set.
    assert cdc_discovery_fingerprint(s.state) == before


@pytest.mark.parametrize("stack", [
    _stack(brokers=""), _stack(cluster="other1"), _stack(tables="app.x"),
], ids=["stopped", "another cluster", "other tables"])
def test_a_pipeline_that_does_not_write_them_leaves_the_dialog_alone(monkeypatch, stack) -> None:
    s = _screen(monkeypatch, stack)
    runs = wire._record_new_start_point_runs(monkeypatch)
    dialog = _start_dialog(monkeypatch, s)
    assert BLOCKED not in _text(dialog) and UNREAD not in _text(dialog)
    wire._confirm_dialog(dialog)
    assert len(s.jobs.submitted) == 1
    s.jobs.submitted[0](SimpleNamespace(job_id="job-2"))
    assert [names for names, _kw in runs] == [wire.NAMES]


@pytest.mark.parametrize("mtype,tone", [(FLO, "text-gray"), (FLC, "text-amber")])
def test_an_unreadable_account_adds_one_line_and_blocks_nothing(
    monkeypatch, mtype, tone
) -> None:
    from dsql_migrator.ui.design import INLINE_HINT_TEXT

    drawn: list = []
    monkeypatch.setattr(
        live, "inline_hint", lambda ui, text, *, tone: drawn.append((text, tone))
    )
    s = _screen(monkeypatch, mtype=mtype, list_fails=True, describe_fails=True)
    dialog = _start_dialog(monkeypatch, s)
    ((text, used),) = drawn
    assert UNREAD in text and INLINE_HINT_TEXT[used].startswith(tone)
    assert BLOCKED not in _text(dialog)
    wire._confirm_dialog(dialog)
    assert len(s.jobs.submitted) == 1


def test_a_session_whose_own_cdc_holds_the_run_reads_nothing(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    s = _screen(monkeypatch, _stack(), mtype=FLC)
    monkeypatch.setattr(fl, "cdc_streaming_started", lambda *_a, **_k: True)
    s.state.pending_full_load_confirm = True
    dialog = wire._open_header_dialog(monkeypatch, s)
    assert "CDC is currently streaming" in _text(dialog)
    assert s.account.calls == []


@pytest.mark.parametrize("mtype", [FLO, FLC])
def test_a_retry_is_blocked_while_a_written_table_is_ticked(monkeypatch, mtype) -> None:
    job = _job("FAILED", [_c("app.a", status="FAILED"), _c("app.b", status="FAILED")],
               counts={"app.a": 1, "app.b": 1})
    s = _screen(monkeypatch, _stack(tables="app.b"), mtype=mtype, job=job,
                status=StepStatus.FAILED)
    dialog = wire._open_header_dialog(monkeypatch, s)
    _click(dialog, "Retry unfinished tables")
    assert f"{OTHER} is writing to app.b now." in _text(dialog)
    start = dialog.start()
    assert start.enabled is False
    wire._confirm_dialog(dialog)
    assert s.jobs.submitted == []
    # Unticking the written table leaves a retry that touches nothing CDC writes.
    names = [t for t in dialog.texts if t in wire.NAMES][-2:]
    untick = dict(zip(names, dialog.checkbox_handlers[-2:]))["app.b"]
    untick(SimpleNamespace(value=False))
    assert start.enabled is True


def test_a_reload_of_one_table_is_blocked_too(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    s = _screen(monkeypatch, _stack(tables="app.b"), job=_loaded(), status=StepStatus.DONE)
    captured: dict = {}
    monkeypatch.setattr(fl, "_render_full_load_progress",
                        lambda *_a, reload_confirm=None, **_k: captured.update(go=reload_confirm))
    dialog = wire._open_header_dialog(monkeypatch, s)
    asyncio.run(captured["go"]("app.b"))
    assert BLOCKED in _text(dialog) and dialog.start().enabled is False
    dialog.texts.clear()
    asyncio.run(captured["go"]("app.a"))
    assert BLOCKED not in _text(dialog) and dialog.start().enabled is True


# ---------------------------------------------------------------------------
# A pipeline whose Attach this session is not offered
# ---------------------------------------------------------------------------

SOURCE = SourceConnectionConfig(
    source_type=SourceType.MYSQL, host="h", port=3306, database="app", username="u")
_READS = {"EngineType": "mysql", "SourceDbHostname": "h", "SourceDbPort": "3306"}
_READS_ANOTHER = {**_READS, "SourceDbPort": "3307"}
NO_ATTACH = f"This session cannot attach {OTHER}, because "
OTHER_TABLES = f"{NO_ATTACH}it does not stream every table that this session selected."
OTHER_SOURCE = f"{NO_ATTACH}it reads a different source database."


def _never_routes_to_attach_here(text, reason) -> None:
    assert "Stop CDC in the session that started it" in text and reason in text
    # The new session selects no table, so its attach is not held.
    assert "in a private browser window, which starts a new session" in text
    # Data Migration shows no stack, and no table list, until Evaluation has run there.
    assert "to this target, run Evaluation, choose Full load + CDC in Data Migration, " in text
    assert f"attach {OTHER} without selecting tables" in text
    assert text.count(f"attach {OTHER}") == text.count(f"attach {OTHER} without") + text.count(
        f"cannot attach {OTHER}")
    assert "change the migration type" not in text


@pytest.mark.parametrize("mtype", [FLO, FLC])
@pytest.mark.parametrize("stack,reason", [
    (_stack(tables="app.b", **_READS), OTHER_TABLES),
    (_stack(**_READS_ANOTHER), OTHER_SOURCE),
], ids=["fewer tables", "another source"])
def test_the_full_load_never_routes_to_an_attach_it_withholds(
    monkeypatch, mtype, stack, reason
) -> None:
    # FAILS WITHOUT THE FIX: "attach dsql-cdc-prod", next to a screen that refuses the attach.
    s = _screen(monkeypatch, stack, mtype=mtype)
    text = _text(_start_dialog(monkeypatch, s))
    assert BLOCKED in text
    _never_routes_to_attach_here(text, reason)
    assert ("connect to the source it reads (MySQL h:3307)" in text) is (reason == OTHER_SOURCE)
    # The job's error keeps its first line only.
    refusal = live.cdc_writers_refusal(s.session, s.state, ["app.a", "app.b"])
    first, rest = refusal.split("\n", 1)
    assert "in the session that started it, or in a new session that attaches it, first" in first
    _never_routes_to_attach_here(rest, reason)


@pytest.mark.parametrize("stack,reason", [
    (_stack(tables="app.a", **_READS), OTHER_TABLES),
    (_stack(**_READS_ANOTHER), OTHER_SOURCE),
], ids=["fewer tables", "another source"])
def test_the_banner_never_routes_to_an_attach_it_withholds(monkeypatch, stack, reason) -> None:
    text = _banner(monkeypatch, stack, source=SOURCE)
    assert f"{OTHER} is writing to " in text
    assert "Existing CDC infrastructure found" not in text  # no Attach button
    _never_routes_to_attach_here(text, reason)
    # What the route says to do there: a new session of that source is offered the attach.
    there = SOURCE.model_copy(update={"port": 3307}) if reason == OTHER_SOURCE else SOURCE
    text = _banner(monkeypatch, stack, source=there, selected=())
    assert "Existing CDC infrastructure found" in text and f"attach {OTHER} below" in text


@pytest.mark.parametrize("status", sorted(
    live._CAN_WRITE_STATUSES
    - {"UPDATE_ROLLBACK_FAILED", "UPDATE_FAILED", "UPDATE_ROLLBACK_IN_PROGRESS"}))
def test_every_stack_that_can_be_writing_is_offered_for_attach(monkeypatch, status) -> None:
    # FAILS WITHOUT THE FIX for UPDATE_ROLLBACK_COMPLETE: a pipeline that streams on after a
    # failed connector update was called partly deleted, with no Attach button anywhere.
    s = _screen(monkeypatch, _stack(status=status), mtype=FLC)
    assert f"attach {OTHER} in Data Migration" in _text(_start_dialog(monkeypatch, s))
    _probe_cdc_stack_phase(s.state, s.session)
    s.ui.texts.clear()
    s.content(lambda: None)
    text = _text(s.ui)
    assert "Leftover CDC infrastructure" not in text and "partly deleted" not in text
    # Once, by the migration type. Where the infrastructure is deployed, one line points to it.
    (attach,) = [b for b in s.ui.buttons if b.text == f"Attach to {OTHER}"]
    assert s.ui.texts.count("Existing CDC infrastructure found") == 1
    assert "see the notices under Migration type above" in text
    assert "Deploy a separate CDC pipeline instead" in text
    # The attach leads to what the route says next.
    attach.on_click()
    _probe_cdc_stack_phase(s.state, s.session)
    s.ui.buttons.clear()
    s.content(lambda: None)
    # While a Start still creates the connectors, the CDC step waits for it.
    assert any(b.text == "Stop CDC" for b in s.ui.buttons) is (
        not status.endswith("_IN_PROGRESS"))


def test_the_replace_dialog_never_routes_to_an_attach_it_withholds(monkeypatch) -> None:
    s = _replace(monkeypatch, _stack(cluster="c", tables="shop.items"))
    s.migration_state.set_selection(TableSelection(selected_tables=["shop.orders", "shop.items"]))
    _apply_all(s)
    _never_routes_to_attach_here(
        "\n".join(replace_screen._dialog_texts(s.ui)), OTHER_TABLES)


def test_a_host_name_to_confirm_is_a_step_of_the_attach(monkeypatch) -> None:
    # Only the host name differs: this session can say that both are one database.
    s = _screen(monkeypatch, _stack(**{**_READS, "SourceDbHostname": "writer"}), mtype=FLC)
    text = _text(_start_dialog(monkeypatch, s))
    assert ("confirm that both source host names are the same database, "
            f"attach {OTHER} in Data Migration, and choose Stop CDC on the CDC step.") in text
    assert NO_ATTACH not in text
    s.state.confirm_cdc_source_hosts((OTHER, "writer", "h"))
    assert "source host names" not in _text(_start_dialog(monkeypatch, s))


@pytest.mark.parametrize("stack", [
    _stack(CDC_DEFAULT_STACK_NAME, tables="app.b", **_READS),
    _stack(CDC_DEFAULT_STACK_NAME, **_READS_ANOTHER),
], ids=["fewer tables", "another source"])
def test_the_stack_this_session_targets_needs_no_attach(monkeypatch, stack) -> None:
    s = _screen(monkeypatch, stack, mtype=FLC)
    text = _text(_start_dialog(monkeypatch, s))
    assert "If you do not have that session, choose Stop CDC on the CDC step." in text
    assert "cannot attach" not in text


# ---------------------------------------------------------------------------
# The job thread: a pipeline that started after the click
# ---------------------------------------------------------------------------


def test_the_run_is_refused_when_the_pipeline_started_after_the_click(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: nothing looked again, so the run dropped the tables.
    s = _screen(monkeypatch)
    dialog = _start_dialog(monkeypatch, s)
    wire._confirm_dialog(dialog)
    (work,) = s.jobs.submitted
    s.account.stacks.append(_stack())
    with pytest.raises(FullLoadRefusedError) as refused:
        work(SimpleNamespace(job_id="job-1"))
    first, rest = str(refused.value).split("\n", 1)
    assert OTHER in first and "choose Stop CDC first" in first and len(first) < 300
    assert "app.a, app.b" in rest and "Stop CDC on the CDC step" in rest
    # Refused by the real engine: no chunk was seeded (this handle has no update).


def test_the_retry_and_reload_hand_the_engine_the_same_check(monkeypatch) -> None:
    s, _popup_retry, calls = _retry_route(
        monkeypatch, job=_loaded(), selected=["app.a", "app.b"])
    account = _use(monkeypatch, _Account(_stack(cluster="c", tables="app.a")))
    wire._step_callbacks(monkeypatch, s)["reload_table"]("app.a")
    ((_prior, _tables, kwargs),) = calls
    assert account.calls == []  # read on the job thread, when the engine asks
    assert OTHER in kwargs["refusal_for"](["app.a"])
    assert kwargs["refusal_for"](["app.b"]) is None


def test_a_refused_retry_reads_and_writes_nothing_and_keeps_the_record() -> None:
    from dsql_migrator.core.error_log import ErrorLogStore
    from dsql_migrator.core.job_manager import JobManager

    prior = _job("FAILED", [_c("app.a", rows_loaded=7), _c("app.b", status="FAILED")],
                 counts={"app.a": 1, "app.b": 1})
    asked: list = []
    jobs = JobManager()
    job_id = jobs.submit(lambda handle: run_full_load_retry(
        handle, prior.chunks,
        [SimpleNamespace(name="app.a"), SimpleNamespace(name="app.b")],
        migrator=object(), error_log=ErrorLogStore(), watermark=prior.watermark,
        prior_job_id="job-1",
        refusal_for=lambda names: asked.append(names) or "The pipeline writes.\nMore.",
    ))
    jobs.wait(job_id, timeout=10)
    record = jobs.get_status(job_id)
    assert asked == [["app.a", "app.b"]]
    assert record.status == "FAILED" and "The pipeline writes." in jobs.get_error(job_id)
    assert [(c.chunk_id, c.status, c.rows_loaded) for c in record.chunks] == [
        (c.chunk_id, c.status, c.rows_loaded) for c in prior.chunks
    ]
    assert record.watermark == prior.watermark


# ---------------------------------------------------------------------------
# What a load refused on the job thread leaves behind: the session as it was
# ---------------------------------------------------------------------------

STARTED_AFTER_THE_CLICK = "started after the click"
FIRST_READ_FAILED = "the dialog's read failed"


def _finished_session(monkeypatch, mtype, *, loaded=True):
    """The real screen over a real job manager: two tables loaded (one UNIQUE index missing),
    validated, their foreign keys applied and an accepted gap -- or nothing run yet."""
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import IndexBuild, IndexBuilds
    from dsql_migrator.ui.data_migration import _index_builds
    from dsql_migrator.ui.validation import ValidationState
    from tests.test_g12_table_set_after_load import _report

    # The page follows the missing index in a job of its own, which reads Aurora DSQL.
    monkeypatch.setattr(_index_builds, "run_index_build_watch", lambda *_a, **_k: None)
    jobs = JobManager(stall_timeout_seconds=None)
    job = None
    if loaded:
        job = _job("DONE", [_c("app.a", rows_loaded=7), _c("app.b", rows_loaded=9)],
                   counts={"app.a": 7, "app.b": 9})
        job.index_builds = IndexBuilds(submitted=1, failed=1, failures=[
            IndexBuild(table="app.a", index="uq_a", unique=True, details="duplicate key")])

        def _record(live) -> None:
            live.chunks, live.watermark = job.chunks, job.watermark
            live.index_builds = job.index_builds

        jobs.wait(jobs.submit(lambda handle: handle.update(_record), job_id="job-1"), timeout=5)
    s = wire._screen(
        monkeypatch, SourceType.MYSQL, job=job, jobs=jobs, stack="absent",
        status=StepStatus.DONE if loaded else StepStatus.NOT_STARTED,
    )
    s.session.set_migration_type(mtype)
    s.session.set_target(TargetConnectionConfig(cluster_endpoint=ENDPOINT, region="us-east-1"))
    s.session.set_target_verified(True)
    s.account = _use(monkeypatch, _Account())
    s.validation = ValidationState()
    s.state.validation_state_provider = lambda: s.validation
    if loaded:
        s.validation.set_result(_report(*wire.NAMES))
        s.state.set_fk_apply_result((1, 0, 0))
        s.state.set_accept_quarantined_rows(True, gap=3)
        s.state.set_cdc_start_mode("manual")
        s.session.set_workflow(
            with_status(s.session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    return s


def _left(s) -> dict:
    return {
        "job": s.state.job_id,
        "record": s.jobs.get_status(s.state.job_id) if s.state.job_id else None,
        "validation": s.validation.result,
        "foreign keys": s.state.fk_apply_result,
        "accepted gap": (s.state.accept_quarantined_rows, s.state.accepted_quarantine_rows),
        "error": s.state.error,
        "CDC start point": s.state.cdc_start_mode(),
        "steps": {step: get_status(s.session.workflow, step)
                  for step in (WorkflowStep.FULL_LOAD, WorkflowStep.VALIDATION)},
    }


def _start_refused(monkeypatch, s, how) -> None:
    if how == FIRST_READ_FAILED:
        s.account.stacks.append(_stack())
        s.account.list_fails = s.account.describe_fails = True
    s.state.pending_full_load_confirm = True
    dialog = wire._open_header_dialog(monkeypatch, s, rows=wire.NAMES)
    assert BLOCKED not in _text(dialog)
    s.account.list_fails = s.account.describe_fails = False
    if how == STARTED_AFTER_THE_CLICK:
        s.account.stacks.append(_stack())
    wire._confirm_dialog(dialog)
    s.jobs.wait(s.state.job_id, timeout=10)


def _seen(monkeypatch, s) -> str:
    """Every text of the page and of its real Full Load step after the refusal."""
    s.ui.texts.clear()
    s.account.stacks.clear()
    dialog = wire._open_header_dialog(monkeypatch, s, rows=wire.NAMES)
    return _text(s.ui) + "\n" + _text(dialog)


def _shows_only_the_refusal(text) -> None:
    assert text.count("The load did not start") == 1
    assert OTHER in text and "choose Stop CDC first." in text
    assert "Nothing was read or written" in text
    for claim in ("Load failed", "Migration failed", "FullLoadRefusedError"):
        assert claim not in text


@pytest.mark.parametrize("mtype", [FLO, FLC])
@pytest.mark.parametrize("how", [STARTED_AFTER_THE_CLICK, FIRST_READ_FAILED])
def test_a_refused_start_keeps_the_finished_load(monkeypatch, mtype, how) -> None:
    # FAILS WITHOUT THE FIX: the record, its CDC start point, the missing UNIQUE index, the
    # validation match and the applied foreign keys were gone, although nothing was read.
    s = _finished_session(monkeypatch, mtype)
    before = _left(s)
    _start_refused(monkeypatch, s, how)
    assert s.state.job_id != "job-1"
    _shows_only_the_refusal(_seen(monkeypatch, s))
    assert _left(s) == before
    # The next run keeps the missing index of the tables it appends to.
    runs = wire._record_new_start_point_runs(monkeypatch)
    s.state.pending_full_load_confirm = True
    wire._confirm_dialog(wire._open_header_dialog(monkeypatch, s, rows=wire.NAMES))
    s.jobs.wait(s.state.job_id, timeout=10)
    ((_names, kwargs),) = runs
    assert [b.index for b in kwargs["prior_index_builds"].failures] == ["uq_a"]


def test_a_refused_first_start_is_a_load_not_started(monkeypatch) -> None:
    s = _finished_session(monkeypatch, FLO, loaded=False)
    _start_refused(monkeypatch, s, STARTED_AFTER_THE_CLICK)
    _shows_only_the_refusal(_seen(monkeypatch, s))
    assert s.state.job_id is None
    assert get_status(s.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.NOT_STARTED


@pytest.mark.parametrize("mtype", [FLO, FLC])
def test_a_refused_reload_leaves_the_step_complete(monkeypatch, mtype) -> None:
    # FAILS WITHOUT THE FIX: "Load failed" beside "Full Load complete", and Validation could
    # not be opened until another load ran.
    s = _finished_session(monkeypatch, mtype)
    reload_table = wire._step_callbacks(monkeypatch, s)["reload_table"]
    before = _left(s)
    s.account.stacks.append(_stack())
    s.state.set_replace_targets(frozenset({"app.b"}))
    reload_table("app.b")
    s.jobs.wait(s.state.job_id, timeout=10)
    text = _seen(monkeypatch, s)
    _shows_only_the_refusal(text)
    assert "Full Load complete" in text
    assert _left(s) == before
    assert is_prerequisite_met(s.session.workflow, WorkflowStep.VALIDATION)


@pytest.mark.parametrize("replace,mtype", [(True, FLO), (False, FLO), (True, FLC)])
def test_an_accepted_reload_supersedes_what_it_reloads(monkeypatch, replace, mtype) -> None:
    from dsql_migrator.ui import data_migration as dm

    s = _finished_session(monkeypatch, mtype)
    s.state.set_error("Three rows were dropped.")
    if replace:
        s.state.set_exclusion_forced_replace({"app.b": "read in parts"})
        s.state.confirm_exclusion_forced_replace()
    monkeypatch.setattr(dm, "run_full_load_retry", lambda *_a, on_accepted, **_k: on_accepted())
    wire._step_callbacks(monkeypatch, s)["reload_table"]("app.b")
    s.jobs.wait(s.state.job_id, timeout=10)
    assert s.state.error is None and s.validation.result is not None
    assert s.state.cdc_start_mode() == ("auto" if mtype is FLC else "manual")
    # Aurora DSQL drops a table's foreign keys with it; an append keeps them.
    assert (s.state.fk_apply_result is None) is replace


def test_the_poll_puts_a_refused_load_back_too(monkeypatch) -> None:
    """The step's own poll sees the end of the job before the page is drawn again."""
    import threading

    from dsql_migrator.ui import data_migration as dm
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    class _PollUi(_ConfirmDialogUi):
        def __init__(self):
            super().__init__()
            self.timers: list = []

        def timer(self, _interval, callback=None, *_a, **_k):
            self.timers.append(callback)
            return self._El(self)

    s = _finished_session(monkeypatch, FLO)
    before, answer = _left(s), threading.Event()
    monkeypatch.setattr(dm, "cdc_writers_refusal", lambda *_a: (
        answer.wait(10), f"The CDC pipeline {OTHER} is writing: choose Stop CDC first.")[1])
    wire._step_callbacks(monkeypatch, s)["reload_table"]("app.b")
    captured: dict = {}
    monkeypatch.setattr(dm, "_render_full_load_step",
                        lambda *a, **kw: captured.update(args=a, kw=kw))
    s.content(lambda: None)
    assert get_status(s.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.IN_PROGRESS
    ui = _PollUi()
    fl._render_full_load_step(ui, *captured["args"][1:], **captured["kw"])
    poll = [t for t in ui.timers if getattr(t, "__name__", "") == "_poll_live"][-1]
    answer.set()
    s.jobs.wait(s.state.job_id, timeout=10)
    poll()
    assert _left(s) == before


# ---------------------------------------------------------------------------
# Change exclusions & reload: asked at its click, before the rules are saved
# ---------------------------------------------------------------------------


def _reload_popup(monkeypatch, mtype, *stacks):
    """The open popup of a finished load that excluded app.b.note, that line deleted."""
    from tests.test_exclusion_dialog import _Ui
    from tests.test_g12_table_set_after_load import _reload_screen

    from dsql_migrator.ui.data_migration._exclusion_dialog import open_exclusion_dialog

    s = _reload_screen(monkeypatch, mtype=mtype, rules="exclude app.b.note", rule_excluded=(),
                       stored=[("app.b", "note")])
    s.account = _use(monkeypatch, _Account(*stacks))
    s.popup = _Ui()
    open_exclusion_dialog(s.popup, s.ctx, mode="change_and_reload")
    s.popup.type_text("")
    return s


def _rules(s):
    return s.state.exclusion_rules_text(), s.state.lob_exclusions(), s.state.job_id


@pytest.mark.parametrize("mtype", [FLO, FLC])
def test_a_refused_change_and_reload_saves_nothing(monkeypatch, mtype) -> None:
    # FAILS WITHOUT THE FIX: the rules were saved before the reload was refused, so app.b
    # counted as loaded with a column that Aurora DSQL never got, and Cut over stayed open.
    s = _reload_popup(monkeypatch, mtype, _stack(cluster="c", tables="app.b"))
    before = _rules(s)
    assert before[1] == {"app.b": {"note"}}
    s.popup.texts.clear()
    s.popup.click("Drop & reload app.b")
    assert _rules(s) == before and s.calls == [] and s.popup.closed == 0
    text = _text(s.popup)
    assert BLOCKED in text and f"Nothing was saved. {OTHER} is writing to app.b now." in text
    # The pipeline is stopped: the same click goes through, with one read for it.
    s.account.stacks.clear()
    s.account.calls.clear()
    s.popup.click("Drop & reload app.b")
    assert s.calls == [["app.b"]] and s.state.lob_exclusions() == {}
    assert s.account.calls == ["list"]


def test_the_popup_and_not_the_engine_asks_for_its_reload(monkeypatch) -> None:
    """A second read on the job thread could refuse a reload whose rules are saved already."""
    from dsql_migrator.ui import data_migration as dm

    s = _reload_popup(monkeypatch, FLO)
    asked: list = []
    monkeypatch.setattr(dm, "run_full_load_retry",
                        lambda *_a, refusal_for, **_k: asked.append(refusal_for))
    s.popup.click("Drop & reload app.b")
    assert asked == [None]


@pytest.mark.parametrize("meanwhile", ["closed", "edited"])
def test_a_popup_closed_or_edited_during_the_read_saves_nothing(monkeypatch, meanwhile) -> None:
    s = _reload_popup(monkeypatch, FLO)
    before, scan = _rules(s), live.stack_reader

    def _during(*args):
        if meanwhile == "closed":
            s.popup.click("Cancel")
        else:
            s.popup.type_text("exclude app.*.note")
        return scan(*args)

    monkeypatch.setattr(live, "stack_reader", _during)
    s.popup.click("Drop & reload app.b")
    assert _rules(s) == before and s.calls == []


# ---------------------------------------------------------------------------
# Schema Conversion: every REPLACE
# ---------------------------------------------------------------------------


def _replace(monkeypatch, *stacks, mtype=FLO, mode=ApplyMode.REPLACE, wired=True, results=None,
             **account):
    state = DataMigrationState()
    state.migration_type = mtype
    if wired:
        monkeypatch.setattr(sc, "build_schema_conversion_screen", functools.partial(
            sc.build_schema_conversion_screen, data_migration_state=lambda: state))
    used = _use(monkeypatch, _Account(*stacks, **account))
    s = replace_screen._screen(monkeypatch, mode=mode, results=results)
    s.account, s.migration_state = used, state
    return s


def _apply_all(s):
    s.runner()
    s.ui.run_timers()


def _retry_failed(s):
    s.retry_failed()
    s.ui.run_timers()


def _one_object(s):
    asyncio.run(s.apply_object("shop.items"))


def _failed_items():
    from dsql_migrator.ui.schema_conversion_apply import ObjectApplyResult, ObjectApplyStatus

    return [ObjectApplyResult(object_name="shop.items", status=ObjectApplyStatus.FAILED)]


ORDERS_AND_ITEMS = "shop.orders,shop.items"


@pytest.mark.parametrize("go", [_apply_all, _retry_failed, _one_object])
def test_a_replace_of_a_table_a_pipeline_writes_is_refused(monkeypatch, go) -> None:
    # FAILS WITHOUT THE FIX: the REPLACE confirmation opened, and its confirm dropped the table.
    s = _replace(monkeypatch, _stack(cluster="c", tables=ORDERS_AND_ITEMS),
                 results=_failed_items())
    go(s)
    texts = "\n".join(replace_screen._dialog_texts(s.ui))
    assert sc.CDC_APPLY_BLOCK_HEADER in texts and sc.CDC_APPLY_BLOCK_BODY in texts
    assert f"{OTHER} is writing to " in texts and "shop.items now." in texts
    assert f"attach {OTHER}" in texts
    assert "Confirm replace" not in [b.text for b in s.ui.buttons]
    assert s.applier.calls == [] and s.jobs.works == []


@pytest.mark.parametrize("go", [_apply_all, _retry_failed])
def test_the_apply_job_is_refused_when_the_pipeline_started_after_the_click(
    monkeypatch, go
) -> None:
    # FAILS WITHOUT THE FIX: nothing looked again, so the job dropped the tables.
    s, logged = _replace(monkeypatch, results=_failed_items()), []
    monkeypatch.setattr(sc, "log_activity", lambda _category, action, *, status, detail: logged.append(
        (action, status.value, detail)))
    go(s)
    s.ui.click("Confirm replace")
    (work,) = s.jobs.works
    s.account.stacks.append(_stack(cluster="c", tables=ORDERS_AND_ITEMS))
    kept = []
    with pytest.raises(sc.SchemaApplyRefusedError) as refused:
        work(SimpleNamespace(
            job_id="job-1",
            mark_dropped=lambda tables, dropped: kept.append((sorted(tables), dropped))))
    # No other session may take these tables for empty.
    every = sorted(ORDERS_AND_ITEMS.split(","))
    assert kept == [(every if go is _apply_all else ["shop.items"], False)]
    first = str(refused.value).split("\n", 1)[0]
    assert first == (
        f"Nothing was dropped. The CDC pipeline {OTHER} is writing to tables this replace "
        "drops: attach it in Data Migration and choose Stop CDC first."
    )
    assert s.applier.calls == []
    assert logged == [("schema apply refused", "failure", str(refused.value))]


@pytest.mark.parametrize("confirms", [1, 2])  # 2: the dialog was open in two pages
@pytest.mark.parametrize("skipped", [False, True])
@pytest.mark.parametrize("before", [StepStatus.DONE, StepStatus.NOT_STARTED, StepStatus.FAILED])
@pytest.mark.parametrize("go", [_apply_all, _retry_failed])
def test_a_refused_apply_job_leaves_the_step_as_it_was(
    monkeypatch, go, before, skipped, confirms
) -> None:
    # FAILS WITHOUT THE FIX: a Done step became Failed, which locked Data Migration, where the
    # refusal sends the user, and the results of the earlier apply were gone.
    from dsql_migrator.core.job_manager import JobManager

    s = _replace(monkeypatch, results=_failed_items())
    results = s.conv_state.apply_results
    step = WorkflowStep.SCHEMA_CONVERSION
    s.session.set_workflow(with_status(s.session.workflow, step, before))
    s.session.set_schema_conversion_skipped(skipped)
    go(s)
    for _ in range(confirms):
        s.ui.click("Confirm replace")
    assert get_status(s.session.workflow, step) is StepStatus.IN_PROGRESS
    s.account.stacks.append(_stack(cluster="c", tables=ORDERS_AND_ITEMS))
    jobs, timers = JobManager(), []
    s.conv_state.job_id = jobs.submit(s.jobs.works[-1])
    jobs.wait(s.conv_state.job_id)
    monkeypatch.setattr(s.ui, "timer", lambda _seconds, fn, **_k: timers.append(fn))
    for _tab in range(2):  # each open page has its own poll
        sc._install_poll_timer(s.ui, jobs, s.session, s.conv_state, lambda: None)
        timers[-1]()
        assert get_status(s.session.workflow, step) is before
    done = before is StepStatus.DONE
    assert is_prerequisite_met(s.session.workflow, WorkflowStep.FULL_LOAD) is done
    assert s.conv_state.apply_results == results
    assert s.session.schema_conversion_skipped is skipped
    assert s.conv_state.error == (
        f"Nothing was dropped. The CDC pipeline {OTHER} is writing to tables this replace "
        "drops: attach it in Data Migration and choose Stop CDC first."
    ) + (
        "" if done
        else ' To open Data Migration, choose "Skip conversion & continue to Data Migration" above.'
    )


@pytest.mark.parametrize("go", [_apply_all, _retry_failed])
def test_an_apply_job_that_fails_is_not_put_back_as_a_refused_one(monkeypatch, go) -> None:
    # It may have dropped tables, so the Done step and the results from before it do not hold.
    from dsql_migrator.core.job_manager import JobManager

    s = _replace(monkeypatch, results=_failed_items())
    step = WorkflowStep.SCHEMA_CONVERSION
    s.session.set_workflow(with_status(s.session.workflow, step, StepStatus.DONE))
    s.session.set_schema_conversion_skipped(True)
    go(s)
    s.ui.click("Confirm replace")

    def _dies(*_a, **_k):
        raise RuntimeError("the target closed the connection")

    monkeypatch.setattr(sc, "run_schema_apply", _dies)
    jobs, timers = JobManager(), []
    s.conv_state.job_id = jobs.submit(s.jobs.works[-1])
    jobs.wait(s.conv_state.job_id)
    monkeypatch.setattr(s.ui, "timer", lambda _seconds, fn, **_k: timers.append(fn))
    sc._install_poll_timer(s.ui, jobs, s.session, s.conv_state, lambda: None)
    timers[-1]()
    assert get_status(s.session.workflow, step) is StepStatus.FAILED
    assert not is_prerequisite_met(s.session.workflow, WorkflowStep.FULL_LOAD)
    assert not s.session.schema_conversion_skipped
    assert "the target closed the connection" in s.conv_state.error


def test_a_retry_starts_its_progress_at_zero_while_it_asks_for_cdc_pipelines(monkeypatch) -> None:
    # The job asks for up to 10 s before its first object, and the screen showed the counts
    # of the run before: "45 of 45 objects".
    s = _replace(monkeypatch, results=_failed_items())
    s.conv_state.start_apply(45)
    for _ in range(45):
        s.conv_state.record_apply_progress(_failed_items()[0])
    _retry_failed(s)
    s.ui.click("Confirm replace")
    assert len(s.jobs.works) == 1
    assert (s.conv_state.apply_done, s.conv_state.apply_total) == (0, 1)


@pytest.mark.parametrize("mode,button", [
    (ApplyMode.REPLACE, "Confirm replace"), (ApplyMode.SKIP_IF_EXISTS, "Replace"),
])
@pytest.mark.parametrize("then", ["cancelled", "refused", "applied"])
def test_one_object_ends_the_skip_only_when_it_is_applied(monkeypatch, mode, button, then) -> None:
    # The click ended it, so after Cancel or a refusal the conversion report called every
    # object applied before a restart.
    s = _replace(monkeypatch, mode=mode)
    s.session.set_schema_conversion_skipped(True)
    _one_object(s)
    if then == "refused":
        s.account.stacks.append(_stack(cluster="c", tables="shop.items"))
    if then != "cancelled":
        s.ui.click(button)
    assert bool(s.applier.calls) is (then == "applied")
    assert s.session.schema_conversion_skipped is (then != "applied")


@pytest.mark.parametrize("mode,button", [
    (ApplyMode.REPLACE, "Confirm replace"), (ApplyMode.SKIP_IF_EXISTS, "Replace"),
])
def test_one_object_is_refused_when_the_pipeline_started_after_the_click(
    monkeypatch, mode, button
) -> None:
    s = _replace(monkeypatch, mode=mode)
    _one_object(s)
    s.account.stacks.append(_stack(cluster="c", tables="shop.items"))
    s.ui.click(button)
    assert s.applier.calls == []
    texts = "\n".join(s.ui.texts[s.ui.dialogs[-1]:])
    assert "Replace is blocked" in texts and f"{OTHER} is writing to shop.items now." in texts


def test_an_edited_object_is_refused_in_skip_mode_too(monkeypatch) -> None:
    s = _replace(monkeypatch, _stack(cluster="c", tables="shop.items"), mode=ApplyMode.SKIP_IF_EXISTS)
    s.conv_state.set_edited_target_ddl(
        "shop.items", "CREATE TABLE shop.items (id integer PRIMARY KEY)")
    _one_object(s)
    assert sc.CDC_APPLY_BLOCK_HEADER in "\n".join(replace_screen._dialog_texts(s.ui))
    assert s.applier.calls == []


def test_the_replace_or_skip_choice_keeps_only_skip(monkeypatch) -> None:
    disabled: list = []
    monkeypatch.setattr(
        replace_screen._Ui._El, "disable",
        lambda self: disabled.append(getattr(self, "text", None)) or self, raising=False,
    )
    s = _replace(monkeypatch, _stack(cluster="c", tables="shop.items"), mode=ApplyMode.SKIP_IF_EXISTS)
    _one_object(s)
    assert sc.CDC_APPLY_BLOCK_HEADER in "\n".join(replace_screen._dialog_texts(s.ui))
    assert disabled == ["Replace"]


@pytest.mark.parametrize("stack", [
    _stack(cluster="c", tables="shop.other"), _stack(cluster="x", tables=ORDERS_AND_ITEMS),
    _stack(cluster="c", tables=ORDERS_AND_ITEMS, brokers=""),
], ids=["other tables", "another cluster", "stopped"])
def test_a_replace_a_pipeline_does_not_touch_is_confirmed_as_before(monkeypatch, stack) -> None:
    s = _replace(monkeypatch, stack)
    _apply_all(s)
    texts = "\n".join(replace_screen._dialog_texts(s.ui))
    assert sc.CDC_APPLY_BLOCK_HEADER not in texts and UNREAD not in texts
    s.ui.click("Confirm replace")
    assert len(s.jobs.works) == 1


@pytest.mark.parametrize("mode,go", [
    (ApplyMode.REPLACE, _apply_all), (ApplyMode.REPLACE, _one_object),
    (ApplyMode.SKIP_IF_EXISTS, _one_object),
])
def test_an_unreadable_account_adds_one_line_to_the_replace_dialog(monkeypatch, mode, go) -> None:
    s = _replace(monkeypatch, mode=mode, list_fails=True, describe_fails=True)
    go(s)
    texts = replace_screen._dialog_texts(s.ui)
    assert len([t for t in texts if UNREAD in t]) == 1
    assert {"Confirm replace", "Replace"} & {b.text for b in s.ui.buttons}


@pytest.mark.parametrize("mtype", list(MigrationType))
def test_the_object_cards_are_told_when_the_type_is_cdc_only(monkeypatch, mtype) -> None:
    s = _replace(monkeypatch, mtype=mtype)
    assert s.browser["cdc_only"] is (mtype is MigrationType.CDC_ONLY)


def test_a_view_only_replace_reads_no_stack(monkeypatch) -> None:
    s = _replace(monkeypatch, _stack(cluster="c", tables=ORDERS_AND_ITEMS))
    s.conv_state.generated_node_ids = [f"{sc.VIEW_PREFIX}{replace_screen._VIEW}"]
    _apply_all(s)
    assert s.account.calls == []


def test_a_screen_without_a_data_migration_reads_no_stack(monkeypatch) -> None:
    s = _replace(monkeypatch, _stack(cluster="c", tables=ORDERS_AND_ITEMS), wired=False)
    _apply_all(s)
    assert s.account.calls == []


# ---------------------------------------------------------------------------
# The banner
# ---------------------------------------------------------------------------


def _inventory(*names):
    return SourceInventory(tables=[
        TableDef(name=n, columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                 primary_key=["id"]) for n in names
    ])


def _banner(monkeypatch, *stacks, mtype=FLC, selected=("app.a", "app.b"), source=None) -> str:
    from dsql_migrator.ui.data_migration import _render_cdc_existing_infra_banner

    _use(monkeypatch, _Account(*stacks))
    session = _session()
    session.source_config = source
    state = DataMigrationState()
    state.migration_type = mtype
    if selected:
        state.set_selection(TableSelection(selected_tables=list(selected)))
    _probe_cdc_stack_phase(state, session)
    ui = _ConfirmDialogUi()
    _render_cdc_existing_infra_banner(
        ui, state, lambda: None, session=session,
        inventory=_inventory("app.a", "app.b", "app.c"))
    return "\n".join(ui.texts)


def test_the_banner_says_the_pipeline_writes_selected_tables_now(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the banner offered Attach only to save a second MSK cluster.
    text = _banner(monkeypatch, _stack(tables="App.A,app.b,app.z"))
    assert f"{OTHER} is writing to 2 of the selected tables now" in text
    assert f"attach {OTHER} below, then choose Stop CDC" in text
    # Attach is withheld (it does not stream app.b): only the session that started it can stop.
    text = _banner(monkeypatch, _stack(tables="app.a"))
    assert f"{OTHER} is writing to 1 of the selected tables now" in text
    assert "Stop CDC in the session that started it" in text and "below, then" not in text
    # No selection yet = every table.
    assert "is writing to 3 of" in _banner(
        monkeypatch, _stack(tables="app.a,app.b,app.c"), selected=())


@pytest.mark.parametrize("stack,mtype", [
    (_stack(brokers=""), FLC), (_stack(cluster="other1"), FLC), (_stack(tables="app.x"), FLC),
    (_stack(), MigrationType.CDC_ONLY),
], ids=["stopped", "another cluster", "other tables", "CDC only"])
def test_the_banner_does_not_warn_where_nothing_collides(monkeypatch, stack, mtype) -> None:
    assert "is writing to" not in _banner(monkeypatch, stack, mtype=mtype)


# ---------------------------------------------------------------------------
# The running pipeline's table set
# ---------------------------------------------------------------------------


def _fresh(monkeypatch, *stacks, mtype=FLC):
    """A CDC session with no history, after its discovery."""
    _use(monkeypatch, _Account(*stacks))
    state = DataMigrationState()
    state.migration_type = mtype
    _probe_cdc_stack_phase(state, _session())
    return state


OWN = CDC_DEFAULT_STACK_NAME
INVENTORY = _inventory("app.a", "app.b", "app.c")


def _selected(state):
    return state.selection.selected_tables, state.selection_touched, state.selection_cdc_stack


@pytest.mark.parametrize(
    "stack", [_stack(OWN), _stack(OWN, brokers="")], ids=["running", "stopped"]
)
def test_a_session_with_no_history_takes_the_pipelines_tables(monkeypatch, stack) -> None:
    # FAILS WITHOUT THE FIX: the empty selection read as "every table", app.c included.
    state = _fresh(monkeypatch, stack)
    detail = adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    assert _selected(state) == (["app.a", "app.b"], True, OWN)
    assert OWN in detail and "app.a, app.b" in detail
    # Quiet once taken, and in step with the stack afterwards.
    assert adopt_stack_tables_if_safe(state, _session(), INVENTORY) is None
    state.set_cdc_reconciled_table_names(["app.a", "app.c"])
    assert adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    assert state.selection.selected_tables == ["app.a", "app.c"]


def _chose(state):
    state.set_selection(TableSelection(selected_tables=["app.c"]))


def _cleared(state):
    state.set_selection(TableSelection(selected_tables=[]))


def _ran(state):
    state.job_id = "job-1"


@pytest.mark.parametrize("before", [_chose, _cleared, _ran])
def test_an_operators_choice_or_a_full_load_is_never_overwritten(monkeypatch, before) -> None:
    state = _fresh(monkeypatch, _stack(OWN))
    before(state)
    kept = _selected(state)
    assert adopt_stack_tables_if_safe(state, _session(), INVENTORY) is None
    assert _selected(state) == kept


def test_only_a_pipeline_that_streams_is_followed(monkeypatch) -> None:
    for state in (
        # Deployed and never started: its table list is a plan.
        _fresh(monkeypatch, _stack(OWN, brokers="", DeploySink="false")),
        _fresh(monkeypatch, _stack(OWN), mtype=FLO),
        _fresh(monkeypatch, _stack(OTHER)),  # not this session's stack
    ):
        assert adopt_stack_tables_if_safe(state, _session(), INVENTORY) is None
        assert _selected(state) == ([], False, None)


def test_the_tables_of_a_stack_that_reads_another_source_are_not_taken(monkeypatch) -> None:
    session = _session()
    session.source_config = SOURCE
    state = _fresh(monkeypatch, _stack(OWN, **_READS_ANOTHER))
    assert adopt_stack_tables_if_safe(state, session, INVENTORY) is None
    assert _selected(state) == ([], False, None)
    state = _fresh(monkeypatch, _stack(OWN, **_READS))
    assert adopt_stack_tables_if_safe(state, session, INVENTORY)


def test_a_stack_that_could_not_be_read_now_is_not_followed(monkeypatch) -> None:
    # What the last good read, or the saved session, says may be out of date.
    failed = _fresh(monkeypatch, _stack(OWN))
    _use(monkeypatch, _Account(_stack(OWN), describe_fails=True))
    _probe_cdc_stack_phase(failed, _session())
    assert failed.cdc_probe_error
    unread = _fresh(monkeypatch, _stack(OWN))
    unread.cdc_stack_phase_checked = False
    for state in (failed, unread):
        assert state.cdc_stack_phase == "running"
        assert adopt_stack_tables_if_safe(state, _session(), INVENTORY) is None
        assert _selected(state) == ([], False, None)


def test_a_table_the_operator_ticks_ends_the_following(monkeypatch) -> None:
    state = _fresh(monkeypatch, _stack(OWN))
    adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    _chose(state)
    assert _selected(state) == (["app.c"], True, None)
    assert adopt_stack_tables_if_safe(state, _session(), INVENTORY) is None


def test_the_taken_set_never_holds_the_attach_of_another_stack(monkeypatch) -> None:
    # The set taken from the default stack is not "loaded" tables: it withheld the attach.
    state = _fresh(monkeypatch, _stack(OWN), _stack(OTHER, tables="app.c"))
    adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    streamed = state.cdc_other_stack_tables[OTHER]
    assert cdc_attach_scope_mismatch(streamed, cdc_attach_scope_tables(state)) == []
    assert state.adopt_cdc_stack(OTHER)
    assert _selected(state) == ([], False, None)
    _probe_cdc_stack_phase(state, _session())
    adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    assert _selected(state) == (["app.c"], True, OTHER)
    # Tables a Full Load moved do hold it.
    state.job_id = "job-1"
    assert cdc_attach_scope_mismatch(["app.a"], cdc_attach_scope_tables(state)) == ["app.c"]


def _discover(monkeypatch, s) -> list:
    """Render the screen and run the CDC discovery it arms. Returns its refreshes."""
    import dsql_migrator.core.msk_connect_controller as controllers

    monkeypatch.setattr(controllers, "build_msk_connect_controller", lambda *_a, **_k: None)
    armed: list = []
    s.ui.timer = lambda _i, callback, **_k: armed.append(callback)
    s.state._cdc_discovery_monotonic = None
    refreshed: list = []
    s.content(lambda: refreshed.append(True))
    (discover,) = [c for c in armed if getattr(c, "__name__", "") == "_discover_cdc"]
    asyncio.run(discover())
    return refreshed


def _unselected_screen(monkeypatch, stack):
    """The screen of a new Full load + CDC session: app.a and app.b generated, none ticked."""
    s = _screen(monkeypatch, stack, mtype=FLC)
    s.state.selection, s.state.selection_touched = TableSelection(), False
    return s


def _set_line(s) -> str:
    """The line over the table list that says where its selection comes from."""
    s.ui.texts.clear()
    s.content(lambda: None)
    (line,) = [t for t in s.ui.texts if " table(s) selected" in t]
    return line


def test_the_screen_takes_the_tables_at_its_discovery(monkeypatch) -> None:
    s = _unselected_screen(monkeypatch, _stack(OWN, tables="app.b"))
    refreshed = _discover(monkeypatch, s)
    assert _selected(s.state) == (["app.b"], True, OWN) and refreshed
    # The source schema re-check still follows the stack's own list.
    s.state.set_cdc_reconciled_table_names(["app.b", "app.gone"])
    assert s.state.cdc_catalog_baseline().capture_names == {"app.b", "app.gone"}


def test_the_set_of_a_deleted_stack_never_narrows_a_new_migration(monkeypatch) -> None:
    # Start over, keep the stopped stack, delete it, run again. FAILS WITHOUT THE FIX: the
    # load took app.b only, and Validation and Cut over never named app.a.
    s = _unselected_screen(monkeypatch, _stack(OWN, tables="app.b", brokers=""))
    from_conversion = _set_line(s)
    assert from_conversion.startswith("Pre-selected: 2 of 2 table(s) selected in Schema Conv")
    _discover(monkeypatch, s)
    assert _selected(s.state) == (["app.b"], True, OWN)
    # While it is followed, the table list says so.
    line = _set_line(s)
    assert line.startswith(f"1 of 2 table(s) selected: the ones that the CDC stack {OWN} streams")
    assert "delete the CDC infrastructure on the CDC step" in line

    s.account.stacks.clear()
    assert _discover(monkeypatch, s)  # the screen redraws
    assert _selected(s.state) == ([], False, None)
    assert _set_line(s) == from_conversion
    runs = wire._record_new_start_point_runs(monkeypatch)
    wire._confirm_dialog(_start_dialog(monkeypatch, s))
    s.jobs.submitted[0](SimpleNamespace(job_id="job-1"))
    assert [names for names, _kw in runs] == [["app.a", "app.b"]]


def _run_checks(monkeypatch, s, during=lambda: None) -> None:
    """Choose Check prerequisites on the screen; every check passes. ``during`` happens while
    they run."""
    from dsql_migrator.ui import data_migration as dm

    captured: dict = {}
    real_panel = dm._render_prerequisites_panel

    class _Checker:
        def check(self, request, **_kwargs):
            during()
            return PrerequisiteReport.build(request.mode, [
                PrerequisiteResult(check_id=check, title="t", status=PrerequisiteStatus.PASS,
                                   target=target)
                for target in request.tables
                for check in (PrerequisiteCheckId.TABLE_PRIMARY_KEY,
                              PrerequisiteCheckId.BINLOG_ROW_FORMAT)
            ])

    def _panel(ui, state, run_checks, *args, **kwargs):
        captured["run"] = run_checks
        return real_panel(ui, state, run_checks, *args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(dm, "_render_prerequisites_panel", _panel)
        patched.setattr(dm, "build_prerequisite_checker", lambda **_kwargs: _Checker())
        s.content(lambda: None)
        asyncio.run(captured["run"](MigrationMode.CDC))


def _held(monkeypatch, s) -> "tuple[bool, bool]":
    """Are Start Full Load and Deploy CDC infrastructure held by the prerequisite checks?"""
    with monkeypatch.context() as patched:
        guard = wire._step_callbacks(patched, s)["guard_reason"]
    s.ui.buttons.clear()
    s.ui.tooltips.clear()
    s.content(lambda: None)
    deploys = [b for b in s.ui.buttons if b.text == "Deploy CDC infrastructure"]
    assert deploys
    deploy_held = any(t.startswith("Run the CDC prerequisite checks") for t in s.ui.tooltips)
    assert all(("disable" in b.props_seen) is deploy_held for b in deploys)
    assert guard in (None, "Run the prerequisite checks first (Prerequisites tab).")
    return guard is not None, deploy_held


@pytest.mark.parametrize("tables", ["app.b", "app.a,app.b"], ids=["fewer tables", "every table"])
@pytest.mark.parametrize("ends", ["deleted", "deleted while the checks run", "renamed"])
def test_checks_of_a_dropped_set_do_not_open_the_next_run(monkeypatch, tables, ends) -> None:
    # Start over, keep the stopped stack, run the checks, delete it. FAILS WITHOUT THE FIX: the
    # checks still counted, so a load of every table started and a deploy was sized for none.
    s = _unselected_screen(monkeypatch, _stack(OWN, tables=tables, brokers=""))
    _discover(monkeypatch, s)

    def _drop():
        if ends == "renamed":
            assert s.state.set_cdc_stack_name("dsql-cdc-next")
        s.account.stacks.clear()
        _probe_cdc_stack_phase(s.state, s.session)

    if ends == "deleted while the checks run":
        _run_checks(monkeypatch, s, during=_drop)
    else:
        _run_checks(monkeypatch, s)
        s.state.set_active_substep("full_load")  # whose card asks to delete the stack
        with monkeypatch.context() as patched:
            assert wire._step_callbacks(patched, s)["guard_reason"] is None
        _drop()
    assert _selected(s.state) == ([], False, None)
    assert _held(monkeypatch, s) == (True, True)

    _run_checks(monkeypatch, s)
    assert _held(monkeypatch, s) == (False, False)
    # The deploy is sized for the set the checks covered.
    captured = _cdc_tables_for_config(s.state, INVENTORY, None)
    assert [t.name for t in captured] == ["app.a", "app.b"]


def test_the_set_of_a_pipeline_that_ran_here_outlives_its_stack(monkeypatch) -> None:
    # The pipeline moved these tables, so Validation and Cut over stay on them, and the locked
    # table list keeps showing them, after its infrastructure is deleted.
    s = _unselected_screen(monkeypatch, _stack(OWN, tables="app.b"))
    _discover(monkeypatch, s)
    s.content(lambda: None)  # a live pipeline completes Data Migration
    s.account.stacks.clear()
    _discover(monkeypatch, s)
    assert s.state.cdc_stack_phase == "absent"
    assert _selected(s.state) == (["app.b"], True, OWN)
    line = _set_line(s)
    assert line.startswith(f"1 of 2 table(s) selected: the ones that the CDC stack {OWN} streams")
    assert "Start over" in line


@pytest.mark.parametrize("before", [_chose, _ran])
def test_a_deleted_stack_leaves_a_choice_or_a_loaded_set_alone(monkeypatch, before) -> None:
    state = _fresh(monkeypatch, _stack(OWN))
    adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    before(state)
    kept = _selected(state)
    state.set_cdc_stack_phase("absent")
    assert _selected(state) == kept


def test_the_taken_set_is_still_followed_after_a_restart(monkeypatch) -> None:
    from dsql_migrator.ui import session_persistence as persist
    from tests.test_session_persistence import _populated_states

    session, evaluation, conversion, _migration = _populated_states()
    state = _fresh(monkeypatch, _stack(OTHER))
    assert state.adopt_cdc_stack(OTHER)

    def _saved():
        return persist.capture_session_snapshot("s1", session, evaluation, conversion, state)

    # Left out while unset, so an earlier version still loads the saved session.
    assert "migration_selection_cdc_stack" not in _saved().model_dump_json()
    _probe_cdc_stack_phase(state, _session())
    before = persist.session_signature(session, evaluation, conversion, state)
    assert adopt_stack_tables_if_safe(state, _session(), INVENTORY)
    assert persist.session_signature(session, evaluation, conversion, state) != before
    restored = DataMigrationState()
    persist.apply_session_snapshot(_saved(), *_populated_states()[:3], restored)
    assert restored.cdc_stack_name == OTHER
    assert _selected(restored) == (["app.a", "app.b"], True, OTHER)
