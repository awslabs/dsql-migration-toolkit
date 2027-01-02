# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the UI says and does about the parts of a CDC teardown the cdc-stack does not own.

Through the real teardown hooks (``build_cdc_teardown_hooks``) with stubbed core functions:
no AWS and no source. ``run_cdc_delete`` itself is in tests/test_cdc_leftover_cleanup.py.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import dsql_migrator.core.cdc_deployer as dep
import dsql_migrator.core.introspector as introspector
import dsql_migrator.ui.data_migration._cdc_log as cdc_log
from dsql_migrator.config import SecretValue
from dsql_migrator.core import cdc_pg_slot
from dsql_migrator.core.cdc import CDC_DEFAULT_STACK_NAME
from dsql_migrator.core.cdc_stack_deployer import CdcStackDiscovery
from dsql_migrator.core.models import (
    SourceConnectionConfig,
    SourceType,
    TableSelection,
    Watermark,
)
from dsql_migrator.ui.data_migration import _cdc_source_check as source_check
from dsql_migrator.ui.data_migration._cdc_cleanup import cleanup_left, slot_is_left
from dsql_migrator.ui.data_migration._cdc_source_check import cdc_stack_source
from dsql_migrator.ui.data_migration._cdc_status import ListedCdcStack
from dsql_migrator.ui.data_migration._models import MigrationType
from dsql_migrator.ui.start_over import _cdc_teardown_banner_copy
from tests.test_rr_a1_cdc_teardown_paths import PW, REGION, STACK, USER, every_stack
from tests.test_rr_as1_cdc_teardown_hooks import OTHER, SESSION, _hooks

SLOT = cdc_pg_slot.pg_slot_name(STACK)
PUB = cdc_pg_slot.pg_publication_name(STACK)
DROP_SQL = cdc_pg_slot.manual_drop_sql(SLOT, PUB)
SECRET = f"mysql-dsql-migrator/cdc/{STACK}/source"
LSN = "0/16B3748"
OLD_HOST = "source.example.internal"
NEW_HOST = "source-2.example.internal"
PG_PARAMS = {
    "EngineType": "postgres",
    "SourceDbHostname": OLD_HOST,
    "SourceDbPort": "5432",
    "PgDatabaseName": "app",
    "PgSlotName": SLOT,
    "PgPublicationName": PUB,
}
MSK = {"logical": "MskCluster", "physical": "arn:msk", "type": "AWS::MSK::ServerlessCluster"}
SUBNET = {"logical": "ConnectorSubnetA", "physical": "subnet-1", "type": "AWS::EC2::Subnet"}
CONNECTOR = {
    "logical": "DsqlSinkConnector", "physical": "arn:sink", "type": "AWS::KafkaConnect::Connector",
}
_REAL_DELETE = dep.run_cdc_delete


class _Deployer:
    """``describe_stack_or_none`` as scripted: a stack, ``None`` (gone) or an error."""

    def __init__(self, stack=None) -> None:
        self.stack = stack
        self.reads = 0

    def describe_stack_or_none(self, _name):
        self.reads += 1
        if isinstance(self.stack, Exception):
            raise self.stack
        return self.stack


@pytest.fixture
def rig(monkeypatch):
    """The hooks of a PostgreSQL session whose cdc-stack exists, and a scripted delete.

    ``rig.steps``: what the next delete reports before ``rig.fails`` makes it raise. It
    also says whether CloudFormation accepted the delete (not if ``rig.refused``)."""
    rig = _hooks(monkeypatch)
    rig.deployer = _Deployer()
    rig.steps, rig.fails, rig.runs, rig.events = [], None, [], []
    rig.refused = False

    def _delete(_handle, **kwargs):
        rig.runs.append(kwargs)
        for step in rig.steps:
            kwargs["on_step"](*step)
        kwargs["on_step"]("submitted", not rig.refused)
        if rig.fails:
            raise dep.CdcDeployError(rig.fails)

    monkeypatch.setattr(dep, "run_cdc_delete", _delete)
    monkeypatch.setattr(dep, "build_cdc_stack_deployer", lambda *_a, **_k: rig.deployer)
    monkeypatch.setattr(
        cdc_log,
        "_log_cdc_event",
        lambda action, *, detail=None, status=None, exc=None: rig.events.append(
            (action, getattr(status, "value", status), detail)
        ),
    )

    def _run(job_id, *steps, fails=None):
        rig.steps, rig.fails = list(steps), fails
        try:
            rig.jm.run(job_id)
        except dep.CdcDeployError:
            rig.jm.status[job_id] = "FAILED"

    rig.run = _run

    def _start_delete():
        rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
        return list(rig.jm.works)[-1]

    rig.start_delete = _start_delete
    return rig


def _connect_to(rig, host: str) -> None:
    config = rig.session.source_config
    rig.session.set_source(
        config.model_copy(update={"host": host}), rig.session.source_password
    )


def _new_full_load(rig, host: str = OLD_HOST) -> list:
    """What a Full load + CDC run on ``host`` does before it creates its slot."""
    _connect_to(rig, host)
    return rig.state.reuse_cdc_slot(rig.state.cdc_stack_name, rig.session.source_config)


def _resolve(monkeypatch, addresses: dict) -> None:
    def _getaddrinfo(host, port, **_kwargs):
        if host not in addresses:
            raise OSError("Name or service not known")
        return [(None, None, None, "", (addresses[host], port))]

    monkeypatch.setattr(source_check.socket, "getaddrinfo", _getaddrinfo)


def _left_by_an_earlier_delete(screen) -> dict:
    record = {
        "stack": screen.state.cdc_stack_name,
        "captured": {
            "EngineType": "postgres",
            "SourceDbHostname": screen.session.source_config.host,
        },
        "slot": True,
    }
    screen.state.track_cdc_cleanup(record, "old-delete")
    return record


def _text(info) -> str:
    tone, header, body = _cdc_teardown_banner_copy(info)
    return f"{tone} {header} {body}"


# --- a delete of a stack the probe has read ------------------------------------------------


@pytest.mark.parametrize("path", ["the CDC step", "Start over"])
def test_a_delete_starts_on_the_stacks_the_probe_has_read(rig, path) -> None:
    # What the read-only probe caches of every deployed cdc-stack before either button shows.
    own = cdc_stack_source({**PG_PARAMS, "SourceSecretName": SECRET})
    other = cdc_stack_source(
        {"EngineType": "mysql", "SourceDbHostname": "db.example.internal", "SourceDbPort": "3306"}
    )
    rig.state.set_cdc_deployed_source(own)
    rig.state.set_cdc_deployed_slot_name(SLOT)
    rig.state.set_cdc_other_stacks([(OTHER, "UPDATE_COMPLETE")])
    rig.state.set_cdc_other_stack_sources({OTHER: other})
    if path == "Start over":
        rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
        stacks = [STACK, OTHER]
    else:
        from dsql_migrator.ui.data_migration import _cdc_ui

        _cdc_ui._start_cdc_delete(
            _Labels(), rig.state, rig.jm, lambda: None, session=rig.session
        )
        stacks = [STACK]
    for job in list(rig.jm.works):
        rig.run(job)
    assert [run["stack_name"] for run in rig.runs] == stacks
    # Enough to clean up after a stack that is gone when its delete starts.
    captured = {run["stack_name"]: run["captured"] for run in rig.runs}
    assert captured[STACK] == {
        **{k: v for k, v in PG_PARAMS.items() if k != "PgPublicationName"},
        "SourceSecretName": SECRET,
    }
    if OTHER in stacks:
        assert captured[OTHER] == {
            "EngineType": "mysql",
            "SourceDbHostname": "db.example.internal",
            "SourceDbPort": "3306",
        }


# --- a delete that finishes outside the app --------------------------------------------


def test_a_stack_deleted_in_the_console_leaves_its_slot_and_secret_to_finish(rig) -> None:
    job = rig.start_delete()
    submitted = rig.state.cdc_cleanup_records[STACK]["submitted_at"]
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_FAILED")
    rig.run(job, ("captured", PG_PARAMS), fails="Stack operation ended in 'DELETE_FAILED'.")

    failed = rig.hooks.cdc_teardown_banner()
    assert failed["state"] == "failed"
    assert "leave this open" in _text(failed)  # the console deletes the stack only

    rig.deployer.stack = None  # the operator deletes it in the console
    info = rig.hooks.cdc_teardown_banner()
    assert info["state"] == "unfinished"
    text = _text(info)
    assert text.startswith("warning")
    assert SLOT in text and DROP_SQL in text and "holding WAL" in text
    assert SECRET in text
    # Not the green "CDC infrastructure deleted", now or on the next read.
    assert rig.hooks.cdc_teardown_done() is None
    assert rig.hooks.cdc_teardown_banner()["state"] == "unfinished"

    rig.hooks.cdc_teardown_retry()  # Finish cleanup
    finish = list(rig.jm.works)[-1]
    assert finish != job
    rig.run(finish, ("slot", True), ("secret", True))
    kwargs = rig.runs[-1]
    assert kwargs["captured"] == PG_PARAMS
    assert kwargs["submitted_at"] == datetime.fromisoformat(submitted)
    assert kwargs["cleanup_source_secret"] is True
    assert kwargs["source_credentials"] == (USER, PW)
    # A stack of this name that was deployed again is not deleted.
    assert set(kwargs["only_statuses"]) == {"DELETE_IN_PROGRESS", "DELETE_FAILED"}
    assert rig.hooks.cdc_teardown_banner() is None
    assert "cleanup finished" in _text({**rig.hooks.cdc_teardown_done(), "state": "done"})
    assert rig.state.cdc_cleanup_records == {}


def test_a_retry_keeps_the_time_of_the_first_delete(rig) -> None:
    # A secret written after that belongs to a newer deployment, and stays.
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_FAILED")
    job = rig.start_delete()
    submitted = rig.state.cdc_cleanup_records[STACK]["submitted_at"]
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["state"] == "failed"
    rig.hooks.cdc_teardown_retry()
    retry = list(rig.jm.works)[-1]
    assert retry != job
    rig.run(retry)
    assert rig.runs[-1]["submitted_at"] == datetime.fromisoformat(submitted)
    assert rig.state.cdc_cleanup_records[STACK]["submitted_at"] == submitted


@pytest.mark.parametrize("slot_dropped", [True, False])
def test_the_page_a_delete_ends_on_says_whether_something_is_left(
    rig, monkeypatch, slot_dropped
) -> None:
    """Start over's toast, and the job card of a delete started on the CDC step."""
    import sys

    from dsql_migrator.ui.data_migration import _cdc_ui

    toasts, polls = [], []
    ui = sys.modules["nicegui"].ui
    ui.notify = lambda text, **kwargs: toasts.append((text, kwargs["type"]))
    ui.timer = lambda _seconds, poll: polls.append(poll) or SimpleNamespace(active=True)
    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), ("slot", slot_dropped), ("secret", True))
    toasts.clear()
    polls[0]()
    ((text, tone),) = toasts
    assert tone == ("positive" if slot_dropped else "warning")
    assert ("left to clean up" in text) is not slot_dropped

    notices: list = []
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda _ui, **kw: notices.append(kw))
    monkeypatch.setattr(_cdc_ui, "_render_deploy_stages", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_render_deploy_log", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_deploy_total_duration", lambda _job: None)
    rig.state.set_cdc_deploy_job_id(job, kind="delete")
    _cdc_ui._render_cdc_deploy_live(_Page(), rig.state, rig.jm, lambda: None)
    assert notices[0]["tone"] == ("success" if slot_dropped else "warning")
    assert ("not finished" in notices[0]["header"]) is not slot_dropped


# --- a delete that CloudFormation never accepted ---------------------------------------


class _Refuses(_Deployer):
    """A whole stack: it is busy, or its delete is denied."""

    def __init__(self, status) -> None:
        super().__init__(CdcStackDiscovery(
            status, {**PG_PARAMS, "MskBootstrapServers": "b:9098"}, not status.endswith("_PROGRESS")
        ))

    def delete_stack(self, _name, **_k):
        raise dep.CdcDeployError("DeleteStack failed: AccessDenied: cloudformation:DeleteStack")


class _LiveHandle:
    cancelled = False

    def update(self, _change) -> None:
        pass

    def heartbeat(self) -> None:
        pass


def _saved(rig) -> dict:
    """The clean-up records of a session snapshot taken now."""
    import json

    return json.loads(json.dumps(rig.state.cdc_cleanup_records))


def _restart(rig, records=None) -> None:
    """The snapshot keeps the clean-up records, not the marker of the failed delete; a job
    that ran is read back as failed. ``records``: those of the last snapshot, if older."""
    records = _saved(rig) if records is None else records
    rig.jm.status = dict.fromkeys(rig.jm.status, "FAILED")
    rig.state.clear_cdc_teardown()
    rig.state.cdc_cleanup_records, rig.state._cdc_cleanup_tracked = {}, False
    rig.state.restore_cdc_cleanup(records)


@pytest.fixture
def refused(rig, monkeypatch):
    """The rig with the real ``run_cdc_delete``; ``rig.run_real(job)`` runs a job of it."""
    monkeypatch.setattr(dep, "run_cdc_delete", _REAL_DELETE)
    errors: dict = {}
    rig.jm.get_error = errors.get

    def _run_real(job):
        try:
            rig.jm.works[job](_LiveHandle())
            rig.jm.status[job] = "DONE"
        except dep.CdcDeployError as exc:
            rig.jm.status[job], errors[job] = "FAILED", str(exc)

    rig.run_real = _run_real
    return rig


NOT_DELETED = "The CDC infrastructure was not deleted"


@pytest.mark.parametrize("status", ["UPDATE_IN_PROGRESS", "UPDATE_COMPLETE"])
def test_a_refused_delete_never_advises_to_drop_what_the_stack_uses(refused, status) -> None:
    refused.deployer = _Refuses(status)
    refused.run_real(refused.start_delete())
    assert refused.hooks.cdc_teardown_banner()["state"] == "failed"

    _restart(refused)
    refused.deployer = _Refuses("UPDATE_COMPLETE")
    text = _text(refused.hooks.cdc_teardown_banner())
    assert NOT_DELETED in text and "did not start" in text
    assert "Delete CDC infrastructure" in text and "keep billing" in text
    assert "pg_drop_replication_slot" not in text and SECRET not in text

    # Finish cleanup finds the stack whole: there is nothing to finish.
    refused.hooks.cdc_teardown_retry()
    refused.run_real(list(refused.jm.works)[-1])
    assert refused.hooks.cdc_teardown_banner() is None
    assert refused.state.cdc_cleanup_records == {}
    text = _text({**refused.hooks.cdc_teardown_done(), "state": "done"})
    assert "nothing was changed" in text and "Delete CDC infrastructure" in text
    assert "finished" not in text


@pytest.mark.parametrize("when", ["before a restart", "after a restart"])
def test_dismissing_a_refused_delete_logs_no_statement_to_run(refused, when) -> None:
    refused.deployer = _Refuses("UPDATE_COMPLETE")
    refused.run_real(refused.start_delete())
    if when == "after a restart":
        _restart(refused)
    refused.hooks.cdc_teardown_banner()
    refused.events.clear()
    refused.hooks.cdc_teardown_dismiss()
    ((action, _status, detail),) = refused.events
    assert action == "CDC cleanup dismissed" and "did not start" in detail
    assert "pg_drop_replication_slot" not in detail and SECRET not in detail


@pytest.mark.parametrize("restart", [False, True])
def test_a_refused_delete_can_be_finished_after_the_console_deleted_the_stack(
    refused, restart
) -> None:
    refused.deployer = _Refuses("UPDATE_COMPLETE")
    refused.run_real(refused.start_delete())
    if restart:
        _restart(refused)
        info = refused.hooks.cdc_teardown_banner()
        assert info["can_finish"] and "in the AWS console" in _text(info)
        return
    refused.deployer = _Deployer(None)
    text = _text(refused.hooks.cdc_teardown_banner())
    assert DROP_SQL in text and SECRET in text and NOT_DELETED not in text


@pytest.mark.parametrize("ended", ["while it ran", "after it was done", "after it was refused"])
def test_a_delete_whose_result_was_not_saved_is_not_said_to_have_ended_either_way(
    refused, ended
) -> None:
    # The page saves the session when the operator chooses the delete; the job goes on alone.
    refused.deployer = _Refuses("UPDATE_COMPLETE")
    refused.state.set_cdc_deployed_source(cdc_stack_source(PG_PARAMS))  # the probe read it
    refused.state.set_cdc_deployed_slot_name(SLOT)
    job = refused.start_delete()
    at_the_click = _saved(refused)
    if ended == "after it was refused":
        refused.run_real(job)
    else:
        refused.deployer = _Deployer(None)
        steps = [("captured", PG_PARAMS), ("submitted", True)]
        if ended == "after it was done":
            steps += [("slot", True), ("secret", True)]
        for step in steps:
            refused.state.note_cdc_cleanup(refused.state.cdc_cleanup_records[STACK], *step)
    _restart(refused, at_the_click)

    info = refused.hooks.cdc_teardown_banner()
    text = _text(info)
    assert NOT_DELETED not in text and "did not start" not in text
    assert "is not known" in text and "keep billing while the stack exists" in text
    assert DROP_SQL in text and SECRET in text
    # The stack may be whole and use both.
    assert text.index("If the stack is gone") < text.index(DROP_SQL)
    assert info["can_finish"] and "Finish cleanup" in text

    refused.events.clear()
    if ended == "after it was refused":
        refused.hooks.cdc_teardown_retry()
        refused.run_real(list(refused.jm.works)[-1])
        assert refused.hooks.cdc_teardown_banner() is None
        assert refused.hooks.cdc_teardown_done()["kind"] == "in_use"
        return
    refused.hooks.cdc_teardown_dismiss()
    ((_action, _status, detail),) = refused.events
    assert "did not start" not in detail and DROP_SQL in detail and SECRET in detail
    assert detail.index("if the stack is gone") < detail.index(DROP_SQL)


def test_a_stack_that_was_not_read_before_the_restart_may_still_exist(rig) -> None:
    rig.start_delete()
    _restart(rig)
    info = rig.hooks.cdc_teardown_banner()
    text = _text(info)
    assert info["can_finish"] is False and "Finish cleanup" not in text
    assert "If the stack still exists, delete it again" in text and DROP_SQL in text


def test_the_page_that_shows_a_delete_saves_what_it_reports(rig, monkeypatch) -> None:
    """The banner's poll and its buttons save the session: no other action has to."""
    import sys

    from dsql_migrator.ui import workflow as wf
    from dsql_migrator.ui.session import SessionStore
    from tests.test_s3_bucket_owner import _NoPanel
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    page, saved = _Ui(), []
    monkeypatch.setitem(
        sys.modules,
        "nicegui",
        SimpleNamespace(ui=page, run=SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)),
    )
    monkeypatch.setattr(wf, "build_ai_panel", lambda *_a, **_k: _NoPanel())
    job = rig.start_delete()
    page.timers.clear()
    wf.build_workflow_sidebar(
        SessionStore(),
        SESSION,
        app_title="t",
        version="v",
        connect_builder=lambda *_a: None,
        on_state_change=lambda: saved.append(_saved(rig)),
        cdc_teardown_banner_getter=rig.hooks.cdc_teardown_banner,
        cdc_teardown_dismiss=rig.hooks.cdc_teardown_dismiss,
    )
    (poll,) = page.timers
    record = rig.state.cdc_cleanup_records[STACK]
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_IN_PROGRESS")
    for step in (("captured", PG_PARAMS), ("submitted", True)):
        rig.state.note_cdc_cleanup(record, *step)
    poll.callback()
    assert saved[-1][STACK]["submitted"] is True and saved[-1][STACK]["slot"] is True

    rig.run(job, ("captured", PG_PARAMS), ("slot", False), ("secret", True))
    page.timers[-1].callback()
    assert saved[-1][STACK]["slot"] is True
    page.find_button("Dismiss").click()
    assert saved[-1] == {}


def test_a_second_delete_that_is_refused_keeps_what_the_first_one_left(rig) -> None:
    job = rig.start_delete()
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_FAILED")
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["state"] == "failed"
    rig.hooks.cdc_teardown_retry()
    rig.refused = True
    rig.run(list(rig.jm.works)[-1], ("captured", PG_PARAMS), fails="AccessDenied")
    _restart(rig)
    text = _text(rig.hooks.cdc_teardown_banner())
    assert DROP_SQL in text and NOT_DELETED not in text


@pytest.mark.parametrize(
    "status, host, addresses, kept",
    [
        ("CREATE_COMPLETE", NEW_HOST, {OLD_HOST: "10.0.0.1", NEW_HOST: "10.0.0.2"}, True),
        ("CREATE_COMPLETE", NEW_HOST, {}, True),  # no DNS answer
        ("CREATE_COMPLETE", NEW_HOST, {OLD_HOST: "10.0.0.1", NEW_HOST: "10.0.0.1"}, False),
        ("CREATE_COMPLETE", OLD_HOST, {}, False),
        # Finish cleanup waits for a delete that has begun, here of the other stack.
        ("DELETE_IN_PROGRESS", NEW_HOST, {}, True),
    ],
)
def test_finish_keeps_a_slot_when_the_stack_name_is_used_for_another_source(
    refused, monkeypatch, status, host, addresses, kept
) -> None:
    """The stack is gone and its slot is left; another session deploys the name again."""
    _resolve(monkeypatch, addresses)
    refused.deployer = _Deployer(None)
    record = _failed_slot_drop(refused)
    params = {**PG_PARAMS, "SourceDbHostname": host}
    if status == "CREATE_COMPLETE":
        refused.deployer = _Deployer(CdcStackDiscovery(status, params, True))
        refused.hooks.cdc_teardown_retry()
        refused.run_real(list(refused.jm.works)[-1])
    else:
        for step in (
            ("captured", params), ("submitted", True), ("slot", True), ("secret", True),
        ):
            refused.state.note_cdc_cleanup(record, *step)
    info = refused.hooks.cdc_teardown_banner()
    if not kept:
        assert info is None and refused.state.cdc_cleanup_records == {}
        return
    text = _text(info)
    assert OLD_HOST in text and DROP_SQL in text
    # The stack and the secret of that name are the other deployment's.
    assert "Secrets Manager" not in text and info["can_finish"] is False
    assert "The last attempt failed" not in text
    refused.hooks.cdc_teardown_dismiss()
    assert DROP_SQL in refused.events[-1][2]
    assert refused.hooks.cdc_teardown_banner() is None


def _failed_slot_drop(rig) -> dict:
    """A delete that finished without its slot drop: its record."""
    job = rig.start_delete()
    record = rig.state.cdc_cleanup_records[STACK]
    for step in (("captured", PG_PARAMS), ("submitted", True), ("slot", False)):
        rig.state.note_cdc_cleanup(record, *step)
    rig.jm.status[job] = "DONE"
    assert rig.hooks.cdc_teardown_banner()["can_finish"] is True
    return record


def test_a_mysql_stack_deleted_in_the_console_leaves_the_secret(rig) -> None:
    job = rig.start_delete()
    rig.run(job, ("captured", {"EngineType": "mysql"}), fails="DELETE_FAILED")
    text = _text(rig.hooks.cdc_teardown_banner())
    assert SECRET in text and "slot" not in text


def test_a_stack_gone_before_it_was_read_is_named_but_not_offered_to_finish(rig) -> None:
    # Nothing says which source it read, so a finish job would have nothing to go on.
    rig.run(rig.start_delete())
    info = rig.hooks.cdc_teardown_banner()
    assert info["state"] == "unfinished" and info["can_finish"] is False
    text = _text(info)
    assert "Remove it yourself:" in text and "Finish cleanup" not in text
    assert DROP_SQL in text and SECRET in text


def test_a_finish_attempt_that_fails_says_why(rig) -> None:
    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    rig.hooks.cdc_teardown_banner()
    rig.hooks.cdc_teardown_retry()
    rig.jm.get_error = lambda _job: "cdc-stack exists ('CREATE_COMPLETE')"
    rig.run(list(rig.jm.works)[-1], fails="exists")
    assert "exists ('CREATE_COMPLETE')" in _text(rig.hooks.cdc_teardown_banner())


def test_finish_never_sends_the_password_to_another_source(rig) -> None:
    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    rig.hooks.cdc_teardown_banner()
    config = rig.session.source_config
    rig.session.set_source(
        config.model_copy(update={"host": "other.example.internal"}),
        rig.session.source_password,
    )
    info = rig.hooks.cdc_teardown_banner()
    assert "Connect to that source again" in _text(info)
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1])
    assert rig.runs[-1]["source_credentials"] is None


@pytest.mark.parametrize("change, connected", [
    ({}, True), ({"port": 5433}, False), ({"database": "other"}, False),
    ({"host": OLD_HOST}, False),
])
def test_a_discovered_stacks_slot_is_dropped_once_its_source_is_connected(
    rig, change, connected
) -> None:
    # Its delete had no login of this session; the banner says to connect to its source.
    rig.state.set_cdc_other_stacks([(OTHER, "UPDATE_COMPLETE")])
    rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
    first, second = rig.jm.works
    rig.run(first, ("captured", PG_PARAMS), ("slot", True), ("secret", True))
    params = {**PG_PARAMS, "SourceDbHostname": "pg.other.example", "SourceDbPort": "5432"}
    rig.run(second, ("captured", params), ("slot", False), ("secret", False))
    assert rig.runs[-1]["source_credentials"] is None
    connect_first = (
        "Connect to that source again on the Connect screen with the host 'pg.other.example'")
    assert connect_first in _text(rig.hooks.cdc_teardown_banner())
    fields = {
        "host": "PG.other.example", "port": 5432, "database": params["PgDatabaseName"], **change}
    rig.session.set_source(
        rig.session.source_config.model_copy(update=fields),
        SecretValue("pw-of-the-other"), password_typed=True,
    )
    assert (connect_first not in _text(rig.hooks.cdc_teardown_banner())) is connected
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1])
    if connected:
        assert rig.runs[-1]["source_credentials"][1] == "pw-of-the-other"
        assert rig.runs[-1]["source_identity"][:2] == ("PG.other.example", 5432)
    else:
        assert rig.runs[-1]["source_credentials"] is None


@pytest.mark.parametrize("stack_host", [
    "db.corp.example", "db.cluster-abc.us-east-1.rds.amazonaws.com",
])
def test_a_slot_on_another_name_of_the_source_can_be_dropped(rig, stack_host) -> None:
    """The session was connected to the same database by another name at the delete."""
    job = rig.start_delete()
    rig.run(job, ("captured", {**PG_PARAMS, "SourceDbHostname": stack_host}), ("slot", False),
            ("secret", True))
    connect_first = f"on the Connect screen with the host '{stack_host}'"
    # The password was typed for the other name. Whether it may go to an RDS endpoint too is a
    # question for AWS, which the page does not ask while it is drawn (tests/conftest.py).
    assert connect_first in _text(rig.hooks.cdc_teardown_banner())
    config = rig.session.source_config
    rig.session.set_source(
        config.model_copy(update={"host": stack_host}), SecretValue("pw-for-that-name"),
        password_typed=True,
    )
    assert connect_first not in _text(rig.hooks.cdc_teardown_banner())
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1], ("slot", True))
    assert rig.runs[-1]["source_credentials"][1] == "pw-for-that-name"
    assert rig.runs[-1]["source_identity"][0] == stack_host
    assert rig.hooks.cdc_teardown_banner() is None


def test_a_running_delete_is_not_called_finished_while_it_cleans_up(rig) -> None:
    job = rig.start_delete()
    rig.state.note_cdc_cleanup(rig.state.cdc_cleanup_records[STACK], "captured", PG_PARAMS)
    rig.deployer.stack = None  # gone, and the job is dropping the slot now
    assert rig.hooks.cdc_teardown_banner()["state"] == "running"
    rig.run(job, ("slot", True), ("secret", True))
    assert rig.hooks.cdc_teardown_banner() is None
    assert rig.hooks.cdc_teardown_done() == {"kind": "delete", "stacks": [STACK]}


def test_the_clean_up_survives_start_over_and_a_restart(rig) -> None:
    from dsql_migrator.ui.data_migration._state import DataMigrationState, DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.session_persistence import (
        apply_session_snapshot,
        capture_session_snapshot,
        session_signature,
    )

    evaluation = EvaluationStore().get_or_create(SESSION)
    conversion = SchemaConversionStore().get_or_create(SESSION)

    def _signature():
        return session_signature(rig.session, evaluation, conversion, rig.state)

    before = _signature()
    job = rig.start_delete()
    store = DataMigrationStore()
    store._states[SESSION] = rig.state
    store.reset_in_place(SESSION)
    rig.run(job, ("captured", PG_PARAMS), ("slot", False))
    assert _signature() != before

    snapshot = capture_session_snapshot(
        SESSION, rig.session, evaluation, conversion, rig.state
    )
    payload = snapshot.model_dump_json()
    assert PW not in payload and SLOT in payload

    restored = DataMigrationState()
    sessions = SessionStore()
    apply_session_snapshot(
        type(snapshot).model_validate_json(payload),
        sessions.get_or_create(SESSION),
        EvaluationStore().get_or_create(SESSION),
        SchemaConversionStore().get_or_create(SESSION),
        restored,
    )
    # A new process: no teardown marker, and the job is over or unknown.
    from dsql_migrator.ui.data_migration._cdc_teardown import build_cdc_teardown_hooks

    migrations = DataMigrationStore()
    migrations._states[SESSION] = restored
    hooks = build_cdc_teardown_hooks(
        session_id=SESSION,
        session_store=sessions,
        data_migration_store=migrations,
        job_manager=rig.jm,
    )
    info = hooks.cdc_teardown_banner()
    assert info["state"] == "unfinished" and info["connect_first"] is True
    assert DROP_SQL in _text(info)
    # Dismissed there, it stays dismissed on the next page build.
    hooks.cdc_teardown_dismiss()
    restored.restore_cdc_cleanup(snapshot.cdc_cleanup_records)
    assert hooks.cdc_teardown_banner() is None


def _reload_page(rig, payload: str) -> None:
    """A page build after Start over that restores the snapshot saved at the reset. The app
    does it for a session that looks fresh, which one with no connection set does."""
    from dsql_migrator.core.session_state_store import SessionSnapshot
    from dsql_migrator.ui.session_persistence import apply_session_snapshot

    apply_session_snapshot(
        SessionSnapshot.model_validate_json(payload),
        rig.session,
        rig.evaluation,
        rig.conversion,
        rig.state,
    )


def _start_over_with_delete(rig) -> "tuple[str, str]":
    """Start over's delete, the reset and the snapshot it saves: ``(job id, snapshot)``."""
    from dsql_migrator.ui.data_migration._state import DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session_persistence import capture_session_snapshot

    rig.evaluation = EvaluationStore().get_or_create(SESSION)
    rig.conversion = SchemaConversionStore().get_or_create(SESSION)
    job = rig.start_delete()
    store = DataMigrationStore()
    store._states[SESSION] = rig.state
    store.reset_in_place(SESSION)
    snapshot = capture_session_snapshot(
        SESSION, rig.session, rig.evaluation, rig.conversion, rig.state
    )
    return job, snapshot.model_dump_json()


@pytest.mark.parametrize("reload", ["while it runs", "after it", "after its banner"])
def test_a_page_reload_does_not_reopen_a_delete_that_cleaned_up(rig, reload) -> None:
    job, payload = _start_over_with_delete(rig)
    done = (("captured", PG_PARAMS), ("slot", True), ("secret", True))
    if reload == "while it runs":
        _reload_page(rig, payload)
        rig.run(job, *done)
    else:
        rig.run(job, *done)
        if reload == "after its banner":
            assert rig.hooks.cdc_teardown_banner() is None
        _reload_page(rig, payload)
    assert rig.hooks.cdc_teardown_banner() is None
    assert rig.hooks.cdc_teardown_done() == {"kind": "delete", "stacks": [STACK]}


def test_a_page_reload_keeps_what_the_running_delete_leaves(rig) -> None:
    job, payload = _start_over_with_delete(rig)
    _reload_page(rig, payload)
    rig.run(job, ("captured", PG_PARAMS), ("retained", [MSK]), ("slot", False))
    text = _text(rig.hooks.cdc_teardown_banner())
    assert MSK["physical"] in text and "may still be on the PostgreSQL source" in text


def test_an_empty_clean_up_leaves_the_snapshot_as_it_was() -> None:
    from dsql_migrator.core.session_state_store import SessionSnapshot

    assert "cdc_cleanup_records" not in SessionSnapshot(session_id="s").model_dump()


def test_a_stack_deployed_again_takes_its_slot_and_secret_back(rig) -> None:
    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    rig.state.set_cdc_deploy_job_id("deploy-1", kind="infra")
    assert rig.state.cdc_cleanup_records == {}


def test_a_new_full_load_takes_the_slot_back(rig, monkeypatch) -> None:
    import dsql_migrator.core.secrets as secrets
    from tests.test_cdc_leftover_cleanup import _Handle, _Source, _source

    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    _new_full_load(rig)
    text = _text(rig.hooks.cdc_teardown_banner())
    assert SLOT not in text and SECRET in text

    # Finish cleanup, still offered for the secret, leaves the new load's slot alone.
    source, deleted = _Source(at="0/9999999"), []
    _source(monkeypatch, source)
    monkeypatch.setattr(
        secrets, "delete_source_secret", lambda **kwargs: deleted.append(kwargs) or "deleted"
    )
    monkeypatch.setattr(dep, "run_cdc_delete", _REAL_DELETE)
    rig.hooks.cdc_teardown_retry()
    finish = list(rig.jm.works)[-1]
    rig.jm.works[finish](_Handle())
    rig.jm.status[finish] = "DONE"
    assert source.writes == [] and len(deleted) == 1
    assert rig.hooks.cdc_teardown_banner() is None


def test_starting_a_full_load_takes_the_slot_back(monkeypatch) -> None:
    from tests.test_g25_wire_r6b import _record_new_start_point_runs, _screen, _step_callbacks

    screen = _screen(monkeypatch, SourceType.POSTGRES, stack="absent")
    record = _left_by_an_earlier_delete(screen)
    runs = _record_new_start_point_runs(monkeypatch)
    _step_callbacks(monkeypatch, screen)["start_full_load"]()
    (work,) = screen.jobs.submitted
    work(SimpleNamespace(job_id="job-2"))
    assert slot_is_left(record)  # a load that is refused creates no slot
    runs[0][1]["on_accepted"]()
    assert not slot_is_left(record)


@pytest.mark.parametrize("delete_ends", ["while the load prepares", "later"])
@pytest.mark.parametrize("start_point", [True, False])
def test_a_full_load_that_ends_before_its_start_point_gives_the_slot_back(
    monkeypatch, delete_ends, start_point
) -> None:
    """The real run: a source it cannot read, a slot in use, a missing privilege..."""
    import time

    import dsql_migrator.ui.data_migration._full_load_engine as engine
    from dsql_migrator.core.job_manager import JobManager
    from tests.test_g25_wire_r6b import _screen, _step_callbacks

    kept: list = []

    class _Migrator:
        def capture_watermark(self, _tables):
            kept.append(not slot_is_left(record))
            if delete_ends == "while the load prepares":
                screen.state.forget_cdc_cleanup(record["stack"])  # done, the slot kept
            if not start_point:
                raise RuntimeError("the source refused the connection")
            return Watermark(
                snapshot_timestamp=datetime.now(timezone.utc), wal_lsn=LSN, slot_name=SLOT
            )

    def _stop(*_a) -> None:
        raise RuntimeError("the target refused the connection")

    monkeypatch.setattr(engine, "_log_captured_watermark", _stop)  # just after it is recorded
    jobs = JobManager()
    screen = _screen(
        monkeypatch, SourceType.POSTGRES, stack="absent", jobs=jobs, migrator=_Migrator()
    )
    record = _left_by_an_earlier_delete(screen)
    _step_callbacks(monkeypatch, screen)["start_full_load"]()
    deadline = time.monotonic() + 20
    while jobs.get_status(screen.state.job_id).status in ("PENDING", "RUNNING"):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert kept == [True]  # a delete that asks meanwhile does not drop it
    assert slot_is_left(record) is not start_point
    if not start_point:
        assert screen.state.cdc_cleanup_records == {record["stack"]: record}


def test_a_full_load_that_failed_early_gives_back_what_a_retry_recorded_since(rig) -> None:
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_FAILED")
    rig.run(rig.start_delete(), ("captured", PG_PARAMS), fails="DELETE_FAILED")
    reused = _new_full_load(rig)
    rig.hooks.cdc_teardown_banner()
    rig.hooks.cdc_teardown_retry()
    rig.state.release_cdc_slot(reused)
    rig.run(list(rig.jm.works)[-1], ("captured", PG_PARAMS))
    assert rig.runs[-1]["drop_slot"]() is True
    assert slot_is_left(rig.state.cdc_cleanup_records[STACK])

    # A clean-up that has nothing left does not come back.
    reused = _new_full_load(rig)
    rig.state.cdc_cleanup_records.pop(STACK)
    for record in reused:
        record.update(slot=False, secret=False)
    rig.state.release_cdc_slot(reused)
    assert rig.state.cdc_cleanup_records == {}


# --- the next Full Load reads another source, or the stack was renamed ------------------------


class _Slots(dict):
    """The slots of every source, by host: who created each. ``_source`` serves one host."""

    def serve(self, monkeypatch) -> None:
        import dsql_migrator.core.secrets as secrets
        from tests.test_cdc_leftover_cleanup import _Engine, _Source

        slots = self

        class _Host(_Source):
            def __init__(self, host) -> None:
                super().__init__(at="0/9999999")
                self.here = slots[host]

            def execute(self, statement, params=None):
                sql, name = str(statement), (params or {}).get("name")
                if "pg_drop_replication_slot" in sql:
                    self.here.pop(name)
                elif "FROM pg_replication_slots" in sql and name not in self.here:
                    return SimpleNamespace(first=lambda: None)
                return super().execute(statement, params)

        monkeypatch.setattr(
            cdc_pg_slot, "build_pg_source_write_engine", lambda cfg, _pw: _Engine(_Host(cfg.host))
        )
        monkeypatch.setattr(secrets, "delete_source_secret", lambda **_k: "deleted")
        monkeypatch.setattr(dep, "run_cdc_delete", _REAL_DELETE)


@pytest.mark.parametrize("delete", ["still runs", "is finished later"])
@pytest.mark.parametrize(
    "stack, host, addresses, kept",
    [
        (CDC_DEFAULT_STACK_NAME, OLD_HOST, {}, True),
        # The name was changed after the first Full Load, and Start over set it back.
        ("dsql-cdc-orders", OLD_HOST, {}, True),
        (CDC_DEFAULT_STACK_NAME, NEW_HOST, {OLD_HOST: "10.0.0.1", NEW_HOST: "10.0.0.2"}, False),
        (CDC_DEFAULT_STACK_NAME, NEW_HOST, {NEW_HOST: "10.0.0.2"}, False),  # no DNS answer
        # Two names of one server.
        (CDC_DEFAULT_STACK_NAME, NEW_HOST, {OLD_HOST: "10.0.0.1", NEW_HOST: "10.0.0.1"}, True),
    ],
)
def test_a_delete_keeps_the_slot_of_a_newer_full_load_on_its_own_source_only(
    rig, monkeypatch, delete, stack, host, addresses, kept
) -> None:
    from dsql_migrator.core.cdc_deployer import CdcStackDiscovery
    from dsql_migrator.ui.data_migration._state import DataMigrationStore
    from tests.test_cdc_leftover_cleanup import _Deployer as _Stack
    from tests.test_cdc_leftover_cleanup import _Handle

    monkeypatch.setattr("time.sleep", lambda _s: None)
    _resolve(monkeypatch, addresses)
    slot = cdc_pg_slot.pg_slot_name(CDC_DEFAULT_STACK_NAME)
    slots = _Slots({OLD_HOST: {slot: "old"}, NEW_HOST: {}})
    slots.serve(monkeypatch)
    rig.state.set_cdc_stack_name(stack)
    rig.state.set_cdc_stack_clusters({stack: "abc"})
    same_server = OLD_HOST if kept else host

    def _next_migration() -> None:
        store = DataMigrationStore()
        store._states[SESSION] = rig.state
        store.reset_in_place(SESSION)
        assert rig.state.cdc_stack_name == CDC_DEFAULT_STACK_NAME
        _new_full_load(rig, host)
        slots[same_server][slot] = "new"

    class _Deleted(_Stack):
        def delete_stack(self, *args, **kwargs):
            super().delete_stack(*args, **kwargs)
            if delete == "still runs":
                _next_migration()

    rig.deployer = _Deleted(
        CdcStackDiscovery("UPDATE_COMPLETE", {**PG_PARAMS, "PgSlotName": slot}, True),
        statuses=(None,) if delete == "still runs" else ("DELETE_FAILED",) * 3,
    )
    job = rig.start_delete()
    if delete == "still runs":
        rig.jm.works[job](_Handle())
        rig.jm.status[job] = "DONE"
    else:
        with pytest.raises(dep.CdcDeployError):
            rig.jm.works[job](_Handle())
        rig.jm.status[job] = "FAILED"
        rig.deployer.existing = None  # deleted in the console
        assert slot in _text(rig.hooks.cdc_teardown_banner())
        _next_migration()
        info = rig.hooks.cdc_teardown_banner()
        assert (slot in _text(info)) is not kept
        assert info["connect_first"] is not kept  # the secret alone needs no source
        _connect_to(rig, OLD_HOST)  # as the banner says
        rig.hooks.cdc_teardown_retry()
        finish = list(rig.jm.works)[-1]
        rig.jm.works[finish](_Handle())
        rig.jm.status[finish] = "DONE"
    assert slots[same_server] == {slot: "new"}
    assert kept or slots[OLD_HOST] == {}
    assert rig.hooks.cdc_teardown_banner() is None


def test_a_deploy_for_another_source_keeps_the_slot_of_the_first_on_the_banner(rig) -> None:
    rig.state.bind_session(rig.session)
    rig.run(rig.start_delete(), ("captured", PG_PARAMS), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["can_finish"] is True
    _connect_to(rig, NEW_HOST)
    rig.state.set_cdc_deploy_job_id("deploy-1", kind="infra")
    info = rig.hooks.cdc_teardown_banner()
    text = _text(info)
    assert OLD_HOST in text and DROP_SQL in text
    # The stack and the secret of that name are the new deployment's.
    assert "Secrets Manager" not in text and info["can_finish"] is False
    assert "Remove it yourself:" in text and "Finish cleanup" not in text

    # Deleting the new stack does not end it either; the operator does.
    rig.state.set_cdc_stack_phase("running", status="CREATE_COMPLETE")
    rig.run(
        rig.start_delete(),
        ("captured", {**PG_PARAMS, "SourceDbHostname": NEW_HOST}),
        ("slot", True),
        ("secret", True),
    )
    assert DROP_SQL in _text(rig.hooks.cdc_teardown_banner())
    rig.hooks.cdc_teardown_dismiss()
    assert rig.hooks.cdc_teardown_banner() is None and rig.state.cdc_cleanup_records == {}
    assert DROP_SQL in rig.events[-1][2]


def test_a_retry_leaves_the_slot_of_a_newer_full_load_but_a_new_delete_drops_it(rig) -> None:
    rig.deployer.stack = SimpleNamespace(stack_status="DELETE_FAILED")
    rig.run(rig.start_delete(), ("captured", PG_PARAMS), fails="DELETE_FAILED")
    assert rig.runs[-1]["drop_slot"]() is True
    _new_full_load(rig)
    assert rig.runs[-1]["drop_slot"]() is False  # also for a delete that still runs
    assert rig.hooks.cdc_teardown_banner()["state"] == "failed"
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1], ("captured", PG_PARAMS), fails="DELETE_FAILED")
    assert rig.runs[-1]["drop_slot"]() is False
    assert SLOT not in " ".join(cleanup_left(rig.state.cdc_cleanup_records[STACK]))

    # The operator chooses the delete itself now, and its dialog says that the slot goes.
    rig.run(rig.start_delete(), ("captured", PG_PARAMS), ("slot", False))
    assert rig.runs[-1]["drop_slot"]() is True
    assert SLOT in " ".join(cleanup_left(rig.state.cdc_cleanup_records[STACK]))


def test_a_stack_never_read_does_not_advise_dropping_a_newer_full_loads_slot(
    rig, monkeypatch
) -> None:
    _resolve(monkeypatch, {})
    rig.run(rig.start_delete())
    assert SLOT in _text(rig.hooks.cdc_teardown_banner())
    _new_full_load(rig, NEW_HOST)
    assert SLOT in _text(rig.hooks.cdc_teardown_banner())
    _new_full_load(rig)
    text = _text(rig.hooks.cdc_teardown_banner())
    assert SLOT not in text and SECRET in text


def test_dismiss_stops_tracking_and_says_what_is_left_in_the_activity_log(rig) -> None:
    job = rig.start_delete()
    rig.run(job, ("captured", PG_PARAMS), fails="DELETE_FAILED")
    rig.hooks.cdc_teardown_banner()
    rig.hooks.cdc_teardown_dismiss()
    assert rig.hooks.cdc_teardown_banner() is None
    ((action, status, detail),) = rig.events
    assert (action, status) == ("CDC cleanup dismissed", "warning")
    assert DROP_SQL in detail and SECRET in detail


# --- a resource CloudFormation could not delete ---------------------------------------------


@pytest.mark.parametrize("resource, billed", [(MSK, True), (CONNECTOR, True), (SUBNET, False)])
def test_a_retained_resource_is_never_reported_as_deleted(rig, resource, billed) -> None:
    job = rig.start_delete()
    rig.run(
        job,
        ("captured", PG_PARAMS),
        ("retained", [resource]),
        ("slot", True),
        ("secret", True),
    )
    info = rig.hooks.cdc_teardown_banner()
    text = _text(info)
    assert info["state"] == "unfinished" and info["can_finish"] is False
    assert resource["logical"] in text and resource["physical"] in text
    assert ("keep billing" in text) is billed
    assert rig.hooks.cdc_teardown_done() is None  # it says "MSK / NAT billing has stopped"


@pytest.mark.parametrize("then", ["deployed again", "deleted again", "a slot is dropped"])
def test_a_retained_resource_stays_on_the_banner_until_it_is_dismissed(rig, then) -> None:
    rig.run(
        rig.start_delete(),
        ("captured", PG_PARAMS), ("retained", [MSK]), ("slot", True), ("secret", True),
    )
    rig.hooks.cdc_teardown_banner()
    if then == "deployed again":
        rig.state.set_cdc_deploy_job_id("job-infra", kind="infra")
    elif then == "deleted again":
        rig.run(
            rig.start_delete(),
            ("captured", PG_PARAMS), ("retained", [CONNECTOR]), ("slot", True), ("secret", True),
        )
    else:
        from dsql_migrator.ui.data_migration._cdc_cleanup import new_cleanup_record

        rig.state.track_cdc_cleanup(
            new_cleanup_record(
                STACK, region=REGION, role_arn=None, profile=None, source=None,
                require_tls=None, secret=False, captured=PG_PARAMS, submitted=True,
            ),
            "job-slot",
        )
    # No stack owns it, whatever happens under that name, and it bills until it is deleted.
    shown = []
    while (info := rig.hooks.cdc_teardown_banner()) is not None:
        shown.append(_text(info))
        rig.hooks.cdc_teardown_dismiss()
    assert sum("MskCluster" in text for text in shown) == 1
    text = next(text for text in shown if "MskCluster" in text)
    assert "keep billing" in text and SLOT not in text and SECRET not in text
    if then == "deleted again":
        assert any("DsqlSinkConnector" in text for text in shown)
    assert any("MskCluster" in detail for _action, _status, detail in rig.events)
    assert rig.state.cdc_cleanup_records == {}


def test_resources_two_deletes_left_are_both_named(rig) -> None:
    for resource in (MSK, CONNECTOR):
        rig.run(
            rig.start_delete(),
            ("captured", PG_PARAMS), ("retained", [resource]), ("slot", True), ("secret", True),
        )
        rig.hooks.cdc_teardown_banner()
        rig.state.set_cdc_deploy_job_id("job-infra", kind="infra")
    ((record),) = rig.state.cdc_cleanup_records.values()
    assert record["retained"] == [MSK, CONNECTOR]


def test_only_the_clean_stacks_of_a_multi_stack_delete_are_reported_deleted(rig) -> None:
    rig.state.set_cdc_other_stacks([(OTHER, "UPDATE_COMPLETE")])
    rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
    first, second = rig.jm.works
    rig.run(first, ("captured", PG_PARAMS), ("slot", False))
    rig.run(second, ("captured", {"EngineType": "mysql"}), ("secret", True))
    assert rig.hooks.cdc_teardown_banner()["state"] == "unfinished"
    assert rig.hooks.cdc_teardown_done() == {"kind": "delete", "stacks": [OTHER]}


THIRD = "dsql-cdc-as1-third"
OTHER_PARAMS = {"EngineType": "mysql", "SourceSecretName": "prod/other"}  # the user's secret
EXISTS = SimpleNamespace(stack_status="DELETE_FAILED")


def _delete_stacks(rig, *others) -> list:
    """Start over's delete of the session's own stack and ``others``: the job ids."""
    rig.session.set_source_secret_id("prod/source")  # no secret of the tool to clean up
    rig.state.set_cdc_other_stacks([(name, "UPDATE_COMPLETE") for name in others])
    rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
    return list(rig.jm.works)


def _done_stacks(rig) -> list:
    return (rig.hooks.cdc_teardown_done() or {}).get("stacks", [])


def test_a_stack_that_failed_to_delete_before_the_first_one_finished_is_not_reported_deleted(
    rig,
) -> None:
    first, second = _delete_stacks(rig, OTHER)
    rig.deployer.stack = EXISTS
    rig.run(second, ("captured", OTHER_PARAMS), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["stack"] == STACK  # still running
    rig.run(first, ("slot", True))

    failed = {
        "state": "failed", "kind": "delete", "stack": OTHER, "has_lambda": False,
        "index": 2, "total": 2,
    }
    assert rig.hooks.cdc_teardown_banner() == failed
    assert rig.hooks.cdc_teardown_banner() == failed and _done_stacks(rig) == []

    rig.hooks.cdc_teardown_retry()
    retry = list(rig.jm.works)[-1]
    assert rig.hooks.cdc_teardown_banner()["state"] == "running"
    rig.run(retry)
    assert rig.runs[-1]["stack_name"] == OTHER
    assert rig.hooks.cdc_teardown_banner() is None
    assert _done_stacks(rig) == [STACK, OTHER]


def test_a_failed_stack_that_the_console_deleted_counts_as_deleted(rig) -> None:
    first, second = _delete_stacks(rig, OTHER)
    rig.run(second, ("captured", OTHER_PARAMS), fails="DELETE_FAILED")
    rig.run(first, ("slot", True))
    rig.deployer.stack = None
    assert rig.hooks.cdc_teardown_banner() is None
    assert _done_stacks(rig) == [STACK, OTHER]


@pytest.mark.parametrize("act", ["cdc_teardown_retry", "cdc_teardown_dismiss"])
def test_every_stack_that_failed_is_shown_in_turn(rig, act) -> None:
    first, second, third = _delete_stacks(rig, OTHER, THIRD)
    rig.deployer.stack = EXISTS
    for job in (second, third):
        rig.run(job, ("captured", OTHER_PARAMS), fails="DELETE_FAILED")
    rig.run(first, ("slot", True))
    assert rig.hooks.cdc_teardown_banner()["stack"] == OTHER
    getattr(rig.hooks, act)()
    if act == "cdc_teardown_retry":
        rig.run(list(rig.jm.works)[-1])
    info = rig.hooks.cdc_teardown_banner()
    assert (info["state"], info["stack"]) == ("failed", THIRD)
    assert _done_stacks(rig) == []


def test_dismissing_a_failed_stack_keeps_following_one_that_still_deletes(rig) -> None:
    first, _second = _delete_stacks(rig, OTHER)
    rig.deployer.stack = EXISTS
    rig.run(first, ("captured", OTHER_PARAMS), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["stack"] == STACK
    rig.hooks.cdc_teardown_dismiss()
    info = rig.hooks.cdc_teardown_banner()
    assert (info["state"], info["kind"], info["stack"]) == ("running", "delete", OTHER)
    assert rig.hooks.cdc_teardown_in_flight() is True


def test_a_stack_whose_job_record_is_lost_is_not_reported_deleted_while_it_exists(rig) -> None:
    first, second = _delete_stacks(rig, OTHER)
    rig.run(first, ("slot", True))
    del rig.jm.works[second], rig.jm.status[second]
    rig.deployer.stack = EXISTS
    for _poll in range(2):
        info = rig.hooks.cdc_teardown_banner()
        assert (info["state"], info["stack"]) == ("failed", OTHER)
        assert "DELETE_FAILED" in _text(info)
    assert _done_stacks(rig) == []


@pytest.mark.parametrize("own_secret", [False, True])
def test_start_over_deletes_the_secret_of_every_stack(rig, own_secret) -> None:
    if own_secret:  # the session's source uses a secret of the user's
        rig.session.set_source_secret_id("prod/source")
    rig.state.set_cdc_other_stacks([(OTHER, "UPDATE_COMPLETE")])
    rig.hooks.cdc_teardown_on_reset(every_stack(rig.hooks.cdc_stacks, "delete"))
    first, second = rig.jm.works
    rig.deployer.stack = EXISTS
    rig.run(first, ("slot", True), ("secret", True))
    rig.run(second, ("captured", {"EngineType": "mysql"}), fails="DELETE_FAILED")
    assert rig.hooks.cdc_teardown_banner()["stack"] == OTHER
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1])
    assert [(run["stack_name"], run["cleanup_source_secret"]) for run in rig.runs] == [
        (STACK, not own_secret), (OTHER, True), (OTHER, True),
    ]
    info = rig.hooks.cdc_teardown_banner()  # nobody has said that the second secret is gone
    assert info["stack"] == OTHER
    assert f"mysql-dsql-migrator/cdc/{OTHER}/source" in _text(info)


def test_a_secret_the_app_did_not_make_is_not_named_as_left(rig) -> None:
    job = rig.start_delete()
    captured = {"EngineType": "mysql", "SourceSecretName": "team/orders"}
    rig.deployer.stack = EXISTS
    rig.run(job, ("captured", captured), fails="DELETE_FAILED")
    rig.deployer.stack = None  # deleted in the console
    assert rig.hooks.cdc_teardown_banner() is None
    assert _done_stacks(rig) == [STACK]


def test_a_retry_leaves_a_stack_that_was_deployed_again_out_of_the_notice(rig) -> None:
    first, second = _delete_stacks(rig, OTHER)
    rig.deployer.stack = EXISTS
    rig.run(second, ("captured", OTHER_PARAMS), fails="DELETE_FAILED")
    rig.run(first, ("slot", True))
    assert rig.hooks.cdc_teardown_banner()["stack"] == OTHER
    rig.state.set_cdc_deploy_job_id("deploy", kind="infra")  # the session's own stack again
    rig.jm.status["deploy"] = "DONE"
    rig.hooks.cdc_teardown_retry()
    rig.run(list(rig.jm.works)[-1])
    assert rig.hooks.cdc_teardown_banner() is None
    assert _done_stacks(rig) == [OTHER]


@pytest.mark.parametrize("can_finish", [True, False])
def test_the_unfinished_banner_offers_finish_only_when_the_app_can(can_finish) -> None:
    from dsql_migrator.ui.start_over import _render_cdc_teardown_banner

    ui = _Page()
    info = {
        "state": "unfinished", "stack": STACK, "left": ["one", "two"], "can_finish": can_finish,
    }
    _render_cdc_teardown_banner(
        ui, lambda: info, on_retry=lambda: None, on_dismiss=lambda: None
    )
    assert any("- one\n- two" in text for text in ui.texts)
    assert ("button: Finish cleanup" in ui.texts) is can_finish
    assert "button: Dismiss" in ui.texts


# --- a replication slot with no cdc-stack ----------------------------------------------------


class _Slot:
    """A read-only source engine whose slot is ``row`` at ``at``."""

    def __init__(self, row=(True, False, True, "app"), at=LSN) -> None:
        self.row, self.at, self.sql = row, at, []

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False

    def dispose(self) -> None:
        pass

    def execute(self, statement, _params=None):
        self.sql.append(str(statement))
        row = (self.at,) if "confirmed_flush_lsn" in str(statement) else self.row
        return SimpleNamespace(first=lambda: row)


@pytest.fixture
def no_stack(rig, monkeypatch):
    """A Full Load that created its slot, and no cdc-stack."""
    import dsql_migrator.ui.data_migration._cdc_status as status

    monkeypatch.setattr(status, "_ensure_cdc_controller", lambda *_a: None)
    rig.state.set_cdc_stack_phase("absent", status=None)
    rig.source = _Slot()

    def _engine(*_a, **_k):
        if isinstance(rig.source, Exception):
            raise rig.source
        return rig.source

    monkeypatch.setattr(introspector, "build_source_engine", _engine)
    rig.watermark = Watermark(
        snapshot_timestamp=datetime.now(timezone.utc),
        wal_lsn=LSN,
        slot_name=SLOT,
        publication_name=PUB,
    )
    real = rig.jm.get_status
    rig.jm.get_status = lambda job_id: (
        SimpleNamespace(job_id=job_id, status="DONE", watermark=rig.watermark)
        if job_id == "load"
        else real(job_id)
    )
    rig.state.job_id = "load"

    def _found():
        rig.hooks.cdc_probe()
        return rig.hooks.cdc_leftover_slot()

    rig.found = _found
    return rig


@pytest.mark.parametrize("name", ["dsql", "dsql-fnh4"])
def test_the_region_comes_from_the_clusters_public_and_private_host_name(no_stack, name) -> None:
    no_stack.session.target_config = SimpleNamespace(
        cluster_endpoint=f"abc.{name}.eu-west-1.on.aws", region=None
    )
    assert no_stack.found()["region"] == "eu-west-1"


def test_start_over_offers_to_drop_a_slot_no_stack_uses(no_stack) -> None:
    rig = no_stack
    found = rig.found()
    assert found["refusal"] is None
    assert (found["slot"], found["publication"], found["sql"]) == (SLOT, PUB, DROP_SQL)
    assert not any("DROP" in sql.upper() for sql in rig.source.sql)  # the probe only reads

    rig.hooks.cdc_slot_on_reset(True)
    # Start over resets the session next: everything the job needs is captured.
    rig.session.set_source(
        SourceConnectionConfig(source_type=SourceType.MYSQL, host="x", port=1, username="u"),
        None,
    )
    (job,) = rig.jm.works
    rig.run(job, ("slot", True))
    (kwargs,) = rig.runs
    assert kwargs["captured"] == PG_PARAMS
    assert kwargs["created_at_lsn"] == LSN
    assert kwargs["source_credentials"] == (USER, PW)
    assert kwargs["cleanup_source_secret"] is False
    assert tuple(kwargs["only_statuses"]) == ()  # any stack of that name: hands off
    assert rig.hooks.cdc_teardown_banner() is None
    assert SLOT in _text({**rig.hooks.cdc_teardown_done(), "state": "done"})


def test_a_slot_drop_that_fails_stays_on_the_banner(no_stack) -> None:
    rig = no_stack
    rig.found()
    rig.hooks.cdc_slot_on_reset(True)
    (job,) = rig.jm.works
    assert _text(rig.hooks.cdc_teardown_banner()).startswith("info")  # running
    rig.run(job, ("slot", False))
    text = _text(rig.hooks.cdc_teardown_banner())
    assert text.startswith("warning") and DROP_SQL in text
    assert "The delete of" not in text  # there was no stack to delete


def test_a_slot_the_operator_keeps_is_named_in_the_activity_log(no_stack) -> None:
    rig = no_stack
    rig.found()
    rig.hooks.cdc_slot_on_reset(False)
    assert rig.jm.works == {}
    ((_action, status, detail),) = rig.events
    assert status == "warning" and DROP_SQL in detail


@pytest.mark.parametrize(
    "change, why",
    [
        (lambda r: setattr(r.deployer, "stack", RuntimeError("AccessDenied")), "could not check"),
        (lambda r: r.session.set_target(None), "could not check"),
        (lambda r: r.session.set_source(r.session.source_config, None), "source password"),
        (lambda r: setattr(r, "source", RuntimeError("timeout")), "could not read the slot"),
        (lambda r: setattr(r, "source", _Slot((False, True, True, "app"))), "is in use"),
        (lambda r: setattr(r, "source", _Slot(at="0/99")), "another migration"),
        (lambda r: r.state.set_cdc_stack_name("dsql-cdc-renamed"), "stack name was changed"),
        # What an earlier probe read does not say that the stack is still there.
        (
            lambda r: (_renamed_then_deployed(r), r.state.set_cdc_probe_error("AccessDenied")),
            "stack name was changed",
        ),
        (
            lambda r: (_renamed_then_deployed(r), r.state.set_cdc_stack_phase("absent")),
            "stack name was changed",
        ),
    ],
)
def test_a_slot_the_app_cannot_prove_is_its_leftover_is_not_dropped(
    no_stack, change, why
) -> None:
    rig = no_stack
    change(rig)
    found = rig.found()
    assert why in found["refusal"] and found["sql"] == DROP_SQL
    rig.hooks.cdc_slot_on_reset(True)  # even so
    assert rig.jm.works == {}
    assert DROP_SQL in rig.events[0][2]


def _existing_stack(rig) -> None:
    rig.deployer.stack = SimpleNamespace(stack_status="CREATE_COMPLETE")


def _renamed_then_deployed(rig) -> None:
    """The stack name was changed after the Full Load. Deploy gave the stack that load's slot,
    and the probe has read it back."""
    rig.state.set_cdc_stack_name("dsql-cdc-renamed")
    rig.state.set_cdc_stack_phase("running", status="CREATE_COMPLETE")
    rig.state.set_cdc_deployed_slot_name(SLOT)


@pytest.mark.parametrize(
    "change",
    [
        _existing_stack,  # deleting that stack drops the slot
        _renamed_then_deployed,
        lambda r: setattr(r, "source", _Slot(None)),  # already gone
        # An unfinished delete's banner has the slot, and it survives Start over.
        lambda r: r.state.track_cdc_cleanup({"stack": STACK, "slot": True}, "old"),
    ],
)
def test_no_slot_is_offered_when_there_is_nothing_to_drop(no_stack, change) -> None:
    change(no_stack)
    assert no_stack.found() is None
    no_stack.hooks.cdc_slot_on_reset(False)
    assert no_stack.events == []


def test_another_sources_unfinished_clean_up_does_not_hide_the_slot(no_stack, monkeypatch) -> None:
    rig = no_stack
    _resolve(monkeypatch, {})
    earlier = {
        "stack": STACK,
        "captured": {**PG_PARAMS, "SourceDbHostname": NEW_HOST},
        "slot": True,
        "secret": True,
    }
    rig.state.track_cdc_cleanup(earlier, "old")
    assert rig.found()["refusal"] is None
    rig.hooks.cdc_slot_on_reset(True)
    (job,) = rig.jm.works
    rig.run(job, ("slot", True), ("secret", True))
    # Its drop is done, and the other source's slot is still named.
    text = _text(rig.hooks.cdc_teardown_banner())
    assert NEW_HOST in text and DROP_SQL in text


@pytest.mark.parametrize("engine", ["mysql", "full_load_only"])
def test_start_over_reads_nothing_more_without_a_slot(no_stack, monkeypatch, engine) -> None:
    rig = no_stack
    if engine == "mysql":
        rig.session.set_source(
            SourceConnectionConfig(
                source_type=SourceType.MYSQL, host="db", port=3306, username="u"
            ),
            None,
        )
    else:
        rig.watermark = rig.watermark.model_copy(update={"slot_name": None})
    rig.source = AssertionError("the source must not be read")
    assert rig.found() is None
    assert rig.deployer.reads == 0
    rig.hooks.cdc_slot_on_reset(True)
    assert rig.jm.works == {} and rig.events == []


def _dialog(found, *, tick=None, **kwargs):
    """The Start over dialog with ``found``; returns its texts and the answers it gave."""
    from dsql_migrator.ui.session import SessionConnectionState

    order: list = []
    texts, boxes = _confirm_dialog(
        (
            SessionConnectionState(),
            lambda: order.append("reset"),
            lambda _v: None,
            lambda: None,
            object(),
        ),
        {
            "leftover_slot": found,
            "on_reset_slot": lambda drop: order.append(("slot", drop)),
            **kwargs,
        },
        tick=tick,
    )
    return " ".join(texts), order, boxes


def _confirm_dialog(args, kwargs, *, tick=None):
    """Open the real dialog, change its checkbox to ``tick`` and confirm: its texts, boxes."""
    from tests.test_workflow import _DialogUi

    from dsql_migrator.ui.start_over import _open_start_over_dialog

    boxes: list = []

    class _Ui(_DialogUi):
        def checkbox(self, text="", *, value=False, on_change=None, **_k):
            self.texts.append(text)
            boxes.append((value, on_change))
            return self._El(self)

    ui = _Ui()
    _open_start_over_dialog(ui, *args, **kwargs)
    if tick is not None:
        boxes[0][1](SimpleNamespace(value=tick))
    ui.input_on_change(SimpleNamespace(value="RESET"))
    ui.reset_click()
    return [*ui.texts, *ui.notifications], boxes


FOUND = {"slot": SLOT, "publication": PUB, "sql": DROP_SQL, "refusal": None, "stack": STACK}


@pytest.mark.parametrize("tick, answer", [(None, True), (False, False)])
def test_the_dialog_drops_the_slot_only_with_the_operators_consent(tick, answer) -> None:
    text, order, boxes = _dialog(FOUND, tick=tick)
    assert SLOT in text and "holding WAL" in text
    assert boxes[0][0] is True
    assert order == [("slot", answer), "reset"]  # before the reset wipes the password


@pytest.mark.parametrize("tick, answer", [(None, True), (False, False)])
def test_the_sidebars_start_over_passes_the_slot_and_the_answer_on(
    monkeypatch, tick, answer
) -> None:
    import asyncio
    import sys

    from dsql_migrator.ui import workflow as wf
    from dsql_migrator.ui.session import SessionStore
    from tests.test_s3_bucket_owner import _NoPanel
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    page, order, dialogs = _Ui(), [], []
    monkeypatch.setitem(
        sys.modules,
        "nicegui",
        SimpleNamespace(ui=page, run=SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)),
    )
    monkeypatch.setattr(wf, "build_ai_panel", lambda *_a, **_k: _NoPanel())
    monkeypatch.setattr(
        wf,
        "_open_start_over_dialog",
        lambda _ui, *args, **kwargs: dialogs.append(_confirm_dialog(args, kwargs, tick=tick)),
    )
    wf.build_workflow_sidebar(
        SessionStore(),
        SESSION,
        app_title="t",
        version="v",
        connect_builder=lambda *_a: None,
        on_reset=lambda: order.append("reset"),
        cdc_probe=lambda: order.append("probe"),
        cdc_leftover_slot_getter=lambda: FOUND if order == ["probe"] else None,
        on_reset_slot=lambda drop: order.append(("slot", drop)),
    )
    (start_over,) = [
        el for el in page.els
        if el.kind == "item" and getattr(el.click, "__name__", "") == "_open_start_over"
    ]
    asyncio.run(start_over.click())
    assert len(dialogs) == 1
    assert order == ["probe", ("slot", answer), "reset"]


def test_the_dialog_gives_the_statements_when_the_app_cannot_drop_the_slot() -> None:
    text, order, boxes = _dialog(
        {**FOUND, "refusal": "this session does not hold the source password"}
    )
    assert "does not hold the source password" in text and DROP_SQL in text
    assert boxes == [] and order == [("slot", False), "reset"]


def test_the_dialog_says_nothing_without_a_slot() -> None:
    text, order, _boxes = _dialog(None)
    assert "slot" not in text and order == ["reset"]


def test_the_dialog_says_when_a_clean_up_it_was_asked_for_did_not_start(monkeypatch) -> None:
    # The reset goes on, and then nothing on screen names the stack or the slot.
    import dsql_migrator.ui.start_over as start_over

    logged: list = []
    monkeypatch.setattr(
        start_over,
        "log_activity",
        lambda _category, action, *, status, detail, exc: logged.append(
            (action, status.value, detail)
        ),
    )

    def _fail(*_answer):
        raise RuntimeError("no credentials")

    text, order, _boxes = _dialog(
        FOUND,
        cdc_deployed=True,
        cdc_stacks=[ListedCdcStack(STACK, "abc", "", ours=True)],
        on_reset_cdc=_fail,
        on_reset_slot=_fail,
    )
    assert order == ["reset"]
    assert "Start over could not stop CDC connectors: no credentials." in text
    assert f"{STACK} may still be running and billing" in text
    assert "Start over could not drop the replication slot: no credentials." in text
    assert text.count(DROP_SQL) == 1
    assert [(action, status) for action, status, _detail in logged] == [
        ("stop CDC connectors", "failure"),
        ("drop the replication slot", "failure"),
    ]
    assert STACK in logged[0][2] and DROP_SQL in logged[1][2]


# --- the migration type and the stacks of other sessions --------------------------------------


class _Labels:
    """Collects every text of a notice."""

    def __init__(self) -> None:
        self.texts: list[str] = []

    def label(self, text="", *_a, **_k):
        self.texts.append(str(text))
        return self

    def __getattr__(self, _name):
        return lambda *_a, **_k: self

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False


class _Page(_Labels):
    """:class:`_Labels` with a page's buttons and refreshable regions."""

    def button(self, text="", *_a, **_k):
        self.texts.append(f"button: {text}")
        return self

    def refreshable(self, fn):
        fn.refresh = lambda: None
        return fn


@pytest.mark.parametrize(
    "migration_type, slot, shown",
    [
        (MigrationType.FULL_LOAD_ONLY, SLOT, True),
        (MigrationType.FULL_LOAD_AND_CDC, SLOT, False),
        (MigrationType.FULL_LOAD_ONLY, None, False),
    ],
)
def test_full_load_only_names_the_slot_its_last_full_load_left(
    rig, migration_type, slot, shown
) -> None:
    import dsql_migrator.ui.data_migration as dm

    rig.state.migration_type = migration_type
    job = SimpleNamespace(watermark=SimpleNamespace(slot_name=slot, publication_name=PUB))
    ui = _Labels()
    dm._render_unused_cdc_slot(ui, rig.state, rig.session, job)
    assert bool(ui.texts) is shown
    if shown:
        assert DROP_SQL in " ".join(ui.texts) and "Start over" in " ".join(ui.texts)
        rig.state.cdc_dropped_slots.add(SLOT)
        again = _Labels()
        dm._render_unused_cdc_slot(again, rig.state, rig.session, job)
        assert again.texts == []


@pytest.mark.parametrize("dropped_on, shown", [(OLD_HOST, False), (NEW_HOST, True)])
def test_a_slot_dropped_on_another_source_does_not_hide_that_notice(
    rig, dropped_on, shown
) -> None:
    import dsql_migrator.ui.data_migration as dm

    rig.state.bind_session(rig.session)
    rig.state.migration_type = MigrationType.FULL_LOAD_ONLY
    rig.run(
        rig.start_delete(),
        ("captured", {**PG_PARAMS, "SourceDbHostname": dropped_on}),
        ("slot", True),
    )
    job = SimpleNamespace(watermark=SimpleNamespace(slot_name=SLOT, publication_name=PUB))
    ui = _Labels()
    dm._render_unused_cdc_slot(ui, rig.state, rig.session, job)
    assert bool(ui.texts) is shown


def test_the_data_migration_screen_shows_that_slot(monkeypatch) -> None:
    from dsql_migrator.core.models import StepStatus
    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g25_wire_r6b import _screen

    job = _loaded()
    job.watermark.slot_name, job.watermark.publication_name = SLOT, PUB
    screen = _screen(
        monkeypatch, SourceType.POSTGRES, job=job, status=StepStatus.DONE, stack="absent"
    )
    screen.content(lambda: None)
    assert DROP_SQL not in " ".join(screen.ui.texts)
    screen.state.migration_type = MigrationType.FULL_LOAD_ONLY
    screen.content(lambda: None)
    assert DROP_SQL in " ".join(screen.ui.texts)


def test_the_advice_for_another_sessions_stack_names_only_controls_that_exist(rig) -> None:
    """No Delete button on these screens targets a stack this session did not deploy."""
    import dsql_migrator.ui.data_migration as dm
    import dsql_migrator.ui.data_migration._cdc_ui as cdc_ui

    rig.state.set_cdc_stack_phase("absent", status=None)
    rig.state.set_cdc_other_stacks(
        [("dsql-cdc-failed", "DELETE_FAILED"), (OTHER, "UPDATE_COMPLETE")]
    )
    rig.state.cdc_other_stack_tables = {OTHER: ("public.other",)}
    rig.state.set_selection(TableSelection(selected_tables=["public.orders"]))
    plan, step = _Labels(), _Labels()
    dm._render_cdc_existing_infra_banner(plan, rig.state, lambda: None, job_manager=rig.jm)
    cdc_ui._render_cdc_adopt_or_deploy_choice(
        step, rig.state, rig.jm, lambda: None, rig.state.cdc_other_stacks
    )
    for ui in (plan, step):
        text = " ".join(ui.texts)
        assert "CloudFormation console" in text and "Retain resources" in text
        assert "different set of tables" in text and "Start over" in text
        assert "resets this session" in text and "replication slot" in text
        for gone in ("below, or delete", "delete it below", "from the CDC step"):
            assert gone not in text
