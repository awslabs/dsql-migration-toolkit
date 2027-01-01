# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stop, Delete, Start over and Retry cleanup act on a cdc-stack by its name.

Every copy of the app uses the same default name. So the stack that the page read can be
deleted, and its name taken by another migration, before the operator clicks. The job looks at
the stack once more and refuses one that writes to another Aurora DSQL cluster than the one the
operator saw. These tests run the real jobs on a CloudFormation double: no AWS, no source, no
Aurora DSQL.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

import dsql_migrator.core.cdc_deployer as deployer
from dsql_migrator.core.cdc_deployer import CdcDeployError, CdcStackDiscovery
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.data_migration._cdc_teardown import build_cdc_teardown_hooks
from dsql_migrator.ui.data_migration._state import DataMigrationStore
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.start_over import (
    _cdc_teardown_banner_copy,
    _render_cdc_teardown_banner,
)
from tests.test_cdc_cleanup_banner import _Page
from tests.test_cdc_stack_of_another_cluster import (
    MINE,
    STACK,
    THEIRS,
    _arn,
    _ClickUi,
    _connect,
    _endpoint,
    _found,
    _running,
)
from tests.test_rr_as1_cdc_teardown_hooks import _fake_nicegui
from tests.test_start_over_cdc_choice import OTHER, UNREAD, _run_all, _stack, _start_over
from tests.test_start_over_cdc_choice import rig  # noqa: F401 - a fixture

SESSION = "teardown-session"
CLICKS = {"stop": _cdc_ui._start_cdc_stop, "delete": _cdc_ui._start_cdc_delete}
REFUSED = (
    f"cdc-stack '{STACK}' belongs to another migration: it writes to the Aurora DSQL cluster "
    f"{THEIRS}. Nothing was "
)


class _Account:
    """CloudFormation with one stack: what was asked to change it, and refused here."""

    def __init__(self) -> None:
        self.changed: list = []
        self.now(_running(MINE))

    def now(self, params, status="UPDATE_COMPLETE") -> None:
        self.stack = None if params is None else CdcStackDiscovery(status, params, True)

    def describe_stack_or_none(self, _name):
        return self.stack

    def stack_status(self, _name):
        return self.stack.stack_status if self.stack else None

    def discover_stack(self, _name):
        if self.stack is None:
            raise CdcDeployError("not found")
        if self.stack.stack_status == "UPDATE_ROLLBACK_FAILED":
            self.changed.append("continue the rollback")  # as the real one recovers it
        return self.stack

    def submit_update(self, _name, _params):
        self.changed.append("stop")
        raise CdcDeployError("denied")

    def delete_stack(self, _name):
        self.changed.append("delete")
        raise CdcDeployError("denied")


@pytest.fixture
def page(monkeypatch):
    """A session connected to MINE whose page has just read its own running stack."""
    state, session = _found(monkeypatch, MINE)
    account, jobs = _Account(), JobManager()
    monkeypatch.setattr(deployer, "build_cdc_stack_deployer", lambda *_a, **_k: account)
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *_a, **_k: None)
    _fake_nicegui(monkeypatch)
    migrations, sessions = DataMigrationStore(), SessionStore()
    migrations._states[SESSION], sessions._states[SESSION] = state, session
    hooks = build_cdc_teardown_hooks(
        session_id=SESSION, session_store=sessions, data_migration_store=migrations,
        job_manager=jobs,
    )

    def _click(kind) -> "str | None":
        """Click, wait for the job and return its error."""
        CLICKS[kind](_ClickUi(), state, jobs, lambda: None, session=session)
        return _ended(state.cdc_deploy_job_id)

    def _ended(job_id) -> "str | None":
        assert jobs.wait(job_id, 10)
        error = jobs.get_error(job_id)
        return error and error.removeprefix("CdcDeployError: ")

    return SimpleNamespace(
        state=state, session=session, account=account, jobs=jobs, hooks=hooks, click=_click,
        ended=_ended,
    )


@pytest.mark.parametrize("kind, status", [
    ("stop", "UPDATE_COMPLETE"),
    ("stop", "UPDATE_ROLLBACK_FAILED"),
    ("delete", "UPDATE_COMPLETE"),
    ("delete", "ROLLBACK_COMPLETE"),
    ("delete", "DELETE_FAILED"),
])
def test_a_stack_that_took_the_name_since_is_not_touched(page, kind, status) -> None:
    page.account.now(_running(THEIRS), status)
    error = page.click(kind)
    assert error.startswith(REFUSED) and page.account.changed == []
    # Its slot and its secret are the other migration's: nothing is offered for clean-up.
    record = page.state.cdc_cleanup_records.get(STACK) or {}
    assert not record.get("slot") and not record.get("secret")


@pytest.mark.parametrize("kind, status", [
    ("stop", "UPDATE_COMPLETE"),
    ("delete", "UPDATE_COMPLETE"),
    ("delete", "ROLLBACK_COMPLETE"),
    ("delete", "DELETE_FAILED"),
])
@pytest.mark.parametrize("arn, endpoint", [
    (_arn(MINE), _endpoint(MINE)),
    (_arn(MINE, sep=":"), _endpoint(MINE)),
    (_arn(MINE).upper(), _endpoint(MINE)),
    (_arn(MINE), _endpoint(MINE).upper()),
    (_arn(MINE), f"{MINE}.dsql-fnh4.us-east-1.on.aws"),
    # Not known: as before. A linked cluster has another id in the other Region.
    ("", _endpoint(MINE)),
    (_arn(MINE), "db.example.com"),
    (_arn(THEIRS, region="us-east-2"), _endpoint(MINE)),
])
def test_this_sessions_stack_is_never_locked_out(page, kind, status, arn, endpoint) -> None:
    _connect(page.session, endpoint)
    page.account.now({**_running(MINE), "DsqlClusterArn": arn}, status)
    assert page.click(kind) == "denied" and page.account.changed == [kind]


def test_a_stack_that_is_gone_is_deleted(page) -> None:
    page.session.set_source_secret_id("the-operators-own")  # so there is no secret to delete
    page.account.now(None)
    assert page.click("delete") is None and page.account.changed == []


@pytest.mark.parametrize("kind", ["stop", "delete"])
def test_retry_cleanup_looks_at_the_stack_again(page, kind) -> None:
    assert page.click(kind) == "denied"
    page.account.now(_running(THEIRS))
    page.hooks.cdc_teardown_retry()
    assert page.ended(page.state.cdc_teardown_job_id).startswith(REFUSED)
    # And so does the next one.
    page.hooks.cdc_teardown_retry()
    assert page.ended(page.state.cdc_teardown_job_id).startswith(REFUSED)
    assert page.account.changed == [kind]


@pytest.mark.parametrize("kind, header", [
    ("stop", "The CDC connectors were not removed"),
    ("delete", "The CDC infrastructure was not deleted"),
])
def test_the_banner_of_a_refusal_offers_neither_a_retry_nor_the_console(
    page, kind, header
) -> None:
    page.account.now(_running(THEIRS))
    error = page.click(kind)
    info = page.hooks.cdc_teardown_banner()
    assert _cdc_teardown_banner_copy(info) == ("warning", header, error)
    ui = _Page()
    _render_cdc_teardown_banner(
        ui, lambda: info, on_retry=lambda: None, on_dismiss=page.hooks.cdc_teardown_dismiss
    )
    assert "button: Dismiss" in ui.texts and "button: Retry cleanup" not in ui.texts
    page.hooks.cdc_teardown_dismiss()
    assert page.hooks.cdc_teardown_banner() is None

    # One that failed on this session's own stack keeps its Retry cleanup.
    page.account.now(_running(MINE))
    page.click(kind)
    assert "Retry the cleanup" in _cdc_teardown_banner_copy(page.hooks.cdc_teardown_banner())[2]


@pytest.mark.parametrize("cluster, advice", [(THEIRS, False), (MINE, True)])
def test_the_cdc_step_gives_no_advice_to_delete_that_stack(
    monkeypatch, page, cluster, advice
) -> None:
    page.account.now(_running(cluster))
    error = page.click("delete")
    notices: list = []
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda _ui, **kw: notices.append(kw))
    monkeypatch.setattr(_cdc_ui, "_render_deploy_stages", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_render_deploy_log", lambda *_a, **_k: None)
    _cdc_ui._render_cdc_deploy_live(_Page(), page.state, page.jobs, lambda: None)
    (notice,) = notices
    assert error in notice["body"]
    assert ("CloudFormation console" in notice["body"]) is advice


def test_finish_cleanup_after_a_restart_does_not_delete_another_migrations_stack(page) -> None:
    # The delete had begun when the app restarted. Only its saved record is left.
    page.click("delete")
    record = json.loads(json.dumps(page.state.cdc_cleanup_records[STACK]))
    record.update(submitted=True, secret=True)
    page.state.clear_cdc_teardown()
    page.state.cdc_cleanup_records[STACK] = record
    page.account.changed.clear()
    page.account.now(_running(THEIRS), "DELETE_FAILED")  # its own delete has failed
    page.hooks.cdc_teardown_retry()
    assert page.ended(record["job_id"]).startswith(REFUSED) and page.account.changed == []
    # Nor does the notice say how to delete that stack.
    assert page.hooks.cdc_teardown_banner() is None
    done = {**page.hooks.cdc_teardown_done(), "state": "done"}
    assert _cdc_teardown_banner_copy(done) == (
        "info", "There is no CDC cleanup to finish",
        f"The cdc-stack {STACK} belongs to another migration now, so nothing was changed.",
    )

    record.update(secret=True, in_use=False)
    page.state.cdc_cleanup_records[STACK] = record
    page.account.now(_running(MINE), "DELETE_FAILED")
    page.hooks.cdc_teardown_retry()
    page.ended(record["job_id"])
    assert page.account.changed == ["delete"]


@pytest.mark.parametrize("seen, now, error, changed", [
    (MINE, THEIRS, REFUSED, []),
    (THEIRS, THEIRS, "denied", ["delete"]),  # the operator ticked another migration's stack
    (MINE.upper(), MINE, "denied", ["delete"]),
    ("", THEIRS, "denied", ["delete"]),  # the list did not say whose it is
])
def test_start_over_deletes_the_stack_it_listed(page, seen, now, error, changed) -> None:
    page.account.now(_running(now))
    page.hooks.cdc_teardown_on_reset({STACK: "delete"}, {STACK: seen})
    assert page.ended(page.state.cdc_teardown_job_id).startswith(error)
    assert page.account.changed == changed


def test_start_over_gives_each_job_the_cluster_its_list_showed(rig) -> None:  # noqa: F811
    own, listed = rig.state.cdc_stack_name, rig.hooks.cdc_stacks

    def _listed_then_read_again():
        stacks = listed()
        # Another migration takes both names, and the page reads them, with the dialog open.
        rig.state.set_cdc_stack_clusters({own: "new", OTHER: "new"})
        return stacks

    rig.hooks = rig.hooks._replace(cdc_stacks=_listed_then_read_again)
    _start_over(rig, tile="delete", tick=[OTHER, UNREAD])
    _run_all(rig)
    assert {call["stack_name"]: call["cluster"] for call in rig.calls["delete"]} == {
        own: "abc", OTHER: "xyz", UNREAD: None,
    }
