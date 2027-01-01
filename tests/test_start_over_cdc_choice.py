# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start over touches only the cdc-stacks the operator chose.

It listed every cdc-stack of the Region under one question, with "Remove connectors" already
chosen, and did the answer to ALL of them: starting one migration over stopped the CDC of
another. The stacks that write to the connected Aurora DSQL cluster are asked about; every
other one has a check box of its own, off. These tests go from the probe through the real
dialog to the jobs: a stack that was not chosen is never touched, by the teardown, by a retry
of a failed one, by the banner that follows them, or after a restart.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

import dsql_migrator.core.cdc_deployer as dep
import dsql_migrator.core.msk_connect_controller as msk_connect
from dsql_migrator.core.cdc import cdc_expected_connector_names
from dsql_migrator.core.cdc_stack_deployer import CdcStackDiscovery
from dsql_migrator.ui.data_migration import MigrationMode, _cdc_status
from dsql_migrator.ui.data_migration._cdc_state import CdcShown, cdc_shown_state
from dsql_migrator.ui.data_migration._cdc_status import ListedCdcStack, listed_cdc_stacks
from dsql_migrator.ui.start_over import _cdc_teardown_banner_copy, _open_start_over_dialog
from tests.test_cdc_shown_state import _card
from tests.test_rr_a1_cdc_teardown_paths import PW, REGION, STACK, USER
from tests.test_rr_as1_cdc_teardown_hooks import OTHER, SESSION, _hooks
from tests.test_workflow import _DialogUi

UNREAD = "dsql-cdc-unread"
ARN = f"arn:aws:dsql:{REGION}:111122223333:cluster/"


def _stack(cluster: str = "abc", host: str = "db.example.internal", **params):
    return CdcStackDiscovery(
        "UPDATE_COMPLETE",
        {
            "DsqlClusterArn": f"{ARN}{cluster}",
            "EngineType": "mysql",
            "SourceDbHostname": host,
            "SourceDbPort": "3306",
            **params,
        },
        True,
    )


class _Deployer:
    """The Region's stacks by name; an exception is a stack that cannot be read."""

    def __init__(self, stacks: dict) -> None:
        self.stacks = stacks
        self.reads: list[str] = []

    def describe_stack_or_none(self, name):
        self.reads.append(name)
        stack = self.stacks.get(name)
        if isinstance(stack, Exception):
            raise stack
        return stack

    def list_cdc_stacks(self):
        return [(name, "UPDATE_COMPLETE") for name in self.stacks]


class _Ui(_DialogUi):
    """The dialog's double, with the choice tiles and the check boxes to click."""

    def __init__(self) -> None:
        super().__init__()
        self.tiles: list = []
        self.boxes: dict = {}

    def card(self, *_a, **_k):
        el = self._El(self)
        el.on = lambda event, handler: self.tiles.append(handler) if event == "click" else None
        return el

    def checkbox(self, text="", *, value=False, on_change=None, **_k):
        self.texts.append(text)
        self.boxes[text] = (value, on_change)
        return self._El(self)


@pytest.fixture
def rig(monkeypatch):
    """The session of the ``abc`` cluster on ``STACK``, and the Region's stacks."""
    rig = _hooks(monkeypatch)
    rig.deployer = _Deployer(
        {STACK: _stack(), OTHER: _stack("xyz"), UNREAD: RuntimeError("denied")}
    )
    monkeypatch.setattr(dep, "build_cdc_stack_deployer", lambda *_a, **_k: rig.deployer)
    monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", _cdc_status._probe_cdc_stack_phase)
    return rig


def _start_over(rig, *, tile=None, tick=()):
    """Open Start over as the sidebar does, choose, and confirm. Returns the dialog."""
    from dsql_migrator.ui.data_migration._state import DataMigrationStore

    store = DataMigrationStore()
    store._states[SESSION] = rig.state
    rig.hooks.cdc_probe()
    ui = _Ui()
    _open_start_over_dialog(
        ui,
        rig.session,
        lambda: store.reset_in_place(SESSION),
        lambda _view: None,
        lambda: None,
        object(),
        cdc_deployed=rig.hooks.cdc_deployed(),
        on_reset_cdc=rig.hooks.cdc_teardown_on_reset,
        cdc_stacks=rig.hooks.cdc_stacks(),
    )
    if tile is not None:
        ui.tiles[("stop", "delete", "none").index(tile)]()
    for name in tick:
        _value, change = ui.boxes[f"Also delete {name}"]
        change(SimpleNamespace(value=True))
    ui.input_on_change(SimpleNamespace(value="RESET"))
    ui.reset_click()
    return ui


def _run_all(rig) -> None:
    for job_id in list(rig.jm.works):
        rig.jm.run(job_id)


def _touched(rig) -> list:
    return [
        (kind, kwargs["stack_name"]) for kind in ("stop", "delete") for kwargs in rig.calls[kind]
    ]


# --- which stacks are this session's --------------------------------------------------------


def test_the_target_cluster_decides_whose_stack_it_is() -> None:
    source = SimpleNamespace(label="MySQL db:3306")
    clusters = {"a": "abc", "b": "xyz", "c": ""}
    listed = listed_cdc_stacks(
        ["a", "b", "c", "d"], clusters=clusters, sources={"b": source, "d": None},
        cluster_id="ABC",
    )
    assert listed == [
        ListedCdcStack("a", "abc", "", True),
        ListedCdcStack("b", "xyz", "MySQL db:3306", False),
        ListedCdcStack("c", "", "", False),  # its parameters do not say
        ListedCdcStack("d", "", "", False),  # not read
    ]
    # No tested target: none is this session's, and "" is not a match for "not read".
    for cluster_id in (None, ""):
        assert not any(
            stack.ours
            for stack in listed_cdc_stacks(
                ["a", "c"], clusters=clusters, sources={}, cluster_id=cluster_id
            )
        )


def test_the_probe_reads_each_stack_once_and_says_whose_it_is(rig) -> None:
    rig.hooks.cdc_probe()
    assert sorted(rig.deployer.reads) == sorted([STACK, OTHER, UNREAD])
    assert [(s.name, s.cluster, s.ours) for s in rig.hooks.cdc_stacks()] == [
        (STACK, "abc", True), (OTHER, "xyz", False), (UNREAD, "", False),
    ]
    assert rig.hooks.cdc_stacks()[1].source == "MySQL db.example.internal:3306"


def test_without_a_tested_target_no_stack_is_this_sessions(rig) -> None:
    rig.session.set_target_verified(False)
    _start_over(rig)
    assert rig.jm.works == {}


@pytest.mark.parametrize("fails", ["the read of the stacks", "the whole probe"])
def test_an_earlier_answer_does_not_count_when_the_probe_fails(rig, monkeypatch, fails) -> None:
    rig.hooks.cdc_probe()
    assert rig.hooks.cdc_stacks()[0].ours

    def _fail(*_a, **_k):
        raise RuntimeError("expired token")

    if fails == "the whole probe":
        monkeypatch.setattr(_cdc_status, "_ensure_cdc_controller", _fail)
    else:
        monkeypatch.setattr(rig.deployer, "list_cdc_stacks", _fail)
    ui = _start_over(rig)
    assert rig.jm.works == {}
    assert f"Also delete {STACK}" in ui.boxes  # still listed: it exists


# --- the dialog -----------------------------------------------------------------------------


def test_only_this_migrations_cdc_is_stopped_by_default(rig) -> None:
    ui = _start_over(rig)
    _run_all(rig)
    assert _touched(rig) == [("stop", STACK)]
    text = " ".join(ui.texts)
    assert "There is CDC for this Aurora DSQL cluster" in text
    assert [value for value, _change in ui.boxes.values()] == [False, False]
    assert "From MySQL db.example.internal:3306 to Aurora DSQL cluster xyz" in ui.texts
    assert any("Could not be read" in line for line in ui.texts)
    assert "carries no owner" not in text


def test_the_tiles_name_this_migrations_stack_only(rig) -> None:
    ui = _start_over(rig, tile="none")
    assert rig.jm.works == {}
    assert f"Delete all CDC infrastructure ({STACK})" in ui.texts


@pytest.mark.parametrize(
    "tile, tick, expected",
    [
        ("delete", (), [("delete", STACK)]),
        ("stop", (OTHER,), [("stop", STACK), ("delete", OTHER)]),
        ("none", (OTHER,), [("delete", OTHER)]),
        ("delete", (OTHER, UNREAD), [("delete", STACK), ("delete", OTHER), ("delete", UNREAD)]),
    ],
)
def test_the_teardown_receives_exactly_the_chosen_stacks(rig, tile, tick, expected) -> None:
    _start_over(rig, tile=tile, tick=tick)
    _run_all(rig)
    assert _touched(rig) == expected


def test_cdc_is_left_untouched_when_no_stack_writes_to_this_cluster(rig) -> None:
    rig.deployer.stacks = {OTHER: _stack("xyz"), UNREAD: RuntimeError("denied")}
    ui = _start_over(rig)
    assert rig.jm.works == {}
    assert ui.tiles == []  # nothing of this cluster to choose for
    assert any(line.startswith("Leave CDC untouched") for line in ui.texts)


def test_the_dialog_does_not_deny_the_choice_it_offers(rig) -> None:
    # It said "does NOT delete any AWS resource" above a tile that deletes them.
    assert "It changes AWS resources only as you choose below" in " ".join(_start_over(rig).texts)
    rig.deployer.stacks = {}
    assert "It does not delete any AWS resource" in " ".join(_start_over(rig).texts)


def test_a_stack_with_this_sessions_name_can_be_another_migrations(rig) -> None:
    """Every copy of the app uses the same default stack name."""
    rig.deployer.stacks = {STACK: _stack("xyz")}
    _start_over(rig)
    assert rig.jm.works == {}


def test_another_migrations_stack_never_gets_this_sessions_password(rig) -> None:
    rig.deployer.stacks = {STACK: _stack("xyz")}  # the same stack name, another cluster
    rig.session.set_source_secret_id("prod/source")
    _start_over(rig, tick=(STACK,))
    _run_all(rig)
    (kwargs,) = rig.calls["delete"]
    assert kwargs["source_credentials"] is None and kwargs["source_identity"] is None
    # Nor does this session's own secret say anything about that stack's.
    assert kwargs["cleanup_source_secret"] is True


def test_the_sessions_own_stack_still_gets_its_password(rig) -> None:
    _start_over(rig, tile="delete")
    _run_all(rig)
    (kwargs,) = rig.calls["delete"]
    assert kwargs["source_credentials"] == (USER, PW)


def test_a_teardown_that_cannot_start_is_reported(rig) -> None:
    stacks = [ListedCdcStack(OTHER, "xyz", "", ours=False)]
    rig.session.target_config = None  # the Region went with it
    ui = _Ui()
    _open_start_over_dialog(
        ui, rig.session, lambda: None, lambda _v: None, lambda: None, object(),
        cdc_deployed=True, on_reset_cdc=rig.hooks.cdc_teardown_on_reset, cdc_stacks=stacks,
    )
    ui.boxes[f"Also delete {OTHER}"][1](SimpleNamespace(value=True))
    ui.input_on_change(SimpleNamespace(value="RESET"))
    ui.reset_click()
    text = " ".join(ui.notifications)
    assert "could not delete CDC infrastructure" in text and OTHER in text


def test_a_second_click_on_start_over_does_nothing(rig) -> None:
    """A double click: the second one found the session reset and said that CDC could not be
    stopped, while its stop ran."""
    ui = _start_over(rig)
    said = list(ui.notifications)
    rig.session.target_config = None  # as the app's own reset leaves it
    ui.reset_click()
    assert ui.notifications == said and len(rig.jm.works) == 1


def test_the_text_must_still_be_right_at_the_click(rig) -> None:
    ui = _Ui()
    _open_start_over_dialog(
        ui, rig.session, lambda: None, lambda _v: None, lambda: None, object(),
        cdc_deployed=False,
    )
    ui.reset_click()
    assert "Type RESET" in ui.notifications[0]
    ui.input_on_change(SimpleNamespace(value="RESET"))
    ui.reset_click()  # a refused click does not use up the button
    assert ui.notifications[-1].startswith("Session reset")


# --- afterwards: retry, banner, restart -----------------------------------------------------


@pytest.mark.parametrize("kind", ["stop", "delete"])
def test_what_start_over_does_is_said_after_a_reconnect(rig, kind) -> None:
    """The session is new and has no job of its own. CloudFormation has not begun, so both
    connectors still run."""
    _start_over(rig, tile=kind)
    (job,) = rig.jm.works
    rig.jm.status[job] = "RUNNING"
    state, both = rig.state, cdc_expected_connector_names(STACK)
    state.set_cdc_stack_name(STACK)
    state.set_cdc_stack_phase("running", status="UPDATE_COMPLETE")
    state.set_cdc_controller(object())
    state.set_cdc_connector_names(both)
    state.set_cdc_connector_running_names(both)
    state.note_cdc_tasks_read(both)
    shown = {"stop": CdcShown.STOPPING, "delete": CdcShown.DELETING}[kind]
    assert cdc_shown_state(state, rig.jm) is shown
    assert _card(state, rig.jm)[1] == {"stop": "Stopping…", "delete": "Deleting…"}[kind]
    state.set_cdc_stack_name(OTHER)  # another stack's teardown says nothing about this one
    assert cdc_shown_state(state, rig.jm) is not shown


@pytest.mark.parametrize("own_status", ["UPDATE_COMPLETE", "UPDATE_ROLLBACK_FAILED"])
def test_the_end_of_another_stacks_delete_says_nothing_about_the_kept_one(
    rig, monkeypatch, own_status
) -> None:
    kept = CdcStackDiscovery(
        own_status,
        {**_stack().current_parameters, "MskBootstrapServers": "", "DeploySink": "true"},
        own_status == "UPDATE_COMPLETE",
    )
    rig.deployer.stacks = {STACK: kept, OTHER: _stack("xyz")}
    _start_over(rig, tile="none", tick=(OTHER,))
    # The operator connected again: the page read the stack, took its tables, checked them.
    state = rig.state
    state.set_cdc_stack_name(STACK)
    monkeypatch.setattr(
        msk_connect, "build_msk_connect_controller",
        lambda *_a, **_k: SimpleNamespace(list_connectors_checked=lambda: (True, [])),
    )
    _cdc_status._discover_cdc_controller(state, rig.session)
    state.adopt_stack_selection(STACK, ["app.t"])
    state._prereq_reports[MigrationMode.CDC] = object()

    def _known() -> tuple:
        return (
            state.cdc_stack_phase, state.cdc_stack_phase_status,
            list(state.selection.selected_tables), list(state._prereq_reports),
            cdc_shown_state(state, rig.jm),
        )

    before = _known()
    assert before[2:4] == (["app.t"], [MigrationMode.CDC])
    del rig.deployer.stacks[OTHER]  # it is gone; its job still works on what it left
    rig.jm.status[state.cdc_teardown_job_id] = "RUNNING"
    assert rig.hooks.cdc_teardown_banner()["stack"] == OTHER
    assert _known() == before
    _run_all(rig)
    assert rig.hooks.cdc_teardown_banner() is None  # and not "failed", as the kept one is
    assert rig.hooks.cdc_teardown_done() == {"kind": "delete", "stacks": [OTHER]}
    assert _known() == before


def test_a_retry_and_the_banner_touch_only_what_was_chosen(rig) -> None:
    _start_over(rig)
    (job,) = rig.jm.works
    rig.jm.status[job] = "FAILED"
    assert rig.hooks.cdc_teardown_banner()["stack"] == STACK
    rig.hooks.cdc_teardown_retry()
    rig.jm.run(list(rig.jm.works)[-1])
    assert rig.hooks.cdc_teardown_banner() is None
    assert _touched(rig) == [("stop", STACK)]
    assert rig.hooks.cdc_teardown_done() == {"kind": "stop", "stacks": [STACK]}


def test_each_stack_is_retried_with_what_was_asked_for_it(rig) -> None:
    """A stop and a delete in one Start over: a retry must not delete the stack that was
    only to be stopped, nor leave the other one billing."""
    _start_over(rig, tick=(OTHER,))
    first, second = rig.jm.works
    rig.jm.status[first] = rig.jm.status[second] = "FAILED"
    info = rig.hooks.cdc_teardown_banner()
    assert (info["state"], info["kind"], info["stack"]) == ("failed", "stop", STACK)
    rig.hooks.cdc_teardown_retry()
    rig.jm.run(list(rig.jm.works)[-1])
    assert _touched(rig) == [("stop", STACK)]

    info = rig.hooks.cdc_teardown_banner()
    assert (info["state"], info["kind"], info["stack"]) == ("failed", "delete", OTHER)
    rig.hooks.cdc_teardown_retry()
    rig.jm.run(list(rig.jm.works)[-1])
    assert _touched(rig) == [("stop", STACK), ("delete", OTHER)]

    # The result names each stack with what happened to it.
    assert rig.hooks.cdc_teardown_banner() is None
    done = rig.hooks.cdc_teardown_done()
    assert done == {"kind": "delete", "stacks": [OTHER], "stopped": [STACK]}
    body = _cdc_teardown_banner_copy({**done, "state": "done"})[2]
    assert f"({OTHER}) finished" in body
    assert f"connectors on {STACK} are removed" in body
    # Start CDC on the stopped stack since: its connectors are back.
    rig.state.set_cdc_stack_name(STACK)
    rig.state.set_cdc_deploy_job_id("job-start", kind="start")
    assert rig.hooks.cdc_teardown_done() == {
        "kind": "delete", "stacks": [OTHER], "stopped": [],
    }


def test_the_toast_reports_the_stop_while_another_stack_is_still_deleted(
    rig, monkeypatch
) -> None:
    """The delete keeps a record of what it has to clean up until it ends; the stop is
    done long before that and leaves nothing."""
    import nicegui

    toasts: list = []
    timers: list = []
    monkeypatch.setattr(nicegui.ui, "notify", lambda text, **_k: toasts.append(text), raising=False)
    monkeypatch.setattr(
        nicegui.ui,
        "timer",
        lambda _s, poll, **_k: timers.append(poll) or SimpleNamespace(active=True),
        raising=False,
    )
    _start_over(rig, tick=(OTHER,))
    assert "Removing the CDC connectors" in toasts[0] and "Deleting CDC infra" in toasts[0]
    stop_job = next(iter(rig.jm.works))
    rig.jm.run(stop_job)
    timers[0]()
    assert toasts[-1] == "CDC connectors removed — you can start a new migration."


def test_after_a_restart_only_the_chosen_stack_is_finished(rig) -> None:
    from dsql_migrator.ui.data_migration._cdc_teardown import build_cdc_teardown_hooks
    from dsql_migrator.ui.data_migration._state import DataMigrationState, DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.session_persistence import (
        apply_session_snapshot,
        capture_session_snapshot,
    )

    _start_over(rig, tile="delete")
    evaluation = EvaluationStore().get_or_create(SESSION)
    conversion = SchemaConversionStore().get_or_create(SESSION)
    snapshot = capture_session_snapshot(SESSION, rig.session, evaluation, conversion, rig.state)
    restored, sessions = DataMigrationState(), SessionStore()
    apply_session_snapshot(
        snapshot, sessions.get_or_create(SESSION), evaluation, conversion, restored
    )
    migrations = DataMigrationStore()
    migrations._states[SESSION] = restored
    # The process ended while the delete ran: its job is lost.
    rig.jm.works.clear()
    rig.jm.status.clear()
    hooks = build_cdc_teardown_hooks(
        session_id=SESSION, session_store=sessions, data_migration_store=migrations,
        job_manager=rig.jm,
    )
    info = hooks.cdc_teardown_banner()
    assert (info["state"], info["stack"]) == ("unfinished", STACK)
    hooks.cdc_teardown_retry()
    _run_all(rig)
    assert _touched(rig) == [("delete", STACK)]
    assert restored.cdc_cleanup_records.keys() <= {STACK}
