# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Two browser sessions of one app never write to the same target table at the same time.

A session knew only its own Full Load, so a second browser could start a load over the tables
the first one was filling, or drop and re-create them in Schema Conversion. Every load and every
confirmed REPLACE now name their target tables to the job manager that all sessions share, which
refuses a second job over any of them while the first one runs. Other tables, and another
cluster, stay free.

The real screens over one real job manager: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
import functools
import re
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.job_manager import JobManager, TargetInUseError
from dsql_migrator.core.models import (
    SourceType,
    StepStatus,
    TableSelection,
    TargetConnectionConfig,
)
from dsql_migrator.ui import data_migration as dm
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration import _live_loads as live
from dsql_migrator.ui.data_migration._state import DataMigrationState
from dsql_migrator.ui.schema_conversion_apply import ApplyMode
from dsql_migrator.ui.workflow import WorkflowStep, get_status, with_status

import tests.test_g25_wire_r6b as wire
import tests.test_v596_replace_trigger_disclosure as replace_screen
from tests.test_g12_table_set_after_load import _c, _job, _loaded, _reload_screen, _retry_route
from tests.test_g25_fl_r6 import _click

FLO = MigrationType.FULL_LOAD_ONLY
BUSY = "Another browser session is loading these tables now"
WAIT = "Wait until that load ends, or choose Stop Full Load in that browser. Then try again."


@pytest.fixture
def jobs():
    manager = JobManager(stall_timeout_seconds=None)
    manager.release = threading.Event()
    yield manager
    manager.release.set()


def _session(monkeypatch, jobs, *, job=None, status=StepStatus.NOT_STARTED, endpoint=None,
             selected=None):
    """One browser session's Data Migration screen; its load runs until ``jobs.release``."""
    s = wire._screen(monkeypatch, SourceType.MYSQL, jobs=jobs, stack="absent", status=status)
    s.session.set_migration_type(FLO)
    if job is not None:
        s.state.job_id = jobs.submit(lambda handle: handle.update(lambda live_job: (
            setattr(live_job, "chunks", job.chunks), setattr(live_job, "watermark", job.watermark)
        )))
        jobs.wait(s.state.job_id, timeout=5)
    if endpoint is not None:
        s.session.set_target(TargetConnectionConfig(cluster_endpoint=endpoint, region="us-east-1"))
        s.session.set_target_verified(True)
    if selected is not None:
        s.state.set_selection(TableSelection(selected_tables=list(selected)))
    monkeypatch.setattr(dm, "run_full_load", lambda *_a, **_k: jobs.release.wait(20))
    monkeypatch.setattr(dm, "run_full_load_retry", lambda *_a, **_k: jobs.release.wait(20))
    return s


def _dialog(monkeypatch, s):
    s.header_run()
    return wire._open_header_dialog(monkeypatch, s)


def _start(monkeypatch, s) -> str:
    wire._confirm_dialog(_dialog(monkeypatch, s))
    return s.state.job_id


def _text(ui) -> str:
    return "\n".join(ui.texts)


def _load_elsewhere(jobs, *tables, target="c", **kwargs):
    """A load another session of the app runs until ``jobs.release``."""
    session = SimpleNamespace(target_config=SimpleNamespace(
        cluster_endpoint=f"{target}.dsql.us-east-1.on.aws"))
    return jobs.submit(lambda _h: jobs.release.wait(20),
                       writes=live.target_writes(session, tables, **kwargs))


# ---------------------------------------------------------------------------
# Full Load: the dialog, the confirm, a retry, a reload
# ---------------------------------------------------------------------------


def test_a_second_session_cannot_start_a_load_of_the_same_tables(monkeypatch, jobs) -> None:
    # FAILS WITHOUT THE FIX: the second session's load ran beside the first one.
    first = _session(monkeypatch, jobs)
    running = _start(monkeypatch, first)
    second = _session(monkeypatch, jobs)
    dialog = _dialog(monkeypatch, second)
    text = _text(dialog)
    assert dialog.opened == 1 and BUSY in text
    assert re.search(
        r"Another browser session has been loading these tables since \d\d:\d\d UTC: "
        r"app\.a, app\.b\. " + re.escape(WAIT), text)
    assert dialog.start().enabled is False
    # The screen's own start refuses it as well, whatever button led there.
    wire._step_callbacks(monkeypatch, second)["start_full_load"]()
    assert second.state.job_id is None
    assert get_status(second.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.NOT_STARTED
    assert WAIT in wire._toasts(second.ui)[-1]
    # Once the first load ended, the same start goes through.
    jobs.release.set()
    jobs.wait(running, timeout=5)
    assert BUSY not in _text(_dialog(monkeypatch, second))
    assert _start(monkeypatch, second) not in (None, running)


def test_of_two_open_dialogs_only_the_first_confirm_starts_a_load(monkeypatch, jobs) -> None:
    # FAILS WITHOUT THE FIX: both dialogs opened before any load ran, and both started one.
    first, second = _session(monkeypatch, jobs), _session(monkeypatch, jobs)
    one, two = _dialog(monkeypatch, first), _dialog(monkeypatch, second)
    assert BUSY not in _text(one) + _text(two)
    second.state.before_load = before = object()
    wire._confirm_dialog(one)
    wire._confirm_dialog(two)
    assert first.state.job_id is not None and second.state.job_id is None
    assert second.state.before_load is before
    assert get_status(second.session.workflow, WorkflowStep.FULL_LOAD) is StepStatus.NOT_STARTED
    assert "has been loading these tables" in wire._toasts(second.ui)[-1]
    assert len(jobs.list_jobs()) == 1


@pytest.mark.parametrize("other", [
    pytest.param({"endpoint": "d.dsql.us-east-1.on.aws"}, id="another cluster"),
    pytest.param({"selected": ["app.a"]}, id="other tables"),
])
def test_a_load_that_shares_no_table_starts_beside_it(monkeypatch, jobs, other) -> None:
    _load_elsewhere(jobs, "app.b")
    s = _session(monkeypatch, jobs, **other)
    assert BUSY not in _text(_dialog(monkeypatch, s))
    assert _start(monkeypatch, s) is not None


def test_a_retry_waits_only_for_the_ticked_tables_another_load_writes(monkeypatch, jobs) -> None:
    record = _job("FAILED", [_c("app.a", status="FAILED"), _c("app.b", status="FAILED")],
                  counts={"app.a": 1, "app.b": 1})
    s = _session(monkeypatch, jobs, job=record, status=StepStatus.FAILED)
    _load_elsewhere(jobs, "app.b")
    dialog = wire._open_header_dialog(monkeypatch, s)
    _click(dialog, "Retry unfinished tables")
    assert "1 of these tables since" in _text(dialog) and "UTC: app.b. Wait" in _text(dialog)
    start = dialog.start()
    assert start.enabled is False
    names = [t for t in dialog.texts if t in wire.NAMES][-2:]
    dict(zip(names, dialog.checkbox_handlers[-2:]))["app.b"](SimpleNamespace(value=False))
    assert start.enabled is True
    before = s.state.job_id
    wire._confirm_dialog(dialog)
    assert s.state.job_id != before
    assert [sorted(r.writes.tables) for r in jobs.running_writes("c")] == [["app.b"], ["app.a"]]


@pytest.mark.parametrize("callback,args", [
    ("reload_table", ("app.a",)), ("retry_tables", (["app.a", "app.b"],)),
    ("retry_failed_load", ()),
])
def test_every_scoped_reload_asks_again_when_it_starts(monkeypatch, jobs, callback, args) -> None:
    # FAILS WITHOUT THE FIX: the retry engine started over the table the other load fills.
    record = _job("FAILED", [_c("app.a", status="FAILED"), _c("app.b", status="FAILED")],
                  counts={"app.a": 1, "app.b": 1})
    s = _session(monkeypatch, jobs, job=record, status=StepStatus.FAILED)
    _load_elsewhere(jobs, "app.a")
    before = s.state.job_id
    wire._step_callbacks(monkeypatch, s)[callback](*args)
    assert s.state.job_id == before and len(jobs.running_writes("c")) == 1
    assert "Another browser session has been loading" in wire._toasts(s.ui)[-1]


def test_change_and_reload_saves_no_rule_while_another_load_writes_the_table(
    monkeypatch, jobs
) -> None:
    from dsql_migrator.ui.data_migration._exclusion_dialog import open_exclusion_dialog
    from tests.test_exclusion_dialog import _Ui

    # FAILS WITHOUT THE FIX: the rules were saved, and the reload was then refused.
    s = _reload_screen(monkeypatch, mtype=FLO, rules="exclude app.b.note", rule_excluded=(),
                       stored=[("app.b", "note")])
    monkeypatch.setattr(s.ctx.job_manager, "running_writes", jobs.running_writes, raising=False)
    _load_elsewhere(jobs, "app.b")
    popup = _Ui()
    open_exclusion_dialog(popup, s.ctx, mode="change_and_reload")
    popup.type_text("")
    before = s.state.exclusion_rules_text(), s.state.lob_exclusions()
    popup.click("Drop & reload app.b")
    assert (s.state.exclusion_rules_text(), s.state.lob_exclusions()) == before
    assert s.calls == [] and popup.closed == 0
    assert popup.notified[-1].startswith(
        "Nothing was saved. Another browser session has been loading this table since")


# ---------------------------------------------------------------------------
# Schema Conversion: every REPLACE
# ---------------------------------------------------------------------------


def _replace(monkeypatch, jobs, *, mode=ApplyMode.REPLACE, own_job_id=None, **kwargs):
    state = DataMigrationState()
    state.migration_type, state.job_id = FLO, own_job_id
    monkeypatch.setattr(sc, "build_schema_conversion_screen", functools.partial(
        sc.build_schema_conversion_screen, data_migration_state=lambda: state))
    monkeypatch.setattr(replace_screen, "_Jobs", lambda: jobs)
    return replace_screen._screen(monkeypatch, mode=mode, **kwargs)


def _apply_all(s):
    s.runner()
    s.ui.run_timers()


def _one_object(s):
    asyncio.run(s.apply_object("shop.items"))


@pytest.mark.parametrize("go", [_apply_all, _one_object])
def test_a_replace_of_a_table_another_session_loads_is_refused(monkeypatch, jobs, go) -> None:
    # FAILS WITHOUT THE FIX: the confirmation opened, and its confirm dropped the table the
    # running load was filling.
    _load_elsewhere(jobs, "shop.items")
    s = _replace(monkeypatch, jobs)
    go(s)
    texts = "\n".join(replace_screen._dialog_texts(s.ui))
    assert "Replace is blocked" in texts and BUSY in texts and "shop.items. " + WAIT in texts
    assert "Confirm replace" not in [b.text for b in s.ui.buttons]
    assert s.applier.calls == [] and len(jobs.list_jobs()) == 1


def test_the_choice_for_one_existing_object_only_offers_skip(monkeypatch, jobs) -> None:
    disabled: list = []
    monkeypatch.setattr(
        replace_screen._Ui._El, "disable",
        lambda self: disabled.append(getattr(self, "text", None)) or self, raising=False,
    )
    _load_elsewhere(jobs, "shop.items")
    s = _replace(monkeypatch, jobs, mode=ApplyMode.SKIP_IF_EXISTS)
    _one_object(s)
    texts = "\n".join(replace_screen._dialog_texts(s.ui))
    assert "already exists on the target" in texts and BUSY in texts
    assert disabled == ["Replace"]


@pytest.mark.parametrize("go", [_apply_all, _one_object])
def test_a_load_that_started_while_the_confirmation_was_open_stops_the_replace(
    monkeypatch, jobs, go
) -> None:
    replaced: list = []
    s = _replace(monkeypatch, jobs, on_replaced=replaced.append)
    step = WorkflowStep.SCHEMA_CONVERSION
    s.session.set_workflow(with_status(s.session.workflow, step, StepStatus.DONE))
    s.session.set_schema_conversion_skipped(True)
    go(s)
    _load_elsewhere(jobs, "shop.items")
    s.ui.click("Confirm replace")
    assert s.applier.calls == [] and len(jobs.list_jobs()) == 1
    assert get_status(s.session.workflow, step) is StepStatus.DONE
    assert replaced == [] and s.session.schema_conversion_skipped
    said = "\n".join([*s.ui.texts, *(text for text, _kw in s.ui.notified)])
    assert "Another browser session has been loading" in said


def test_a_replace_that_lost_the_tables_at_the_last_moment_changes_nothing(
    monkeypatch, jobs
) -> None:
    from dsql_migrator.ui.schema_conversion_apply import ObjectApplyResult, ObjectApplyStatus

    s = _replace(monkeypatch, jobs)
    step = WorkflowStep.SCHEMA_CONVERSION
    results = [ObjectApplyResult(object_name="shop.items", status=ObjectApplyStatus.CREATED)]
    s.conv_state.set_apply_results(results)
    s.session.set_workflow(with_status(s.session.workflow, step, StepStatus.DONE))
    s.session.set_schema_conversion_skipped(True)
    _apply_all(s)
    started = s.conv_state.start_apply

    def _late(total):
        started(total)
        _load_elsewhere(jobs, "shop.items")

    monkeypatch.setattr(s.conv_state, "start_apply", _late)
    s.ui.click("Confirm replace")
    assert len(jobs.list_jobs()) == 1 and s.conv_state.job_id is None
    assert get_status(s.session.workflow, step) is StepStatus.DONE
    assert s.session.schema_conversion_skipped and s.conv_state.apply_results == results
    assert "Nothing was dropped. Another browser session" in s.ui.notified[-1][0]


@pytest.mark.parametrize("go", [_apply_all, _one_object])
def test_a_running_replace_holds_its_tables_against_a_load(monkeypatch, jobs, go) -> None:
    # FAILS WITHOUT THE FIX for one object: a load confirmed while its table was dropped and
    # re-created started, and the rows it had written went with the old table.
    s = _replace(monkeypatch, jobs)
    asked, done = [], threading.Event()

    def _dropping(*_a, **_k):
        with pytest.raises(TargetInUseError):
            _load_elsewhere(jobs, "shop.items")
        asked.append(live.tables_in_use(
            jobs, s.session, ["shop.items", "shop.other"], own_job_id=None))
        done.set()
        return []

    monkeypatch.setattr(sc, "run_schema_apply", _dropping)
    go(s)
    s.ui.click("Confirm replace")
    assert done.wait(5)
    assert asked[0].header == "Schema Conversion is replacing these tables now"
    assert "dropping and re-creating 1 of these tables since" in asked[0].text
    for job in jobs.list_jobs():
        jobs.wait(job.job_id, timeout=5)
    _load_elsewhere(jobs, "shop.items")  # free again


@pytest.mark.parametrize("go", [_apply_all, _one_object])
@pytest.mark.parametrize("refused", [False, True])
def test_every_session_knows_which_tables_a_replace_emptied(
    monkeypatch, jobs, go, refused
) -> None:
    s = _replace(monkeypatch, jobs)
    real = s.applier.apply_object

    def _apply(name, *rest):
        if refused and name == "shop.items":
            raise RuntimeError("cannot drop table because other objects depend on it")
        return real(name, *rest)

    monkeypatch.setattr(s.applier, "apply_object", _apply)
    go(s)
    s.ui.click("Confirm replace")
    for job in jobs.list_jobs():
        jobs.wait(job.job_id, timeout=5)
    other = SimpleNamespace(target_config=s.session.target_config)
    found = live.last_rewrites(jobs, other, ["shop.orders", "shop.items"])
    assert set(found) == ({"shop.orders"} if go is _apply_all else set()) | (
        set() if refused else {"shop.items"})
    assert not any(rewrite.loaded for rewrite in found.values())


def test_a_second_confirm_leaves_the_running_replace_and_its_progress_alone(
    monkeypatch, jobs
) -> None:
    """The same dialog can be open in two tabs of one session."""
    s = _replace(monkeypatch, jobs)
    monkeypatch.setattr(sc, "run_schema_apply", lambda *_a, **_k: jobs.release.wait(20) and [])
    _apply_all(s)
    s.ui.click("Confirm replace")
    running, total = s.conv_state.job_id, s.conv_state.apply_total
    s.conv_state.record_apply_progress(SimpleNamespace(object_name="shop.orders"))
    s.ui.click("Confirm replace")
    assert s.conv_state.job_id == running and len(jobs.list_jobs()) == 1
    assert (s.conv_state.apply_done, s.conv_state.apply_total) == (1, total)
    assert get_status(
        s.session.workflow, WorkflowStep.SCHEMA_CONVERSION) is StepStatus.IN_PROGRESS


def test_skip_existing_is_never_refused(monkeypatch, jobs) -> None:
    _load_elsewhere(jobs, "shop.items")
    s = _replace(monkeypatch, jobs, mode=ApplyMode.SKIP_IF_EXISTS)
    s.runner()
    assert s.conv_state.job_id is not None and len(jobs.running_writes("c")) == 1


def test_this_sessions_own_load_is_named_as_such(monkeypatch, jobs) -> None:
    own = _load_elsewhere(jobs, "shop.items")
    s = _replace(monkeypatch, jobs, own_job_id=own)
    _apply_all(s)
    texts = "\n".join(replace_screen._dialog_texts(s.ui))
    assert "The Full Load of this session has been loading 1 of these tables" in texts
    assert "choose Stop Full Load in Data Migration" in texts and "browser" not in texts


def test_a_load_started_in_another_tab_of_this_browser_is_this_sessions_own(
    monkeypatch, jobs
) -> None:
    # FAILS WITHOUT THE FIX: "Another browser session is loading these tables now".
    s = _session(monkeypatch, jobs, job=_loaded(), status=StepStatus.DONE)
    other_tab = wire._open_header_dialog(monkeypatch, s)  # drew the finished load
    _start(monkeypatch, s)
    _click(other_tab, "Re-run Full Load")
    text = _text(other_tab)
    assert "The Full Load of this session has been loading these tables since" in text
    assert "Another browser" not in text and other_tab.start().enabled is False


# ---------------------------------------------------------------------------
# What it says
# ---------------------------------------------------------------------------


def _at(monkeypatch, jobs, started):
    """A session of the cluster where a load of app.a runs since ``started``."""
    job_id = _load_elsewhere(jobs, "app.a")
    jobs._records[job_id].started_at = started
    return job_id, SimpleNamespace(
        target_verified=True,
        target_config=SimpleNamespace(cluster_endpoint="C.dsql.us-east-1.on.aws"),
    )


def _in_use(jobs, session, *tables):
    return live.tables_in_use(jobs, session, tables, own_job_id=None)


def test_the_start_time_has_its_date_when_it_is_not_today(monkeypatch, jobs) -> None:
    now = datetime.now(timezone.utc)
    job_id, session = _at(monkeypatch, jobs, now)
    assert f"since {now:%H:%M} UTC: app.a." in _in_use(jobs, session, "app.a").text
    jobs._records[job_id].started_at = old = now - timedelta(days=2)
    assert f"since {old:%Y-%m-%d %H:%M} UTC" in _in_use(jobs, session, "app.a").text


def test_a_stopped_load_that_still_writes_asks_for_a_minute(monkeypatch, jobs) -> None:
    job_id, session = _at(monkeypatch, jobs, datetime.now(timezone.utc))
    jobs.request_cancel(job_id)
    found = _in_use(jobs, session, "app.a")
    assert found.header == "A stopped Full Load is still writing to these tables"
    assert found.text.endswith("to this table: app.a. Try again in a minute.")


def test_a_name_longer_than_aurora_dsql_stores_matches_its_cut_form(monkeypatch, jobs) -> None:
    _job_id, session = _at(monkeypatch, jobs, datetime.now(timezone.utc))
    long = "app." + "x" * 63
    _load_elsewhere(jobs, long + "_tail")
    assert _in_use(jobs, session, long) is not None


# ---------------------------------------------------------------------------
# The notice for a session without a load of its own
# ---------------------------------------------------------------------------


class _NoticeUi:
    """Labels whose text can change, a refreshable that draws again, and the timers."""

    def __init__(self):
        self.labels: list = []
        self.timers: list = []
        self.draws = 0

    def text(self) -> str:
        return "\n".join(label.value for label in self.labels)

    def refreshable(self, fn):
        def draw():
            self.labels.clear()
            self.draws += 1
            fn()

        draw.refresh = draw
        return draw

    def timer(self, _seconds, callback, **_k):
        self.timers.append(callback)


def _notice_ui(monkeypatch):
    ui = _NoticeUi()

    class _Label:
        def __init__(self, value):
            self.value = value

        def set_text(self, value):
            self.value = value

    def _render(_ui, *, tone, header, body):
        assert tone == "info"
        ui.labels.extend([_Label(header), _Label(body)])
        return ui.labels[-2:]

    monkeypatch.setattr(live, "render_notice", _render)
    return ui


def test_the_notice_follows_the_load_without_drawing_the_page_again(monkeypatch, jobs) -> None:
    session = SimpleNamespace(
        target_verified=False,
        target_config=SimpleNamespace(cluster_endpoint="c.dsql.us-east-1.on.aws"))
    job_id = _load_elsewhere(jobs, *(f"app.t{n}" for n in range(8)))
    ui = _notice_ui(monkeypatch)
    live.render_running_load(ui, lambda: live.running_load_text(jobs, session))
    (look,) = ui.timers
    assert ui.text() == ""  # the connection is not tested yet
    session.target_verified = True
    look()
    jobs.apply_update(job_id, lambda job: setattr(job, "progress_pct", 40.9))
    look()
    look()
    assert ui.text().endswith(
        "A Full Load started in another browser is running: 8 tables, 40% done. To follow it, "
        "open the app in that browser.")
    assert ui.draws == 2  # it appeared; the new percentage only changed its text
    jobs.request_cancel(job_id)
    look()
    assert "A stopped Full Load is still writing its last rows: 8 tables, 40% done." in ui.text()
    jobs.release.set()
    jobs.wait(job_id, timeout=5)
    look()
    assert ui.text() == ""


def test_the_notice_counts_every_load_of_the_cluster_and_no_replace(jobs) -> None:
    session = SimpleNamespace(
        target_verified=True,
        target_config=SimpleNamespace(cluster_endpoint="c.dsql.us-east-1.on.aws"))
    _load_elsewhere(jobs, "app.a", target="d")
    _load_elsewhere(jobs, "app.z", replaces=True)
    assert live.running_load_text(jobs, session) is None
    _load_elsewhere(jobs, "app.a")
    _load_elsewhere(jobs, "app.b", "app.c")
    assert live.running_load_text(jobs, session) == (
        "2 Full Loads started in other browsers are running: 1 table, 0% done; 2 tables, 0% "
        "done. To follow them, open the app in those browsers.")


def test_data_migration_shows_it_only_without_a_load_of_its_own(monkeypatch, jobs) -> None:
    _load_elsewhere(jobs, "app.z")
    s = _session(monkeypatch, jobs)
    s.content(lambda: None)
    said = "A Full Load started in another browser is running: 1 table"
    assert said in _text(s.ui)
    own = _session(monkeypatch, jobs, job=_loaded(), status=StepStatus.DONE)
    own.content(lambda: None)
    assert said not in _text(own.ui)


def test_connect_shows_it_below_its_next_button(monkeypatch, jobs) -> None:
    from tests.test_running_load_guards import _page
    from tests.test_ui_connect_ai_status import _render

    _load_elsewhere(jobs, "app.a", "app.b")
    app_module, hooks = _page(monkeypatch, jobs, "a-new-browser")
    given: dict = {}
    monkeypatch.setattr(
        app_module, "build_connect_page", lambda *_a, **kw: given.update(kw))
    hooks["connect_builder"](lambda: None, lambda: None)
    read = given["running_load"]
    session = app_module.SESSION_STORE.get_or_create("a-new-browser")
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    assert read() is None  # not tested yet
    session.set_target_verified(True)
    ui, _state = _render(lambda _state: None, running_load=read)
    texts = [el.text for el in ui.els]
    assert texts.index("Next: Evaluation") < texts.index(read())
    assert "2 tables, 0% done" in read()
    # A session with a load of its own follows that one.
    app_module.DATA_MIGRATION_STORE.get_or_create("a-new-browser").job_id = "own"
    assert read() is None
