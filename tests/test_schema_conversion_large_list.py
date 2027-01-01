# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Schema Conversion stays usable on a source with hundreds of tables.

The Generated DDL list shows one page of its objects, and builds an object's panel only when
its row is opened. The progress of a running apply is updated in place. These tests render the
real screen with real NiceGUI elements in a client that no browser is connected to.
"""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    ViewDef,
)
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.evaluation import OBJECTS_PER_PAGE, EvaluationResult, EvaluationStore
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.workflow import WorkflowStep, with_status


def _table(i: int) -> TableDef:
    # Every tenth table has a column that needs a review, and its row says so.
    kind = "geometry" if i % 10 == 9 else "varchar(20)"
    return TableDef(
        name=f"app.t{i:04d}",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="note", mysql_type=kind, nullable=True),
        ],
        primary_key=["id"],
    )


class _Screen:
    """The Schema Conversion step of one session, with everything generated."""

    def __init__(self, monkeypatch, *, tables: int = 0, views: int = 0, inventory=None):
        import nicegui
        from nicegui import Client
        from nicegui.element import Element
        from nicegui.page import page

        self.timers: list = []
        self.scripts: list[str] = []
        self.notified: list[str] = []
        self.scopes: list[dict] = []
        self.clears: list = []
        self.renders = 0
        monkeypatch.setattr(
            nicegui.ui, "timer", lambda _s, callback, **_k: self.timers.append(callback))
        monkeypatch.setattr(nicegui.ui, "run_javascript", self.scripts.append)
        monkeypatch.setattr(
            nicegui.ui, "notify", lambda text, **_k: self.notified.append(str(text)))
        real_clear = Element.clear

        def clear(element):
            self.clears.append(element)
            return real_clear(element)

        monkeypatch.setattr(Element, "clear", clear)
        monkeypatch.setattr(sc, "ai_is_usable", lambda _session: True)

        sessions, evals, convs = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
        self.session = sessions.get_or_create("s1")
        self.session.set_source(SourceConnectionConfig(host="h", database="app"), None)
        self.session.set_target(
            TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1")
        )
        inventory = inventory or SourceInventory(
            tables=[_table(i) for i in range(tables)],
            views=[
                ViewDef(name=f"app.v{i:04d}", definition="select 1 AS `id`") for i in range(views)
            ],
        )
        evals.get_or_create("s1").set_result(
            EvaluationResult(
                inventory=inventory,
                assessment=AssessmentReport.from_items([]),
                target_inventory=TargetInventory(schemas=[]),
                target_conflicts=[],
            )
        )
        self.state = convs.get_or_create("s1")
        self.state.conversion_memo.conversion(inventory, sc.SourceType.MYSQL)  # not in a worker
        self.state.generated_node_ids = [f"table:{t.name}" for t in inventory.tables] + [
            f"view:{v.name}" for v in inventory.views
        ]
        self.jobs = JobManager()
        self.client = Client(page(""), request=None)
        self._content, _runner = sc.build_schema_conversion_screen(
            sessions, "s1", job_manager=self.jobs, eval_store=evals, conv_store=convs,
            open_ai_scope=lambda **scope: self.scopes.append(scope),
        )
        with self.client:
            self._box = nicegui.ui.column()
        self.render()

    def render(self) -> None:
        self.renders += 1
        self.timers.clear()
        self._box.clear()
        with self._box:
            self._content(self.render)
        self.clears.clear()

    def of(self, kind: str) -> list:
        """The elements of a NiceGUI class on the page, in the order they were created."""
        return [e for e in self.client.elements.values() if type(e).__name__ == kind]

    @property
    def rows(self) -> "dict[str, object]":
        return {e.text: e for e in self.of("Expansion") if e.text.startswith("app.")}

    @property
    def texts(self) -> "list[str]":
        return [e.text for e in self.of("Label")]

    def button(self, text: str, within=None):
        inside = {e.id for e in within.descendants()} if within is not None else None
        (found,) = [
            e for e in self.of("Button")
            if e.text == text and (inside is None or e.id in inside)
        ]
        return found

    def click(self, text: str, within=None) -> None:
        from nicegui.events import ClickEventArguments, handle_event

        button = self.button(text, within)
        for listener in list(button._event_listeners.values()):
            if listener.type == "click":
                handle_event(
                    listener.handler, ClickEventArguments(sender=button, client=self.client))

    def turn(self, page: int, section: int = 0) -> None:
        self.of("Pagination")[section].set_value(page)

    def filter(self, text: str) -> None:
        (box,) = [e for e in self.of("Input") if "Filter by object name" in str(e.props)]
        box.set_value(text)


@pytest.fixture(autouse=True)
def _loop(monkeypatch):
    """NiceGUI starts background tasks on its loop; none of these tests needs one."""
    import nicegui.background_tasks as tasks

    monkeypatch.setattr(tasks, "create", lambda coroutine, **_k: coroutine.close())


def _names(first: int, last: int) -> "list[str]":
    return [f"app.t{i:04d}" for i in range(first, last)]


# ---------------------------------------------------------------------------
# What the screen builds
# ---------------------------------------------------------------------------


def test_the_screen_builds_as_much_for_1000_tables_as_for_100(monkeypatch) -> None:
    small = _Screen(monkeypatch, tables=100)
    large = _Screen(monkeypatch, tables=1000)
    assert len(large.client.elements) == len(small.client.elements) < 400
    assert list(large.rows) == _names(0, OBJECTS_PER_PAGE)
    assert "Showing 1 to 50 of 1,000." in large.texts
    assert "Generated DDL (1,000 object(s))" in large.texts
    assert "Tables (1,000)" in large.texts


def test_an_objects_panel_is_built_once_when_its_row_is_opened(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=3)
    row = s.rows["app.t0001"]
    assert not list(row.descendants())
    row.set_value(True)
    built = len(list(row.descendants()))
    assert s.button("Apply to target", within=row) and s.state.expanded_objects == {"app.t0001"}
    # NiceGUI's clear() scans every binding of the process: not for a box just created.
    assert s.clears == []
    row.set_value(False)
    row.set_value(True)
    assert len(list(row.descendants())) == built
    assert not list(s.rows["app.t0000"].descendants())
    # An object that is open is open, with its panel, after a re-render.
    s.render()
    assert s.rows["app.t0001"].value and s.button("Apply to target", within=s.rows["app.t0001"])
    assert not s.rows["app.t0000"].value


def test_a_short_list_has_no_page_control_and_no_filter(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=30, views=20)
    assert len(s.rows) == 50 and not s.of("Pagination")
    assert not [e for e in s.of("Input") if "Filter by object name" in str(e.props)]
    s.click("Expand all")
    assert all(row.value for row in s.rows.values())
    s.click("Collapse all")
    assert s.state.expanded_objects == set()


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------


def test_each_section_turns_its_own_page_and_a_re_render_keeps_it(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=120, views=60)
    s.turn(3)
    assert [n for n in s.rows if n.startswith("app.t")] == _names(100, 120)
    assert "Showing 101 to 120 of 120." in s.texts
    assert "Showing 1 to 50 of 60." in s.texts  # the views
    assert s.renders == 1
    s.render()
    assert [n for n in s.rows if n.startswith("app.t")] == _names(100, 120)


def test_expand_all_opens_the_page_shown_and_says_so(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=120)
    s.rows["app.t0000"].set_value(True)
    s.click("Edit", within=s.rows["app.t0000"])
    s.click("Expand all on this page")
    assert s.state.expanded_objects == set(_names(0, 50))
    assert all(row.value and list(row.descendants()) for row in s.rows.values())
    assert s.of("CodeMirror"), "the editor that was open stays open"
    s.turn(2)
    assert not any(row.value for row in s.rows.values())
    s.button("Expand all on this page")
    s.turn(1)
    s.click("Collapse all on this page")
    assert s.state.expanded_objects == set()
    s.button("Expand all on this page")


def test_an_edit_that_is_not_done_survives_a_page_turn(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=120)
    s.rows["app.t0007"].set_value(True)
    s.click("Edit", within=s.rows["app.t0007"])
    (editor,) = s.of("CodeMirror")
    editor.set_value(editor.value.replace("VARCHAR(20)", "VARCHAR(99)"))
    s.turn(2)
    assert "app.t0007" not in s.rows
    s.turn(1)
    row = s.rows["app.t0007"]
    assert row.value and "edited" in row.props["caption"]
    assert "VARCHAR(99)" in s.state.get_edited_target_ddl("app.t0007")
    s.click("Edit", within=row)
    assert "VARCHAR(99)" in s.of("CodeMirror")[0].value


# ---------------------------------------------------------------------------
# Finding an object that is on another page
# ---------------------------------------------------------------------------


def test_the_filter_finds_an_object_by_its_name_or_its_status(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=300, views=60)
    s.turn(4)
    s.filter("app.")  # another set of objects starts at its first page
    assert [n for n in s.rows if n.startswith("app.t")] == _names(0, 50)
    s.filter("T0234")
    assert list(s.rows) == ["app.t0234"]
    assert "Tables (1 of 300)" in s.texts
    assert any(t.startswith("1 of 360 objects match.") for t in s.texts)

    s.filter("review needed")
    assert list(s.rows) == [n for n in _names(0, 300) if n.endswith("9")]

    s.state.merge_apply_results([
        sc.ObjectApplyResult(
            object_name="app.t0123", status=sc.ObjectApplyStatus.FAILED, detail="refused")
    ])
    s.filter("failed")
    assert list(s.rows) == ["app.t0123"]
    # A filter narrows the list, not what is applied.
    s.render()
    assert list(s.rows) == ["app.t0123"]
    s.button("Apply all 360 generated objects to target")

    s.click("Clear filter")
    assert len([n for n in s.rows if n.startswith("app.t")]) == 50 and s.state.list_filter == ""
    s.filter("nothing like it")
    assert not s.rows and any(t.startswith("0 of 360 objects match.") for t in s.texts)


def test_a_ddl_adopted_from_ai_dba_is_shown_on_its_page(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=300)
    s.filter("t0239")
    row = s.rows["app.t0239"]
    row.set_value(True)
    icons = [
        e for e in row.descendants()
        if type(e).__name__ == "Button" and e.props.get("icon") == "auto_awesome"
    ]
    from nicegui.events import ClickEventArguments, handle_event

    for listener in icons[0]._event_listeners.values():
        handle_event(listener.handler, ClickEventArguments(sender=icons[0], client=s.client))
    (scope,) = s.scopes
    row.set_value(False)
    s.filter("t0001")
    # The operator went elsewhere in the list, then chooses "Use as target DDL".
    scope["footer_action"](
        '```sql\nCREATE TABLE app.t0239 ("id" INTEGER NOT NULL, "note" BYTEA, '
        "PRIMARY KEY (\"id\"));\n```"
    )
    assert "BYTEA" in s.state.get_edited_target_ddl("app.t0239"), s.notified
    assert list(s.rows) == _names(200, 250)
    row = s.rows["app.t0239"]
    assert row.value and list(row.descendants()) and "edited" in row.props["caption"]
    assert len(s.scripts) == 1 and f"'c{row.id}'" in s.scripts[0]
    # Once: the next render leaves the operator where they are.
    s.turn(1)
    s.render()
    assert list(s.rows) == _names(0, 50) and len(s.scripts) == 1


def test_an_adopted_object_that_the_filter_matches_keeps_the_filter(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=300)
    s.filter("9")
    s.state.object_to_show = "app.t0299"
    s.render()
    assert s.state.list_filter == "9" and s.rows["app.t0299"].value


def test_reset_all_forgets_the_page_and_the_filter() -> None:
    state = sc.SchemaConversionState()
    state.list_pages["Tables"], state.list_filter = 4, "orders"
    state.reset_generation()
    assert state.list_pages == {} and state.list_filter == ""


# ---------------------------------------------------------------------------
# The progress of a running apply
# ---------------------------------------------------------------------------


@pytest.fixture
def running():
    stop = threading.Event()
    yield lambda screen: _start_apply(screen, stop)
    stop.set()


def _start_apply(s: _Screen, stop: threading.Event):
    """A run in progress; returns its poll."""
    s.state.job_id = s.jobs.submit(lambda _handle: stop.wait(30))
    s.session.set_workflow(
        with_status(s.session.workflow, WorkflowStep.SCHEMA_CONVERSION, StepStatus.IN_PROGRESS)
    )
    s.render()
    (poll,) = s.timers
    return poll


def _finish(s: _Screen, i: int, status=sc.ObjectApplyStatus.CREATED) -> None:
    s.state.record_apply_progress(
        sc.ObjectApplyResult(object_name=f"app.t{i:04d}", status=status, detail="d"))


def _visible(s: _Screen, prefix: str) -> "list[str]":
    return [e.text for e in s.of("Label") if e.text.startswith(prefix) and e.visible]


def test_the_progress_of_an_apply_moves_without_a_re_render(monkeypatch, running) -> None:
    s = _Screen(monkeypatch, tables=120)
    s.rows["app.t0003"].set_value(True)
    # The render lands before the worker has counted its objects.
    poll = running(s)
    renders = s.renders
    (bar,) = s.of("LinearProgress")
    assert _visible(s, "Applying") == ["Applying converted DDL to the target..."]
    assert not bar.visible and not _visible(s, "Currently applying") and not s.of("Table")

    s.click("Edit", within=s.rows["app.t0003"])
    (editor,) = s.of("CodeMirror")
    s.state.start_apply(120)
    s.state.begin_apply_object("app.t0000")
    poll()
    assert _visible(s, "Applying") == [
        "Applying converted DDL to the target... (0 of 120 objects)"]
    assert bar.visible and bar.value == 0
    assert _visible(s, "Currently applying") == ["Currently applying: app.t0000"]

    for i in range(30):
        _finish(s, i)
    s.state.begin_apply_object("app.t0030")
    poll()
    assert _visible(s, "Applying") == [
        "Applying converted DDL to the target... (30 of 120 objects)"]
    assert bar.value == 0.25
    assert _visible(s, "Currently applying") == ["Currently applying: app.t0030"]
    (table,) = s.of("Table")
    assert [r["object_name"] for r in table.rows] == _names(0, 30)
    _finish(s, 30)  # between two objects the last one stays shown
    poll()
    assert _visible(s, "Currently applying") == ["Currently applying: app.t0030"]
    # Nothing finished since: nothing is drawn again.
    (table,) = s.of("Table")
    poll()
    assert s.of("Table") == [table]
    # The editor that was open is the same one: nothing typed in it is lost.
    assert s.renders == renders and s.of("CodeMirror") == [editor]


def test_a_long_apply_lists_one_page_of_results_failed_first(monkeypatch, running) -> None:
    s = _Screen(monkeypatch, tables=300)
    poll = running(s)
    s.state.start_apply(300)
    for i in range(200):
        _finish(
            s, i,
            sc.ObjectApplyStatus.FAILED if i in (5, 120) else sc.ObjectApplyStatus.CREATED,
        )
    poll()
    (table,) = s.of("Table")
    listed = [r["object_name"] for r in table.rows]
    assert listed[:4] == ["app.t0120", "app.t0005", "app.t0199", "app.t0198"]
    assert len(listed) == OBJECTS_PER_PAGE
    (note,) = _visible(s, "Showing 50 of 200 results. Failed objects are listed first")
    assert 'filter it by "failed"' in note
    assert "Summary — created: 198, skipped: 0, failed: 2" in s.texts


def test_every_result_can_be_read_when_the_apply_has_ended(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=300)
    for i in range(300):
        _finish(s, i, sc.ObjectApplyStatus.FAILED if i == 7 else sc.ObjectApplyStatus.CREATED)
    s.render()
    (table,) = s.of("Table")
    assert len(table.rows) == 300 and table.rows[0]["object_name"] == "app.t0007"
    assert table.pagination["rowsPerPage"] == OBJECTS_PER_PAGE
    # Up to one page: every result in the order they were applied, as before.
    short = _Screen(monkeypatch, tables=3)
    for i in (2, 0, 1):
        _finish(short, i, sc.ObjectApplyStatus.FAILED if i == 1 else sc.ObjectApplyStatus.CREATED)
    short.render()
    (table,) = short.of("Table")
    assert [r["object_name"] for r in table.rows] == ["app.t0002", "app.t0000", "app.t0001"]
    assert not [t for t in short.texts if "Failed objects are listed first" in t]


@pytest.mark.parametrize("generated,named", [(0, False), (3, False), (120, True)])
def test_the_results_name_the_filter_of_the_ddl_list_only_when_it_has_one(
    monkeypatch, generated, named
) -> None:
    # The step's Run applies the ticked objects without a Generated DDL list.
    s = _Screen(monkeypatch, tables=120)
    everything = s.state.generated_node_ids
    s.state.ticked_node_ids = list(everything)
    s.state.generated_node_ids = everything[:generated] or None
    for i in range(120):
        _finish(s, i, sc.ObjectApplyStatus.FAILED if i < 3 else sc.ObjectApplyStatus.CREATED)
    s.render()
    (note,) = [t for t in s.texts if "Failed objects are listed first" in t]
    assert ("in the Generated DDL list" in note) is named
    assert any("Filter by object name" in str(e.props) for e in s.of("Input")) is named


def test_an_apply_result_is_said_in_words_on_every_surface(monkeypatch) -> None:
    """The list, the object's panel and the results table: "Failed", never the stored value."""
    s = _Screen(monkeypatch, tables=3)
    results = (
        (sc.ObjectApplyStatus.CREATED, "Created", "check_circle"),
        (sc.ObjectApplyStatus.SKIPPED, "Skipped", "radio_button_unchecked"),
        (sc.ObjectApplyStatus.FAILED, "Failed", "error"),
    )
    for i, (status, _word, _icon) in enumerate(results):
        _finish(s, i, status)
    s.state.set_edited_target_ddl("app.t0000", 'CREATE TABLE "app"."t0000" ("id" BIGINT)')
    s.click("Expand all")
    s.render()
    (table,) = s.of("Table")
    assert [r["status"] for r in table.rows] == [word for _status, word, _icon in results]
    for i, (status, word, icon) in enumerate(results):
        row = s.rows[f"app.t{i:04d}"]
        inside = list(row.descendants())
        assert f"last apply: {word.lower()}" in row._props["caption"]
        said = [e.text for e in inside if type(e).__name__ == "Label"]
        assert f"Last apply: {word.lower()}" in said
        assert ("Edited" in said) is (i == 0)
        assert icon in [e._props.get("name") for e in inside if type(e).__name__ == "Icon"]
        assert status.value not in " ".join([*said, row._props["caption"]])


def test_a_skip_is_a_warning_only_when_the_edit_may_not_be_on_the_target(monkeypatch) -> None:
    s = _Screen(monkeypatch, tables=3)
    for i, status in enumerate(("SKIPPED", "SKIPPED", "CREATED")):
        _finish(s, i, sc.ObjectApplyStatus(status))
    for name in ("app.t0000", "app.t0002"):
        s.state.set_edited_target_ddl(name, f'CREATE TABLE "{name}" ("id" BIGINT)')
    s.click("Expand all")
    icons = []
    for name in _names(0, 3):
        inside = list(s.rows[name].descendants())
        said = [str(getattr(e, "text", "")).startswith("Last apply") for e in inside]
        icons.append(inside[said.index(True) - 1]._props["name"])
    assert icons == ["warning", "radio_button_unchecked", "check_circle"]


def test_a_retried_object_is_the_newest_result() -> None:
    state = sc.SchemaConversionState()
    one = SimpleNamespace(object_name="app.a"), SimpleNamespace(object_name="app.b")
    for result in (*one, one[0]):
        state.record_apply_progress(result)
    assert [r.object_name for r in state.apply_results] == ["app.b", "app.a"]


# ---------------------------------------------------------------------------
# Everything is selected when the step is opened
# ---------------------------------------------------------------------------


def _opened(monkeypatch, *, tables: int = 3, status=None) -> _Screen:
    """The step as it is when nothing was generated yet."""
    from dsql_migrator.ui.workflow import WorkflowStep, with_status

    s = _Screen(monkeypatch, tables=tables, views=1)
    s.state.generated_node_ids = None
    if status is not None:
        s.session.set_workflow(
            with_status(s.session.workflow, WorkflowStep.SCHEMA_CONVERSION, status)
        )
    s.render()
    return s


def _ticked(s: _Screen) -> "list[str]":
    source_tree = s.of("Tree")[0]
    assert sorted(source_tree.props["ticked"]) == sorted(s.state.ticked_node_ids)
    return sorted(s.state.ticked_node_ids)


def test_every_object_is_selected_when_the_step_is_opened(monkeypatch) -> None:
    s = _opened(monkeypatch)
    at_first = _ticked(s)
    assert at_first == ["table:app.t0000", "table:app.t0001", "table:app.t0002", "view:app.v0000"]
    assert s.state.generated_node_ids is None  # selected, not generated
    s.click("Select all")
    assert _ticked(s) == at_first  # exactly what the button selects


def test_a_selection_the_user_emptied_or_changed_is_never_filled_again(monkeypatch) -> None:
    s = _opened(monkeypatch)
    s.click("Unselect all")
    s.render()
    assert _ticked(s) == []
    # One object left ticked, as the browser reports it.
    from nicegui.events import GenericEventArguments

    other = _opened(monkeypatch)
    tree = other.of("Tree")[0]
    (listener,) = [e for e in tree._event_listeners.values() if e.type == "update:ticked"]
    listener.handler(
        GenericEventArguments(sender=tree, client=other.client, args=["table:app.t0001"])
    )
    other.render()
    assert _ticked(other) == ["table:app.t0001"]


@pytest.mark.parametrize("how", ["DONE", "FAILED", "generated"])
def test_nothing_is_selected_over_a_step_that_already_ran(monkeypatch, how) -> None:
    if how == "generated":
        s = _Screen(monkeypatch, tables=3)
    else:
        s = _opened(monkeypatch, status=sc.StepStatus[how])
        # _Screen drew the step once before it had that status, with everything generated.
    assert s.state.ticked_node_ids == []


def test_all_objects_follow_a_refreshed_source_until_the_user_chooses(monkeypatch) -> None:
    s = _opened(monkeypatch)
    s.state.ticked_node_ids = ["table:app.dropped"]  # selected by the screen, now gone
    s.render()
    assert "table:app.dropped" not in _ticked(s) and len(_ticked(s)) == 4


# ---------------------------------------------------------------------------
# "Schema already prepared?" goes away once an apply finished the step
# ---------------------------------------------------------------------------

_SKIP = "Skip conversion & continue to Data Migration"


def _offers_skip(s: _Screen) -> bool:
    return _SKIP in [e.text for e in s.of("Button")]


def test_skip_conversion_is_offered_until_an_apply_finished_the_step(monkeypatch) -> None:
    for status in ("NOT_STARTED", "IN_PROGRESS", "FAILED"):
        s = _opened(monkeypatch, status=sc.StepStatus[status])
        assert _offers_skip(s) and "Schema already prepared?" in s.texts, status
    done = _opened(monkeypatch, status=sc.StepStatus.DONE)
    assert not _offers_skip(done) and "Schema already prepared?" not in done.texts
    # A skipped step was not applied: it can still be skipped through to Data Migration.
    done.session.set_schema_conversion_skipped(True)
    done.render()
    assert _offers_skip(done)


@pytest.mark.parametrize("check,header", [
    ("cdc_active_check", "CDC_APPLY_BLOCK_HEADER"),
    ("cdc_unverified_check", "CDC_APPLY_UNVERIFIED_HEADER"),
])
def test_the_cdc_warnings_stay_when_the_step_is_done(monkeypatch, check, header) -> None:
    build = sc.build_schema_conversion_screen
    monkeypatch.setattr(
        sc, "build_schema_conversion_screen",
        lambda *a, **k: build(*a, **{**k, check: lambda: True}),
    )
    s = _opened(monkeypatch, status=sc.StepStatus.DONE)
    assert getattr(sc, header) in s.texts and _offers_skip(s)
